/* Helpers that several optimizer rules share. */
import type { Operator } from '../arrow/coercion.ts';
import { Scalar } from '../arrow/vector.ts';
import type { Placement } from '../functions/types.ts';
import { canHash, columnAt, equiPair } from '../logical/builder.ts';
import { type ColumnExpr, type Expr, LiteralExpr, andAll, columnsOf, conjuncts, exprKey, isVolatile, mapUp, some } from '../logical/expr.ts';
import { Filter, type JoinPair, type JoinType, type LogicalPlan, passthrough } from '../logical/plan.ts';
import { DFSchema } from '../logical/schema.ts';
import { typeOf } from '../logical/types.ts';
import type { OptimizeContext } from './rule.ts';
import { Coercer } from './type-coercion.ts';

/** Where an expression is best computed: `leaf` ones are cheap and reduce data, so they belong near the scan. */
export function placementOf(e: Expr): Placement {
  switch (e.kind) {
    case 'column': return 'column';
    case 'literal': return 'literal';
    case 'alias': return placementOf(e.expr);
    case 'scalarFn': return e.func.placement?.(e.args.map(placementOf)) ?? 'keep';
    default: return 'keep';
  }
}
/** Whether computing the expression twice, or next to the scan, costs nothing worth mentioning. */
export const isCheapToPush = (e: Expr): boolean => { const p = placementOf(e); return p === 'column' || p === 'leaf'; };

/** Position of the first column a reference could mean, or -1. */
export const firstMatch = (s: DFSchema, c: ColumnExpr): number => s.matching(c.relation, c.name)[0] ?? -1;
export function positionIn(s: DFSchema, c: ColumnExpr): number { const i = firstMatch(s, c); if (i < 0) throw s.notFound(c.relation, c.name); return i; }
/** Whether a column is in a schema, spelled exactly so or without its table. */
export const offers = (s: DFSchema, c: ColumnExpr): boolean => (c.relation === null ? s.has(null, c.name) : s.hasExact(c.relation, c.name));
/** Whether an expression can be computed from the columns of a schema alone. Subqueries inside are not looked into. */
export const readsOnly = (e: Expr, s: DFSchema): boolean => !some(e, (x) => x.kind === 'column' && !offers(s, x));
export const readsNothing = (e: Expr): boolean => !some(e, (x) => x.kind === 'column');
export const hasSubquery = (e: Expr): boolean => some(e, (x) => 'subquery' in x);

/** The columns that the expressions of a node can mention. */
export function exprSchema(p: LogicalPlan): DFSchema {
  if (p.kind === 'tableScan') return p.fullSchema;
  if (p.kind === 'dml' && p.op.k === 'merge') return DFSchema.fromSchema(p.target.schema, p.op.name).join(p.input.schema);
  const i = p.inputs();
  return i.length === 1 ? i[0]!.schema : i.reduce((s, x) => s.merge(x.schema), DFSchema.empty());
}

/** What each column of a schema stands for, by position: an expression, or the column of another schema. Keyed by `exprKey`. */
export const columnMap = (s: DFSchema, to: DFSchema | readonly Expr[]): Map<string, Expr> =>
  new Map(s.fields.map((_, i) => [exprKey(columnAt(s, i)), to instanceof DFSchema ? columnAt(to, i) : to[i]!]));
/** Replaces columns that are in the map, keyed by `exprKey`. */
export const replaceColumns = (e: Expr, by: ReadonlyMap<string, Expr>): Expr => mapUp(e, (x) => (x.kind === 'column' ? (by.get(exprKey(x)) ?? x) : x));
/** The same by printed name (`table.column`), which is how columns of a query are found again below an alias or UNION. */
export const nameMap = (s: DFSchema, to: DFSchema | readonly Expr[]): Map<string, Expr> =>
  new Map(s.fields.map((_, i) => [String(columnAt(s, i)), to instanceof DFSchema ? columnAt(to, i) : to[i]!]));
export const replaceNames = (e: Expr, by: ReadonlyMap<string, Expr>): Expr => mapUp(e, (x) => (x.kind === 'column' ? (by.get(String(x)) ?? x) : x));
/** The plan with the predicates on top, if there are any. */
export function withFilters(predicates: readonly Expr[], p: LogicalPlan): LogicalPlan { const e = andAll(predicates); return e === null ? p : new Filter(e, p); }

// ---- joins ----
/** Whether each input's rows all reach the join's output, so that filtering before the join equals filtering after it. */
export function preservedInputs(t: JoinType): readonly [left: boolean, right: boolean] {
  switch (t) {
    case 'Inner': return [true, true];
    case 'Left': case 'LeftSemi': case 'LeftAnti': case 'LeftMark': return [true, false];
    case 'Right': case 'RightSemi': case 'RightAnti': case 'RightMark': return [false, true];
    case 'Full': return [false, false];
  }
}
/** Whether a condition of the ON clause may be tested on one input alone before joining. */
export function preservedInOn(t: JoinType): readonly [left: boolean, right: boolean] {
  switch (t) {
    case 'Inner': case 'LeftSemi': case 'RightSemi': return [true, true];
    case 'Left': case 'LeftAnti': case 'LeftMark': return [false, true];
    case 'Right': case 'RightAnti': case 'RightMark': return [true, false];
    case 'Full': return [false, false];
  }
}
/** Takes the comparisons `left input = right input` that can be hashed out of a join condition. */
export function splitJoinKeys(filter: Expr, l: DFSchema, r: DFSchema, op: '=' | 'IS NOT DISTINCT FROM' = '='): { keys: JoinPair[]; rest: Expr | null } {
  const keys: JoinPair[] = [], rest: Expr[] = [];
  for (const e of conjuncts(filter)) {
    const p = e.kind === 'binary' && e.op === op && !isVolatile(e) ? equiPair(e.left, e.right, l, r) : null;
    if (p !== null && canHash(typeOf(p[0], l)) && canHash(typeOf(p[1], r))) keys.push(p); else rest.push(e);
  }
  return { keys, rest: andAll(rest) };
}

/** Whether an aggregate returns a row even without input. */
export function hasTotal(group: readonly Expr[]): boolean {
  const g = group[0];
  return g === undefined || (g.kind === 'groupingSet' && (g.type !== 'GROUPING SETS' || g.sets.some((s) => s.length === 0)));
}

// ---- duplicates and nulls ----
/** Whether evaluating the expression again for the same row gives the same value, at no great cost. */
export const isRepeatable = (e: Expr): boolean => !isVolatile(e) && !hasSubquery(e);
/** Whether an aggregate returns the same when rows are repeated. */
export function ignoresDuplicates(e: Expr): boolean {
  while (e.kind === 'alias') e = e.expr;
  return e.kind === 'aggregate' && (e.func.ignoresDistinct === true || (e.distinct && e.func.rejectsDistinct !== true)) && isRepeatable(e);
}
const NULL_PROOF: ReadonlySet<Operator> = new Set<Operator>(['AND', 'OR', 'IS DISTINCT FROM', 'IS NOT DISTINCT FROM']);
/** Whether an operator gives null as soon as one operand is null. */
export const nullOnNull = (op: Operator): boolean => !NULL_PROOF.has(op);
/** Turns references to the outer query into plain columns. */
export const stripOuterRefs = (e: Expr): Expr => mapUp(e, (x) => (x.kind === 'outerRef' ? x.column : x));
export const hasOuterRef = (e: Expr): boolean => some(e, (x) => x.kind === 'outerRef');
const NOWHERE = DFSchema.empty(), NULL_LITERAL = new LiteralExpr(Scalar.null());
/** Value of an expression when the given columns are null. It must not read other columns. */
function valueWithNulls(e: Expr, nulls: readonly ColumnExpr[], ctx: OptimizeContext): Scalar {
  const by = new Map<string, Expr>(nulls.map((c) => [exprKey(c), NULL_LITERAL]));
  return ctx.evaluate(new Coercer(NOWHERE, null).expr(replaceColumns(e, by)));
}
/** Whether a predicate is null or false once the given columns are null, so that it removes such rows. */
export function isFalseOnNull(e: Expr, columns: readonly ColumnExpr[], ctx: OptimizeContext): boolean {
  if (e.kind === 'column') return true;
  const v = valueWithNulls(e, columns, ctx);
  return v.type.kind === 'Boolean' && v.value !== true;
}
/** Whether an expression is null once all its columns are. A plain column counts without a look at its value. */
export const isColumnOrNull = (e: Expr, ctx: OptimizeContext): boolean => e.kind === 'column' || valueWithNulls(e, columnsOf(e), ctx).isNull;
