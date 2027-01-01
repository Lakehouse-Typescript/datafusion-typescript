// Ported from Apache DataFusion's decorrelate.rs (Apache-2.0).
import { type DataType, isFloat, isList } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import { aggregate, alias, compareColumns, filter, project } from '../logical/builder.ts';
import { AliasExpr, CaseExpr, ColumnExpr, type Expr, LiteralExpr, type OuterRefExpr, type SubqueryPlan, andAll, columnsOf, conjuncts, exprEquals, exprKey, isVolatile, literal, mapUp, unalias, walk } from '../logical/expr.ts';
import { type Aggregate, EmptyRelation, type Filter, GROUPING_ID, type LogicalPlan, MaterializedCte, type Projection, type Unnest, Window, mapInputs, recompute } from '../logical/plan.ts';
import { type DFSchema, TableRef } from '../logical/schema.ts';
import { typeOf } from '../logical/types.ts';
import { planErr } from '../util/errors.ts';
import type { OptimizeContext } from './rule.ts';
import { simplifyExpr } from './simplify/index.ts';
import { hasOuterRef, offers, preservedInputs, replaceColumns, stripOuterRefs } from './utils.ts';

/** Column that is null in rows of the outer query for which the subquery had no rows. */
export const UNMATCHED = '__always_true';
/** Values that output columns have when no row reaches the aggregate below them. */
export type EmptyValues = ReadonlyMap<string, Expr>;

/** A global aggregate returns one row even without a match. HAVING, grouping and limits can remove that row. */
export function singleAggregateValue(query: SubqueryPlan): boolean {
  let p = query.plan;
  if (query.outerRefs.length === 0 || p.schema.length !== 1) return false;
  while (p.kind === 'projection' || p.kind === 'subqueryAlias') p = p.input;
  return p.kind === 'aggregate' && p.group.length === 0;
}

/** Columns without duplicates, listed in a fixed order. */
export class ColumnSet {
  private readonly byKey = new Map<string, ColumnExpr>();
  constructor(cs: Iterable<ColumnExpr> = []) { this.addAll(cs); }
  add(c: ColumnExpr): void { this.byKey.set(exprKey(c), c); }
  addAll(cs: Iterable<ColumnExpr>): void { for (const c of cs) this.add(c); }
  has(c: ColumnExpr): boolean { return this.byKey.has(exprKey(c)); }
  get size(): number { return this.byKey.size; }
  sorted(): ColumnExpr[] { return [...this.byKey.values()].sort(compareColumns); }
}
/** Expressions without duplicates, in the order they were added. */
class ExprList {
  readonly items: Expr[] = [];
  private readonly keys = new Set<string>();
  add(e: Expr): void { const k = exprKey(e); if (!this.keys.has(k)) { this.keys.add(k); this.items.push(e); } }
  clear(): void { this.items.length = 0; this.keys.clear(); }
}

/** Every column of the outer query that a plan mentions, subqueries inside its expressions aside. */
export function outerRefsOf(p: LogicalPlan): OuterRefExpr[] {
  const out = new Map<string, OuterRefExpr>();
  const go = (q: LogicalPlan): void => {
    for (const e of q.expressions()) walk(e, (x) => { if (x.kind === 'outerRef' && !out.has(exprKey(x))) out.set(exprKey(x), x); });
    q.inputs().forEach(go);
  };
  go(p);
  return [...out.values()];
}
export const mentionsOuter = (p: LogicalPlan): boolean => p.expressions().some(hasOuterRef);
/** Whether a node or one below it, up to nested subqueries, refers to the outer query. */
const holdsOuter = (p: LogicalPlan): boolean => p.kind !== 'subquery' && (mentionsOuter(p) || p.inputs().some(holdsOuter));
const correlatedFilterColumns = (p: LogicalPlan): ColumnExpr[] => (p.kind === 'subquery' ? [] : [
  ...(p.kind === 'filter' ? columnsOf(conjuncts(p.predicate).filter(hasOuterRef)) : []), ...p.inputs().flatMap(correlatedFilterColumns)]);

/** A scalar output is read by position. Free its alias if lifting a correlation key would introduce the same name. */
export function withoutKeyCollision(query: SubqueryPlan): SubqueryPlan {
  const p = query.plan;
  if (p.kind !== 'projection' || !singleAggregateValue(query)) return query;
  const output = p.exprs[0]!;
  if (output.kind !== 'alias' || !correlatedFilterColumns(p.input).some((c) => c.name === output.name)) return query;
  return query.withPlan(project(p.input, [output.expr]));
}

function holdsFloat(t: DataType): boolean {
  if (isList(t)) return holdsFloat(t.item.type);
  switch (t.kind) {
    case 'Map': return holdsFloat(t.entries.type);
    case 'RunEndEncoded': return holdsFloat(t.values.type);
    case 'Dictionary': return holdsFloat(t.value);
    case 'Struct': return t.fields.some((f) => holdsFloat(f.type));
    case 'Union': return t.fields.some(([, f]) => holdsFloat(f.type));
    default: return isFloat(t);
  }
}
const WIDER: Readonly<Record<string, readonly string[]>> = {
  Int8: ['Int16', 'Int32', 'Int64'], Int16: ['Int32', 'Int64'], Int32: ['Int64'], UInt8: ['Int16', 'Int32', 'Int64', 'UInt16', 'UInt32', 'UInt64'], UInt16: ['Int32', 'Int64', 'UInt32', 'UInt64'], UInt32: ['Int64', 'UInt64'],
  Utf8: ['LargeUtf8', 'Utf8View'], Binary: ['LargeBinary', 'BinaryView'],
};
/** The sides of `column = other`, where a cast may surround the column and `other` reads no column of the subquery. */
function columnEquality(e: Expr): readonly [column: Expr, other: Expr] | null {
  if (e.kind !== 'binary' || e.op !== '=') return null;
  const ok = (c: Expr, o: Expr): boolean => (c.kind === 'column' || (c.kind === 'cast' && !c.safe && c.expr.kind === 'column')) && columnsOf(o).length === 0;
  return ok(e.left, e.right) ? [e.left, e.right] : ok(e.right, e.left) ? [e.right, e.left] : null;
}
/** Whether an equality with the outer query splits the subquery's rows exactly as grouping by the column would. */
function isPartitioning(e: Expr, s: DFSchema): boolean {
  const sides = columnEquality(e);
  if (sides === null || isVolatile(sides[1])) return false;
  const [c] = sides, column = c.kind === 'cast' ? c.expr : c;
  let t: DataType;
  try { t = typeOf(column, s); } catch { return false; }
  return !holdsFloat(t) && (c.kind !== 'cast' || WIDER[t.kind]?.includes(c.type.kind) === true);
}
function partitionsBy(e: Expr, cols: ColumnSet): boolean {
  while (e.kind === 'alias') e = e.expr;
  if (e.kind !== 'window') return false;
  const by = new Set(e.partitionBy.map(exprKey));
  return cols.sorted().every((c) => by.has(exprKey(c)));
}
function addPartitions(e: Expr, cols: ColumnSet): Expr {
  if (e.kind === 'alias') return e.withChildren([addPartitions(e.expr, cols)]);
  if (e.kind !== 'window') return e;
  const by = new Set(e.partitionBy.map(exprKey));
  return e.with({ partitionBy: [...e.partitionBy, ...cols.sorted().filter((c) => !by.has(exprKey(c)))] });
}
const isSet = (e: Expr): boolean => e.kind === 'groupingSet';
/** Whether a node returns rows exactly when its input does. */
const ROWS_FOLLOW_INPUT: ReadonlySet<LogicalPlan['kind']> = new Set<LogicalPlan['kind']>(['projection', 'subqueryAlias', 'sort', 'window', 'repartition', 'distinct', 'aggregate', 'materializedCte']);
/** Whether columns that a filter below made non-null may be null again after the node. */
const mayBringNullsBack = (p: LogicalPlan): boolean => (p.kind === 'join' ? p.type === 'Left' || p.type === 'Right' || p.type === 'Full' : p.kind === 'union' || (p.kind === 'aggregate' && p.group.some(isSet)));

export interface PullUpOptions {
  /** `x = first output column`, for IN; a filter saying the same is dropped. */
  readonly inPredicate?: Expr | null;
  /** The subquery is only asked whether it returns rows. */
  readonly exists?: boolean;
  /** Keep track of what aggregates give for no rows, as a join loses the row that `count(*) = 0` stands for. */
  readonly trackEmpty?: boolean;
}
/**
 * Removes filters that refer to the outer query from a subquery and keeps the columns they need in its output, so that
 * the filters can become the condition of a join between both queries.
 */
export class PullUp {
  /** Cleared when the subquery cannot be taken apart; the rewritten plan is then useless. */
  possible = true;
  /** An aggregate without keys was given the correlated columns as keys. */
  scalarAggregate = false;
  /** A filter above such an aggregate, to be tested after joining. */
  having: Expr | null = null;
  /** Conjuncts that referred to the outer query and still hold for every row returned. */
  readonly correlated = new ExprList();
  private readonly joins = new ExprList();
  private readonly columns = new Map<string, ColumnSet>();
  private readonly empties = new Map<string, EmptyValues>();
  private readonly o: PullUpOptions;
  private readonly ctx: OptimizeContext;
  private overAggregates = true;
  private canPartition = true;
  private stopped = false;
  /** For each node above the current one: the columns it reads, and whether it returns rows exactly when its input does. */
  private readonly above: { columns: ColumnExpr[]; follows: boolean }[] = [];
  constructor(ctx: OptimizeContext, o: PullUpOptions = {}) { this.ctx = ctx; this.o = o; }

  /** Conditions between the outer query and the subquery's output. */
  get joinFilters(): readonly Expr[] { return this.joins.items; }
  /** Columns of the subquery, at any level, that the conditions use. */
  get allColumns(): ColumnSet { const s = new ColumnSet(); for (const c of this.columns.values()) s.addAll(c.sorted()); return s; }
  /** Values of the plan's columns when the subquery has no rows, where some differ from null. */
  emptyValues(p: LogicalPlan): EmptyValues | null { return this.empties.get(p.fingerprint()) ?? null; }
  /** The conditions as one filter on the join, with the subquery's columns taken from `alias`. */
  joinFilter(alias: string): Expr | null {
    const e = andAll(this.joinFilters);
    if (e === null) return null;
    return stripOuterRefs(replaceColumns(e, new Map(this.allColumns.sorted().map((c) => [exprKey(c), new ColumnExpr(new TableRef(alias), c.name)]))));
  }

  run(p: LogicalPlan): LogicalPlan {
    const d = this.down(p);
    let q = d.plan;
    if (!d.skip) q = mapInputs(q, (i) => (this.stopped ? i : this.run(i)));
    return this.stopped ? q : this.up(q);
  }
  private down(p: LogicalPlan): { plan: LogicalPlan; skip: boolean } {
    this.above.push({ columns: columnsOf(p.expressions()), follows: ROWS_FOLLOW_INPUT.has(p.kind) });
    const on = { plan: p, skip: false }, stop = (): typeof on => { this.possible = false; return { plan: p, skip: true }; };
    switch (p.kind) {
      case 'filter': return on;
      case 'subquery': return { plan: p, skip: true };
      case 'materializedCte': {
        if (outerRefsOf(p.cte).length > 0) return stop();
        const body = this.run(p.body);
        return { plan: body === p.body ? p : new MaterializedCte(p.id, p.name, p.cte, body), skip: true };
      }
      case 'limit': return this.limit(p, on, stop);
      case 'distinctOn': case 'recursive': case 'union': case 'sort': case 'statement': case 'explain': case 'analyze': case 'dml': case 'ddl': case 'copy': case 'show': return holdsOuter(p) ? stop() : on;
      case 'join': { const [l, r] = preservedInputs(p.type); if ((!l && holdsOuter(p.left)) || (!r && holdsOuter(p.right))) return stop(); break; }
      case 'asofJoin': if (holdsOuter(p.right)) return stop(); break;
      case 'unnest': { const names = new Set(correlatedFilterColumns(p.input).map((c) => c.name)); if (p.columns.some((c) => names.has(c.name))) return stop(); }
    }
    return mentionsOuter(p) ? stop() : on;
  }
  /** Whether rows exist does not depend on a limit, unless it is zero or skips rows. */
  private limit(p: Extract<LogicalPlan, { kind: 'limit' }>, on: { plan: LogicalPlan; skip: boolean }, stop: () => typeof on): typeof on {
    if (!holdsOuter(p)) return on;
    if (this.o.exists !== true) return stop();
    const fetch = p.fetchCount();
    if (fetch === 0) return { plan: new EmptyRelation(false, p.input.schema), skip: false };
    if (!this.above.slice(0, -1).every((a) => a.follows) || p.skipCount() !== 0 || fetch === undefined) return stop();
    this.above.pop();
    return this.down(p.input);
  }

  private up(p: LogicalPlan): LogicalPlan {
    this.above.pop();
    if (mayBringNullsBack(p)) this.correlated.clear();
    const active = this.o.inPredicate != null || this.joinFilters.length > 0;
    switch (p.kind) {
      case 'filter': return this.filter(p);
      case 'projection': return active ? this.projection(p) : p;
      case 'aggregate': return active ? this.aggregate(p) : p;
      case 'subqueryAlias': {
        const inner = this.empties.get(p.input.fingerprint()), q = p.input.schema.length === p.schema.length ? p : alias(p.input, p.alias);
        this.columns.set(q.fingerprint(), new ColumnSet(this.localColumns(p).sorted().map((c) => new ColumnExpr(p.alias, c.name))));
        if (inner !== undefined) this.empties.set(q.fingerprint(), inner);
        return q;
      }
      case 'limit': { const inner = this.empties.get(p.input.fingerprint()); if (inner !== undefined) this.empties.set(p.fingerprint(), inner); return p; }
      case 'window': {
        const cols = this.localColumns(p);
        if (cols.size > 0 && !p.exprs.every((e) => partitionsBy(e, cols))) {
          if (this.canPartition && !this.scalarAggregate) return this.passThrough(new Window(p.exprs.map((e) => { const x = addPartitions(e, cols); return x.outName === e.outName ? x : new AliasExpr(x, e.outName); }), p.input));
          this.possible = false;
        }
        return this.passThrough(p);
      }
      case 'unnest': return this.passThrough(p);
      // Lifting a filter can add correlation keys to a join input, including a numbered set operation.
      case 'join': return (p.type.endsWith('Semi') || p.type.endsWith('Anti')) && this.joinFilters.length > 0 ? recompute(p) : p;
      default: return p;
    }
  }
  private passThrough(p: Window | Unnest): LogicalPlan { if (this.empties.has(p.input.fingerprint())) this.possible = false; return recompute(p); }
  /** Columns the conditions need from below a node, under the names they have there. */
  private localColumns(p: LogicalPlan, out: ColumnSet = new ColumnSet()): ColumnSet {
    for (const i of p.inputs()) {
      const c = this.columns.get(i.fingerprint());
      if (c !== undefined) out.addAll(c.sorted());
      if (i.kind !== 'subqueryAlias') this.localColumns(i, out);
    }
    return out;
  }
  private addColumns(p: LogicalPlan, cs: ColumnSet): void { const k = p.fingerprint(), old = this.columns.get(k); if (old === undefined) this.columns.set(k, cs); else old.addAll(cs.sorted()); }

  private filter(p: Filter): LogicalPlan {
    const parts = conjuncts(p.predicate), rest: Expr[] = [], cols = new ColumnSet(), { inPredicate } = this.o;
    for (const e of parts) {
      if (!hasOuterRef(e)) { rest.push(e); continue; }
      this.overAggregates &&= columnEquality(e) !== null;
      this.canPartition &&= isPartitioning(e, p.input.schema);
      this.correlated.add(e);
      if ((e.kind === 'binary' && e.op === '=' && exprEquals(e.left, e.right)) || (inPredicate != null && sameComparison(stripOuterRefs(e), inPredicate))) continue;
      cols.addAll(columnsOf(e).filter((c) => offers(p.schema, c)));
      this.joins.add(e);
    }
    const inner = this.empties.get(p.input.fingerprint()), others = andAll(rest);
    const known = inner !== undefined && others !== null ? this.filterEmpty(others, p.input.schema, inner) : null;
    if (this.o.exists === true && this.having !== null && others !== null) {
      this.having = this.having.and(mapUp(others, (x) => (x.kind === 'column' && x.relation !== null ? new ColumnExpr(null, x.name) : x)));
      this.addColumns(p.input, cols);
      if (known !== null && known.values.size > 0) this.empties.set(p.input.fingerprint(), known.values);
      return p.input;
    }
    if (known !== null && known.keeps) {
      if (this.having !== null) throw planErr('Unsupported Subquery plan');
      this.having = others;
      this.addColumns(p.input, cols);
      return p.input;
    }
    const q = others === null ? p.input : filter(p.input, others);
    this.addColumns(q, cols);
    return q;
  }
  /** What becomes of the values for no rows below a filter, and whether the row they make up passes it. */
  private filterEmpty(e: Expr, s: DFSchema, inner: EmptyValues): { keeps: boolean; values: EmptyValues } {
    const x = withValues(e, inner);
    if (exprEquals(x, e)) return { keeps: false, values: inner };
    const r = simplifyExpr(x, s, this.ctx);
    if (r.kind === 'literal' && (r.value.type.kind === 'Boolean' || r.value.type.kind === 'Null')) return { keeps: r.value.value === true, values: inner };
    return { keeps: false, values: new Map([...inner.values()].map((v) => { const c = new CaseExpr(null, [[r, v]], literal(null)); return [c.outName, c]; })) };
  }
  private projection(p: Projection): LogicalPlan {
    const exprs = this.withMissing(p.exprs, this.localColumns(p)), inner = this.empties.get(p.input.fingerprint()), values = new Map<string, Expr>();
    if (inner !== undefined) {
      for (const e of exprs) {
        const x = withValues(e, inner);
        if (exprEquals(x, e) && (columnsOf(e).length > 0 || hasOuterRef(e))) continue;
        values.set(e.kind === 'alias' || e.kind === 'column' ? e.name : e.outName, simplifyExpr(x, p.input.schema, this.ctx));
      }
      if (values.size > 0) exprs.push(new ColumnExpr(null, UNMATCHED));
    }
    const q = project(p.input, exprs);
    if (values.size > 0) this.empties.set(q.fingerprint(), values);
    return q;
  }
  private aggregate(p: Aggregate): LogicalPlan {
    if (this.scalarAggregate) { this.possible = false; this.stopped = true; return p; }
    if (p.aggs.length > 0) this.possible &&= this.overAggregates;
    const cols = this.localColumns(p), sets = p.group.some(isSet) ? this.groupingSets(p, cols) : 'extend';
    if (sets === 'unsafe') this.possible = false;
    const group = sets === 'complete' ? [...p.group] : this.withMissing(p.group, cols), values = new Map<string, Expr>();
    if (this.o.trackEmpty === true && p.group.length === 0 && group.length > 0) {
      const s = p.input.schema;
      for (const e of p.aggs) {
        const x = unalias(mapUp(e, (a) => (a.kind === 'aggregate' ? new LiteralExpr(a.func.emptyValue?.(typeOf(a, s)) ?? Scalar.null(typeOf(a, s))) : a)));
        values.set(e.outName, simplifyExpr(x, s, this.ctx));
      }
      if (values.size > 0) group.push(literal(true).alias(UNMATCHED));
    }
    if (p.group.length === 0) this.scalarAggregate = true;
    const q = aggregate(p.input, group, p.aggs);
    if (values.size > 0) this.empties.set(q.fingerprint(), values);
    return q;
  }
  /** Whether correlated columns can be added to every grouping set, or are in each already. */
  private groupingSets(p: Aggregate, cols: ColumnSet): 'complete' | 'extend' | 'unsafe' {
    const plain = new Set(p.group.filter((e) => e.kind === 'column').map(exprKey)), need = new ColumnSet([...cols.sorted(), ...(this.having === null ? [] : columnsOf(this.having))].filter((c) => !plain.has(exprKey(c))));
    if (need.size === 0) return 'complete';
    const sets = p.group.flatMap((e) => (e.kind === 'groupingSet' ? [e] : []));
    if (sets.every((g) => g.type === 'GROUPING SETS' && g.sets.every((s) => { const ks = new Set(s.map(exprKey)); return need.sorted().every((c) => ks.has(exprKey(c))); }))) return 'complete';
    const hasEmpty = sets.some((g) => g.type !== 'GROUPING SETS' || g.sets.some((s) => s.length === 0));
    return hasEmpty || this.above.some((a) => a.columns.some((c) => c.name === GROUPING_ID || need.has(c))) ? 'unsafe' : 'extend';
  }
  /** The expressions without duplicates, followed by the columns that conditions above need. */
  private withMissing(es: readonly Expr[], cols: ColumnSet): Expr[] {
    const out = new ExprList();
    es.forEach((e) => out.add(e));
    const names = new Set(out.items.map((e) => e.outName)), bare = new Set(out.items.flatMap((e) => (e.kind === 'column' ? [e.name] : [])));
    const add = (c: ColumnExpr): void => { if (!names.has(c.outName)) { names.add(c.outName); bare.add(c.name); out.add(c); } };
    cols.sorted().forEach(add);
    if (this.having !== null) for (const c of columnsOf(this.having)) if (!bare.has(c.name)) add(c);
    return out.items;
  }
}
/** Whether two comparisons are the same, perhaps with their sides swapped. */
const sameComparison = (a: Expr, b: Expr): boolean => exprEquals(a, b) || (a.kind === 'binary' && b.kind === 'binary' && a.op === b.op && exprEquals(a.left, b.right) && exprEquals(a.right, b.left));
const withValues = (e: Expr, values: EmptyValues): Expr => mapUp(e, (x) => (x.kind === 'column' ? (values.get(x.name) ?? x) : x));
