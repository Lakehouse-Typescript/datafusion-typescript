// Ported from Apache DataFusion's decorrelate_predicate_subquery.rs and scalar_subquery_to_join.rs (Apache-2.0).
import { Scalar } from '../arrow/vector.ts';
import { alias as aliased, columnAt, columnsIn, filter, joinOn, project } from '../logical/builder.ts';
import { AliasExpr, BinaryExpr, CaseExpr, ColumnExpr, ExistsExpr, type Expr, InSubqueryExpr, SubqueryPlan, UnaryExpr, andAll, columnsOf, conjuncts, exprEquals, exprKey, literal, mapUp, some, unalias } from '../logical/expr.ts';
import { Filter, type Join, type LogicalPlan, mapPlanExprs, mapSubqueries, planDown, subqueriesOf, withSubquery } from '../logical/plan.ts';
import { type DFSchema, TableRef } from '../logical/schema.ts';
import { nullableOf, outputColumn, tupleValues } from '../logical/types.ts';
import { notImpl, planErr } from '../util/errors.ts';
import { type EmptyValues, PullUp, UNMATCHED, outerRefsOf, singleAggregateValue } from './decorrelate.ts';
import type { OptimizeContext, OptimizerRule } from './rule.ts';
import { Coercer } from './type-coercion.ts';
import { firstMatch, hasOuterRef, isColumnOrNull, isRepeatable, offers, replaceColumns, splitJoinKeys, stripOuterRefs } from './utils.ts';

const TRUE = literal(true), FALSE = literal(false);
/** The column an expression becomes in a query named `alias`. */
const columnUnder = (e: Expr, alias: TableRef): ColumnExpr => new ColumnExpr(alias, outputColumn(e).name);
/** A lifted HAVING reads the aggregate columns of its own joined subquery. */
const havingUnder = (e: Expr, alias: TableRef): Expr => mapUp(e, (x) => (x.kind === 'column' ? new ColumnExpr(alias, x.name) : x));
/** The expression behind a plan's first column, or null when the plan does not tell. */
function firstOutput(p: LogicalPlan): Expr | null {
  switch (p.kind) {
    case 'projection': return p.exprs[0]!;
    case 'aggregate': return p.group[0] ?? p.aggs[0]!;
    case 'distinctOn': return p.select[0]!;
    case 'filter': case 'distinct': case 'sort': case 'limit': case 'repartition': case 'window': return firstOutput(p.input);
    case 'join': return firstOutput(/^Right./.test(p.type) || (p.left.schema.length === 0 && !/^Left./.test(p.type)) ? p.right : p.left);
    case 'asofJoin': return firstOutput(p.left);
    case 'recursive': return firstOutput(p.start);
    case 'materializedCte': return firstOutput(p.body);
    case 'union': case 'tableScan': return columnsIn(p.schema)[0]!;
    case 'subqueryAlias': { const e = firstOutput(p.input); return e === null ? null : columnUnder(e, p.alias); }
    default: return null;
  }
}
function requireOutput(p: LogicalPlan): Expr { const e = firstOutput(p); if (e === null) throw planErr('single expression required.'); return e; }

// ---- EXISTS and IN ----
const hasPredicate = (e: Expr): boolean => some(e, (x) => x.kind === 'inSubquery' || x.kind === 'exists');
const not = (e: Expr): Expr => e.not();
const inPredicate = (e: InSubqueryExpr): BinaryExpr => e.expr.eq(requireOutput(e.subquery.plan));
/** The predicate when it is EXISTS or IN itself, perhaps below NOT, and not just part of an expression. */
function topPredicate(e: Expr): ExistsExpr | InSubqueryExpr | null {
  if (e.kind === 'exists' || e.kind === 'inSubquery') return e;
  if (e.kind !== 'unary' || e.op !== 'not') return null;
  const x = e.expr;
  return x.kind === 'exists' ? new ExistsExpr(x.subquery, !x.negated) : x.kind === 'inSubquery' ? new InSubqueryExpr(x.expr, x.subquery, !x.negated) : null;
}
/** Notes anew which outer columns the subquery mentions, as rewriting what is nested in it may have removed some. */
function refreshed(e: ExistsExpr | InSubqueryExpr): Expr {
  const { plan, outerRefs } = e.subquery, refs = outerRefsOf(plan);
  return refs.length === outerRefs.length && refs.every((r, i) => exprEquals(r, outerRefs[i]!)) ? e : withSubquery(e, new SubqueryPlan(plan, refs));
}
const withoutCasts = (e: Expr): Expr => { while (e.kind === 'cast' && !e.safe) e = e.expr; return e; };
const COMPARES: ReadonlySet<string> = new Set(['=', '!=', '<', '<=', '>', '>=']);
/** Whether a condition within the subquery is never true for a null `key`, which belongs to the outer query if `outer`. */
function rejectsNull(f: Expr, key: Expr, outer: boolean): boolean {
  const want = withoutCasts(key);
  const isKey = (e: Expr): boolean => { const x = withoutCasts(e); return hasOuterRef(x) === outer && (outer ? columnsOf(x).length === 0 && exprEquals(stripOuterRefs(x), want) : exprEquals(x, want)); };
  return f.kind === 'binary' ? COMPARES.has(f.op) && (isKey(f.left) || isKey(f.right)) : f.kind === 'unary' && f.op === 'isNotNull' && isKey(f.expr);
}
/** Whether the conditions compare columns of the subquery as they are, not expressions over them. */
function comparesColumns(up: PullUp): boolean {
  const own = up.allColumns;
  const go = (e: Expr): boolean => { const cs = columnsOf(e); return cs.length > 0 && !hasOuterRef(e) && cs.every((c) => own.has(c)) ? e.kind === 'column' : e.children().every(go); };
  return up.joinFilters.every(go);
}
/** Whether the join's first keys are the pairs `value = column`, in order. */
function keysStartWith(condition: Expr, values: readonly Expr[], columns: readonly Expr[], l: DFSchema, r: DFSchema): boolean {
  const { keys } = splitJoinKeys(condition, l, r);
  return keys.length >= values.length && values.every((v, i) => exprEquals(keys[i]![0], v) && exprEquals(keys[i]![1], columns[i]!));
}
/** Adds the values that read no column to the plan as columns, since a join key must come from the input. */
function withConstants(p: LogicalPlan, values: readonly Expr[], alias: string): [LogicalPlan, Expr[]] {
  const more: Expr[] = [], out = values.map((v, i) => {
    if (columnsOf(v).length > 0) return v;
    let name = values.length > 1 ? `${alias}_value_${i}` : `${alias}_value`;
    while (p.schema.has(null, name)) name += '_';
    more.push(v.alias(name));
    return new ColumnExpr(null, name);
  });
  return [project(p, [...columnsIn(p.schema), ...more]), out];
}
/** A mark join, whose extra boolean column tells whether a row had a match. */
interface Marked { readonly plan: LogicalPlan; readonly mark: Expr; /** The column is null exactly when the predicate is. */ readonly exact: boolean }

class Predicates {
  private readonly ctx: OptimizeContext;
  constructor(ctx: OptimizeContext) { this.ctx = ctx; }

  node(p: LogicalPlan): LogicalPlan {
    if (subqueriesOf(p).length === 0) return p;
    p = mapPlanExprs(p, (e) => mapSubqueries(e, (q) => q.withPlan(planDown(q.plan, (x) => this.node(x)))));
    return p.kind === 'projection' ? this.projection(p) : p.kind === 'filter' ? this.filter(p) : p;
  }
  private projection(p: Extract<LogicalPlan, { kind: 'projection' }>): LogicalPlan {
    if (!p.exprs.some(hasPredicate)) return p;
    let input = p.input;
    const out: Expr[] = [];
    for (const e of p.exprs) {
      const [plan, x] = this.marks(input, e, true, true);
      if (hasPredicate(x)) return p;
      input = plan;
      out.push(x.outName === e.outName ? x : x.alias(e.outName));
    }
    return project(input, out);
  }
  private filter(p: Filter): LogicalPlan {
    if (!hasPredicate(p.predicate)) return p;
    const parts = conjuncts(p.predicate), others = parts.filter((e) => !hasPredicate(e));
    let input = p.input;
    for (const e of parts) {
      if (!hasPredicate(e)) continue;
      const top = topPredicate(e);
      if (top === null) { const [plan, x] = this.within(input, e); input = plan; others.push(x); continue; }
      const joined = this.join(input, top.subquery.plan, top.kind === 'inSubquery' ? inPredicate(top) : null, top.negated ? 'LeftAnti' : 'LeftSemi', this.ctx.alias('__correlated_sq'), true);
      if (joined !== null) input = joined.plan;
      else if (top.kind === 'inSubquery' && top.negated) { const [plan, x] = this.marks(input, top, true, true); input = plan; others.push(x); } else others.push(top);
    }
    const rest = andAll(others);
    if (rest !== null) input = new Filter(rest, input);
    return input.schema.length === p.schema.length ? input : project(input, columnsIn(p.schema));
  }
  /** Rewrites predicates below AND and OR of a filter, where null may be taken for false. */
  private within(p: LogicalPlan, e: Expr): [LogicalPlan, Expr] {
    if (e.kind === 'binary' && (e.op === 'AND' || e.op === 'OR')) {
      const [a, l] = this.within(p, e.left), [b, r] = this.within(a, e.right);
      return [b, l === e.left && r === e.right ? e : new BinaryExpr(l, e.op, r)];
    }
    return this.marks(p, e, false, e.kind !== 'inSubquery' || e.negated || hasPredicate(e.expr));
  }
  /** Replaces the predicates inside an expression by the marks of joins added to the plan. */
  private marks(p: LogicalPlan, e: Expr, asValue: boolean, nullAware: boolean): [LogicalPlan, Expr] {
    const x = mapUp(e, (y) => {
      if (y.kind !== 'exists' && y.kind !== 'inSubquery') return y;
      const q = y.subquery.plan;
      const m = y.kind === 'exists' ? this.mark(p, q, null, y.negated, nullAware) : asValue ? this.inValue(p, y) : this.mark(p, q, inPredicate(y), y.negated, nullAware);
      if (m === null) return refreshed(y);
      p = m.plan;
      return m.mark;
    });
    return [p, x];
  }
  private mark(p: LogicalPlan, q: LogicalPlan, on: BinaryExpr | null, negated: boolean, nullAware: boolean): Marked | null {
    const alias = this.ctx.alias('__correlated_sq'), j = this.join(p, q, on, 'LeftMark', alias, nullAware), m = new ColumnExpr(new TableRef(alias), 'mark');
    return j === null ? null : { plan: j.plan, mark: negated ? not(m) : m, exact: j.exact };
  }
  /** `x IN (subquery)` as a value that is true, false or null. Up to three marks tell which. */
  private inValue(p: LogicalPlan, e: InSubqueryExpr): Marked | null {
    const q = e.subquery.plan, on = inPredicate(e), found = this.mark(p, q, on, false, true);
    if (found === null) return null;
    if (found.exact) return { ...found, mark: e.negated ? not(found.mark) : found.mark };
    const hasNull = this.mark(found.plan, filter(q, on.right.isNull()), null, false, true);
    if (hasNull === null) return null;
    const nonEmpty = this.mark(hasNull.plan, q, null, false, true);
    if (nonEmpty === null) return null;
    const v = new CaseExpr(null, [[found.mark, TRUE], [hasNull.mark.or(e.expr.isNull().and(nonEmpty.mark)), literal(Scalar.bool(null))]], FALSE);
    return { plan: nonEmpty.plan, mark: e.negated ? not(v) : v, exact: true };
  }

  /** Joins a plan with a subquery on the subquery's own conditions, plus `on` for IN. Null when the subquery cannot be taken apart. */
  private join(left: LogicalPlan, q: LogicalPlan, on: BinaryExpr | null, type: 'LeftSemi' | 'LeftAnti' | 'LeftMark', alias: string, nullAware: boolean): { plan: LogicalPlan; exact: boolean } | null {
    const exists = on === null;
    const pull = (trackEmpty: boolean): { up: PullUp; plan: LogicalPlan; empty: EmptyValues | null } => {
      const up = new PullUp(this.ctx, { inPredicate: on, exists, trackEmpty }), plan = up.run(q), empty = up.emptyValues(plan);
      return { up, plan, empty: empty !== null && empty.size > 0 ? empty : null };
    };
    let { up, plan, empty } = pull(exists);
    if (exists) {
      const readsAggregate = empty !== null && up.joinFilters.some((f) => columnsOf(f).some((c) => empty!.has(c.name)));
      if (!up.possible || readsAggregate || (empty === null ? up.having !== null : !comparesColumns(up))) { ({ up, plan } = pull(false)); empty = null; }
    }
    if (!up.possible) return null;
    if (!exists && up.scalarAggregate && !this.losesNoRow(pull, q, type === 'LeftSemi' || (type === 'LeftMark' && !nullAware))) return null;
    const right = aliased(plan, alias), correlation = up.joinFilter(alias);
    if (empty !== null) return { plan: this.joinCountingEmpty(left, right, correlation, type, alias, empty, up.having), exact: false };

    const written: readonly Expr[] = on === null ? [] : (tupleValues(on.left, q.schema.length) ?? [on.left]);
    const outputs = written.map((_, i) => (i === 0 ? on!.right : q.kind === 'projection' ? q.exprs[i]! : columnsIn(q.schema)[i]!)), columns = outputs.map((e) => columnUnder(e, new TableRef(alias)));
    const mayBeNull = written.some((v, i) => (nullableOf(v, left.schema) && !up.correlated.items.some((f) => rejectsNull(f, v, true))) || (nullableOf(columns[i]!, right.schema) && !up.correlated.items.some((f) => rejectsNull(f, outputs[i]!, false))));
    const aware = mayBeNull && (type === 'LeftAnti' || (type === 'LeftMark' && nullAware));
    let values = written;
    if (aware && written.some((v) => columnsOf(v).length === 0)) [left, values] = withConstants(left, written, alias);
    const condition = andAll([...values.map((v, i) => v.eq(columns[i]!)), ...(correlation === null ? [] : [correlation])]) ?? TRUE;
    const hashed = aware && keysStartWith(condition, values, columns, left.schema, right.schema);
    if (aware && !hashed) {
      if (values.length > 1) throw notImpl(`Multi-column NOT IN subquery is not supported when a tuple element is not a hashable equi-join key: ${condition}`);
      if (type === 'LeftAnti') return null;
    }
    const made = (r: LogicalPlan): Join => { const j = joinOn(left, r, type, condition); return aware ? j.with({ nullAware: true, nullAwareKeys: Math.max(values.length, 1) }) : j; };
    if (type !== 'LeftMark') return { plan: made(right), exact: false };
    const needed = [...new Set(columnsOf(on === null ? condition : [condition, on]).map((c) => firstMatch(right.schema, c)))].filter((i) => i >= 0).sort((a, b) => a - b), all = columnsIn(right.schema);
    return { plan: made(needed.length === 0 ? right : project(right, needed.map((i) => all[i]!))), exact: values.length > 0 && (!mayBeNull || (aware && hashed)) };
  }
  /** Whether an aggregate without keys, which returns a row even for no input, can be joined all the same: that row must hold null, and null must count as false. */
  private losesNoRow(pull: (trackEmpty: boolean) => { empty: EmptyValues | null }, q: LogicalPlan, nullIsFalse: boolean): boolean {
    try {
      const { empty } = pull(true);
      if (empty === null) return true;
      const v = empty.get(q.schema.field(0).name);
      return nullIsFalse && v?.kind === 'literal' && v.value.isNull;
    } catch { return false; }
  }
  /** An EXISTS over an aggregate without keys: rows without a match still see the aggregate's row for no input. */
  private joinCountingEmpty(left: LogicalPlan, right: LogicalPlan, on: Expr | null, type: 'LeftSemi' | 'LeftAnti' | 'LeftMark', alias: string, empty: EmptyValues, having: Expr | null): LogicalPlan {
    const q = new TableRef(alias), joined = joinOn(left, right, 'Left', on), coercer = new Coercer(joined.schema, null), keep = columnsIn(left.schema);
    let found: Expr = TRUE;
    if (having !== null) {
      const h = havingUnder(having, q), none = coercer.expr(mapUp(h, (x) => (x.kind === 'column' ? (empty.get(x.name) ?? x) : x)));
      found = coercer.expr(new CaseExpr(null, [[new ColumnExpr(q, UNMATCHED).isNull(), none.isTrue()], [new UnaryExpr('isNotTrue', h), FALSE]], TRUE));
    }
    if (type === 'LeftMark') return project(joined, [...keep, new AliasExpr(found, 'mark', q)]);
    return project(filter(joined, type === 'LeftAnti' ? not(found) : found), keep);
  }
}
/** Turns EXISTS and IN into semi, anti and mark joins. */
export const decorrelatePredicateSubquery: OptimizerRule = { name: 'decorrelate_predicate_subquery', order: 'topDown', rewrite: (p, ctx) => new Predicates(ctx).node(p) };

// ---- scalar subqueries ----
type ScalarQuery = Extract<Expr, { kind: 'scalarSubquery' | 'inSubquery' }>;
/** Evaluate outer-row arithmetic after restoring the aggregate's empty-input value, once per outer row. */
function scalarOutput(plan: LogicalPlan, alias: TableRef, outer: DFSchema): { plan: LogicalPlan; value: Expr } {
  const original = { plan, value: columnUnder(requireOutput(plan), alias) };
  if (plan.kind !== 'projection' || plan.exprs.length !== 1 || plan.input.kind !== 'aggregate' ||
      plan.input.group.length !== 0 || plan.input.aggs.length !== 1) return original;
  const expr = unalias(plan.exprs[0]!), agg = plan.input.aggs[0]!;
  if (!hasOuterRef(expr) || !isRepeatable(expr) || hasOuterRef(agg) || !isRepeatable(agg) ||
      some(expr, (x) => x.kind === 'outerRef' && !offers(outer, x.column))) return original;
  const result = columnAt(plan.input.schema, 0), inputs = columnsOf(expr);
  if (inputs.length !== 1 || !exprEquals(inputs[0]!, result)) return original;
  const joined = columnUnder(result, alias);
  const value = mapUp(expr, (x) => x.kind === 'outerRef' ? x.column : x.kind === 'column' ? joined : x);
  return { plan: project(plan.input, [result]), value };
}
/** Joins each scalar subquery to the plan and puts the joined column in its place in the expressions. Null when one cannot be taken apart. */
function joinScalars(p: LogicalPlan, exprs: readonly Expr[], wanted: (e: Expr) => e is ScalarQuery, ctx: OptimizeContext): [LogicalPlan, Expr[]] | null {
  const found: { query: LogicalPlan; alias: string; at: number }[] = [];
  const out = exprs.map((e, at) => mapUp(e, (x) => {
    if (!wanted(x)) return x;
    const alias = ctx.alias('__scalar_sq'), { plan, value } = scalarOutput(x.subquery.plan, new TableRef(alias), p.schema);
    found.push({ query: plan, alias, at });
    return x.kind === 'inSubquery' ? new BinaryExpr(x.expr, x.negated ? '!=' : '=', value) : value;
  }));
  for (const { query, alias, at } of found) {
    const up = new PullUp(ctx, { trackEmpty: true }), plan = up.run(query);
    if (!up.possible) return null;
    p = joinOn(p, aliased(plan, alias), 'Left', up.joinFilter(alias) ?? TRUE);
    out[at] = replaceColumns(out[at]!, valuesWithoutMatch(up, plan, new TableRef(alias), p.schema, ctx));
  }
  return [p, out];
}
/** Restore empty aggregates and apply lifted HAVING to matched groups, even for aggregates that return null on empty input. */
function valuesWithoutMatch(up: PullUp, plan: LogicalPlan, q: TableRef, joined: DFSchema, ctx: OptimizeContext): ReadonlyMap<string, Expr> {
  const by = new Map<string, Expr>(), coercer = new Coercer(joined, null);
  const having: [Expr, Expr][] = up.having === null ? [] : [[new UnaryExpr('isNotTrue', havingUnder(up.having, q)), literal(null)]];
  for (const [name, value] of up.emptyValues(plan) ?? []) {
    if (up.having === null && isColumnOrNull(value, ctx)) continue;
    const c = new ColumnExpr(q, name);
    by.set(exprKey(c), coercer.expr(new CaseExpr(null, [[new ColumnExpr(q, UNMATCHED).isNull(), value], ...having], c)));
  }
  return by;
}
/** Turns scalar subqueries that depend on the outer query into left joins. */
export const scalarSubqueryToJoin: OptimizerRule = {
  name: 'scalar_subquery_to_join', order: 'topDown',
  rewrite(p, ctx) {
    if (p.kind !== 'filter' && p.kind !== 'projection') return p;
    const keepOthers = ctx.config.bool('optimizer.enable_physical_uncorrelated_scalar_subquery');
    // IN can reach this rule when a semi or mark join would lose the aggregate row for an empty input.
    const wanted = (e: Expr): e is ScalarQuery => e.kind === 'inSubquery' ? singleAggregateValue(e.subquery)
      : e.kind === 'scalarSubquery' && (!keepOthers || e.subquery.outerRefs.length > 0);
    const before = p.expressions();
    if (!before.some((e) => some(e, wanted))) return p;
    const r = joinScalars(p.input, before, wanted, ctx);
    if (r === null) return p;
    const [plan, after] = r;
    if (p.kind === 'filter') return project(filter(plan, after[0]!), columnsIn(p.schema));
    return project(plan, after.map((e, i) => { const name = before[i]!.outName; return e.outName === name ? e : e.alias(name); }));
  },
};
