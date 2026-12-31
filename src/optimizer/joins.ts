// Ported from Apache DataFusion's extract_equijoin_predicate.rs, eliminate_cross_join.rs, filter_null_join_keys.rs and eliminate_outer_join.rs (Apache-2.0).
import { canHash, columnsIn, equiPair } from '../logical/builder.ts';
import { BinaryExpr, type ColumnExpr, type Expr, andAll, exprEquals, exprKey, isVolatile, unalias } from '../logical/expr.ts';
import { Filter, Join, type JoinPair, type JoinType, type LogicalPlan, Projection, mapInputs, mapPlanExprs, mapSubqueries, planSome, recompute, subqueriesOf, withSchema } from '../logical/plan.ts';
import type { DFSchema } from '../logical/schema.ts';
import { nullableOf, typeOf } from '../logical/types.ts';
import type { OptimizerRule } from './rule.ts';
import { nullOnNull, offers, preservedInOn, replaceColumns, splitJoinKeys } from './utils.ts';

/** The join with some parts replaced. It keeps its schema, as in DataFusion: a column that may no longer be null still counts as nullable. */
const altered = (p: Join, o: Parameters<Join['with']>[0]): LogicalPlan => withSchema(p.with(o), p.schema);

// One physical join uses the same comparison for every key. Other comparisons stay in the filter.
type Equality = '=' | 'IS NOT DISTINCT FROM';
const comparison = (p: Join): Equality => p.nullEqualsNull ? 'IS NOT DISTINCT FROM' : '=';

/** Moves the equalities of a join condition into the join's keys, which a hash join can look up. */
export const extractEquijoinPredicate: OptimizerRule = {
  name: 'extract_equijoin_predicate', order: 'bottomUp',
  rewrite(p) {
    if (p.kind !== 'join' || p.filter === null) return p;
    const l = p.left.schema, r = p.right.schema, op = p.on.length ? comparison(p) : '=';
    const { keys, rest } = splitJoinKeys(p.filter, l, r, op);
    if (keys.length > 0) return altered(p, { on: [...p.on, ...keys], filter: rest, nullEqualsNull: op === 'IS NOT DISTINCT FROM' });
    if (p.on.length === 0) {
      const same = splitJoinKeys(p.filter, l, r, 'IS NOT DISTINCT FROM');
      if (same.keys.length > 0) return altered(p, { on: same.keys, filter: same.rest, nullEqualsNull: true });
    }
    return rest !== null && exprEquals(rest, p.filter) ? p : altered(p, { filter: rest });
  },
};

// ---- cross joins ----
/** Pairs of expressions that must be equal, without duplicates in either order. */
class JoinKeys {
  readonly op: Equality;
  constructor(op: Equality) { this.op = op; }
  private readonly pairs = new Map<string, JoinPair>();
  private static key(l: Expr, r: Expr): string { return `${exprKey(l)}=${exprKey(r)}`; }
  has(l: Expr, r: Expr): boolean { return this.pairs.has(JoinKeys.key(l, r)) || this.pairs.has(JoinKeys.key(r, l)); }
  add(l: Expr, r: Expr): void { if (!this.has(l, r)) this.pairs.set(JoinKeys.key(l, r), [l, r]); }
  get size(): number { return this.pairs.size; }
  values(): Iterable<JoinPair> { return this.pairs.values(); }
}
const isInner = (p: LogicalPlan): p is Join => p.kind === 'join' && p.type === 'Inner';
/** Reorder each group of inner joins with the same key comparison independently. */
function flatten(p: LogicalPlan, keys: JoinKeys, inputs: LogicalPlan[], filters: Expr[]): void {
  if (!isInner(p) || comparison(p) !== keys.op) { inputs.push(p); return; }
  // Evaluate this condition before another join can multiply the matching pairs.
  if (p.filter !== null && isVolatile(p.filter)) {
    inputs.push(new Filter(p.filter, altered(p, { filter: null })));
    return;
  }
  if (p.filter !== null) filters.push(p.filter);
  for (const [l, r] of p.on) keys.add(l, r);
  flatten(p.left, keys, inputs, filters);
  flatten(p.right, keys, inputs, filters);
}
/** Equalities that hold whenever the predicate does: those of both sides of an AND, or common to both sides of an OR. */
function impliedKeys(e: Expr, out: JoinKeys): void {
  if (e.kind !== 'binary') return;
  if (e.op === out.op && !isVolatile(e)) { out.add(e.left, e.right); }
  else if (e.op === 'AND') { impliedKeys(e.left, out); impliedKeys(e.right, out); }
  else if (e.op === 'OR') {
    const l = new JoinKeys(out.op), r = new JoinKeys(out.op);
    impliedKeys(e.left, l);
    impliedKeys(e.right, r);
    for (const [a, b] of l.values()) if (r.has(a, b)) out.add(a, b);
  }
}
/** The predicate without equalities that became join keys; null when nothing is left. */
function withoutKeys(e: Expr, keys: JoinKeys): Expr | null {
  if (e.kind !== 'binary') return e;
  if (e.op === keys.op) return keys.has(e.left, e.right) ? null : e;
  if (e.op !== 'AND' && e.op !== 'OR') return e;
  const l = withoutKeys(e.left, keys), r = withoutKeys(e.right, keys);
  if (l !== null && r !== null) return l === e.left && r === e.right ? e : new BinaryExpr(l, e.op, r);
  return e.op === 'AND' ? (l ?? r) : null;
}
/** Joins `left` with the first input it shares a key with, or else simply with the first one. Takes that input off the list. */
function joinNext(left: LogicalPlan, rights: LogicalPlan[], possible: JoinKeys, used: JoinKeys): Join {
  for (let i = 0; i < rights.length; i++) {
    const right = rights[i]!, on: JoinPair[] = [];
    for (const [a, b] of possible.values()) {
      const p = equiPair(a, b, left.schema, right.schema);
      if (p !== null && canHash(typeOf(p[0], left.schema))) on.push(p);
    }
    if (on.length === 0) continue;
    for (const [a, b] of on) used.add(a, b);
    rights.splice(i, 1);
    return new Join(left, right, { on, nullEqualsNull: possible.op === 'IS NOT DISTINCT FROM' });
  }
  return new Join(left, rights.shift()!);
}
const inUncorrelated = (p: LogicalPlan, f: (p: LogicalPlan) => LogicalPlan): LogicalPlan => (subqueriesOf(p).length === 0 ? p : mapPlanExprs(p, (e) => mapSubqueries(e, (q) => (q.outerRefs.length === 0 ? q.withPlan(f(q.plan)) : q))));

function reorder(p: LogicalPlan): LogicalPlan {
  if (!planSome(p, (x) => x.kind === 'join')) return p;
  const join = p.kind === 'filter' ? p.input : p;
  if (!isInner(join)) { const q = mapInputs(inUncorrelated(p, reorder), reorder); return q === p ? p : recompute(q); }
  const possible = new JoinKeys(comparison(join)), used = new JoinKeys(possible.op), flat: LogicalPlan[] = [], filters: Expr[] = [];
  flatten(join, possible, flat, filters);
  if (p.kind === 'filter') impliedKeys(p.predicate, possible);
  const inputs = flat.map(reorder);
  let out = inputs.shift()!;
  while (inputs.length > 0) out = inUncorrelated(joinNext(out, inputs, possible, used), reorder);
  if (!p.schema.equals(out.schema)) out = new Projection(columnsIn(p.schema), out, p.schema);
  if (filters.length > 0) {
    const [first, ...rest] = filters, last = rest.pop();
    out = new Filter(andAll([first!, ...(last === undefined ? [] : [last]), ...rest])!, out);
  }
  if (p.kind !== 'filter') return out;
  const left = used.size === 0 ? p.predicate : withoutKeys(p.predicate, used);
  return left === null ? out : new Filter(left, out);
}
/** Turns cross joins into joins on keys, by taking equalities from the filter above and joining inputs in an order that uses them. */
export const eliminateCrossJoin: OptimizerRule = {
  name: 'eliminate_cross_join', order: null,
  // Joins that stay as they are still count as changed, since this brings the schemas above them up to date.
  rewrite: reorder,
};

// ---- nulls ----
const notNull = (es: readonly Expr[], p: LogicalPlan): LogicalPlan => { const e = andAll(es.map((x) => x.isNotNull())); return e === null ? p : new Filter(e, p); };
/** Drops rows whose join key is null before joining, as they match nothing. */
export const filterNullJoinKeys: OptimizerRule = {
  name: 'filter_null_join_keys', order: 'bottomUp',
  rewrite(p, { config }) {
    if (p.kind !== 'join' || p.on.length === 0 || p.nullAware || p.nullEqualsNull || !config.bool('optimizer.filter_null_join_keys')) return p;
    const [l, r] = preservedInOn(p.type), ls = p.left.schema, rs = p.right.schema;
    const left = notNull(l ? p.on.flatMap(([k]) => (nullableOf(k, ls) ? [k] : [])) : [], p.left), right = notNull(r ? p.on.flatMap(([, k]) => (nullableOf(k, rs) ? [k] : [])) : [], p.right);
    return left === p.left && right === p.right ? p : altered(p, { left, right });
  },
};

/** Bits for the inputs of a join whose null-filled rows a predicate removes. */
const LEFT = 1, RIGHT = 2;
/** `top` is false below an operator that maps null to null, where only a null result (not just false) counts. */
function rejectsNulls(e: Expr, l: DFSchema, r: DFSchema, top: boolean): number {
  const go = (x: Expr, t = false): number => rejectsNulls(x, l, r, t);
  switch (e.kind) {
    case 'column': return (offers(l, e) ? LEFT : 0) | (offers(r, e) ? RIGHT : 0);
    case 'binary':
      if (e.op === 'AND' || e.op === 'OR') { const a = go(e.left, top), b = go(e.right, top); return top && e.op === 'AND' ? a | b : a & b; }
      return nullOnNull(e.op) ? go(e.left) | go(e.right) : 0;
    case 'unary':
      switch (e.op) {
        case 'not': case 'negative': return go(e.expr);
        case 'isNotNull': case 'isTrue': case 'isFalse': case 'isNotUnknown': return top ? go(e.expr) : 0;
        default: return 0;
      }
    case 'cast': case 'inList': case 'between': return go(e.expr);
    case 'like': return e.similar ? 0 : go(e.expr) | go(e.pattern);
    case 'scalarFn': return e.func.strict === true ? e.args.reduce((n, a) => n | go(a), 0) : 0;
    default: return 0;
  }
}
function withoutOuter(t: JoinType, rejected: number): JoinType {
  const l = (rejected & LEFT) !== 0, r = (rejected & RIGHT) !== 0;
  if ((t === 'Left' && r) || (t === 'Right' && l)) return 'Inner';
  return t !== 'Full' ? t : l && r ? 'Inner' : l ? 'Left' : r ? 'Right' : t;
}
const unaliasAll = (e: Expr): Expr => { while (e.kind === 'alias') e = unalias(e); return e; };
/** The join below the projections, with a narrower type, or null when the predicate allows none. */
function narrow(p: LogicalPlan, predicate: Expr): LogicalPlan | null {
  if (p.kind === 'projection') {
    const by = new Map<string, Expr>(columnsIn(p.schema).map((c: ColumnExpr, i) => [exprKey(c), unaliasAll(p.exprs[i]!)]));
    const input = narrow(p.input, replaceColumns(predicate, by));
    return input === null ? null : withSchema(p.rebuild(p.exprs, [input]), p.schema);
  }
  if (p.kind !== 'join' || (p.type !== 'Left' && p.type !== 'Right' && p.type !== 'Full')) return null;
  const type = withoutOuter(p.type, rejectsNulls(predicate, p.left.schema, p.right.schema, true));
  return type === p.type ? null : altered(p, { type });
}
/** Turns an outer join into a narrower one when the filter above removes the rows that were filled up with nulls. */
export const eliminateOuterJoin: OptimizerRule = {
  name: 'eliminate_outer_join', order: 'topDown',
  rewrite(p) {
    if (p.kind !== 'filter') return p;
    const input = narrow(p.input, p.predicate);
    return input === null ? p : p.rebuild([p.predicate], [input]);
  },
};
