// Ported from Apache DataFusion's eliminate_duplicated_expr.rs, eliminate_filter.rs, eliminate_limit.rs and eliminate_group_by_constant.rs (Apache-2.0).
import type { Operator } from '../arrow/coercion.ts';
import { Scalar } from '../arrow/vector.ts';
import { columnAt } from '../logical/builder.ts';
import { requiredSortKeys } from '../logical/deps.ts';
import { AliasExpr, BinaryExpr, type Expr, InListExpr, dedupe, exprKey, literal } from '../logical/expr.ts';
import { Aggregate, EmptyRelation, Filter, type LogicalPlan, Projection, Sort, passthrough } from '../logical/plan.ts';
import { refEquals } from '../logical/schema.ts';
import { outputColumn } from '../logical/types.ts';
import type { OptimizerRule } from './rule.ts';

/** The keys of a sort that can still decide the order after the ones before them. */
function sortKeys(p: Sort): LogicalPlan {
  const seen = new Set<string>(), s = p.input.schema;
  const keys = p.keys.filter((k) => { const key = exprKey(k.expr), old = seen.has(key); seen.add(key); return !old; });
  const needed = requiredSortKeys(s, keys.map((k) => passthrough(k.expr, s)));
  return needed.length === p.keys.length ? p : new Sort(needed.map((i) => keys[i]!), p.input, p.fetch);
}
function groupKeys(p: Aggregate): LogicalPlan {
  const group = dedupe(p.group);
  return group.length === p.group.length ? p : new Aggregate(p.input, group, p.aggs);
}
/** Removes repeated ORDER BY and GROUP BY expressions. */
export const eliminateDuplicatedExpr: OptimizerRule = {
  name: 'eliminate_duplicated_expr',
  order: 'topDown',
  rewrite: (p) => (p.kind === 'sort' ? sortKeys(p) : p.kind === 'aggregate' ? groupKeys(p) : p),
};

const isNull = (e: Expr): boolean => e.kind === 'literal' && e.value.isNull;
const isBool = (e: Expr): boolean => e.kind === 'literal' && e.value.type.kind === 'Boolean';
const keepsAll = (e: Expr): boolean => e.kind === 'literal' && isBool(e) && e.value.value === true;
const keepsNone = (e: Expr): boolean => isBool(e) && !keepsAll(e);
const COMPARES: ReadonlySet<Operator> = new Set<Operator>(['=', '!=', '<', '<=', '>', '>=', 'AND', 'OR', 'IS DISTINCT FROM', 'IS NOT DISTINCT FROM']);
/** Whether evaluating an expression can neither fail nor have an effect. */
function canDrop(e: Expr): boolean {
  switch (e.kind) {
    case 'column': case 'literal': return true;
    case 'binary': return COMPARES.has(e.op) && canDrop(e.left) && canDrop(e.right);
    case 'unary': return e.op !== 'negative' && canDrop(e.expr);
    default: return false;
  }
}
/** Simplifies a condition whose null counts as false, because only true keeps a row. */
function condition(e: Expr): Expr {
  if (e.kind === 'inList') {
    const list = e.list.filter((x) => !isNull(x));
    if (list.length === e.list.length) return e;
    return e.negated || list.length === 0 ? literal(Scalar.bool(null)) : new InListExpr(e.expr, list, false);
  }
  if (e.kind !== 'binary' || (e.op !== 'AND' && e.op !== 'OR')) return e;
  const l = condition(e.left), r = condition(e.right);
  if (e.op === 'OR') {
    if (keepsAll(l) || keepsAll(r)) return literal(true);
    if (keepsNone(l)) return r;
    if (keepsNone(r)) return l;
  } else {
    if (keepsAll(l)) return r;
    if (keepsAll(r)) return l;
    if (keepsNone(l) && canDrop(r)) return l;
    if (keepsNone(r) && canDrop(l)) return r;
  }
  return l === e.left && r === e.right ? e : new BinaryExpr(l, e.op, r);
}
/** Removes filters that keep every row, and what is below those that keep none. */
export const eliminateFilter: OptimizerRule = {
  name: 'eliminate_filter',
  order: 'topDown',
  rewrite(p) {
    if (p.kind !== 'filter') return p;
    const e = condition(p.predicate);
    return keepsAll(e) ? p.input : keepsNone(e) ? new EmptyRelation(false, p.schema) : e === p.predicate ? p : new Filter(e, p.input);
  },
};
/** Removes LIMIT without a number, and what is below LIMIT 0. */
export const eliminateLimit: OptimizerRule = {
  name: 'eliminate_limit',
  order: 'bottomUp',
  rewrite(p) {
    if (p.kind !== 'limit') return p;
    const fetch = p.fetchCount();
    return fetch === 0 ? new EmptyRelation(false, p.schema) : fetch === null && p.skipCount() === 0 ? p.input : p;
  },
};

/** Whether an expression has one value per combination of the given columns, by `exprKey`. */
function fixedBy(e: Expr, columns: ReadonlySet<string>): boolean {
  switch (e.kind) {
    case 'literal': return true;
    case 'column': return columns.has(exprKey(e));
    case 'scalarFn': if (e.func.signature.volatility === 'volatile') return false; break;
    case 'unary': if (e.op !== 'negative') return false; break;
    case 'alias': case 'binary': case 'cast': break;
    default: return false;
  }
  return e.children().every((c) => fixedBy(c, columns));
}
/** Takes constants and expressions over other group columns out of GROUP BY, and computes them afterwards. */
export const eliminateGroupByConstant: OptimizerRule = {
  name: 'eliminate_group_by_constant',
  order: 'bottomUp',
  rewrite(p) {
    if (p.kind !== 'aggregate') return p;
    const columns = new Set(p.group.filter((e) => e.kind === 'column').map(exprKey));
    const kept = p.group.filter((e) => e.kind === 'column' || !fixedBy(e, columns));
    if (kept.length === p.group.length || kept.length === 0) return p;
    const q = new Aggregate(p.input, kept, p.aggs), keep = new Set(kept);
    let next = 0;
    const out = p.group.map((e, i) => {
      const { qualifier, field } = p.schema.fields[i]!, x = keep.has(e) ? columnAt(q.schema, next++) : e, c = outputColumn(x);
      return c.name === field.name && refEquals(c.relation, qualifier) ? x : new AliasExpr(x, field.name, qualifier);
    });
    for (; next < q.schema.length; next++) out.push(columnAt(q.schema, next));
    return new Projection(out, q);
  },
};
