// Ported from Apache DataFusion's push_down_limit (Apache-2.0).
import { sameKey } from '../logical/builder.ts';
import { type Expr, type SortKey, exprKey, isVolatile, unalias } from '../logical/expr.ts';
import { Limit, type LogicalPlan, Projection, Sort, SubqueryAlias, Union, mapInputs, withSchema } from '../logical/plan.ts';
import type { DFSchema } from '../logical/schema.ts';
import type { OptimizerRule } from './rule.ts';
import { columnMap, readsNothing, readsOnly, replaceColumns } from './utils.ts';

const least = (a: number | null, b: number): number => (a === null ? b : Math.min(a, b));

function pushLimit(l: Limit): LogicalPlan {
  const skip = l.skipCount(), fetch = l.fetchCount(), p = l.input;
  if (skip === undefined || fetch === undefined) return l;
  if (p.kind === 'limit') {
    const s = p.skipCount(), f = p.fetchCount();
    if (s === undefined || f === undefined) return l;
    const left = f === null ? null : Math.max(0, f - skip);
    return pushLimit(Limit.of(p.input, s + skip, fetch === null ? left : least(left, fetch)));
  }
  if (fetch === null) return l;
  const rows = fetch + skip, first = (x: LogicalPlan): Limit => Limit.of(x, 0, rows);
  switch (p.kind) {
    case 'tableScan': {
      if (skip > 0 && p.source.supportsSkip === true) {
        const left = fetch === 0 ? 0 : least(p.fetch === null ? null : Math.max(0, p.fetch - skip), fetch);
        return Limit.of(p.with({ skip: (p.skip ?? 0) + skip, fetch: left }), 0, fetch);
      }
      const n = least(p.fetch, fetch === 0 ? 0 : rows);
      return n === p.fetch ? l : new Limit(p.with({ fetch: n }), l.skip, l.fetch);
    }
    case 'union': return new Limit(new Union(p.plans.map(first), p.schema), l.skip, l.fetch);
    case 'join': {
      const left = p.isCross || p.type === 'Left', right = p.isCross || p.type === 'Right';
      return left || right ? new Limit(withSchema(p.with({ left: left ? first(p.left) : p.left, right: right ? first(p.right) : p.right }), p.schema), l.skip, l.fetch) : l;
    }
    case 'sort': {
      const n = least(p.fetch, rows), sort = n === p.fetch ? p : new Sort(p.keys, p.input, n);
      return skip === 0 ? pushTopK(sort) : sort === p ? l : new Limit(sort, l.skip, l.fetch);
    }
    case 'projection': case 'subqueryAlias': return mapInputs(p, (x) => new Limit(x, l.skip, l.fetch));
    default: return l;
  }
}

// ---- ORDER BY ... LIMIT above an outer join ----
type Keys = readonly SortKey[];
const sameKeys = (a: Keys, b: Keys): boolean => a.length === b.length && a.every((k, i) => sameKey(k, b[i]!));
const anyVolatile = (ks: Keys): boolean => ks.some((k) => isVolatile(k.expr));
/** The sort keys in terms of the input of a projection or alias, or null for other nodes. */
function below(p: LogicalPlan, keys: Keys): Keys | null {
  if (p.kind !== 'projection' && p.kind !== 'subqueryAlias') return null;
  const m = columnMap(p.schema, p.kind === 'projection' ? p.exprs.map(unalias) : p.input.schema);
  return keys.map((k) => k.withExpr(replaceColumns(k.expr, m)));
}
/**
 * An outer join keeps every row of one side, so the first rows by keys of that side can only come from its own first
 * rows: sort and cut that side before joining. The sort above stays, since the join does not keep the order.
 */
function pushTopK(sort: Sort): Sort {
  const { fetch } = sort;
  if (fetch === null || anyVolatile(sort.keys)) return sort;
  const above: (Projection | SubqueryAlias)[] = [];
  let p = sort.input, keys: Keys = sort.keys;
  while (p.kind !== 'join') {
    const k = below(p, keys);
    if (k === null) return sort;
    above.push(p as Projection | SubqueryAlias);
    p = (p as Projection | SubqueryAlias).input;
    keys = k;
  }
  const left = p.type === 'Left' || p.type === 'LeftMark';
  if (!left && p.type !== 'Right' && p.type !== 'RightMark') return sort;
  const side = left ? p.left : p.right;
  if (anyVolatile(keys) || keys.every((k) => readsNothing(k.expr)) || !keys.every((k) => readsOnly(k.expr, side.schema))) return sort;
  const cut = cutSide(side, keys, fetch);
  if (cut === null) return sort;
  let out = withSchema(p.with(left ? { left: cut } : { right: cut }), p.schema);
  for (const a of above.reverse()) out = over(a, out);
  return new Sort(sort.keys, out, fetch);
}
const over = (a: Projection | SubqueryAlias, input: LogicalPlan): LogicalPlan => (a.kind === 'projection' ? new Projection(a.exprs, input, a.schema) : new SubqueryAlias(input, a.alias));
/** The first `fetch` rows of a join input, tightening a sort it already has. Null when it is cut enough. */
function cutSide(side: LogicalPlan, keys: Keys, fetch: number): LogicalPlan | null {
  const above: (Projection | SubqueryAlias)[] = [];
  let p = side, deep = keys;
  for (let k = below(p, deep); k !== null; k = below(p, deep)) { const a = p as Projection | SubqueryAlias; above.push(a); p = a.input; deep = k; }
  if (p.kind === 'limit') return null;
  if (p.kind !== 'sort' || anyVolatile(deep) || !sameKeys(p.keys, deep)) return new Sort(keys, side, fetch);
  if (p.fetch !== null && p.fetch <= fetch) return null;
  let out: LogicalPlan = new Sort(p.keys, p.input, fetch);
  for (const a of above.reverse()) out = over(a, out);
  return out;
}

/** Moves LIMIT towards the scans, so that no more rows are read than needed. */
export const pushDownLimit: OptimizerRule = {
  name: 'push_down_limit',
  order: 'topDown',
  rewrite: (p) => (p.kind === 'limit' ? pushLimit(p) : p.kind === 'sort' ? pushTopK(p) : p),
};
