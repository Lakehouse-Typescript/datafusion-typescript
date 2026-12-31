// Ported from Apache DataFusion's push_down_filter (Apache-2.0).
import { columnAt } from '../logical/builder.ts';
import { BinaryExpr, type ColumnExpr, type Expr, andAll, columnsOf, conjuncts, dedupe, exprEquals, exprKey, isVolatile, some, unalias, walk } from '../logical/expr.ts';
import {
  type Aggregate, AsOfJoin, EmptyRelation, Filter, type Join, type LogicalPlan, MaterializedCte, Projection, type TableScan, type Unnest, type Window, mapInputs, withSchema,
} from '../logical/plan.ts';
import type { DFSchema } from '../logical/schema.ts';
import { outputColumn } from '../logical/types.ts';
import { DataFusionError, internalErr } from '../util/errors.ts';
import { isExtraction } from './leaf-expressions.ts';
import { reorderPredicates, sameSet, simplifyPredicates } from './predicates.ts';
import type { OptimizeContext, OptimizerRule } from './rule.ts';
import { columnMap, firstMatch, hasTotal, isFalseOnNull, nameMap, placementOf, preservedInOn, preservedInputs, readsOnly, replaceColumns, replaceNames, withFilters } from './utils.ts';

function split<T>(xs: readonly T[], f: (x: T) => boolean): [yes: T[], no: T[]] {
  const yes: T[] = [], no: T[] = [];
  for (const x of xs) (f(x) ? yes : no).push(x);
  return [yes, no];
}

function pushFilter(f: Filter, ctx: OptimizeContext): LogicalPlan {
  f = simplified(f);
  const p = f.input, e = f.predicate;
  if (e.kind === 'literal' && e.value.type.kind === 'Boolean' && e.value.value === false) return new EmptyRelation(false, p.schema);
  if (countsRows(p)) return f;
  // Keep the scan's inexact checks and the remaining conditions in one filter.
  if (p.kind === 'tableScan') { return intoScan(f, p); }
  // A volatile call belongs to the rows at this point in the plan. Moving it can
  // sample inputs instead of groups, joined pairs or individual list elements.
  if (!isVolatile(e)) { return pushNonVolatile(f, ctx); }
  const [keep, push] = split(conjuncts(e), isVolatile);
  if (push.length === 0) { return f; }
  const movable = new Filter(andAll(push)!, p), moved = pushNonVolatile(movable, ctx);
  return moved === movable ? f : withFilters(keep, moved);
}

function pushNonVolatile(f: Filter, ctx: OptimizeContext): LogicalPlan {
  const p = f.input, e = f.predicate;
  const under = (x: LogicalPlan): Filter => new Filter(e, x);
  switch (p.kind) {
    case 'filter':
      if (isVolatile(p.predicate)) { return f; }
      return pushFilter(new Filter(andAll(dedupe([...conjuncts(p.predicate), ...conjuncts(e)]))!, p.input), ctx);
    case 'repartition': case 'distinct': case 'distinctOn': case 'sort': return mapInputs(p, under);
    case 'subqueryAlias': case 'union': return mapInputs(p, (x) => new Filter(replaceNames(e, nameMap(p.schema, x.schema)), x));
    case 'projection': return throughProjection(f, p);
    case 'aggregate': return throughAggregate(f, p);
    case 'window': return throughWindow(f, p);
    case 'unnest': return throughUnnest(f, p);
    case 'join': return pushJoin(p, conjuncts(e), ctx) ?? f;
    case 'asofJoin': return throughAsOf(f, p);
    case 'materializedCte': return new MaterializedCte(p.id, p.name, p.cte, under(p.body));
    default: return f;
  }
}
/** The filter without redundant predicates and with cheap ones first. */
function simplified(f: Filter): Filter {
  const old = conjuncts(f.predicate), fewer = simplifyPredicates(old), now = reorderPredicates(fewer);
  return now === old || (now === fewer && sameSet(old, now)) ? f : new Filter(andAll(now)!, f.input);
}
/** Whether a node returns a limited number of rows, so that filtering its input would let other rows in. */
function countsRows(p: LogicalPlan): boolean {
  switch (p.kind) {
    case 'sort': case 'tableScan': return p.fetch !== null;
    case 'limit': { const fetch = p.fetchCount() ?? null; return fetch !== null || (p.skipCount() ?? 0) !== 0; }
    default: return false;
  }
}
/** Moves predicates below a node by filtering its input; the others stay above. */
const below = (f: Filter, p: LogicalPlan, push: readonly Expr[], keep: readonly Expr[]): LogicalPlan =>
  (push.length === 0 ? f : withFilters(keep, mapInputs(p, (x) => withFilters(push, x))));

function throughProjection(f: Filter, p: Projection): LogicalPlan {
  if (isExtraction(p.exprs)) return f;
  // A volatile value must not be computed twice, and a cheap one that belongs near the scan is better read than repeated.
  const exprs = p.exprs.map(bare), pinned = new Set<string>();
  exprs.forEach((e, i) => { if (isVolatile(e) || placementOf(e) === 'leaf') pinned.add(exprKey(columnAt(p.schema, i))); });
  const [keep, push] = split(conjuncts(f.predicate), (e) => pinned.size > 0 && some(e, (x) => x.kind === 'column' && pinned.has(exprKey(x))));
  return push.length === 0 ? f : withFilters(keep, new Projection(p.exprs, new Filter(replaceColumns(andAll(push)!, columnMap(p.schema, exprs)), p.input), p.schema));
}
const bare = (e: Expr): Expr => { while (e.kind === 'alias') e = e.expr; return e; };

/** Predicates that only read group keys hold for all rows of a group or none. */
function throughAggregate(f: Filter, a: Aggregate): LogicalPlan {
  // Filtering every input row still produces a total. HAVING can remove that row.
  if (hasTotal(a.group)) { return f; }
  const name = (e: Expr): string => exprKey(outputColumn(e)), keys = new Set(a.group.filter((e) => !isVolatile(e)).map(name)), by = new Map(a.group.map((e) => [name(e), bare(e)]));
  const [push, keep] = split(conjuncts(f.predicate), (e) => !some(e, (x) => x.kind === 'column' && !keys.has(exprKey(x))));
  return below(f, a, push.map((e) => replaceColumns(e, by)), keep);
}
/** Predicates over keys that every window function partitions by keep or drop whole partitions. */
function throughWindow(f: Filter, w: Window): LogicalPlan {
  const own = w.exprs.map((e) => { const x = unalias(e); return new Map((x.kind === 'window' ? x.partitionBy : []).map((k) => [exprKey(k), k] as const)); });
  const known = new Map([...own[0]!].filter(([k]) => own.every((o) => o.has(k)))), kinds = new Set([...known.values()].map((e) => e.kind));
  const onlyKeys = (e: Expr): boolean => {
    let ok = true;
    walk(e, (x) => {
      if (!ok || (kinds.has(x.kind) && known.has(exprKey(x)))) return false;
      if (x.kind === 'column' || x.kind === 'outerRef' || 'subquery' in x) ok = false;
      return ok;
    });
    return ok;
  };
  const [push, keep] = split(conjuncts(f.predicate), onlyKeys);
  return below(f, w, push, keep);
}
function throughUnnest(f: Filter, u: Unnest): LogicalPlan {
  const made = new Set([...u.lists.map((l) => l.index), ...u.structs]), s = u.schema;
  const [keep, push] = split(conjuncts(f.predicate), (e) => some(e, (x) => { if (x.kind !== 'column') return false; const i = firstMatch(s, x); return i >= 0 && made.has(u.origin[i]!); }));
  return below(f, u, push, keep);
}
function throughAsOf(f: Filter, j: AsOfJoin): LogicalPlan {
  const ls = j.left.schema, [push, keep] = split(conjuncts(f.predicate), (e) => !some(e, (x) => x.kind === 'column' && firstMatch(ls, x) < 0));
  if (push.length === 0) return f;
  const twin = new Map(j.on.flatMap(([l, r]) => (l.kind === 'column' && r.kind === 'column' ? [[exprKey(l), r] as const] : [])));
  const right = push.filter((e) => { const c = columnsOf(e); return c.length > 0 && c.every((x) => twin.has(exprKey(x))); }).map((e) => replaceColumns(e, twin));
  return withFilters(keep, withSchema(new AsOfJoin(withFilters(push, j.left), withFilters(right, j.right), j.on, j.match, j.using), j.schema));
}
function intoScan(f: Filter, scan: TableScan): LogicalPlan {
  const [queries, others] = split(conjuncts(f.predicate), (e) => some(e, (x) => x.kind === 'scalarSubquery')), [random, plain] = split(others, isVolatile);
  const support = scan.source.supportsFilters?.(plain) ?? [];
  if (support.length > 0 && support.length !== plain.length) throw internalErr(`Assertion failed: non_volatile_filters.len() == supported_filters.len() (left: ${plain.length}, right: ${support.length}): Vec returned length: ${support.length} from supports_filters_pushdown is not the same size as the filters passed, which length is: ${plain.length}`);
  if (support.every((s) => s === 'unsupported')) return f;
  const filters = dedupe([...scan.filters, ...plain.filter((_, i) => support[i] !== 'unsupported')]);
  if (filters.length === scan.filters.length && filters.every((e, i) => exprEquals(e, scan.filters[i]!)) && support.every((s) => s === 'inexact')) return f;
  return withFilters([...plain.filter((_, i) => support[i] !== 'exact'), ...random, ...queries], scan.with({ filters }));
}

// ---- joins ----
/** Pushes the predicates above a join, and those of its ON clause, into its inputs. Null when none can move. */
function pushJoin(j: Join, above: readonly Expr[], ctx: OptimizeContext): LogicalPlan | null {
  // Only repeatable ON conditions can imply filters on the inputs.
  const [pinned, on] = split(j.filter === null ? [] : conjuncts(j.filter), isVolatile);
  const implied = impliedPredicates(j, above, on, ctx);
  if (above.length === 0 && on.length === 0 && implied.length === 0) return null;
  const ls = j.left.schema, rs = j.right.schema, inner = j.type === 'Inner';
  let [lKeeps, rKeeps] = preservedInputs(j.type), [lOn, rOn] = preservedInOn(j.type);
  // NOT IN looks for nulls among all rows on the right, so none may be filtered out there.
  if (j.nullAware) rKeeps = rOn = false;
  const left: Expr[] = [], right: Expr[] = [], keep: Expr[] = [], conditions: Expr[] = [], restOn: Expr[] = [];
  for (const e of above) {
    if (lKeeps && readsOnly(e, ls)) left.push(e);
    else if (rKeeps && readsOnly(e, rs)) right.push(e);
    else (inner && canJoinOn(e) ? conditions : keep).push(e);
  }
  for (const e of implied) { if (readsOnly(e, ls)) left.push(e); else if (readsOnly(e, rs)) right.push(e); }
  for (const e of on) (lOn && readsOnly(e, ls) ? left : rOn && readsOnly(e, rs) ? right : restOn).push(e);
  if (lKeeps) left.push(...weaker(keep, ls), ...weaker(conditions, ls));
  if (rKeeps) right.push(...weaker(keep, rs), ...weaker(conditions, rs));
  if (lOn) left.push(...weaker(restOn, ls));
  if (rOn) right.push(...weaker(restOn, rs));
  if (conditions.length === 0 && left.length === 0 && right.length === 0) return null;
  return withFilters(keep, withSchema(j.with({ left: withFilters(left, j.left), right: withFilters(right, j.right), filter: andAll([...conditions, ...restOn, ...pinned]) }), j.schema));
}
const canJoinOn = (e: Expr): boolean => !some(e, (x) => {
  switch (x.kind) {
    case 'aggregate': case 'window': case 'wildcard': case 'groupingSet': throw internalErr('Unsupported predicate type');
    case 'outerRef': case 'unnest': return true;
    default: return 'subquery' in x;
  }
});
/** For ORs that mix both inputs of a join, what they imply about one input alone: `(a.x = 1 AND b.y = 2) OR a.x = 3` gives `a.x = 1 OR a.x = 3`. */
function weaker(es: readonly Expr[], s: DFSchema): Expr[] {
  const of = (e: Expr): Expr | null => {
    if (e.kind !== 'binary' || (e.op !== 'AND' && e.op !== 'OR')) return readsOnly(e, s) ? e : null;
    const l = of(e.left);
    if (l === null && e.op === 'OR') return null;
    const r = of(e.right);
    return l !== null && r !== null ? (l === e.left && r === e.right ? e : new BinaryExpr(l, e.op, r)) : e.op === 'OR' ? null : (l ?? r);
  };
  return es.flatMap((e) => { const w = e.kind === 'binary' && e.op === 'OR' ? of(e) : null; return w === null ? [] : [w]; });
}
/** Predicates on the other side's key column that follow from `left key = right key` and a predicate on one of them. */
function impliedPredicates(j: Join, above: readonly Expr[], on: readonly Expr[], ctx: OptimizeContext): Expr[] {
  if (j.nullAware || (above.length === 0 && on.length === 0)) return [];
  const out: Expr[] = [];
  const infer = (es: readonly Expr[], toRight: boolean, toLeft: boolean): void => {
    const twin = new Map<string, Expr>(), from: ColumnExpr[] = [], add = (a: ColumnExpr, b: ColumnExpr): void => { const k = exprKey(a); if (!twin.has(k)) { twin.set(k, b); from.push(a); } };
    for (const [l, r] of j.on) if (l.kind === 'column' && r.kind === 'column') { if (toRight) add(l, r); if (toLeft) add(r, l); }
    if (from.length === 0) return;
    for (const e of es) if (some(e, (x) => x.kind === 'column' && twin.has(exprKey(x))) && (j.type === 'Inner' || rejectsNulls(e, from, ctx))) out.push(replaceColumns(e, twin));
  };
  infer(above, true, true);
  // Rows without a match survive on the preserved side, so the ON clause says nothing about that side.
  switch (j.type) {
    case 'Full': case 'LeftAnti': case 'RightAnti': break;
    case 'Inner': infer(on, true, true); break;
    case 'Left': case 'LeftSemi': case 'LeftMark': infer(on, true, false); break;
    case 'Right': case 'RightSemi': case 'RightMark': infer(on, false, true); break;
  }
  return out;
}
/** Whether a predicate is false or null once the given columns are null; no when it reads others or cannot be computed. */
function rejectsNulls(e: Expr, columns: readonly ColumnExpr[], ctx: OptimizeContext): boolean {
  try { return isFalseOnNull(e, columns, ctx); } catch (err) { if (err instanceof DataFusionError) return false; throw err; }
}

/** Moves WHERE conditions towards the scans, and into them where the table can apply them. */
export const pushDownFilter: OptimizerRule = {
  name: 'push_down_filter',
  order: 'topDown',
  rewrite: (p, ctx) => (p.kind === 'join' ? (pushJoin(p, [], ctx) ?? p) : p.kind === 'filter' ? pushFilter(p, ctx) : p),
};
