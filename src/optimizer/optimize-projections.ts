// Ported from Apache DataFusion's optimize_projections (Apache-2.0).
import { projectDeps, requiredGroupKeys } from '../logical/deps.ts';
import { AliasExpr, type ColumnExpr, type Expr, exprKey, mapUp, unaliasNested, walk } from '../logical/expr.ts';
import { Aggregate, EmptyRelation, type Join, type LogicalPlan, Projection, Window, mapPlanExprs, mapSubqueries, passthrough, refresh, subqueriesOf } from '../logical/plan.ts';
import { DFSchema, refEquals } from '../logical/schema.ts';
import { columnAt, keepName } from '../logical/builder.ts';
import type { OptimizerRule } from './rule.ts';
import { firstMatch, hasSubquery, isCheapToPush, positionIn } from './utils.ts';

/** Positions of the columns of a plan that something above it reads, ascending. */
type Needed = readonly number[];
const allOf = (p: LogicalPlan): Needed => p.schema.fields.map((_, i) => i);
const at = <T>(xs: readonly T[], idx: Needed): T[] => idx.map((i) => xs[i]!);
const sorted = (xs: Iterable<number>): Needed => [...new Set(xs)].sort((a, b) => a - b);

/** Adds the columns of `s` that expressions read, also through the outer references of their subqueries. */
function reads(es: readonly Expr[], s: DFSchema, more: Iterable<number> = []): Needed {
  const out = new Set(more);
  const add = (c: ColumnExpr): void => { const i = firstMatch(s, c); if (i >= 0) out.add(i); };
  const visit = (e: Expr): void => {
    if (e.kind === 'column') add(e);
    else if (e.kind === 'outerRef') add(e.column);
    else if ('subquery' in e) e.subquery.outerRefs.forEach(visit);
  };
  for (const e of es) walk(e, visit);
  return sorted(out);
}
/** Splits positions into those below `n` and those from there on, counted from `n`. */
const splitAt = (idx: Needed, n: number): [Needed, Needed] => [idx.filter((i) => i < n), idx.filter((i) => i >= n).map((i) => i - n)];

/** Puts a projection of the needed columns on top when the plan produces more than those. */
const narrowed = (p: LogicalPlan, cols: readonly Expr[]): LogicalPlan => (cols.length >= p.schema.length ? p : new Projection(cols, p));
const columnsAt = (s: DFSchema, idx: Needed): Expr[] => idx.map((i) => columnAt(s, i));

/** Rewrites a plan so that it computes only the needed columns, where it can. `narrow` tells that the parent wants no others. */
const prune = (p: LogicalPlan, need: Needed, narrow = false): LogicalPlan => withSubqueries(pruneNode(p, need, narrow));
function withSubqueries(p: LogicalPlan): LogicalPlan {
  if (subqueriesOf(p).length === 0) return p;
  return mapPlanExprs(p, (e) => mapSubqueries(e, (q) => (q.outerRefs.length > 0 ? q : q.withPlan(prune(q.plan, allOf(q.plan))))));
}
function pruneNode(p: LogicalPlan, need: Needed, narrow: boolean): LogicalPlan {
  switch (p.kind) {
    case 'projection': return pruneProjection(mergeProjections(p), need);
    case 'aggregate': return pruneAggregate(p, need);
    case 'window': {
      const s = p.input.schema, [below, own] = splitAt(need, s.length), exprs = at(p.exprs, own), wanted = reads(exprs, s, below), input = prune(p.input, wanted);
      if (exprs.length === 0) return input;
      const child = narrowed(input, columnsAt(s, wanted));
      return child === p.input && exprs.length === p.exprs.length ? refresh(p) : new Window(exprs, child);
    }
    case 'tableScan': {
      const old = p.projection, cols = old === null ? need : need.map((i) => old[i]!);
      return old !== null && cols.length === old.length ? p : p.with({ projection: cols });
    }
    case 'empty': case 'values': case 'materializedCteScan': case 'show': return p;
    case 'materializedCte': return pruneEach(p, (c, i) => (i === 0 ? allOf(c) : need));
    case 'limit': return (narrow ? narrowEach : pruneEach)(p, (c) => reads(p.expressions(), c.schema, need));
    case 'sort': case 'filter': case 'repartition': case 'union': case 'subqueryAlias': return narrowEach(p, (c) => reads(p.expressions(), c.schema, need));
    case 'distinctOn': return narrowEach(p, (c) => reads(p.expressions(), c.schema));
    case 'join': { const n = joinNeeds(p, need); return narrowEach(p, (_, i) => n[i]!); }
    case 'asofJoin': { const n = splitAt(need, p.left.schema.length); return narrowEach(p, (c, i) => reads(p.expressions(), c.schema, n[i])); }
    case 'unnest': return pruneEach(p, (c) => reads(p.columns, c.schema, need.map((i) => p.origin[i]!)));
    default: return pruneEach(p, allOf);
  }
}
function mapEach(p: LogicalPlan, f: (c: LogicalPlan, i: number) => LogicalPlan): LogicalPlan {
  const old = p.inputs(), now = old.map(f);
  return now.some((c, i) => c !== old[i]) ? p.rebuild(p.expressions(), now) : refresh(p);
}
type NeedOf = (c: LogicalPlan, i: number) => Needed;
const pruneEach = (p: LogicalPlan, need: NeedOf): LogicalPlan => mapEach(p, (c, i) => prune(c, need(c, i)));
/** Prunes the inputs of a node that gets cheaper when they are narrower, adding projections where an input cannot be narrowed. */
const narrowEach = (p: LogicalPlan, need: NeedOf): LogicalPlan => mapEach(p, (c, i) => { const n = need(c, i); return narrowed(prune(c, n, true), columnsAt(c.schema, n)); });

/** Columns a join needs from each side. */
function joinNeeds(j: Join, need: Needed): [Needed, Needed] {
  let l: Needed = [], r: Needed = [];
  switch (j.type) {
    case 'Inner': case 'Left': case 'Right': case 'Full': [l, r] = splitAt(need, j.left.schema.length); break;
    case 'LeftMark': [l] = splitAt(need, j.left.schema.length); break;
    case 'RightMark': [r] = splitAt(need, j.right.schema.length); break;
    case 'LeftSemi': case 'LeftAnti': l = need; break;
    case 'RightSemi': case 'RightAnti': r = need; break;
  }
  const es = j.expressions();
  l = reads(es, j.left.schema, l);
  r = reads(es, j.right.schema, r);
  // The marked side must produce rows even when no column of it is read.
  if (j.type === 'LeftMark' && r.length === 0) r = [0];
  if (j.type === 'RightMark' && l.length === 0) l = [0];
  return [l, r];
}

function pruneAggregate(a: Aggregate, need: Needed): LogicalPlan {
  const s = a.input.schema, [keys, aggs] = splitAt(need, a.keyCount);
  let group = a.group;
  if (s.deps.length > 0) {
    const enough = requiredGroupKeys(s, group.map((e) => passthrough(e, s)));
    if (enough !== null) { const idx = sorted([...keys, ...enough]); if (idx.length < group.length) group = at(group, idx); }
  }
  const kept = aggs.length === a.aggs.length ? a.aggs : at(a.aggs, aggs);
  if (group.length === 0 && kept.length === 0) return new EmptyRelation(true);
  const wanted = reads([...group, ...kept], s), input = narrowed(prune(a.input, wanted), columnsAt(s, wanted));
  return input === a.input && group === a.group && kept === a.aggs ? refresh(a) : new Aggregate(input, group, kept);
}

function pruneProjection(p: Projection, need: Needed): LogicalPlan {
  const s = p.input.schema, exprs = need.length === p.exprs.length ? p.exprs : at(p.exprs, need), wanted = reads(exprs, s), input = prune(p.input, wanted);
  if (isIdentity(input, exprs)) return input;
  if (exprs.some(hasSubquery) || !sameFields(s, input.schema, wanted)) return new Projection(exprs, input);
  if (exprs === p.exprs && input === p.input) return p;
  return new Projection(exprs, input, exprs === p.exprs ? p.schema : pick(p.schema, need));
}
/** Whether the columns that are read look the same before and after pruning, so that the types above them still hold. */
function sameFields(old: DFSchema, now: DFSchema, read: Needed): boolean {
  if (now.length === old.length) return now === old || read.every((i) => old.field(i).equals(now.field(i)));
  return now.length === read.length && read.every((i, j) => old.field(i).equals(now.field(j)));
}
const pick = (s: DFSchema, idx: Needed): DFSchema => new DFSchema(at(s.fields, idx), s.metadata, projectDeps(s.deps, idx, idx.length));
/** Whether the expressions are just the columns of the input, in order and under their own names. */
export const isIdentity = (input: LogicalPlan, exprs: readonly Expr[]): boolean =>
  exprs.length === input.schema.length && exprs.every((e, i) => { const f = input.schema.fields[i]!; return e.kind === 'column' && e.name === f.field.name && refEquals(e.relation, f.qualifier); });

/** Joins a projection with the projections right below it, unless that would compute something costly more than once. */
export function mergeProjections(p: Projection): Projection {
  for (;;) { const q = mergeOnce(p); if (q === p) return p; p = q; }
}
function mergeOnce(p: Projection): Projection {
  const below = p.input;
  if (below.kind !== 'projection') return p;
  const s = below.schema, seen = new Set<string>();
  let costly = false;
  for (const e of p.exprs) walk(e, (x) => {
    if (x.kind !== 'column' || costly) return;
    const k = exprKey(x);
    if (seen.has(k)) costly = !isCheapToPush(below.exprs[positionIn(s, x)]!);
    else seen.add(k);
  });
  if (costly) return p;
  let changed = false;
  const inline = (e: Expr): Expr => mapUp(e, (x) => {
    if (x.kind === 'alias') { if (x.metadata !== null && Object.keys(x.metadata).length > 0) return x; changed = true; return x.expr; }
    if (x.kind !== 'column') return x;
    changed = true;
    return unaliasNested(below.exprs[positionIn(s, x)]!);
  });
  const exprs = p.exprs.map((e) => {
    if (e.kind !== 'alias') return keepName(e, inline(e));
    const x = inline(e.expr);
    return keepName(e, e.metadata === null && x.outName === e.name ? x : new AliasExpr(x, e.name, e.relation, e.metadata));
  });
  return changed ? new Projection(exprs, below.input) : p;
}

/** Removes columns, aggregates, window functions and group keys that nothing reads, and merges neighbouring projections. */
export const optimizeProjections: OptimizerRule = {
  name: 'optimize_projections',
  order: null,
  rewrite: (p) => prune(p, allOf(p)),
};
