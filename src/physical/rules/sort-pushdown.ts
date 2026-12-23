// Ported from Apache DataFusion's physical-optimizer/ensure_requirements/enforce_sorting/sort_pushdown.rs (Apache-2.0).
/* Moves sorts down to where they cost least: below joins, projections, unions and windows. */
import { AggregateExec } from '../../exec/aggregate.ts';
import { FilterExec } from '../../exec/filter.ts';
import { HashJoinExec } from '../../exec/join-hash.ts';
import { GlobalLimitExec, LocalLimitExec } from '../../exec/limit.ts';
import { SortPreservingMergeExec } from '../../exec/merge.ts';
import { RepartitionExec } from '../../exec/partition.ts';
import { ProjectionExec } from '../../exec/project.ts';
import { SortExec } from '../../exec/sort.ts';
import { SortMergeJoinExec } from '../../exec/join-merge.ts';
import { UnionExec } from '../../exec/union.ts';
import type { JoinType } from '../../logical/plan.ts';
import { internalErr } from '../../util/errors.ts';
import { type EquivalenceProperties, type Ordering, type OrderingRequirements, type Requirement, type SortRequirement, hardRequirement, ordering, orderingOf, requirement, requirementOf } from '../equivalence.ts';
import { Column, type PhysicalSortKey, columnsOf, mapUp, reindex } from '../expr.ts';
import type { Distribution } from '../partitioning.ts';
import type { ExecutionPlan } from '../plan.ts';
import type { ProjectionExpr } from '../projection.ts';
import { inputSatisfies, partitionedAlike } from '../requirements.ts';
import { inputRows, limitNode, minFetch } from './row-bound.ts';
import { sortForDistribution } from './sorting.ts';
import { PlanNode } from './tree.ts';
import { isWindow } from './windows.ts';

/** What the operators above want. */
interface Wanted { readonly order: OrderingRequirements | null; readonly fetch: number | null; readonly distribution: Distribution }
type Node = PlanNode<Wanted>;
type Orders = readonly (OrderingRequirements | null)[];
const NOTHING: Wanted = { order: null, fetch: null, distribution: 'unspecified' };
const nothing = (): Wanted => NOTHING;
const hard = (r: Requirement): OrderingRequirements => ({ alternatives: [r], soft: false });
const hardOrNull = (keys: readonly SortRequirement[]): OrderingRequirements | null => { const r = requirement(keys); return r === null ? null : hard(r); };

function start(n: Node): Node {
  const orders = n.plan.inputOrdering(), { each } = n.plan.inputDistribution();
  n.children.forEach((c, i) => { c.data = { order: orders[i] ?? null, fetch: c.plan.fetch, distribution: each[i] ?? 'unspecified' }; });
  return n;
}
const passesFetch = (p: ExecutionPlan): boolean => p.limitBehavior === 'move' || (p.limitBehavior === 'merge' && p.fetch === null);
/** The plan with the fetch of its parent as well, or null if it cannot take it. */
function withParentFetch(p: ExecutionPlan, fetch: number | null): ExecutionPlan | null {
  const n = minFetch(p.fetch, fetch);
  return fetch === null || p.fetch === n ? p : p.withFetch(n);
}
const stronger = (a: Distribution, b: Distribution): Distribution => (a === 'single' || b === 'single' ? 'single' : a === 'unspecified' ? b : a);
function ownOrdering(p: ExecutionPlan): Ordering {
  if (p.ordering === null) throw internalErr('SortExec should have output ordering');
  return p.ordering;
}

function step(n: Node): Node {
  const p = n.plan, { order: wanted, fetch, distribution } = n.data, { each } = p.inputDistribution();
  if (wanted === null) {
    if (p instanceof SortExec) {
      const own = ownOrdering(p), c = n.children[0]!.refresh();
      c.data = { ...c.data, fetch: minFetch(p.fetch, fetch), order: hardRequirement(own) };
      return step(c);
    }
    n.children.forEach((c, i) => { c.data = { ...c.data, distribution: each[i] ?? 'unspecified' }; });
    return n;
  }
  const eq = p.equivalence, first = wanted.alternatives[0]!, met = eq.satisfiesRequirement(first);
  if (p instanceof SortExec) {
    const own = requirementOf(ownOrdering(p)), c = n.children[0]!.refresh();
    if (!met && !eq.compatible(first, own)) {
      const above = sortForDistribution(c, first, fetch, distribution, nothing), under = above.children[0];
      if (under !== undefined) under.data = { order: hard(own), fetch: p.fetch, distribution: 'unspecified' };
      return above;
    }
    c.data = { order: eq.compatible(own, first) || (p.fetch !== null && met) ? hard(own) : wanted, fetch: minFetch(p.fetch, fetch), distribution: 'unspecified' };
    return step(c);
  }
  const passes = passesFetch(p), spread = p.partitioning.count === 1 ? 'unspecified' : distribution;
  const kept = met ? withParentFetch(p, fetch) : null;
  if (kept !== null) {
    n.plan = kept;
    const orders = kept.inputOrdering();
    n.children.forEach((c, i) => { c.data = { order: orders[i] ?? null, fetch: minFetch(passes ? fetch : null, c.data.fetch), distribution: stronger(spread, each[i] ?? 'unspecified') }; });
    return n;
  }
  const below = fetch !== null && !passes ? null : ordersBelow(p, wanted, fetch);
  if (below !== null) {
    n.children.forEach((c, i) => { c.data = { order: below.orders[i] ?? null, fetch: below.fetch, distribution: stronger(spread, each[i] ?? 'unspecified') }; });
    n.data = { ...n.data, order: null };
    return n;
  }
  return start(met && fetch !== null ? limitAbove(n, p.ordering ?? orderingOf(first), fetch, distribution) : sortForDistribution(n, first, fetch, distribution, nothing));
}
function limitAbove(n: Node, order: Ordering, fetch: number, distribution: Distribution): Node {
  n.data = { ...n.data, fetch: null };
  const several = n.plan.partitioning.count > 1, limit = new PlanNode(limitNode(n.plan, { skip: 0, fetch }), NOTHING, [n]);
  return several && distribution === 'single' ? new PlanNode<Wanted>(new SortPreservingMergeExec(order, limit.plan, fetch), NOTHING, [limit]) : limit;
}

/** What the inputs would have to be sorted by for the plan's output to have the wanted order, or null if that cannot work. */
function ordersBelow(p: ExecutionPlan, wanted: OrderingRequirements, fetch: number | null): { readonly orders: Orders; readonly fetch: number | null } | null {
  const keeps = p.maintainsOrder(), first = wanted.alternatives[0]!, eq = p.equivalence;
  let orders: Orders | null;
  if (isWindow(p)) orders = belowWindow(p, wanted);
  else if (p instanceof GlobalLimitExec || p instanceof LocalLimitExec) orders = p.input instanceof SortExec && p.ordering !== null && eq.compatible(first, requirementOf(p.ordering)) ? [wanted] : null;
  else if (p instanceof SortPreservingMergeExec) orders = null;
  else if (p instanceof UnionExec) orders = p.children.map(() => wanted);
  else if (p instanceof SortMergeJoinExec) orders = belowMergeJoin(p, first);
  else if (p instanceof AggregateExec) orders = belowAggregate(p, first);
  else if (p instanceof ProjectionExec) orders = belowProjection(p, wanted);
  else if (!keeps.includes(true) || p instanceof RepartitionExec || p instanceof FilterExec || contradicts(first, p)) orders = null;
  else if (p instanceof HashJoinExec) orders = belowHashJoin(p, first);
  else { orders = belowOther(p, first, keeps); return orders === null ? null : { orders, fetch }; }
  return orders === null ? null : { orders, fetch: inputRows({ skip: p instanceof GlobalLimitExec ? p.skip : 0, fetch: minFetch(p.fetch, fetch) }) };
}
function belowWindow(p: ExecutionPlan, wanted: OrderingRequirements): Orders | null {
  const own = p.inputOrdering()[0] ?? null, first = wanted.alternatives[0]!, eq = p.children[0]!.equivalence;
  if (own === null || !p.equivalence.satisfiesRequirement(first)) return null;
  return eq.compatible(own.alternatives[0]!, first) ? [own] : eq.compatible(first, own.alternatives[0]!) ? [wanted] : null;
}
function throughColumns(exprs: readonly ProjectionExpr[], r: Requirement): Requirement | null {
  const out: SortRequirement[] = [];
  for (const k of r) {
    const e = k.expr.kind === 'column' ? exprs[k.expr.index]?.expr : undefined;
    if (e === undefined || e.kind !== 'column') return null;
    out.push({ expr: e, options: k.options });
  }
  return requirement(out);
}
function belowProjection(p: ProjectionExec, wanted: OrderingRequirements): Orders | null {
  if (p.exprs.some((e) => e.expr.kind !== 'column')) return null;
  const pairs = wanted.alternatives.flatMap((r) => { const b = throughColumns(p.exprs, r); return b === null ? [] : [{ above: r, below: b }]; }), first = pairs[0];
  if (first === undefined) return null;
  if (p.input.equivalence.satisfiesRequirement(first.below) && !p.equivalence.satisfiesRequirement(first.above)) return null;
  return [{ alternatives: pairs.map((x) => x.below), soft: wanted.soft }];
}
function belowAggregate(p: AggregateExec, first: Requirement): Orders | null {
  if (!p.maintainsOrder().includes(true) || p.groupBy.hasGroupingSet) return null;
  const groups = p.groupBy.exprs, keys: SortRequirement[] = [];
  for (const k of first) {
    if (k.expr.kind !== 'column' || k.expr.index >= groups.length) return null;
    keys.push({ expr: groups[k.expr.index]!.expr, options: k.options });
  }
  const r = requirement(keys);
  return r !== null && p.input.equivalence.satisfiesRequirement(r) ? [hard(r)] : null;
}
const agrees = (a: SortRequirement, b: SortRequirement): boolean => a.expr.equals(b.expr) && (b.options === null || (a.options !== null && a.options.descending === b.options.descending && a.options.nullsFirst === b.options.nullsFirst));
const contradicts = (wanted: Requirement, p: ExecutionPlan): boolean => p.inputOrdering().some((o) => o !== null && o.alternatives[0]!.every((k, i) => wanted[i] === undefined || !agrees(k, wanted[i]!)));

/** The side of a join that the wanted keys come from, and the keys as columns of that side or its equals. */
function sideOf(eq: EquivalenceProperties, keys: Ordering, type: JoinType, left: number): { readonly side: 'left' | 'right'; readonly keys: PhysicalSortKey[] } | null {
  if (type.endsWith('Semi') || type.endsWith('Anti')) return keys.every((k) => k.expr.kind === 'column') ? { side: type.startsWith('Left') ? 'left' : 'right', keys: [...keys] } : null;
  const sides: { left: PhysicalSortKey[] | null; right: PhysicalSortKey[] | null } = { left: [], right: [] };
  for (const k of keys) {
    if (k.expr.kind !== 'column') return null;
    const own = k.expr.index < left ? 'left' : 'right', other = own === 'left' ? 'right' : 'left';
    const equal = eq.group.classOf(k.expr), twin = equal === null ? undefined : [...equal.exprs.values()].find((e) => e.kind === 'column' && (e.index < left) === (other === 'left'));
    sides[own]?.push(k);
    if (twin === undefined) sides[other] = null; else sides[other]?.push(k.withExpr(twin));
    if (sides.left === null && sides.right === null) return null;
  }
  return sides.left !== null ? { side: 'left', keys: sides.left } : { side: 'right', keys: sides.right! };
}
const shifted = (keys: Ordering, by: number): Ordering => keys.map((k) => k.withExpr(reindex(k.expr, (i) => i + by)));
/** Order of a join's output for given orders of its inputs. */
function joinOrder(l: Ordering | null, r: Ordering | null, type: JoinType, left: number, keeps: readonly boolean[], probe: 'left' | 'right'): Ordering | null {
  const both = type === 'Inner' || type === 'Left' || type === 'Full' || type === 'Right';
  if (keeps[0]!) return type === 'Inner' && probe === 'left' && r !== null ? ordering([...l ?? [], ...shifted(r, left)]) : l;
  if (!keeps[1]!) return null;
  if (r === null) return type === 'Inner' && probe === 'right' ? l : null;
  const s = both ? shifted(r, left) : r;
  return type === 'Inner' && probe === 'right' ? ordering([...s, ...l ?? []]) : s;
}
function belowMergeJoin(p: SortMergeJoinExec, first: Requirement): Orders | null {
  const left = p.left.schema.fields.length, from = sideOf(p.equivalence, orderingOf(first), p.type, left);
  if (from === null) return null;
  const isLeft = from.side === 'left', input = isLeft ? p.left : p.right, own = p.inputOrdering(), needed = own[isLeft ? 0 : 1] ?? null;
  const keys = isLeft ? from.keys : shifted(from.keys, -(p.schema.fields.length - p.right.schema.fields.length)), eq = input.equivalence.clone();
  eq.reorder(keys);
  if (needed === null || !eq.satisfiesRequirement(needed.alternatives[0]!)) return null;
  const o = ordering(keys), after = joinOrder(isLeft ? o : p.left.ordering, isLeft ? p.right.ordering : o, p.type, left, p.maintainsOrder(), SortMergeJoinExec.probeSide(p.type)), out = p.equivalence.clone();
  if (after !== null) out.reorder(after);
  if (!out.satisfiesRequirement(first)) return null;
  const mine = o === null ? null : hardRequirement(o);
  return isLeft ? [mine, own[1] ?? null] : [own[0] ?? null, mine];
}
function belowHashJoin(p: HashJoinExec, first: Requirement): Orders | null {
  if (!p.maintainsOrder()[1]!) return null;
  const columns = p.columns, { fields } = p.right.schema;
  if (first.some((k) => columnsOf(k.expr).some((c) => columns[c.index]?.side !== 'right'))) return null;
  return [null, hardOrNull(first.map((k) => ({ expr: mapUp(k.expr, (x) => { if (x.kind !== 'column') return x; const { index } = columns[x.index]!; return new Column(fields[index]!.name, index); }), options: k.options })))];
}
/** Operators this rule knows nothing about, going by what they say about themselves. */
function belowOther(p: ExecutionPlan, first: Requirement, keeps: readonly boolean[]): Orders | null {
  const at = keeps.indexOf(true), widths = p.children.map((c) => c.schema.fields.length), from = widths.slice(0, at).reduce((a, b) => a + b, 0);
  const { fields } = p.children[at]!.schema, keys: SortRequirement[] = [];
  for (const k of first) {
    if (k.expr.kind !== 'column' || k.expr.index < from || k.expr.index >= from + fields.length) return null;
    keys.push({ expr: new Column(fields[k.expr.index - from]!.name, k.expr.index - from), options: k.options });
  }
  const orders = keeps.map((k) => (k ? hardOrNull(keys) : null));
  return worksWith(p, orders, first) ? orders : null;
}
/** Whether the plan accepts sorted inputs and then has the wanted order. */
function worksWith(p: ExecutionPlan, orders: Orders, wanted: Requirement): boolean {
  const only = p.children.length === 1 && orders[0] !== null ? p.children[0]! : null;
  if (p.fetch !== null && !(only instanceof SortExec)) return false;
  const sorted: ExecutionPlan[] = [];
  for (const [i, c] of p.children.entries()) {
    const r = orders[i]?.alternatives[0];
    if (r === undefined) { sorted.push(c); continue; }
    if (r.some((k) => columnsOf(k.expr).some((x) => x.index >= c.schema.fields.length))) return false;
    const o = orderingOf(r);
    if (p.fetch !== null && only instanceof SortExec) {
      const eq = c.equivalence.clone();
      eq.clearOrderings();
      eq.addOrdering(o);
      if (!eq.satisfies(only.keys)) return false;
    }
    if (c.isUnbounded && !c.equivalence.satisfiesRequirement(r)) return false;
    sorted.push(new SortExec(o, c, { preserve: true }));
  }
  const meets = (x: ExecutionPlan, inputs: readonly ExecutionPlan[]): boolean => x.inputOrdering().every((o, i) => o === null || inputs[i]!.equivalence.satisfiesRequirement(o.alternatives[0]!));
  if (!meets(p, sorted)) return false;
  const probe = p.withChildren(sorted), d = probe.inputDistribution();
  return meets(probe, probe.children) && probe.children.every((c, i) => inputSatisfies(d, i, c, true)) && partitionedAlike(d, probe.children) && probe.equivalence.satisfiesRequirement(wanted);
}
export const pushDownSorts = (p: ExecutionPlan): ExecutionPlan => start(PlanNode.of(p, nothing)).down(step).plan;
