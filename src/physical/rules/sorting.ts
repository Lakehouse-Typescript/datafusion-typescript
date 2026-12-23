// Ported from Apache DataFusion's physical-optimizer/ensure_requirements/enforce_sorting (Apache-2.0).
/* Adds sorts where an order is needed, removes those that are not, and sorts partitions in parallel. */
import { GlobalLimitExec, LocalLimitExec } from '../../exec/limit.ts';
import { SortPreservingMergeExec } from '../../exec/merge.ts';
import { CoalescePartitionsExec, RepartitionExec } from '../../exec/partition.ts';
import { OutputRequirementExec } from '../../exec/requirement.ts';
import { PartialSortExec, SortExec } from '../../exec/sort.ts';
import type { Config } from '../../session/config.ts';
import { type Ordering, type Requirement, ordering, orderingOf, requirementOf } from '../equivalence.ts';
import { type Distribution, partitioningEquals } from '../partitioning.ts';
import type { ExecutionPlan } from '../plan.ts';
import { limitNode } from './row-bound.ts';
import { PlanNode } from './tree.ts';
import { isWindow, refitWindow, sortedWindow } from './windows.ts';

/** The order to sort by: what is constant needs no sorting. */
function sortKeys(p: ExecutionPlan, r: Requirement, keepPerPartition: boolean): Ordering | null {
  const keys = r.filter((k) => { const c = p.equivalence.constantOf(k.expr); return c === null || (c === 'perPartition' && keepPerPartition); });
  return keys.length === 0 ? null : orderingOf(keys);
}
export function sortAbove<T>(n: PlanNode<T>, r: Requirement, fetch: number | null, data: () => T): PlanNode<T> {
  const preserve = n.plan.partitioning.count > 1, keys = sortKeys(n.plan, r, preserve && fetch !== null);
  return keys === null ? n : new PlanNode(new SortExec(keys, n.plan, { fetch, preserve }), data(), [n]);
}
/** Sorts each partition, and merges them if one is wanted. */
export function sortForDistribution<T>(n: PlanNode<T>, r: Requirement, fetch: number | null, wanted: Distribution, data: () => T): PlanNode<T> {
  const preserve = n.plan.partitioning.count > 1, merge = wanted === 'single' && preserve, keys = sortKeys(n.plan, r, preserve && (fetch !== null || merge));
  if (keys === null) return n;
  const sorted = new PlanNode(new SortExec(keys, n.plan, { fetch, preserve }), data(), [n]);
  return merge ? new PlanNode(new SortPreservingMergeExec(keys, sorted.plan, fetch), data(), [sorted]) : sorted;
}
export const sortUnlessSorted = <T>(n: PlanNode<T>, r: Requirement, fetch: number | null, data: () => T): PlanNode<T> => (n.plan.equivalence.satisfiesRequirement(r) ? n : sortAbove(n, r, fetch, data));

/** `data`: a sort is below, and the order it makes reaches this operator. */
type Sorted = PlanNode<boolean>;
const NO = (): boolean => false;
function markSorts(n: Sorted, data: boolean): Sorted {
  for (const c of n.children) {
    const p = c.plan;
    if (p instanceof SortExec) c.data = true;
    else if (p instanceof GlobalLimitExec || p instanceof LocalLimitExec || p.fetch !== null) c.data = false;
    else {
      const orders = p.inputOrdering(), below = c.children.some((g) => g.data);
      c.data = below && p.maintainsOrder().some((keeps, i) => (keeps && orders[i] === null) || p instanceof SortPreservingMergeExec);
    }
  }
  n.data = data;
  return n;
}
/** A sort whose input is sorted already becomes a merge, a limit or nothing. */
function dropDoneSort(n: Sorted): Sorted | null {
  const s = n.plan;
  if (!(s instanceof SortExec)) return null;
  const { input } = s;
  if (s.ordering !== null && !input.equivalence.satisfies(s.ordering)) return null;
  if (!s.preserve && input.partitioning.count > 1) n.plan = new SortPreservingMergeExec(s.keys, input, s.fetch);
  else { n.children = n.children[0]!.children; n.plan = s.fetch === null ? input : limitNode(input, { skip: 0, fetch: s.fetch }); }
  for (const c of n.children) c.data = false;
  n.data = false;
  return n;
}
export function ensureSorting(n: Sorted): Sorted {
  markSorts(n, false);
  if (n.children.length === 0) return n;
  const done = dropDoneSort(n);
  if (done !== null) return done;
  const p = n.plan, orders = p.inputOrdering(), keeps = p.maintainsOrder();
  const trim = (c: Sorted, i: number): Sorted => { if (c.data) c = removeSort(c, p.inputDistribution().each[i] === 'single'); c.data = false; return c; };
  n.children = n.children.map((c, i) => {
    const r = orders[i]?.alternatives[0];
    if (r === undefined) return keeps[i]! ? c : trim(c, i);
    if (c.plan.equivalence.satisfiesRequirement(r)) return c;
    return markSorts(sortAbove(trim(c, i), r, p instanceof OutputRequirementExec ? p.fetch : null, NO), true);
  });
  n.refresh();
  const first = n.children[0]!;
  if (isWindow(n.plan) && first.data) return adjustWindow(n);
  if (n.plan instanceof SortPreservingMergeExec && first.plan.partitioning.count <= 1) return n.plan.fetch === null ? first : new PlanNode<boolean>(new LocalLimitExec(first.plan, n.plan.fetch), false, [first]);
  return markSorts(n, false);
}
/** Tries whether a window can do without the sort below it, or with another kind of evaluation. */
function adjustWindow(n: Sorted): Sorted {
  const w = n.plan;
  let child = removeSort(n.children[0]!, w.inputDistribution().each[0] === 'single');
  const other = refitWindow(w, child.plan);
  if (other === null) {
    const r = w.inputOrdering()[0]?.alternatives[0];
    if (r !== undefined) child = sortAbove(child, r, null, NO);
  }
  return new PlanNode<boolean>(other ?? sortedWindow(w, child.plan), false, [child]);
}
/** Takes out the sorts whose order reaches this operator. */
function removeSort(n: Sorted, single: boolean): Sorted {
  if (n.plan instanceof SortExec) { if (n.plan.fetch === null) n = n.children[0]!; }
  else {
    const { each } = n.plan.inputDistribution();
    let any = false;
    n.children = n.children.map((c, i) => { if (!c.data) return c; any = true; return removeSort(c, each[i] === 'single'); });
    n.refresh();
    if (any || n.children.length === 0) markSorts(n, false);
    if (n.plan instanceof SortPreservingMergeExec) { n.plan = n.plan.children[0]!; n.children = n.children[0]!.children; }
    else if (n.plan instanceof RepartitionExec) n.plan = new RepartitionExec(n.children[0]!.plan, n.plan.to);
  }
  if (!single || n.plan.partitioning.count <= 1) return n;
  const p = n.plan;
  return markSorts(new PlanNode<boolean>(p.ordering === null ? new CoalescePartitionsExec(p) : new SortPreservingMergeExec(p.ordering, p, p.fetch), false, [n]), false);
}

/** `data`: partitions are merged below without a need for it. */
export function parallelizeSorts(n: PlanNode<boolean>): PlanNode<boolean> {
  const p = n.plan, { each } = p.inputDistribution();
  n.data = n.children.length > 0 && (p instanceof CoalescePartitionsExec ? p.fetch === null : n.children.some((c, i) => c.data && each[i] !== 'single'));
  if (n.children.length === 0 || !n.children[0]!.data) return n;
  if ((p instanceof SortExec || p instanceof SortPreservingMergeExec) && p.partitioning.count <= 1) {
    const below = sortUnlessSorted(removeMerge(n, true).children[0]!, requirementOf(p.keys), p.fetch, NO);
    return new PlanNode<boolean>(new SortPreservingMergeExec(p.keys, below.plan, p.fetch), false, [below]);
  }
  if (!(p instanceof CoalescePartitionsExec)) return n;
  const below = removeMerge(n, true).children[0]!;
  return new PlanNode<boolean>(new CoalescePartitionsExec(below.plan, p.fetch), false, [below]);
}
function removeMerge(n: PlanNode<boolean>, top: boolean): PlanNode<boolean> {
  const p = n.plan, { each } = p.inputDistribution(), may = (i: number): boolean => top || each[i] !== 'single', first = n.children[0];
  if (first !== undefined && first.plan instanceof CoalescePartitionsExec && first.plan.fetch === null && may(0)) {
    let below = first.children[0]!;
    while (p instanceof RepartitionExec && below.plan instanceof RepartitionExec && partitioningEquals(below.plan.partitioning, p.partitioning)) below = below.children[0]!;
    n.children[0] = below;
  } else n.children = n.children.map((c, i) => (c.data && may(i) ? removeMerge(c, false) : c));
  const now = n.refresh().plan;
  if (!(now instanceof RepartitionExec)) return n;
  const have = now.input.partitioning;
  return partitioningEquals(have, now.to) || (now.to.kind === 'roundRobin' && now.to.count === have.count) ? n.children[0]! : n;
}

/** `data`: below, an order gets lost that could be kept. */
type Ordered = PlanNode<boolean>;
const mixesPartitions = (p: ExecutionPlan): boolean => p instanceof CoalescePartitionsExec || p instanceof RepartitionExec;
function markOrders(n: Ordered): void {
  for (const c of n.children) {
    const p = c.plan, keeps = p.maintainsOrder(), look = (i: number): boolean => keeps[i]! || mixesPartitions(p);
    c.children.forEach((g, i) => { g.data &&= look(i); });
    if (p.children.length === 0 || (p instanceof CoalescePartitionsExec && p.fetch !== null)) c.data = false;
    else c.data = (!c.children[0]!.data && ((p instanceof RepartitionExec && !keeps[0]!) || (p instanceof CoalescePartitionsExec && p.input.ordering !== null))) || c.children.some((g, i) => g.data && look(i));
  }
  n.data = false;
}
function keepOrder(n: Ordered, repartitions: boolean, merges: boolean, fetch: number | null): Ordered {
  if (n.plan instanceof CoalescePartitionsExec && n.plan.fetch !== null) { n.data = false; return n; }
  n.children = n.children.map((c) => (c.data ? keepOrder(c, repartitions, merges, fetch) : c));
  n.data = false;
  const p = n.plan, first = n.children[0];
  if (p instanceof RepartitionExec && !p.maintainsOrder()[0]! && repartitions) { n.plan = new RepartitionExec(first!.plan, p.to, true); first!.data = true; return n; }
  const o = first?.plan.ordering ?? null;
  if (p instanceof CoalescePartitionsExec && merges && o !== null) { n.plan = new SortPreservingMergeExec(o, first!.plan, fetch); first!.data = true; return n; }
  return n.refresh();
}
function breakOrder(n: Ordered): Ordered {
  const p = n.plan, keeps = p.maintainsOrder(), orders = p.inputOrdering();
  n.children = n.children.map((c, i) => {
    if (!keeps[i]!) return c;
    const r = orders[i]?.alternatives[0];
    return !(p instanceof SortPreservingMergeExec) && r !== undefined && c.plan.equivalence.satisfiesRequirement(r) ? c : breakOrder(c);
  });
  n.data = false;
  const first = n.children[0];
  if (p instanceof RepartitionExec && keeps[0]!) n.plan = new RepartitionExec(first!.plan, p.to);
  else if (p instanceof SortPreservingMergeExec) n.plan = new CoalescePartitionsExec(first!.plan, p.fetch);
  else return n.refresh();
  first!.data = false;
  return n;
}
/** Drops a sort if keeping an order that exists below gives the same rows for less. */
export function keepOrders(n: Ordered, config: Config): Ordered {
  markOrders(n);
  const p = n.plan;
  if (!(p instanceof SortExec) || !n.children[0]!.data) return n;
  const prefer = config.bool('optimizer.prefer_existing_sort') || (p.isUnbounded && p.properties.emission === 'final');
  const other = keepOrder(n.children[0]!, prefer, true, p.fetch);
  if (p.ordering !== null && !other.plan.equivalence.satisfies(p.ordering)) {
    const back = breakOrder(other);
    back.data = false;
    n.children = [back];
    return n;
  }
  for (const c of other.children) c.data = false;
  return other;
}
/** Sorts endless input in parts, where it comes with a prefix of the order. */
export function usePartialSort(p: ExecutionPlan): ExecutionPlan {
  if (!(p instanceof SortExec) || !p.input.isUnbounded) return p;
  let n = 0;
  while (n < p.keys.length && p.input.equivalence.satisfies(ordering(p.keys.slice(0, n + 1))!)) n++;
  return n > 0 ? new PartialSortExec(p.keys, p.input, n, { preserve: p.preserve, fetch: p.fetch }) : p;
}
