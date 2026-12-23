// Ported from Apache DataFusion's physical-optimizer/ensure_requirements/enforce_distribution.rs (Apache-2.0).
/* Adds the repartitioning and merging that operators need, and spreads work over partitions where that helps. */
import { AggregateExec } from '../../exec/aggregate.ts';
import { HashJoinExec } from '../../exec/join-hash.ts';
import { SortPreservingMergeExec } from '../../exec/merge.ts';
import { CoalescePartitionsExec, RepartitionExec } from '../../exec/partition.ts';
import { OutputRequirementExec } from '../../exec/requirement.ts';
import { SortExec } from '../../exec/sort.ts';
import { SortMergeJoinExec } from '../../exec/join-merge.ts';
import { InterleaveExec, UnionExec, canInterleave } from '../../exec/union.ts';
import { GROUPING_ID } from '../../logical/plan.ts';
import { internalErr } from '../../util/errors.ts';
import type { OrderingRequirements } from '../equivalence.ts';
import { Column } from '../expr.ts';
import { type Distribution, type Partitioning, RoundRobin, adaptPartitioning, createPartitioning, satisfaction } from '../partitioning.ts';
import { type ExecutionPlan, transformDown } from '../plan.ts';
import { inputSatisfies, partitionedAlike } from '../requirements.ts';
import type { StatisticsOf } from '../statistics.ts';
import { reorderToRanges } from './join-keys.ts';
import type { PhysicalContext } from './rule.ts';
import { sortUnlessSorted } from './sorting.ts';
import { PlanNode } from './tree.ts';
import { refitWindow } from './windows.ts';

/** `data` tells whether something below changed how rows are spread, so that keeping their order has a price. */
type Dist = PlanNode<boolean>;

export const interleaveToUnion = (p: ExecutionPlan): ExecutionPlan => transformDown(p, (x) => (x instanceof InterleaveExec ? UnionExec.of(x.children) : x));

function markChildren(n: Dist): void {
  for (const c of n.children) {
    const p = c.plan;
    if (p instanceof RepartitionExec) c.data = p.to.kind !== 'unknown';
    else {
      const each = p.inputDistribution().each;
      c.data = p instanceof SortPreservingMergeExec || p instanceof CoalescePartitionsExec || c.children.length === 0 || c.children[0]!.data || c.children.some((g, i) => g.data && each[i] === 'unspecified');
    }
  }
  n.data = false;
}
const isDistChange = (p: ExecutionPlan): boolean => p.fetch === null && (p instanceof RepartitionExec || p instanceof CoalescePartitionsExec || p instanceof SortPreservingMergeExec);
const repartition = (c: Dist, to: Partitioning): Dist => new PlanNode(new RepartitionExec(c.plan, to, true), true, [c]);
function mergeOnTop(c: Dist): Dist {
  if (c.plan.partitioning.count <= 1) return c;
  const o = c.plan.ordering;
  return new PlanNode<boolean>(o === null ? new CoalescePartitionsExec(c.plan) : new SortPreservingMergeExec(o, c.plan), true, [c]);
}
/** Replaces merges and repartitions that keep the order by cheaper ones that do not. */
export function dropOrderKeeping(n: Dist): Dist {
  n.children = n.children.map((c) => (c.data ? dropOrderKeeping(c) : c));
  const { plan } = n, child = n.children[0]?.plan;
  if (plan instanceof SortPreservingMergeExec) {
    n.plan = new CoalescePartitionsExec(child!);
    return plan.fetch === null ? n : new PlanNode<boolean>(new SortExec(plan.keys, n.plan, { fetch: plan.fetch }), false, [n]);
  }
  if (plan instanceof RepartitionExec && plan.keepsOrder) { n.plan = new RepartitionExec(child!, plan.to); return n; }
  return n.refresh();
}
/** Whether the parent can only stream if its input keeps this order. */
function orderLetsStream(parent: ExecutionPlan, child: ExecutionPlan): boolean {
  if (parent.children.length !== 1 || !parent.maintainsOrder()[0]!) return false;
  return parent.rebuild([child]).properties.emission !== 'final' && parent.rebuild([new CoalescePartitionsExec(child)]).properties.emission === 'final';
}

interface Need { readonly distribution: Distribution; readonly spreads: boolean; readonly large: boolean; readonly byKeys: boolean }
/** What each input should get, going by what it has and how large it is. */
function needsOf(p: ExecutionPlan, batch: number, estimates: boolean, of: StatisticsOf): Need[] {
  const { each } = p.inputDistribution(), benefits = p.benefitsFromPartitioning();
  let align = false;
  const list = p.children.map((c, i) => {
    const { rows } = of(c), spreads = benefits[i]!, distribution = each[i]!, keyed = typeof distribution === 'object';
    const large = rows === null || (!rows.exact && !estimates) || rows.value > batch, several = c.partitioning.count > 1;
    align ||= keyed && (several || (spreads && large));
    return { distribution, spreads, large, keyed, several };
  });
  return list.map(({ keyed, several, ...x }) => ({ ...x, byKeys: keyed && (several || align) }));
}
interface ChildState { node: Dist; readonly order: OrderingRequirements | null; readonly keepsOrder: boolean; readonly need: Distribution }

/** Whether the first of two plans is known to be larger, first by bytes and then by rows. */
function isLarger(a: ExecutionPlan, b: ExecutionPlan, of: StatisticsOf): boolean {
  const x = of(a), y = of(b);
  if (x.bytes !== null && y.bytes !== null && x.bytes.value !== y.bytes.value) return x.bytes.value > y.bytes.value;
  return x.rows !== null && y.rows !== null && x.rows.value > y.rows.value;
}
/** The input whose partitioning the others should follow. */
function leader(children: readonly ChildState[], ok: readonly number[], of: StatisticsOf): number | null {
  if (ok.length < 2) return ok[0] ?? null;
  const native = ok.filter((i) => !(children[i]!.node.plan instanceof RepartitionExec));
  if (native.length === 1) return native[0]!;
  const pool = native.length > 0 ? native : ok, plan = (i: number): ExecutionPlan => children[i]!.node.plan;
  return pool.find((i) => { const s = of(plan(i)); return (s.bytes !== null || s.rows !== null) && pool.every((j) => i === j || isLarger(plan(i), plan(j), of)); }) ?? null;
}
/** Makes inputs that are matched partition by partition agree on how they are split. */
function align(p: ExecutionPlan, children: ChildState[], target: number, of: StatisticsOf): void {
  const d = p.inputDistribution(), done = new Set<number>();
  while (!partitionedAlike(d, children.map((c) => c.node.plan))) {
    const ok = children.flatMap(({ node: { plan } }, i) => (inputSatisfies(d, i, plan) && (plan.partitioning.kind === 'range' || plan.partitioning.kind === 'hash') ? [i] : []));
    let lead = leader(children, ok, of);
    const follow = (i: number): Partitioning | null => adaptPartitioning(children[lead!]!.node.plan.partitioning, children[i]!.need, children[i]!.node.plan.schema);
    if (lead !== null && children.some((_, i) => i !== lead && follow(i) === null)) lead = null;
    let changed = false;
    children.forEach((c, i) => {
      if (done.has(i) || i === lead || typeof c.need !== 'object') return;
      const to = lead === null ? createPartitioning(c.need, target) : follow(i)!, { plan } = c.node, now = plan.partitioning;
      if (to.kind === 'hash' && now.kind === 'hash' ? to.count === now.count && inputSatisfies(d, i, plan) : to.kind === 'range' && now.kind === 'range' && to.sameLayout(now)) return;
      c.node = repartition(plan instanceof RepartitionExec && c.node.children.length > 0 ? c.node.children.at(-1)! : c.node, to);
      done.add(i);
      changed = true;
    });
    if (!changed) throw internalErr(`${p.name} has distribution relationships that could not be enforced`);
  }
}
const isPartial = (p: ExecutionPlan): p is AggregateExec => p instanceof AggregateExec && p.mode === 'Partial';
/** Whether a partial aggregate leaves rows of a group in one partition, so that its input should stay as it is. */
function partialKeepsGroups(p: ExecutionPlan, subset: boolean): boolean {
  if (!isPartial(p)) return false;
  const { groupBy } = p;
  if (groupBy.exprs.length > 0 && !groupBy.hasGroupingSet && satisfaction(p.partitioning, { keys: p.outputGroups() }, p.equivalence, subset) !== 'no') return true;
  return p.keepsGroupsLocal(p.input, subset);
}

export function ensureDistribution(n: Dist, { config, statistics: of }: PhysicalContext): Dist {
  markChildren(n);
  if (n.children.length === 0) return n;
  const target = config.num('execution.target_partitions'), prefersSort = config.bool('optimizer.prefer_existing_sort'), keepFiles = config.num('optimizer.preserve_file_partitions');
  const keepOrder = (n.plan.isUnbounded && n.plan.properties.emission !== 'final') || prefersSort;
  while (isDistChange(n.plan)) n = n.children[0]!;
  const { data } = n, plan = reorderToRanges(refitWindow(n.plan) ?? n.plan);
  const matched = (plan instanceof HashJoinExec && plan.mode === 'Partitioned') || plan instanceof SortMergeJoinExec;
  const orders = plan.inputOrdering(), keeps = plan.maintainsOrder(), dist = plan.inputDistribution();
  const needs = needsOf(plan, config.num('execution.batch_size'), config.bool('execution.use_row_number_estimates_to_optimize_partitioning'), of);
  const states = n.children.map((node, i): ChildState => {
    const { distribution: need, spreads, large, byKeys } = needs[i]!, count = node.plan.partitioning.count;
    const manyFiles = keepFiles > 0 && count >= keepFiles, groupingId = typeof need === 'object' && need.keys.some((e) => e instanceof Column && e.name === GROUPING_ID);
    const subset = (count >= config.num('optimizer.subset_repartition_threshold') || (manyFiles && count < target)) && !matched && !groupingId;
    const roundRobin = config.bool('optimizer.enable_round_robin_repartition') && spreads && large && count < target && !(manyFiles && partialKeepsGroups(plan, subset));
    if (config.bool('optimizer.repartition_file_scans') && large) node.plan = node.plan.repartitioned(target, config) ?? node.plan;
    if (need === 'single') node = mergeOnTop(node);
    else if (need === 'unspecified') { if (roundRobin && node.plan.partitioning.count < target) node = repartition(node, new RoundRobin(target)); }
    else {
      const child = node.plan, now = child.partitioning;
      const satisfied = inputSatisfies(dist, i, child, subset) || (plan instanceof AggregateExec && plan.keepsGroupsLocal(child, subset));
      const spread = !subset && target > now.count && !(manyFiles && !groupingId && satisfied);
      if (byKeys && (!satisfied || spread)) {
        const wider = now.kind === 'range' && satisfied ? now.scale(target) : null;
        node = repartition(node, wider !== null && satisfaction(wider, need, child.equivalence, false) !== 'no' ? wider : createPartitioning(need, target));
      }
    }
    return { node, order: orders[i] ?? null, keepsOrder: keeps[i]!, need };
  });
  align(plan, states, target, of);
  const children = states.map(({ node, order, keepsOrder, need }) => {
    const streams = node.data && orderLetsStream(plan, node.plan);
    if (order !== null) {
      const wanted = order.alternatives[0]!, sorted = node.plan.equivalence.satisfiesRequirement(wanted);
      if ((!sorted || !keepOrder) && !streams && node.data) {
        node = dropOrderKeeping(node);
        if (sorted) node = sortUnlessSorted(node, wanted, plan instanceof OutputRequirementExec ? plan.fetch : null, () => false);
      }
      node.data = false;
    } else if (!keepsOrder ? need === 'unspecified' || !streams : need === 'unspecified' && plan instanceof OutputRequirementExec) node = dropOrderKeeping(node);
    return node;
  });
  const plans = children.map((c) => c.plan);
  return new PlanNode<boolean>(plan instanceof UnionExec && !config.bool('optimizer.prefer_existing_union') && canInterleave(plans) ? new InterleaveExec(plans) : plan.rebuild(plans), data, children);
}
