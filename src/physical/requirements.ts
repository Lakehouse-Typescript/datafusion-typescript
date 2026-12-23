// Ported from Apache DataFusion's physical-plan/distribution_requirements.rs (Apache-2.0).
/* Whether the inputs of an operator have the partitioning and order it asks for. */
import { internalErr, planErr } from '../util/errors.ts';
import { requirementText, orderingText } from './equivalence.ts';
import { sameOptions } from './order.ts';
import { type InputDistributions, type Partitioning, distributionText, sameSplits, satisfaction } from './partitioning.ts';
import { type ExecutionPlan, planText } from './plan.ts';

export const inputSatisfies = (d: InputDistributions, i: number, child: ExecutionPlan, allowSubset = false): boolean => satisfaction(child.partitioning, d.each[i]!, child.equivalence, allowSubset) !== 'no';

/** Whether two inputs put equal keys into partitions with the same number. */
function alike(a: Partitioning, b: Partitioning): boolean {
  if (a.count !== b.count) return false;
  if (a.count === 1 || (a.kind === 'hash' && b.kind === 'hash')) return true;
  return a.kind === 'range' && b.kind === 'range' && sameSplits(a.splits, b.splits) && a.ordering.length === b.ordering.length && a.ordering.every((k, i) => sameOptions(k, b.ordering[i]!));
}
/** Whether inputs that must be partitioned alike are. True for plans that do not ask for that. */
export const partitionedAlike = (d: InputDistributions, children: readonly ExecutionPlan[]): boolean => d.together !== true || children.every((c, i) => inputSatisfies(d, i, c) && (i === 0 || alike(children[0]!.partitioning, c.partitioning)));

/** Throws if an input lacks the order or partitioning that the plan depends on. `accepts` may allow a partitioning the plan can use anyway. */
export function checkRequirements(p: ExecutionPlan, accepts: (child: ExecutionPlan) => boolean): void {
  const d = p.inputDistribution(), orders = p.inputOrdering();
  const lines = (): string => `[${planText(p).trimEnd().split('\n').map((l) => JSON.stringify(l)).join(', ')}]`;
  p.children.forEach((child, i) => {
    const r = orders[i]?.alternatives[0];
    if (r !== undefined && !child.equivalence.satisfiesRequirement(r)) throw planErr(`Plan: ${lines()} does not satisfy order requirements: ${requirementText(r)}. Child-${i} order: [${child.equivalence.orderings.map((o) => `[${orderingText(o)}]`).join(', ')}]`);
    if (!inputSatisfies(d, i, child, true) && !accepts(child)) throw planErr(`Plan: ${lines()} does not satisfy distribution requirements: ${distributionText(d.each[i]!)}. Child-${i} output partitioning: ${child.partitioning}`);
  });
  if (!partitionedAlike(d, p.children)) throw internalErr(`${p.name} requires children [${p.children.map((_, i) => i).join(', ')}] to be co-partitioned`);
}
/** Whether every operator of a plan gets what it asks for. */
export function requirementsHold(p: ExecutionPlan, accepts: (plan: ExecutionPlan, child: ExecutionPlan) => boolean): boolean {
  try { checkRequirements(p, (c) => accepts(p, c)); } catch { return false; }
  return p.children.every((c) => requirementsHold(c, accepts));
}
