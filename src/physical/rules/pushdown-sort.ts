// Ported from Apache DataFusion's physical-optimizer/pushdown_sort.rs (Apache-2.0).
/* Lets data sources read in the order that is wanted, so that sorts are not needed or finish early. */
import { BufferExec } from '../../exec/buffer.ts';
import { GlobalLimitExec, LocalLimitExec } from '../../exec/limit.ts';
import { SortPreservingMergeExec } from '../../exec/merge.ts';
import { SortExec } from '../../exec/sort.ts';
import type { ExecutionPlan } from '../plan.ts';
import type { PhysicalRule } from './rule.ts';

/** The new plan, and whether there is nothing left to do below it. */
interface Step { readonly plan: ExecutionPlan; readonly done: boolean }
function readSorted(p: ExecutionPlan, buffer: number): Step {
  const merged = p instanceof SortPreservingMergeExec && p.input instanceof SortExec && p.input.preserve ? p : null, sort = merged === null ? p : merged.input;
  if (!(sort instanceof SortExec)) return { plan: p, done: false };
  const { keys, fetch, preserve } = sort, r = sort.input.sortedBy(keys);
  if (r === null) return { plan: p, done: false };
  if (!r.exact) {
    const again = new SortExec(keys, r.plan, { fetch, preserve });
    if (merged !== null) return { plan: new SortPreservingMergeExec(merged.keys, again, merged.fetch), done: true };
    return preserve && fetch !== null && r.plan.partitioning.count > 1 ? { plan: new SortPreservingMergeExec(keys, again, fetch), done: true } : { plan: again, done: false };
  }
  const limited = fetch === null ? r.plan : r.plan.withFetch(fetch) ?? (merged === null ? new GlobalLimitExec(r.plan, 0, fetch) : new LocalLimitExec(r.plan, fetch));
  // The sort read its whole input before the first row went out. The buffer keeps partitions independent of each other in the same way.
  return { plan: merged === null ? limited : new SortPreservingMergeExec(merged.keys, new BufferExec(limited, buffer), merged.fetch), done: false };
}
function visit(p: ExecutionPlan, buffer: number): ExecutionPlan {
  const { plan, done } = readSorted(p, buffer);
  return done ? plan : plan.rebuild(plan.children.map((c) => visit(c, buffer)));
}
export const pushdownSort: PhysicalRule = {
  name: 'PushdownSort',
  optimize: (plan, { config }) => (config.bool('optimizer.enable_sort_pushdown') ? visit(plan, config.num('execution.sort_pushdown_buffer_capacity')) : plan),
};
