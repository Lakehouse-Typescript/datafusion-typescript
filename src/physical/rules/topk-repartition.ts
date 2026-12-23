// Ported from Apache DataFusion's physical-optimizer/topk_repartition.rs (Apache-2.0).
/* Finds the first rows once before they are repartitioned, so that fewer have to be. */
import { RepartitionExec } from '../../exec/partition.ts';
import { SortExec } from '../../exec/sort.ts';
import { type ExecutionPlan, transformDown } from '../plan.ts';
import type { PhysicalRule } from './rule.ts';

function limitEarly(p: ExecutionPlan): ExecutionPlan {
  if (!(p instanceof SortExec) || p.fetch === null || !(p.input instanceof RepartitionExec)) return p;
  const { keys, fetch, preserve, input: { to, input } } = p;
  // Partitions are the same before and after as long as they are made from the first sort keys.
  if (to.kind !== 'hash' || to.exprs.length > keys.length || !to.exprs.every((e, i) => e.equals(keys[i]!.expr)) || input instanceof SortExec) return p;
  return new SortExec(keys, new RepartitionExec(new SortExec(keys, input, { fetch, preserve }), to), { fetch, preserve });
}
export const topKRepartition: PhysicalRule = { name: 'TopKRepartition', optimize: (plan, { config }) => (config.bool('optimizer.enable_topk_repartition') ? transformDown(plan, limitEarly) : plan) };
