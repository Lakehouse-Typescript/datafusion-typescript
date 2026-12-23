// Ported from Apache DataFusion's physical-optimizer/limited_distinct_aggregation.rs (Apache-2.0).
/* Lets DISTINCT below a limit stop once it has found enough groups. */
import { AggregateExec } from '../../exec/aggregate.ts';
import { GlobalLimitExec, LocalLimitExec } from '../../exec/limit.ts';
import { type ExecutionPlan, transformDown } from '../plan.ts';
import type { PhysicalRule } from './rule.ts';

function limitGroups(p: ExecutionPlan): ExecutionPlan {
  const limit = p instanceof LocalLimitExec ? p.fetch : p instanceof GlobalLimitExec && p.fetch !== null ? p.skip + p.fetch : null, top = p.children[0];
  if (limit === null || p.ordering !== null || !(top instanceof AggregateExec) || !(top.input instanceof AggregateExec) || !top.completes(top.input)) return p;
  const final = top.withDistinctLimit(limit), partial = top.input.withDistinctLimit(limit);
  return final === null || partial === null || (final === top && partial === top.input) ? p : p.withChildren([final.withChildren([partial])]);
}
export const limitedDistinctAggregation: PhysicalRule = {
  name: 'LimitedDistinctAggregation',
  optimize: (plan, { config }) => (config.bool('optimizer.enable_distinct_aggregation_soft_limit') ? transformDown(plan, limitGroups) : plan),
};
