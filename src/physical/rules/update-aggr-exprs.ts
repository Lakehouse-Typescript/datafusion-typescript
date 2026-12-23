// Ported from Apache DataFusion's physical-optimizer/update_aggr_exprs.rs (Apache-2.0).
/* Tells aggregates with ORDER BY whether rows already arrive in that order, or turns them around if they arrive in the reverse one. */
import { AggregateExec, readsState } from '../../exec/aggregate.ts';
import type { AggregateFunctionExpr } from '../aggregate.ts';
import { type EquivalenceProperties, type Ordering, type Requirement, requirement, requirementOf } from '../equivalence.ts';
import { transformUp } from '../plan.ts';
import type { PhysicalRule } from './rule.ts';

function fit(call: AggregateFunctionExpr, prefix: Requirement, eq: EquivalenceProperties): AggregateFunctionExpr {
  const s = call.orderSensitivity, arrives = (o: Ordering): boolean => { const r = requirement([...prefix, ...requirementOf(o)]); return r === null || eq.satisfiesRequirement(r); };
  if (s !== 'soft' && s !== 'beneficial') return call;
  if (arrives(call.orderBy)) return call.withBeneficialOrdering(true) ?? call;
  if (arrives(call.orderBy.map((k) => k.reversed()))) return (call.reverse() ?? call).withBeneficialOrdering(true) ?? call;
  return call.withBeneficialOrdering(false) ?? call;
}
export const optimizeAggregateOrder: PhysicalRule = {
  name: 'OptimizeAggregateOrder',
  optimize: (plan) => transformUp(plan, (p) => {
    if (!(p instanceof AggregateExec) || readsState(p.mode)) return p;
    const { groupBy, input: { equivalence: eq } } = p, keys = groupBy.inputs, prefix = groupBy.hasGroupingSet ? [] : eq.longestPermutation(keys).indices.map((i) => ({ expr: keys[i]!, options: null }));
    const calls = p.aggregates.map((a) => fit(a, prefix, eq));
    return calls.every((c, i) => c === p.aggregates[i]) ? p : p.withAggregates(calls);
  }),
};
