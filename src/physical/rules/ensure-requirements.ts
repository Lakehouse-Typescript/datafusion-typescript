// Ported from Apache DataFusion's physical-optimizer/ensure_requirements/mod.rs (Apache-2.0).
/* Gives every operator input with the partitioning and order it needs, at the lowest cost. */
import type { PhysicalExpr } from '../expr.ts';
import { transformUp } from '../plan.ts';
import { ensureDistribution, interleaveToUnion } from './distribution.ts';
import { reorderToInputs, reorderTopDown } from './join-keys.ts';
import type { PhysicalRule } from './rule.ts';
import { pushDownSorts } from './sort-pushdown.ts';
import { ensureSorting, keepOrders, parallelizeSorts, usePartialSort } from './sorting.ts';
import { PlanNode } from './tree.ts';

const no = (): boolean => false;
export const ensureRequirements: PhysicalRule = {
  name: 'EnsureRequirements',
  optimize(p, ctx) {
    const { config } = ctx;
    p = interleaveToUnion(p);
    p = config.bool('optimizer.top_down_join_key_reordering') ? PlanNode.of(p, (): readonly PhysicalExpr[] => []).down(reorderTopDown).plan : transformUp(p, reorderToInputs);
    p = PlanNode.of(p, no).up((n) => ensureDistribution(n, ctx)).plan;
    p = PlanNode.of(p, no).up(ensureSorting).plan;
    if (config.bool('optimizer.repartition_sorts')) p = PlanNode.of(p, no).up(parallelizeSorts).plan;
    p = PlanNode.of(p, no).up((n) => keepOrders(n, config)).plan;
    return transformUp(pushDownSorts(p), usePartialSort);
  },
};
