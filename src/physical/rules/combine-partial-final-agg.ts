// Ported from Apache DataFusion's physical-optimizer/combine_partial_final_agg.rs (Apache-2.0).
/* Does both steps of an aggregate at once where nothing happens in between. */
import { AggregateExec } from '../../exec/aggregate.ts';
import { transformDown } from '../plan.ts';
import type { PhysicalRule } from './rule.ts';

export const combinePartialFinalAggregate: PhysicalRule = { name: 'CombinePartialFinalAggregate', optimize: (plan) => transformDown(plan, (p) => (p instanceof AggregateExec ? p.combined() ?? p : p)) };
