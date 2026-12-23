/* What a physical optimizer rule looks like. */
import type { Config } from '../../session/config.ts';
import type { ExecutionPlan } from '../plan.ts';
import type { StatisticsOf } from '../statistics.ts';

export interface PhysicalContext {
  readonly config: Config;
  /** Statistics of plans, with the session's own providers taken into account. */
  readonly statistics: StatisticsOf;
}
export interface PhysicalRule {
  /** As shown by EXPLAIN VERBOSE. */
  readonly name: string;
  /** Returns the same object when nothing changes. */
  optimize(plan: ExecutionPlan, ctx: PhysicalContext): ExecutionPlan;
}
