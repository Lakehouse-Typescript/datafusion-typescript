/* What optimizer rules are and how they are applied to a plan. */
import type { Scalar } from '../arrow/vector.ts';
import type { FunctionRegistry } from '../functions/registry.ts';
import type { FunctionSession, SimplifyInfo } from '../functions/types.ts';
import type { Expr } from '../logical/expr.ts';
import { type LogicalPlan, mapInputs, mapPlanExprs, mapSubqueries, planSome, subqueriesOf } from '../logical/plan.ts';
import type { DFSchema } from '../logical/schema.ts';
import type { Config } from '../session/config.ts';

/** What rules can use besides the plan. */
export interface OptimizeContext {
  readonly config: Config;
  readonly functions: FunctionRegistry;
  readonly session: FunctionSession;
  /** False for plans that are kept and run later: `now()` must then stay a call. */
  readonly foldNow: boolean;
  /** A new name such as `__scalar_sq_1`. */
  alias(prefix: string): string;
  /** Value of an expression that reads no column. Throws what evaluating it throws. */
  evaluate(e: Expr): Scalar;
  /** Types for `simplify` of functions. */
  info(s: DFSchema): SimplifyInfo;
}
/** A rewritten node whose inputs the rule has already dealt with. */
export interface Done { readonly done: LogicalPlan }
export const done = (plan: LogicalPlan): Done => ({ done: plan });

export interface OptimizerRule {
  readonly name: string;
  /** Which nodes to call `rewrite` for, and when; null for the whole plan at once. */
  readonly order: 'topDown' | 'bottomUp' | null;
  /**
   * Rewrites one node. Return the same object when nothing changes, so that the driver can tell. A top-down rule may
   * return `done(plan)` to keep the driver away from the inputs.
   */
  rewrite(plan: LogicalPlan, ctx: OptimizeContext): LogicalPlan | Done;
}
/** Applies a rule to every node of a plan, queries inside expressions included. */
export function applyRule(plan: LogicalPlan, rule: OptimizerRule, ctx: OptimizeContext): LogicalPlan {
  const { order } = rule;
  if (order === null) { const r = rule.rewrite(plan, ctx); return 'done' in r ? r.done : r; }
  const go = (p: LogicalPlan): LogicalPlan => {
    let q = p;
    if (order === 'topDown') {
      const r = rule.rewrite(p, ctx);
      if ('done' in r) return r.done;
      q = r;
    }
    if (subqueriesOf(q).length > 0) q = mapPlanExprs(q, (e) => mapSubqueries(e, (s) => s.withPlan(go(s.plan))));
    q = mapInputs(q, go);
    if (order === 'topDown') return q;
    const r = rule.rewrite(q, ctx);
    return 'done' in r ? r.done : r;
  };
  return go(plan);
}
export const hasSubqueries = (p: LogicalPlan): boolean => planSome(p, (x) => subqueriesOf(x).length > 0);
