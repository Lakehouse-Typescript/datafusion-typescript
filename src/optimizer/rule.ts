/* What optimizer rules are and how they are applied to a plan. */
import type { Scalar } from '../arrow/vector.ts';
import type { FunctionRegistry } from '../functions/registry.ts';
import type { FunctionSession, SimplifyInfo } from '../functions/types.ts';
import type { Expr } from '../logical/expr.ts';
import { type LogicalPlan, mapInputs, mapPlanExprs, mapSubqueries, planSome, recompute, samePlan, subqueriesOf } from '../logical/plan.ts';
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
  /** Makes `alias` count on from a number that is in use. */
  reserveAlias(n: number): void;
  /** Value of an expression that reads no column. Throws what evaluating it throws. */
  evaluate(e: Expr): Scalar;
  /** Types for `simplify` of functions. */
  info(s: DFSchema): SimplifyInfo;
}
/**
 * A rewritten node whose inputs are not to be visited. This holds only in plans that have subqueries inside
 * expressions; in others the inputs are visited all the same, as in DataFusion.
 */
export interface Done { readonly done: LogicalPlan }
export const done = (plan: LogicalPlan): Done => ({ done: plan });

export interface OptimizerRule {
  readonly name: string;
  /** Which nodes to call `rewrite` for, and when; null for the whole plan at once. */
  readonly order: 'topDown' | 'bottomUp' | null;
  /**
   * Rewrites one node. Return the same object when nothing changes, so that the driver can tell. A top-down rule may
   * return `done(plan)`.
   */
  rewrite(plan: LogicalPlan, ctx: OptimizeContext): LogicalPlan | Done;
}
/**
 * Rewrites the inputs of a node and works its schema out again if an input's changed. In a plan that has subqueries inside expressions
 * the schema stays, as in DataFusion: a key that a rule adds below does not yet help the nodes above.
 */
function rewriteInputs(p: LogicalPlan, f: (p: LogicalPlan) => LogicalPlan, nested: boolean): LogicalPlan {
  const q = mapInputs(p, f);
  if (q === p) return p;
  const old = p.inputs();
  return nested || q.inputs().every((x, i) => x.schema.equals(old[i]!.schema) || samePlan(x, old[i]!)) ? q : recompute(q);
}
/** Applies a rule to every node of a plan, queries inside expressions included. */
export function applyRule(plan: LogicalPlan, rule: OptimizerRule, ctx: OptimizeContext): LogicalPlan {
  const { order } = rule;
  if (order === null) { const r = rule.rewrite(plan, ctx); return 'done' in r ? r.done : r; }
  const nested = hasSubqueries(plan);
  const go = (p: LogicalPlan): LogicalPlan => {
    let q = p;
    if (order === 'topDown') {
      const r = rule.rewrite(p, ctx);
      if (!('done' in r)) q = r; else if (nested) return r.done; else q = r.done;
    }
    if (nested && subqueriesOf(q).length > 0) q = mapPlanExprs(q, (e) => mapSubqueries(e, (s) => s.withPlan(go(s.plan))));
    q = rewriteInputs(q, go, nested);
    if (order === 'topDown') return q;
    const r = rule.rewrite(q, ctx);
    return 'done' in r ? r.done : r;
  };
  return go(plan);
}
export const hasSubqueries = (p: LogicalPlan): boolean => planSome(p, (x) => subqueriesOf(x).length > 0);
