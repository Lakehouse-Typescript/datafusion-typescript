/* Entry points of the optimizer. */
import type { LogicalPlan } from '../logical/plan.ts';
import { Config } from '../session/config.ts';
import type { SessionState } from '../session/state.ts';
import { analyze } from './analyzer.ts';
import { createContext } from './context.ts';
import { resolveLambdaVariables } from './lambda-variables.ts';
import { optimize } from './optimizer.ts';
import { analyzerRules, optimizerRules } from './rules.ts';
import { typeCoercion } from './type-coercion.ts';

export interface OptimizeOptions {
  /** For a plan that is kept and run later, as PREPARE does: `now()` stays a call, and types stay open until parameters are known. */
  readonly keepNow?: boolean;
  /** The plan went through `analyzePlan` already. */
  readonly analyzed?: boolean;
  /** Called after each rule with the plan it left, which is the same object if the rule changed nothing. */
  observe?(phase: 'analyze' | 'optimize', rule: string, plan: LogicalPlan): void;
}
/** Resolves the types of a plan, as every plan needs before it can run. */
export function analyzePlan(plan: LogicalPlan, state: SessionState, { observe }: OptimizeOptions = {}): LogicalPlan {
  return analyze(plan, analyzerRules, createContext(state), observe && ((rule, p) => { if (rule !== resolveLambdaVariables.name) observe('analyze', rule, p); }));
}
/** Makes a plan ready to run and as cheap as possible. */
export function optimizePlan(plan: LogicalPlan, state: SessionState, options: OptimizeOptions = {}): LogicalPlan {
  const { keepNow = false, analyzed = false, observe } = options;
  return optimize(keepNow || analyzed ? plan : analyzePlan(plan, state, options), optimizerRules, createContext(state, !keepNow), observe && ((rule, p) => observe('optimize', rule, p)));
}
/** Inserts the casts a view needs. Settings of the session do not matter, because the view outlives them. */
export const coerceTypes = (plan: LogicalPlan, state: SessionState): LogicalPlan => analyze(plan, [typeCoercion], { ...createContext(state), config: new Config() });
