import { checkExecutable } from '../logical/invariants.ts';
import type { LogicalPlan } from '../logical/plan.ts';
import { DataFusionError } from '../util/errors.ts';
import type { OptimizeContext } from './rule.ts';

/** A step every plan must go through before it can run. */
export interface AnalyzerRule { readonly name: string; analyze(plan: LogicalPlan, ctx: OptimizeContext): LogicalPlan }
export const during = <T>(what: string, f: () => T): T => { try { return f(); } catch (e) { throw e instanceof DataFusionError ? e.context(what) : e; } };

export function analyze(plan: LogicalPlan, rules: readonly AnalyzerRule[], ctx: OptimizeContext, observe?: (rule: string, plan: LogicalPlan) => void): LogicalPlan {
  during('Invalid input plan passed to Analyzer', () => plan.schema.checkNames());
  let p = plan;
  for (const r of rules) { p = during(r.name, () => r.analyze(p, ctx)); observe?.(r.name, p); }
  during('Invalid (non-executable) plan after Analyzer', () => checkExecutable(p));
  return p;
}
