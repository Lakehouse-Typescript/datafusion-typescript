import type { DFSchema } from '../logical/schema.ts';
import { checkExecutable } from '../logical/invariants.ts';
import type { LogicalPlan } from '../logical/plan.ts';
import { DataFusionError, internalErr } from '../util/errors.ts';
import { during } from './analyzer.ts';
import { type OptimizeContext, type OptimizerRule, applyRule } from './rule.ts';

function sameSchema(p: LogicalPlan, s: DFSchema): void {
  if (!p.schema.equivalent(s)) throw internalErr(`Assertion failed: compatible: Failed due to a difference in schemas: original schema: ${s}, new schema: ${p.schema}`);
}
/** Runs the rules over and over until the plan stops changing or `optimizer.max_passes` is reached. */
export function optimize(plan: LogicalPlan, rules: readonly OptimizerRule[], ctx: OptimizeContext, observe?: (rule: string, plan: LogicalPlan) => void): LogicalPlan {
  during('Invalid input plan before LP Optimizers', () => checkExecutable(plan));
  const { config } = ctx, passes = config.num('optimizer.max_passes'), skip = config.bool('optimizer.skip_failed_rules');
  const seen = new Set([plan.fingerprint()]);
  let p = plan;
  for (let i = 0; i < passes; i++) {
    for (const r of rules) {
      const before = p;
      try {
        p = applyRule(p, r, ctx);
        if (p !== before) during(`Check optimizer-specific invariants after optimizer rule: ${r.name}`, () => sameSchema(p, before.schema));
      } catch (e) {
        if (!(e instanceof DataFusionError)) throw e;
        if (!skip) throw e.context(`Optimizer rule '${r.name}' failed`);
        p = before;
      }
      observe?.(r.name, p);
    }
    const f = p.fingerprint();
    if (seen.has(f)) break;
    seen.add(f);
  }
  during('Check optimizer-specific invariants after all passes', () => sameSchema(p, plan.schema));
  during('Invalid (non-executable) plan after LP Optimizers', () => checkExecutable(p));
  return p;
}
