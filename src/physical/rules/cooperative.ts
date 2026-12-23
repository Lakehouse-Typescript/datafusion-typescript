// Ported from Apache DataFusion's physical-optimizer/ensure_coop.rs (Apache-2.0).
/* Makes sure that long scans give other work a turn. */
import { CooperativeExec } from '../../exec/basic.ts';
import type { ExecutionPlan } from '../plan.ts';
import type { PhysicalRule } from './rule.ts';

/** `covered`: an operator above already takes turns, with nothing in between that runs on its own. */
function ensure(p: ExecutionPlan, covered: boolean): ExecutionPlan {
  const { cooperative, eager } = p.properties;
  const n = p.rebuild(p.children.map((c) => ensure(c, cooperative || (!eager && covered))));
  const now = n.properties;
  return (n.children.length === 0 || now.eager) && !now.cooperative && !covered ? new CooperativeExec(n) : n;
}
export const ensureCooperative: PhysicalRule = { name: 'EnsureCooperative', optimize: (p) => ensure(p, false) };
