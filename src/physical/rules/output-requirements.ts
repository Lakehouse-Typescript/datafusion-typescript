// Ported from Apache DataFusion's physical-optimizer/output_requirements.rs (Apache-2.0).
/* Remembers which order the query asked for while other rules move things around. */
import { ScalarSubqueryExec } from '../../exec/cte.ts';
import { SortPreservingMergeExec } from '../../exec/merge.ts';
import { OutputRequirementExec } from '../../exec/requirement.ts';
import { SortExec } from '../../exec/sort.ts';
import { hardRequirement } from '../equivalence.ts';
import { type ExecutionPlan, transformUp } from '../plan.ts';
import type { PhysicalRule } from './rule.ts';

/** Puts the requirement above the topmost sort, or returns null if no order gets to the output. */
function requireOrder(p: ExecutionPlan): ExecutionPlan | null {
  if (p instanceof OutputRequirementExec) return p;
  if (p instanceof SortExec) return new OutputRequirementExec(p, hardRequirement(p.keys), p.inputDistribution().each[0]!, p.fetch);
  if (p instanceof SortPreservingMergeExec) return new OutputRequirementExec(p, hardRequirement(p.keys), 'single', p.fetch);
  const order = p.inputOrdering()[0] ?? null;
  if ((p.children.length !== 1 && !(p instanceof ScalarSubqueryExec)) || !p.maintainsOrder()[0]! || (order !== null && !order.soft)) return null;
  const child = requireOrder(p.children[0]!);
  return child === null ? null : p.rebuild([child, ...p.children.slice(1)]);
}
export const addOutputRequirements: PhysicalRule = { name: 'OutputRequirements', optimize: (p) => requireOrder(p) ?? new OutputRequirementExec(p, null, 'unspecified', null) };
export const removeOutputRequirements: PhysicalRule = { name: 'OutputRequirements', optimize: (p) => transformUp(p, (x) => (x instanceof OutputRequirementExec ? x.input : x)) };
