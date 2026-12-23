// Ported from Apache DataFusion's physical-plan/windows/mod.rs and physical-optimizer/ensure_requirements (Apache-2.0).
/* Chooses how a window is computed over the order its input happens to have. */
import { type WindowCallExpr } from '../../exec/window-expr.ts';
import { BoundedWindowAggExec, type InputOrderMode, WindowAggExec } from '../../exec/window.ts';
import { type Ordering, requirement } from '../equivalence.ts';
import type { PhysicalExpr } from '../expr.ts';
import type { ExecutionPlan } from '../plan.ts';

export type WindowPlan = WindowAggExec | BoundedWindowAggExec;
export const isWindow = (p: ExecutionPlan): p is WindowPlan => p instanceof WindowAggExec || p instanceof BoundedWindowAggExec;

/** How partitions come out of the input, and whether rows come in the opposite of the wanted order. Null if they come in neither. */
export function windowMode(partitionBy: readonly PhysicalExpr[], orderBy: Ordering, input: ExecutionPlan): { reverse: boolean; mode: InputOrderMode } | null {
  const eq = input.equivalence.clone(), { indices } = eq.longestPermutation(partitionBy), sorted = indices.map((i) => ({ expr: partitionBy[i]!, options: null }));
  eq.addConstants(partitionBy.map((expr) => ({ expr, constant: 'perPartition' as const })));
  const mode = indices.length === partitionBy.length ? 'Sorted' : indices.length === 0 ? 'Linear' : indices;
  for (const reverse of [false, true]) {
    const r = requirement([...sorted, ...orderBy.map((k) => ({ expr: k.expr, options: { descending: k.descending !== reverse, nullsFirst: k.nullsFirst !== reverse } }))]);
    if (r === null || eq.satisfiesRequirement(r)) return { reverse, mode };
  }
  return null;
}
/** The best way to compute these windows without sorting the input, or null if there is none. */
export function bestFittingWindow(calls: readonly WindowCallExpr[], input: ExecutionPlan, canRepartition: boolean): WindowPlan | null {
  const found = windowMode(calls[0]!.partitionBy, calls[0]!.orderBy, input);
  if (found === null || (!input.isUnbounded && found.mode !== 'Sorted')) return null;
  const fitting = found.reverse ? calls.map((c) => c.reverse()).filter((c) => c !== null) : calls;
  if (fitting.length < calls.length) return null;
  if (fitting.every((c) => c.bounded)) return new BoundedWindowAggExec(fitting, input, found.mode, canRepartition);
  return found.mode === 'Sorted' ? new WindowAggExec(fitting, input, canRepartition) : null;
}
/** The same windows, fitted to the order of the input. Null for other plans and when the order does not fit. */
export const refitWindow = (p: ExecutionPlan, input: ExecutionPlan = p.children[0]!): ExecutionPlan | null => (isWindow(p) ? bestFittingWindow(p.calls, input, p.partitionKeys.length > 0) : null);
/** The same windows over an input that is sorted as they want it. */
export function sortedWindow(w: ExecutionPlan, input: ExecutionPlan): ExecutionPlan {
  if (!isWindow(w)) return w.withChildren([input]);
  const { calls } = w, canRepartition = calls[0]!.partitionBy.length > 0;
  return calls.every((c) => c.bounded) ? new BoundedWindowAggExec(calls, input, 'Sorted', canRepartition) : new WindowAggExec(calls, input, canRepartition);
}
