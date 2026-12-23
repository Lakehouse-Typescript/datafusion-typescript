// Ported from Apache DataFusion's physical-optimizer/row_bound.rs (Apache-2.0).
/* How many rows are needed, and the operators that enforce it. */
import { GlobalLimitExec, LocalLimitExec } from '../../exec/limit.ts';
import type { ExecutionPlan } from '../plan.ts';

export interface RowBound { readonly skip: number; readonly fetch: number | null }
export const NO_BOUND: RowBound = { skip: 0, fetch: null };
/** What `outer` leaves of the rows that `inner` lets through. */
export function boundOver(outer: RowBound, inner: RowBound): RowBound {
  const rest = inner.fetch === null ? null : Math.max(0, inner.fetch - outer.skip);
  return { skip: outer.skip + inner.skip, fetch: outer.fetch === null ? rest : rest === null ? outer.fetch : Math.min(outer.fetch, rest) };
}
export const minFetch = (a: number | null, b: number | null): number | null => (a === null ? b : b === null ? a : Math.min(a, b));
export const inputRows = (b: RowBound): number | null => (b.fetch === null ? null : b.fetch + b.skip);
export function limitNode(p: ExecutionPlan, b: RowBound): ExecutionPlan {
  const n = inputRows(b);
  return n !== null && b.skip === 0 && p.partitioning.count > 1 ? new LocalLimitExec(p, n) : new GlobalLimitExec(p, b.skip, b.fetch);
}
/** Lets the plan stop by itself if it can, and adds a limit for the rest. */
export function placeBound(p: ExecutionPlan, b: RowBound): ExecutionPlan {
  const own = p.withFetch(inputRows(b));
  return own === null ? limitNode(p, b) : b.skip === 0 ? own : new GlobalLimitExec(own, b.skip, b.fetch);
}
