/* Joins that keep their left input in memory on every thread, and what the threads have to tell each other about it. */
import type { ExecutionPlan, TaskContext } from '../../physical/plan.ts';

/** How many partitions of `all` run on this thread. */
export const partitionsHere = (plan: ExecutionPlan, all: number, ctx: TaskContext): number => ctx.peers?.partitionsOf(plan)?.length ?? all;
/**
 * To be called when this thread has read all of its partitions, with what it knows about the rows of the left input. One of
 * the threads gets what each of them knows. The others get null, and so do all if one of them has stopped early.
 */
export async function gatherMarks<T extends object>(plan: ExecutionPlan, mine: T, ctx: TaskContext): Promise<readonly T[] | null> {
  if (ctx.peers === null) return [mine];
  const all = await ctx.peers.collect<T | null>(plan, 'marks', mine);
  return all === null || !all.every((x) => x !== null) ? null : all;
}
/** To be called instead when a partition stops early, so that nobody can know which rows have no match. */
export function leaveMarks(plan: ExecutionPlan, ctx: TaskContext): void { ctx.peers?.collect(plan, 'marks', null).catch(() => {}); }
/** Adds to `out` what other threads have marked. */
export function mergeMarks(out: Uint8Array, all: readonly (Uint8Array | null)[]): void {
  for (const m of all) if (m !== null && m !== out) for (let i = 0; i < out.length; i++) out[i]! |= m[i]!;
}
/** Whether this thread has to go on with rows of the left input. Then `visited` says which of them have found a partner anywhere. */
export async function isLastThread(plan: ExecutionPlan, visited: Uint8Array, ctx: TaskContext): Promise<boolean> {
  const all = await gatherMarks(plan, visited, ctx);
  if (all !== null) mergeMarks(visited, all);
  return all !== null;
}
