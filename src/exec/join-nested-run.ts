// Ported from Apache DataFusion's physical-plan/joins/nested_loop_join.rs (Apache-2.0).
/* Running a nested loop join: each batch of the right input is tried with every row of the left one. */
import type { RecordBatch } from '../arrow/batch.ts';
import { batchSize } from '../arrow/size.ts';
import type { TaskContext } from '../physical/plan.ts';
import { BuildRows } from './join-build.ts';
import { BuildMemory, bitmapBytes } from './join-memory.ts';
import type { NestedLoopJoinExec } from './join-nested.ts';
import { NestedOutput, kept } from './join-nested-output.ts';
import { SpilledLeft, runInChunks } from './join-nested-spill.ts';
import { PairFinder } from './join-pairwise.ts';
import { type JoinMetrics, emitsLeftAtEnd, joinMetrics } from './join-utils.ts';
import { isLastThread, leaveMarks, partitionsHere } from './parallel/marks.ts';
import { type SpillWriter, Spiller } from './spill.ts';

/** The left input, if there is enough memory for it. */
class Build {
  readonly batch: RecordBatch;
  /** One byte per row that has found a partner. */
  readonly visited: Uint8Array | null;
  readers: number;
  private users: number;
  private readonly memory: BuildMemory;
  constructor(batch: RecordBatch, visited: Uint8Array | null, readers: number, memory: BuildMemory) { this.batch = batch; this.visited = visited; this.readers = this.users = readers; this.memory = memory; }
  /** To be called when a partition is done with the rows. */
  release(): void { if (--this.users === 0) this.memory.reservation.close(); }
  private hasLeft = false;
  /** To be called when a partition stops before it has read all of its rows. */
  leave(plan: NestedLoopJoinExec, ctx: TaskContext): void { if (this.hasLeft || this.visited === null) return; this.hasLeft = true; leaveMarks(plan, ctx); }
}
/** Reads the left input. If it does not fit in memory, all of it goes to disk. */
async function readLeft(plan: NestedLoopJoinExec, partition: number, ctx: TaskContext, m: JoinMetrics | null, spiller: Spiller): Promise<Build | SpilledLeft> {
  const { left, right, filter, columns, type } = plan, all = right.partitioning.count, readers = partitionsHere(plan, all, ctx), atEnd = emitsLeftAtEnd(type);
  const memory = new BuildMemory(ctx, `NestedLoopJoinLoad[${partition}]`, m?.buildMemory ?? null), { reservation } = memory, { limited } = reservation;
  // Partitions of the right input that run in different processes cannot wait for each other.
  const canSpill = ctx.config.bool('execution.enable_nlj_coordinated_fallback') || !atEnd || all <= 1;
  const rows = new BuildRows(left.schema, limited ? null : [...columns, ...(filter?.columns ?? [])].flatMap((c) => (c.side === 'left' ? [c.index] : [])));
  let writer: SpillWriter | null = null;
  const fits = async (bytes: number): Promise<boolean> => {
    if (memory.tryTake(bytes)) return true;
    if (!canSpill) memory.take(bytes);
    writer = new Spiller(left.schema, spiller.folder, spiller.metrics).start('NestedLoopJoin left spill');
    for (const b of rows.drain()) await writer.append(b);
    reservation.free();
    return false;
  };
  const count = (n: number): void => { if (m !== null) { m.buildBatches.value++; m.buildRows.value += n; } };
  try {
    for await (const b of left.execute(0, ctx)) {
      if (writer === null && (!memory.counts || (await fits(batchSize(b.columns))))) { count(b.numRows); rows.add(b); continue; }
      if (b.numRows === 0) continue;
      count(b.numRows);
      await writer!.append(b);
    }
    if (writer === null && (!atEnd || !memory.counts || (await fits(bitmapBytes(rows.rows))))) {
      const stop = m?.buildTime.time(), batch = await rows.finish(ctx);
      stop?.();
      return new Build(batch, atEnd ? new Uint8Array(batch.numRows) : null, readers, memory);
    }
    const file = await writer!.finish();
    return file === null ? new Build(await rows.finish(ctx), atEnd ? new Uint8Array(0) : null, readers, memory) : new SpilledLeft(file, atEnd, readers, reservation, ctx);
  } catch (e) { await (writer as SpillWriter | null)?.abort(); throw e; }
}
export async function* runNestedLoop(plan: NestedLoopJoinExec, partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  const m = joinMetrics(plan, partition, ctx), out = new NestedOutput(plan, partition, ctx), spiller = ctx.spiller(plan, plan.right.schema, partition);
  const left = await ctx.shared(plan, () => readLeft(plan, partition, ctx, m, spiller));
  if (left instanceof SpilledLeft) { yield* runInChunks(plan, left, partition, ctx, m, out, spiller); return; }
  let done = false;
  try { yield* runInMemory(plan, left, partition, ctx, m, out, () => { done = true; }); } finally { if (!done) left.leave(plan, ctx); left.release(); }
}
async function* runInMemory(plan: NestedLoopJoinExec, b: Build, partition: number, ctx: TaskContext, m: JoinMetrics | null, out: NestedOutput, allRead: () => void): AsyncGenerator<RecordBatch, void, undefined> {
  const { type, right, filter } = plan, finder = new PairFinder(b.batch, filter, ctx.batchSize), tracksRight = type === 'Full' || type.startsWith('Right');
  for await (const batch of right.execute(partition, ctx)) {
    const n = batch.numRows;
    if (m !== null) { m.inputBatches.value++; m.inputRows.value += n; }
    if (n === 0) continue;
    const stop = m?.joinTime.time(), seen = tracksRight ? new Uint8Array(n) : null;
    await out.find(finder, b.batch, b.visited, batch, seen, ctx);
    if (seen !== null) for (const part of kept(plan, batch, 'right', seen, ctx.batchSize)) out.push(part);
    stop?.();
    yield* out.ready();
  }
  allRead();
  if (b.visited !== null && --b.readers === 0 && (await isLastThread(plan, b.visited, ctx))) for (const part of kept(plan, b.batch, 'left', b.visited, ctx.batchSize)) { out.push(part); yield* out.ready(); await ctx.breathe(); }
  yield* out.end();
}
