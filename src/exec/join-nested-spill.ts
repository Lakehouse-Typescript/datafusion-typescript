// Ported from Apache DataFusion's physical-plan/joins/nested_loop_join.rs and spill/replayable_spill_input.rs (Apache-2.0).
/* A nested loop join whose left input does not fit in memory: it is read from disk in chunks, and all of the right input is tried with each. */
import { type RecordBatch, concatBatches } from '../arrow/batch.ts';
import { readSize } from '../arrow/size.ts';
import type { TaskContext } from '../physical/plan.ts';
import { bitmapBytes } from './join-memory.ts';
import type { NestedLoopJoinExec } from './join-nested.ts';
import { type NestedOutput, kept } from './join-nested-output.ts';
import { PairFinder } from './join-pairwise.ts';
import { type JoinMetrics, emitsLeftAtEnd } from './join-utils.ts';
import { isLastThread, leaveMarks } from './parallel/marks.ts';
import type { MemoryReservation } from './memory.ts';
import type { SpillFile, SpillWriter, Spiller } from './spill.ts';

/** The left input on disk. The partitions of the right one go through its chunks together, so that only one is in memory. */
export class SpilledLeft {
  readonly file: SpillFile;
  /** One byte per row that has found a partner. */
  readonly visited: Uint8Array | null;
  private readonly bits: MemoryReservation;
  private readonly held: MemoryReservation;
  private readonly rows: AsyncGenerator<RecordBatch, void, undefined>;
  private carried: RecordBatch | null = null;
  private index = 0;
  private chunk: Promise<RecordBatch> | null = null;
  /** Partitions that take part, those that are done with the current chunk, and those that have not seen all of them. */
  private live: number;
  private finished = 0;
  private probing: number;
  private users: number;
  private left = false;
  private waiting: (() => void)[] = [];
  constructor(file: SpillFile, marks: boolean, readers: number, bits: MemoryReservation, ctx: TaskContext) {
    this.file = file; this.live = this.probing = this.users = readers; this.bits = bits;
    if (marks) bits.grow(bitmapBytes(file.rows));
    this.visited = marks ? new Uint8Array(file.rows) : null;
    this.held = ctx.reserve('NestedLoopJoinFallbackChunk', true);
    this.rows = file.read();
    ctx.atEnd(() => { this.wake(); });
  }
  private wake(): void { for (const w of this.waiting.splice(0)) w(); }
  /** Rows of the next chunk: as many batches as there is memory for, but at least one. */
  private async load(ctx: TaskContext, m: JoinMetrics | null): Promise<RecordBatch> {
    const { held, rows, file } = this, parts: RecordBatch[] = [];
    if (this.carried !== null) { held.grow(readSize(this.carried.columns)); parts.push(this.carried); this.carried = null; }
    for (;;) {
      ctx.signal?.throwIfAborted();
      const next = await rows.next();
      if (next.done === true) break;
      const size = readSize(next.value.columns);
      if (!held.tryGrow(size)) {
        if (parts.length > 0) { this.carried = next.value; break; }
        held.grow(size);
      }
      parts.push(next.value);
    }
    const stop = m?.buildTime.time(), all = concatBatches(file.schema, parts);
    stop?.();
    return all;
  }
  /** Chunk `i`. Waits until all other partitions are done with the one before. */
  async at(i: number, ctx: TaskContext, m: JoinMetrics | null): Promise<RecordBatch> {
    while (i !== this.index) { await new Promise<void>((r) => this.waiting.push(r)); ctx.signal?.throwIfAborted(); }
    return (this.chunk ??= this.load(ctx, m));
  }
  private advance(): void {
    if (this.live > 0 && this.finished < this.live) return;
    this.chunk = null; this.index++; this.finished = 0;
    this.held.free();
    this.wake();
  }
  /** Says that a partition has tried all its rows with the current chunk. */
  done(): void { this.finished++; this.advance(); }
  /** Says that a partition has tried all its rows with all chunks. The last one is told so, unless another stopped early. */
  isLast(): boolean { return --this.probing === 0 && !this.left; }
  /** Says that a partition stops early, while it uses chunk `i` or waits for it. */
  leave(i: number, probed: boolean): void {
    this.live--;
    if (i > this.index) this.finished--;
    if (!probed) { this.left = true; this.probing--; }
    this.advance();
  }
  get hasLeft(): boolean { return this.left; }
  freeMarks(): void { this.bits.free(); }
  /** To be called when a partition is done with the rows. */
  async release(): Promise<void> {
    if (--this.users > 0) return;
    this.held.close(); this.bits.close();
    await this.rows.return();
    await this.file.remove();
  }
}
/** An input that is read several times: it is written to disk while it is read first. */
class Replay {
  private readonly input: AsyncGenerator<RecordBatch, void, undefined>;
  private readonly writer: SpillWriter;
  private file: SpillFile | null = null;
  private isFirst = true;
  constructor(input: AsyncGenerator<RecordBatch, void, undefined>, spiller: Spiller) { this.input = input; this.writer = spiller.start('NestedLoopJoin right spill'); }
  async *pass(): AsyncGenerator<RecordBatch, void, undefined> {
    if (!this.isFirst) { if (this.file !== null) yield* this.file.read(); return; }
    this.isFirst = false;
    for await (const b of this.input) { if (b.numRows > 0) await this.writer.append(b); yield b; }
    this.file = await this.writer.finish();
  }
  async close(): Promise<void> { await this.input.return(); await this.writer.abort(); await this.file?.remove(); }
}
export async function* runInChunks(plan: NestedLoopJoinExec, left: SpilledLeft, partition: number, ctx: TaskContext, m: JoinMetrics | null, out: NestedOutput, spiller: Spiller): AsyncGenerator<RecordBatch, void, undefined> {
  const { type, right, filter } = plan, marks = emitsLeftAtEnd(type), tracksRight = type === 'Full' || type.startsWith('Right');
  const bits = ctx.reserve(`NestedLoopJoinLeftVisited[${partition}]`), forRight = ctx.reserve('NestedLoopJoinGlobalRightBitmaps'), rows = new Replay(right.execute(partition, ctx), spiller);
  /** For each batch of the right input, which of its rows have a partner. */
  const seen: Uint8Array[] = [];
  let i = 0, probed = false, done = false;
  const next = function* (b: RecordBatch, side: 'left' | 'right', has: Uint8Array): Generator<RecordBatch, void, undefined> { for (const part of kept(plan, b, side, has, ctx.batchSize)) { out.push(part); yield* out.ready(); } };
  try {
    for (let from = 0; from < left.file.rows; i++) {
      const chunk = await left.at(i, ctx, m), n = chunk.numRows, finder = new PairFinder(chunk, filter, ctx.batchSize), visited = marks ? new Uint8Array(n) : null;
      if (marks) bits.grow(bitmapBytes(n));
      let k = 0;
      for await (const b of rows.pass()) {
        if (m !== null) { m.inputBatches.value++; m.inputRows.value += b.numRows; }
        if (b.numRows === 0) continue;
        const stop = m?.joinTime.time();
        if (tracksRight && k === seen.length) { seen.push(new Uint8Array(b.numRows)); forRight.grow(bitmapBytes(b.numRows)); }
        await out.find(finder, chunk, visited, b, tracksRight ? seen[k++]! : null, ctx);
        stop?.();
        yield* out.ready();
      }
      if (visited !== null) for (let j = 0; j < n; j++) if (visited[j] === 1) left.visited![from + j] = 1;
      from += n;
      bits.free();
      left.done();
    }
    if (tracksRight) { let k = 0; for await (const b of rows.pass()) if (b.numRows > 0) yield* next(b, 'right', seen[k++]!); }
    probed = true;
    if (left.isLast() && marks && (await isLastThread(plan, left.visited!, ctx))) {
      left.freeMarks();
      bits.grow(bitmapBytes(left.file.rows));
      let from = 0;
      for await (const b of left.file.read()) { yield* next(b, 'left', left.visited!.slice(from, from + b.numRows)); from += b.numRows; }
    }
    bits.free();
    yield* out.end();
    done = true;
  } finally {
    if (!done) { if (!probed && marks && !left.hasLeft) leaveMarks(plan, ctx); left.leave(i, probed); }
    bits.close(); forRight.close();
    await rows.close();
    await left.release();
  }
}
