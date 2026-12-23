// Ported from Apache DataFusion's physical-plan/joins/sort_merge_join/{materializing_stream,bitwise_stream}.rs (Apache-2.0).
/* What a sort merge join does when the rows with the current key do not fit in memory. */
import { RecordBatch, concatBatches } from '../arrow/batch.ts';
import { DataType as D } from '../arrow/datatype.ts';
import { batchSize } from '../arrow/size.ts';
import { Vector } from '../arrow/vector.ts';
import type { JoinType } from '../logical/plan.ts';
import type { Metric } from '../physical/metrics.ts';
import type { TaskContext } from '../physical/plan.ts';
import { internalErr } from '../util/errors.ts';
import type { Coalescer } from './batches.ts';
import { type KeyOrder, keyOrder } from './join-keys.ts';
import type { SortMergeJoinExec } from './join-merge.ts';
import { PairFinder } from './join-pairwise.ts';
import { rowsWhere } from './join-rows.ts';
import { type JoinShape, combine } from './join-utils.ts';
import type { MemoryReservation } from './memory.ts';
import type { SpillFile, SpillWriter, Spiller } from './spill.ts';

/** Hands out the batches of an input that have rows. */
export interface Batches { next(): Promise<RecordBatch | null> }

/** A batch of the buffered input. Its keys always stay in memory. */
export class Part {
  batch: RecordBatch | null;
  file: SpillFile | null = null;
  readonly keys: readonly Vector[];
  readonly rows: number;
  /** Bytes of the batch with its keys, and those that are reserved at the moment. */
  size = 0;
  held = 0;
  constructor(batch: RecordBatch, keys: readonly Vector[]) { this.batch = batch; this.keys = keys; this.rows = batch.numRows; }
}
/** Keeps count of the buffered batches and writes those to disk for which there is no memory. */
export class PartMemory {
  private readonly memory: MemoryReservation;
  private readonly peak: Metric | null;
  private readonly spiller: Spiller;
  /** Batches that are only on disk. */
  onDisk = 0;
  private used = 0;
  constructor(memory: MemoryReservation, spiller: Spiller, peak: Metric | null) { this.memory = memory; this.spiller = spiller; this.peak = peak; }
  private hold(p: Part, bytes: number): void { this.used += bytes - p.held; p.held = bytes; this.peak?.max(this.used); }
  /** Takes memory for a batch, or writes it to disk. */
  async add(p: Part): Promise<void> {
    const { memory } = this;
    if (!memory.limited && this.peak === null) return;
    const keys = batchSize(p.keys);
    p.size = batchSize(p.batch!.columns) + keys + 2 ** Math.ceil(Math.log2(p.rows)) * 8 + 24;
    if (!memory.limited || memory.tryGrow(p.size)) { this.hold(p, p.size); return; }
    p.file = await this.spiller.write([p.batch!], 'sort_merge_join_buffered_spill');
    p.batch = null;
    this.onDisk++;
    memory.grow(keys);
    this.hold(p, keys);
  }
  /** Brings a batch back. It then stays in memory. */
  async load(p: Part): Promise<void> {
    if (p.batch !== null) return;
    for await (const b of p.file!.consume()) p.batch = b;
    if (p.batch === null) throw internalErr('Spill file was empty');
    p.file = null;
    this.onDisk--;
    this.memory.grow(p.size - p.held);
    this.hold(p, p.size);
  }
  async drop(p: Part): Promise<void> {
    if (this.memory.limited) this.memory.shrink(p.held);
    this.hold(p, 0);
    if (p.batch === null) this.onDisk--;
    await p.file?.remove();
  }
  /** Notes how much memory a group of rows takes that is not counted batch by batch. */
  note(bytes: number): void { this.peak?.max(bytes); }
}

/** Puts out the rows of a batch that have a partner, or those that have none, or all with a mark. */
export function putExisting(type: JoinType, { schema, columns }: JoinShape, b: RecordBatch, matched: Uint8Array, out: Coalescer): void {
  const n = b.numRows, make = (rows: Int32Array | null, count: number, mark: Vector | null): RecordBatch => combine(schema, columns, b, rows, b, rows, count, {}, mark);
  if (type.endsWith('Mark')) { out.push(make(null, n, new Vector(D.Boolean, n, matched))); return; }
  const rows = rowsWhere(matched, type.endsWith('Semi') ? 1 : 0);
  out.push(make(rows.length === n ? null : rows, rows.length, null));
}

/** The rows with one key, in memory as far as there is room for them, and the ones before those on disk. */
class Group {
  private readonly memory: MemoryReservation;
  private readonly spiller: Spiller;
  private readonly peak: Metric | null;
  private slices: RecordBatch[] = [];
  private bytes = 0;
  private writer: SpillWriter | null = null;
  private file: SpillFile | null = null;
  constructor(memory: MemoryReservation, spiller: Spiller, peak: Metric | null) { this.memory = memory; this.spiller = spiller; this.peak = peak; }
  private resize(): boolean { if (!this.memory.tryResize(this.bytes)) return false; this.peak?.max(this.bytes); return true; }
  /** Adds the rows from `from` up to `to` of a batch. */
  async add(b: RecordBatch, from: number, to: number): Promise<void> {
    const whole = batchSize(b.columns);
    this.bytes += to < b.numRows ? Math.ceil(whole / b.numRows) * (to - from) : whole;
    this.slices.push(b.slice(from, to - from));
    if (this.resize()) return;
    this.writer ??= this.spiller.start('semi_anti_smj_inner_key_spill');
    for (const s of this.slices) await this.writer.append(s);
    this.slices = []; this.bytes = 0;
    this.resize();
  }
  async finish(): Promise<void> { this.file = (await this.writer?.finish()) ?? null; this.writer = null; }
  async *rows(): AsyncGenerator<RecordBatch, void, undefined> { if (this.file !== null) yield* this.file.read(); yield* this.slices; }
  async clear(): Promise<void> {
    this.slices = []; this.bytes = 0;
    await this.writer?.abort();
    await this.file?.remove();
    this.writer = this.file = null;
  }
}
/** One input of the join and where it is read. */
class Side {
  private readonly input: Batches;
  private readonly plan: SortMergeJoinExec;
  private readonly which: 0 | 1;
  batch: RecordBatch | null = null;
  row = 0;
  keys: Vector[] = [];
  private same: KeyOrder | null = null;
  constructor(input: Batches, plan: SortMergeJoinExec, which: 0 | 1) { this.input = input; this.plan = plan; this.which = which; }
  async next(): Promise<boolean> {
    const b = (this.batch = await this.input.next());
    this.row = 0; this.same = null;
    this.keys = b === null ? [] : this.plan.on.map((k) => k[this.which].column(b));
    return b !== null;
  }
  /** Where the rows with the current key end in this batch. */
  end(): number {
    const n = this.batch!.numRows, { row } = this, same = (this.same ??= keyOrder(this.keys, this.keys, this.plan.sortOptions, this.plan.nullEqualsNull));
    let e = row + 1;
    while (e < n && same(row, e) === 0) e++;
    return e;
  }
  /** Goes to the next batch. Tells whether it begins with the key that the last one ended with. */
  async goesOn(): Promise<boolean> {
    const last = this.keys.map((k) => k.slice(this.batch!.numRows - 1, 1));
    return (await this.next()) && keyOrder(last, this.keys, this.plan.sortOptions, this.plan.nullEqualsNull)(0, 0) === 0;
  }
}
/** Semi, anti and mark joins with a filter, when memory is limited: the rows to compare with are read from disk again for each batch. */
export async function* existenceOnDisk(plan: SortMergeJoinExec, shape: JoinShape, outerRows: Batches, innerRows: Batches, out: Coalescer, memory: MemoryReservation, spiller: Spiller, peak: Metric | null, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  const leftStreams = !plan.type.startsWith('Right'), outer = new Side(outerRows, plan, leftStreams ? 0 : 1), inner = new Side(innerRows, plan, leftStreams ? 1 : 0), group = new Group(memory, spiller, peak);
  const ready = function* (): Generator<RecordBatch, void, undefined> { for (let r = out.take(); r !== null; r = out.take()) yield r; };
  let matched = new Uint8Array(0), order: KeyOrder | null = null;
  const fresh = (): void => { matched = new Uint8Array(outer.batch?.numRows ?? 0); order = null; };
  /** Compares the rows of the outer batch that have the current key with the group. */
  const compare = async (): Promise<void> => {
    const from = outer.row, to = outer.end(), b = outer.batch!.slice(from, to - from), seen = matched.subarray(from, to);
    for await (const rows of group.rows()) {
      if (!seen.includes(0)) break;
      if (leftStreams) await new PairFinder(b, plan.filter, ctx.batchSize).run(rows, { left: seen, right: null }, null, ctx);
      else await new PairFinder(rows, plan.filter, ctx.batchSize).run(b, { left: null, right: seen }, null, ctx);
    }
    outer.row = to;
  };
  try {
    await outer.next();
    fresh();
    if (outer.batch !== null) await inner.next();
    while (outer.batch !== null) {
      await ctx.breathe();
      if (outer.row === outer.batch.numRows) { putExisting(plan.type, shape, outer.batch, matched, out); yield* ready(); await outer.next(); fresh(); continue; }
      if (inner.batch !== null && inner.row === inner.batch.numRows) { await inner.next(); order = null; }
      if (inner.batch === null) {
        // Without anything left to compare with, the remaining rows are done.
        putExisting(plan.type, shape, outer.batch, matched, out);
        yield* ready();
        if (plan.type.endsWith('Semi')) break;
        await outer.next();
        fresh();
        outer.row = 0;
        continue;
      }
      order ??= keyOrder(outer.keys, inner.keys, plan.sortOptions, plan.nullEqualsNull);
      const c = order(outer.row, inner.row);
      if (c < 0) outer.row = outer.end();
      else if (c > 0) inner.row = inner.end();
      else {
        await group.clear();
        for (;;) {
          const end = inner.end(), b: RecordBatch = inner.batch!;
          await group.add(b, inner.row, end);
          inner.row = end;
          if (end < b.numRows || !(await inner.goesOn())) break;
        }
        await group.finish();
        for (;;) {
          await compare();
          if (outer.row < outer.batch!.numRows) break;
          putExisting(plan.type, shape, outer.batch!, matched, out);
          yield* ready();
          const goesOn = await outer.goesOn();
          fresh();
          if (!goesOn) break;
        }
        await group.clear();
        order = null;
      }
    }
    out.finish();
    yield* ready();
  } finally { await group.clear(); }
}
/** Puts batches together that rows were picked from, and moves the positions of those rows there. */
export function gather(parts: readonly Part[], ends: readonly number[], rows: Int32Array, empty: () => RecordBatch): { readonly batch: RecordBatch; readonly rows: Int32Array } {
  if (ends.length === 1 && parts[0]!.batch !== null) return { batch: parts[0]!.batch, rows };
  const start = (p: number): number => (p === 0 ? 0 : ends[p - 1]!), used = new Uint8Array(parts.length), of = new Int32Array(rows.length);
  for (let i = 0, p = 0; i < rows.length; i++) {
    const r = rows[i]!;
    if (r < 0) { of[i] = -1; continue; }
    if (r < start(p)) p = 0;
    while (r >= ends[p]!) p++;
    of[i] = p; used[p] = 1;
  }
  const picked: RecordBatch[] = [], shift = new Int32Array(parts.length);
  let n = 0;
  for (let p = 0; p < parts.length; p++) if (used[p] === 1) { const { batch, rows: count } = parts[p]!; if (batch === null) throw internalErr('Buffered batch has empty body'); shift[p] = n - start(p); n += count; picked.push(batch); }
  if (picked.length === 0) return { batch: empty(), rows };
  return { batch: picked.length === 1 ? picked[0]! : concatBatches(picked[0]!.schema, picked), rows: rows.map((r, i) => (r < 0 ? -1 : r + shift[of[i]!]!)) };
}
/** Which of the batches some rows are in. */
export function partsOf(ends: readonly number[], rows: ArrayLike<number>, n: number, used: Uint8Array): void {
  // For rows that get nulls the first batch is brought back too.
  for (let i = 0, p = 0; i < n; i++) { const r = rows[i]!; if (r < 0) { if (used.length > 0) used[0] = 1; continue; } if (p > 0 && r < ends[p - 1]!) p = 0; while (r >= ends[p]!) p++; used[p] = 1; }
}
