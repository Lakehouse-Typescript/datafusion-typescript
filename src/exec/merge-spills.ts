// Ported from Apache DataFusion's physical-plan/sorts/multi_level_merge.rs (Apache-2.0).
/* Merging sorted files. If there is no memory to read all of them at once, some are first merged into a new file. */
import type { RecordBatch } from '../arrow/batch.ts';
import { sliceBytes } from '../arrow/size.ts';
import type { PhysicalSortKey } from '../physical/expr.ts';
import type { TaskContext } from '../physical/plan.ts';
import { DataFusionError, internalErr } from '../util/errors.ts';
import type { MemoryReservation } from './memory.ts';
import { mergeSorted } from './merge.ts';
import type { SpillFile, Spiller } from './spill.ts';

export interface SpillMergeOptions {
  /** Writes what is merged in between. */
  readonly spiller: Spiller;
  /** Pays for the batches read at once. What it has already is used first. It is empty when the merge is over. */
  readonly memory: MemoryReservation;
  /** Bytes that stay reserved between one merge and the next. */
  readonly keep?: number;
  /** Merges only as much at once as leaves the reader of the result the same amount of memory again. */
  readonly headroom?: boolean;
  /** Rows of the batches in the files, unless they were cut short to save memory. If given, the merges before the last one take no more files than needed. */
  readonly minRows?: number | null;
  /** Ends an output batch early once it has about this many bytes. */
  readonly maxBytes?: number | null;
  readonly fetch?: number | null;
  readonly fair?: boolean;
}
/** A sorted file, the size of its largest batch in memory, and how many rows a batch merged from it may have. */
interface Run { readonly file: SpillFile; readonly largest: number; readonly rows: number }

/** Merges files that are sorted by `keys` each, and deletes them. */
export async function* mergeSpills(files: readonly SpillFile[], keys: readonly PhysicalSortKey[], ctx: TaskContext, o: SpillMergeOptions): AsyncGenerator<RecordBatch, void, undefined> {
  const { spiller, memory, fetch = null, fair = true, maxBytes = null } = o, m = new Merges(files, ctx, o);
  let taken: readonly Run[] = [];
  try {
    for (;;) {
      if (m.runs.length === 0) return;
      if (m.runs.length === 1) { memory.free(); yield* m.runs[0]!.file.consume(); return; }
      taken = await m.next();
      const rows = Math.min(ctx.batchSize, ...taken.map((r) => r.rows)), merged = mergeSorted(taken.map((r) => r.file.consume()), keys, spiller.schema, ctx, { fetch, fair, maxBytes, batchSize: rows });
      if (m.runs.length === 0) { m.last(); yield* merged; return; }
      const file = await spiller.write(merged, 'MultiLevelMergeBuilder intermediate spill');
      if (file !== null) m.add(file, rows);
      m.release();
    }
  } finally {
    for (const r of [...taken, ...m.runs]) await r.file.remove();
    memory.free();
  }
}
/** The files left to merge, and the choice of those to merge next. */
class Merges {
  readonly runs: Run[];
  private readonly memory: MemoryReservation;
  private readonly spiller: Spiller;
  private readonly fanIn: number;
  private readonly headroom: boolean;
  private keep: number;
  /** The part of the reservation in use, if that is more than what is kept. */
  private used: number;
  /** Whether merges before the last one take only the files that need to go. */
  private sizing: boolean;
  /** Set if the memory for this round's files is still needed for the next one. */
  private carry = false;
  constructor(files: readonly SpillFile[], ctx: TaskContext, { memory, spiller, keep = 0, headroom = false, minRows = null, fetch = null }: SpillMergeOptions) {
    const most = ctx.config.num('runtime.max_spill_merge_fan_in');
    this.runs = files.map((file) => ({ file, largest: file.largestBatch, rows: ctx.batchSize }));
    this.memory = memory;
    this.spiller = spiller;
    this.fanIn = most === 0 ? Infinity : Math.max(2, most);
    this.headroom = headroom;
    this.keep = keep;
    this.used = memory.size;
    this.sizing = fetch === null && minRows !== null && minRows >= ctx.batchSize;
  }
  private use(bytes: number): void { this.used = bytes; this.memory.resize(Math.max(bytes, this.keep)); }
  /** Reserves at least so much, or gives the error. */
  private need(bytes: number): unknown {
    try { if (bytes > this.memory.size) this.memory.mustResize(bytes); } catch (e) { return e; }
    if (bytes > this.used) this.used = bytes;
    return null;
  }
  /** Gives back the memory of a merge that is done. */
  release(): void { if (this.carry) this.carry = false; else this.use(0); }
  /** From now on there is no other merge to keep memory for. */
  last(): void { this.keep = 0; this.use(this.used); }
  add(file: SpillFile, rows: number): void { this.sizing &&= file.longestBatch >= rows; this.runs.push({ file, largest: file.largestBatch, rows }); }
  /** Takes out the files to merge next. */
  async next(): Promise<readonly Run[]> {
    for (let tight = false; ;) {
      const at = this.choose(tight);
      if (typeof at !== 'number') return at;
      if (!await this.halve(at, this.headroom && !tight)) tight = true;
    }
  }
  /** Takes out as many files as there is memory for. If that is not even two, gives the one whose batches are too large. */
  private choose(tight: boolean): readonly Run[] | number {
    const { runs, headroom, fanIn } = this;
    for (let buffers = 2; ; buffers--) {
      let n = 0, sum = 0, accepted = 0, why: unknown = null, spare = false;
      while (n < Math.min(runs.length, tight ? 2 : fanIn)) {
        sum += 2 * runs[n]!.largest * buffers;
        spare = headroom && !(tight && buffers === 1 && n < 2);
        why = this.need(spare ? sum * 2 : sum);
        if (why !== null) break;
        n++;
        accepted = sum;
      }
      if (n >= 2) {
        if (headroom) this.use(accepted);
        return this.trim(runs.splice(0, n), buffers);
      }
      this.use(0);
      if (buffers > 1) continue;
      if (n > 0) return runs[1]!.largest > runs[0]!.largest ? 1 : 0;
      if (!spare) throw why;
      return 0;
    }
  }
  /** Puts back files that can just as well wait for the last merge. */
  private trim(taken: Run[], buffers: number): readonly Run[] {
    if (!this.sizing || this.runs.length === 0) return taken;
    const first = taken[0]!, all = Math.floor((taken.length * buffers) / 2), last = this.headroom ? Math.floor(all / 2) : all, needed = this.runs.length + taken.length - last + 1;
    if (needed >= taken.length || ![...taken, ...this.runs].every((r) => r.largest === first.largest && r.rows === first.rows)) return taken;
    this.runs.unshift(...taken.splice(needed));
    this.carry = true;
    return taken;
  }
  /** Writes a file again with batches half as long. Tells whether they take less memory now; with `lenient` it is no error if not. */
  private async halve(at: number, lenient: boolean): Promise<boolean> {
    const { runs, spiller } = this, { file, largest, rows } = runs[at]!, stuck = (): Error => new DataFusionError('RESOURCES', `Cannot merge sorted runs: a single record batch of ${largest} bytes exceeds the available merge memory and cannot be split further`);
    const why = this.need(2 * largest);
    if (why !== null) throw why;
    if (this.headroom && await this.cannotSplit(file, largest)) {
      this.use(0);
      if (!lenient) throw stuck();
      runs[at] = { file, largest, rows: 1 };
      return false;
    }
    const half = await spiller.write(halves(file.consume()), 'MultiLevelMergeBuilder split skewed spill');
    this.use(0);
    if (half === null) throw internalErr('re-spilling a skewed spill file produced no data');
    const shrank = half.largestBatch < largest, longest = this.headroom ? file.longestBatch : rows, next = shrank ? Math.max(1, Math.min(rows >> 1, Math.ceil(longest / 2))) : 1;
    if (!shrank && !lenient) { await half.remove(); throw stuck(); }
    this.sizing &&= half.longestBatch >= next;
    runs[at] = { file: half, largest: half.largestBatch, rows: next };
    return shrank;
  }
  /** Whether the largest batch of a file has just one row. */
  private async cannotSplit(file: SpillFile, largest: number): Promise<boolean> {
    if (file.longestBatch <= 1) return true;
    for await (const b of file.read()) if (b.numRows === 1 && b.columns.reduce((n, c) => n + sliceBytes(c), 0) >= largest) return true;
    return false;
  }
}
async function* halves(batches: AsyncIterable<RecordBatch>): AsyncGenerator<RecordBatch, void, undefined> {
  for await (const b of batches) {
    const n = b.numRows, half = n >> 1;
    if (n <= 1) yield b; else { yield b.slice(0, half); yield b.slice(half, n - half); }
  }
}
