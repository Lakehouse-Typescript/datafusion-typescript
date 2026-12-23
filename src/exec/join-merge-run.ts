// Ported from Apache DataFusion's physical-plan/joins/sort_merge_join/{materializing_stream,bitwise_stream}.rs (Apache-2.0).
/* Running a sort merge join: both inputs are read side by side, and rows of one are paired with the group of equal keys of the other. */
import { RecordBatch, concatBatches } from '../arrow/batch.ts';
import { DataType as D } from '../arrow/datatype.ts';
import { Vector } from '../arrow/vector.ts';
import type { Metric } from '../physical/metrics.ts';
import type { ExecutionPlan, TaskContext } from '../physical/plan.ts';
import { Coalescer } from './batches.ts';
import { type KeyOrder, keyOrder } from './join-keys.ts';
import type { SortMergeJoinExec } from './join-merge.ts';
import { rowsWhere } from './join-rows.ts';
import { combine, filterPairs, isExistence, passingPairs, pick } from './join-utils.ts';

interface Metrics { readonly joinTime: Metric; readonly inputBatches: Metric; readonly inputRows: Metric; readonly memory: Metric }
function metricsOf(plan: ExecutionPlan, partition: number, ctx: TaskContext): Metrics | null {
  if (!ctx.analyze) return null;
  const m = ctx.metrics(plan), rows = { category: 'rows' } as const;
  m.spills(partition);
  return { joinTime: m.time('join_time', partition), inputBatches: m.count('input_batches', partition, rows), inputRows: m.count('input_rows', partition, rows), memory: m.peak('peak_mem_used', partition) };
}
/** Hands out the batches of an input that have rows. */
class Reader {
  private readonly stream: AsyncGenerator<RecordBatch, void, undefined>;
  private readonly m: Metrics | null;
  constructor(input: ExecutionPlan, partition: number, ctx: TaskContext, m: Metrics | null) { this.stream = input.execute(partition, ctx); this.m = m; }
  async next(): Promise<RecordBatch | null> {
    for (;;) {
      const r = await this.stream.next();
      if (r.done === true) return null;
      if (this.m !== null) { this.m.inputBatches.value++; this.m.inputRows.value += r.value.numRows; }
      if (r.value.numRows > 0) return r.value;
    }
  }
  async close(): Promise<void> { await this.stream.return(); }
}
const NONE = new Uint8Array(0);

/** What `Merge.advance` waits for. */
type Need = 'streamed' | 'buffered' | 'room' | 'end';
/**
 * The state of the join. One input is streamed: its rows come out in order. Of the other one, the group of rows with the
 * current key is kept, and all of the batches that it is in.
 */
class Merge {
  private readonly plan: SortMergeJoinExec;
  private readonly size: number;
  private readonly leftStreams: boolean;
  /** Rows of the streamed input without a partner are kept. */
  private readonly outer: boolean;
  private readonly full: boolean;
  /** Only rows of the streamed input come out, depending on whether they have a partner. */
  private readonly existence: boolean;
  /** With a filter, a streamed row is known to have no partner only after its last pair was tested. */
  private readonly deferred: boolean;
  readonly out: Coalescer;
  private late: RecordBatch[] = [];
  private lateRows = 0;

  private streamed: RecordBatch | null = null;
  private row = 0;
  private matched: Uint8Array = NONE;
  private streamEnded = false;

  private buffered: RecordBatch | null = null;
  /** Where the original batches end that `buffered` was put together from. */
  private ends: number[] = [];
  /** A batch that begins with another key than the current group. */
  private ahead: RecordBatch | null = null;
  private from = 0;
  private to = 0;
  private at = 0;
  private groupMatched = false;
  private bufferEnded = false;
  /** Rows of the buffered input whose key has no partner, waiting to come out. */
  private alone: number[] = [];
  /** For each buffered row: 0 not tested yet, 1 the filter was false for all its pairs, 2 it has a partner. */
  private tested: Uint8Array = NONE;

  /** Pairs of rows that are not in the output yet; -1 stands for nulls. */
  private readonly si: Int32Array;
  private readonly bi: Int32Array;
  private n = 0;
  /** Whether the row of the last pair had a partner before. */
  private passed = false;

  private order: KeyOrder | null = null;
  private same: KeyOrder | null = null;
  constructor(plan: SortMergeJoinExec, size: number) {
    const { type, filter } = plan;
    this.plan = plan; this.size = size;
    this.leftStreams = !type.startsWith('Right');
    this.existence = isExistence(type); this.full = type === 'Full'; this.outer = this.full || type === 'Left' || type === 'Right';
    this.deferred = filter !== null && this.outer;
    this.out = new Coalescer(plan.schema, size);
    this.si = new Int32Array(size); this.bi = new Int32Array(size);
  }
  private keys(b: RecordBatch, streamed: boolean): Vector[] { return this.plan.on.map(([l, r]) => (streamed === this.leftStreams ? l : r).column(b)); }
  get ended(): boolean { return (this.streamEnded && (this.bufferEnded || !this.full)) || (this.bufferEnded && (this.plan.type === 'Inner' || this.plan.type.endsWith('Semi'))); }

  // ---- the streamed input ----
  setStreamed(b: RecordBatch | null): void {
    if (b === null) { this.finishStreamed(); this.streamEnded = true; return; }
    this.freezeStreamed();
    this.finishStreamed();
    this.streamed = b; this.row = 0; this.order = null;
    if (this.existence) this.matched = new Uint8Array(b.numRows);
  }
  /** Puts out the streamed rows of a semi, anti or mark join. */
  private finishStreamed(): void {
    const b = this.streamed;
    if (!this.existence || b === null) return;
    this.freezeStreamed();
    this.streamed = null;
    const { type, schema, columns } = this.plan, n = b.numRows;
    const make = (rows: Int32Array | null, count: number, mark: Vector | null): RecordBatch => combine(schema, columns, b, rows, b, rows, count, {}, mark);
    if (type.endsWith('Mark')) { this.out.push(make(null, n, new Vector(D.Boolean, n, this.matched))); return; }
    const rows = rowsWhere(this.matched, type.endsWith('Semi') ? 1 : 0);
    this.out.push(make(rows.length === n ? null : rows, rows.length, null));
  }

  // ---- the buffered input ----
  /** The end of the group that begins at `i`. */
  private groupEnd(i: number): number {
    const b = this.buffered!, n = b.numRows;
    if (this.same === null) { const k = this.keys(b, false); this.same = keyOrder(k, k, this.plan.sortOptions, true); }
    const { same } = this;
    let e = i + 1;
    while (e < n && same(i, e) === 0) e++;
    return e;
  }
  /** Moves to the next group if it ends within the batch. */
  private nextGroup(): boolean {
    if (this.buffered === null || this.ends.length !== 1 || this.to === this.buffered.numRows) return false;
    const e = this.groupEnd(this.to);
    if (e === this.buffered.numRows) return false;
    this.from = this.to; this.to = e; this.groupMatched = false;
    return true;
  }
  /** Moves to the next group, reading as many batches as it takes to find its end. */
  async loadGroup(input: Reader, m: Metrics | null): Promise<void> {
    this.groupMatched = false;
    this.release();
    if (this.buffered === null) {
      const b = this.ahead ?? (await input.next());
      this.ahead = null;
      if (b === null) { this.bufferEnded = true; return; }
      this.setBuffered([b]);
      this.from = 0;
    } else this.from = this.to;
    this.to = this.groupEnd(this.from);
    if (m !== null) m.memory.max(this.buffered!.byteSize());
    if (this.to < this.buffered!.numRows) return;
    const parts = [this.buffered!], head = this.keys(this.buffered!, false).map((k) => k.slice(this.from, 1));
    for (;;) {
      const b = await input.next();
      if (b === null) break;
      const k = this.keys(b, false), c = keyOrder(head, k, this.plan.sortOptions, true);
      if (c(0, 0) !== 0) { this.ahead = b; break; }
      parts.push(b);
      if (c(0, b.numRows - 1) !== 0) break;
    }
    if (parts.length > 1) { const start = this.to; this.setBuffered(parts); this.to = this.groupEnd(start); }
    if (m !== null) m.memory.max(this.buffered!.byteSize() + (this.ahead?.byteSize() ?? 0));
  }
  private setBuffered(parts: readonly RecordBatch[]): void {
    const b = concatBatches(parts[0]!.schema, parts), { ends } = this;
    if (this.buffered === null) ends.length = 0;
    let end = this.buffered?.numRows ?? 0;
    for (const p of this.buffered === null ? parts : parts.slice(1)) ends.push((end += p.numRows));
    if (this.full && this.plan.filter !== null) { const t = new Uint8Array(b.numRows); if (this.buffered !== null) t.set(this.tested); this.tested = t; }
    this.buffered = b; this.order = this.same = null;
  }
  /** Lets go of the batches that the last group was the end of. */
  private release(): void {
    const b = this.buffered;
    if (b === null || this.ends[0]! > this.to) return;
    let gone = 0, k = 0;
    for (; k < this.ends.length && this.ends[k]! <= this.to; k++) {
      const end = this.ends[k]!;
      this.freezeStreamed();
      if (this.full) {
        const some = this.alone.findIndex((i) => i >= end);
        this.putAlone(this.alone.splice(0, some < 0 ? this.alone.length : some));
        if (this.plan.filter !== null) this.putAlone(rowsWhere(this.tested.subarray(gone, end), 1).map((i) => i + gone));
      }
      gone = end;
    }
    this.order = this.same = null;
    if (gone === b.numRows) { this.buffered = null; this.ends = []; return; }
    this.buffered = b.slice(gone);
    this.ends = this.ends.slice(k).map((e) => e - gone);
    this.alone = this.alone.map((i) => i - gone);
    this.tested = this.tested.slice(gone);
    this.from -= gone; this.to -= gone;
  }

  // ---- output ----
  private put(b: RecordBatch, rows = b.numRows): void {
    if (!this.deferred) { this.out.push(b); return; }
    this.lateRows += rows;
    if (b.numRows > 0) this.late.push(b);
  }
  private putAlone(rows: ArrayLike<number>): void {
    if (rows.length === 0) return;
    const { schema, columns, left } = this.plan;
    this.put(combine(schema, columns, RecordBatch.empty(left.schema), null, this.buffered!, Int32Array.from(rows), rows.length, { left: true }));
  }
  /** Puts out the pairs collected so far. */
  private freezeStreamed(): void {
    const { n, plan } = this, { filter, schema, columns } = plan;
    if (n === 0) return;
    this.n = 0;
    let si = this.si.subarray(0, n), bi = this.bi.subarray(0, n);
    const s = this.streamed!, b = this.buffered ?? RecordBatch.empty((this.leftStreams ? plan.right : plan.left).schema), [l, r] = this.leftStreams ? [s, b] : [b, s];
    if (filter !== null && !this.outer) {
      const kept = this.leftStreams ? filterPairs(filter, l, si, r, bi) : filterPairs(filter, l, bi, r, si);
      [si, bi] = this.leftStreams ? [kept.li, kept.ri] : [kept.ri, kept.li];
    } else if (filter !== null) {
      const real = rowsWhere(Uint8Array.from(bi, (i) => (i < 0 ? 1 : 0)), 0), y = pick(bi, real), pass = this.test(l, r, pick(si, real), y);
      if (this.full) for (let k = 0; k < y.length; k++) { const i = y[k]!; if (this.tested[i] !== 2) this.tested[i] = 1 + pass[k]!; }
      [si, bi] = this.settle(si, bi, pass);
    }
    if (this.existence) { for (let k = 0; k < si.length; k++) this.matched[si[k]!] = 1; return; }
    const m = si.length;
    this.put(this.leftStreams ? combine(schema, columns, l, si, r, bi, m, { right: this.outer }) : combine(schema, columns, l, bi, r, si, m, { left: this.outer }), n);
  }
  /** One byte for each pair: whether it passes the filter. */
  private test(l: RecordBatch, r: RecordBatch, si: Int32Array, bi: Int32Array): Uint8Array {
    const out = new Uint8Array(si.length), [li, ri] = this.leftStreams ? [si, bi] : [bi, si], rows = passingPairs(this.plan.filter!, l, li, r, ri);
    if (rows === null) return out.fill(1);
    for (let k = 0; k < rows.length; k++) out[rows[k]!] = 1;
    return out;
  }
  /** Drops pairs that did not pass, except that the last one of a streamed row without a partner stays, with nulls. */
  private settle(si: Int32Array, bi: Int32Array, pass: Uint8Array): [Int32Array, Int32Array] {
    const n = si.length, s = new Int32Array(n), b = new Int32Array(n), open = this.from < this.to && this.at > this.from && this.at < this.to;
    let m = 0;
    for (let k = 0, p = 0; k < n; k++) {
      const alone = bi[k]! < 0, last = alone || (k + 1 < n ? si[k + 1] !== si[k] : !open);
      if (alone) this.passed = false;
      if (alone || pass[p++] === 1) { s[m] = si[k]!; b[m++] = bi[k]!; this.passed = true; } else if (last && !this.passed) { s[m] = si[k]!; b[m++] = -1; }
      if (last) this.passed = false;
    }
    return [s.subarray(0, m), b.subarray(0, m)];
  }
  private freezeAll(): void {
    if (this.alone.length > 0) { this.putAlone(this.alone); this.alone = []; }
    this.freezeStreamed();
  }
  private putLate(): void {
    this.lateRows = 0;
    if (this.late.length > 0) this.out.push(concatBatches(this.plan.schema, this.late));
    this.late = [];
  }

  /** Goes on until more input is needed or many rows are ready. */
  advance(): Need {
    const { outer, existence, size, si, bi, matched } = this, filter = this.plan.filter !== null, bufferRows = this.buffered?.numRows ?? 0;
    for (;;) {
      if (this.ended) return 'end';
      if (this.deferred && this.n + this.lateRows >= size) { this.freezeAll(); this.putLate(); return 'room'; }
      const s = this.streamed!, streamRows = s === null ? 0 : s.numRows;
      if (existence && this.bufferEnded) return 'streamed';
      const { row } = this;
      let c = -1;
      if (this.streamEnded) c = 1;
      else if (!this.bufferEnded) { this.order ??= keyOrder(this.keys(s, true), this.keys(this.buffered!, false), this.plan.sortOptions, this.plan.nullEqualsNull); c = this.order(row, this.from); }
      if (c > 0) {
        if (this.full && !this.groupMatched) for (let i = this.from; i < this.to; i++) this.alone.push(i);
        if (!this.nextGroup()) return 'buffered';
        continue;
      }
      if (c < 0) {
        if (outer) { si[this.n] = row; bi[this.n++] = -1; if (this.n >= size) { this.at = 0; this.freezeAll(); if (++this.row >= streamRows) return 'streamed'; return 'room'; } }
      } else if (existence && (!filter || matched[row] === 1)) { matched[row] = 1; this.at = 0; }
      else {
        // Pairs with the rows of the group; `at` says how far that got before the space for pairs was used up.
        if (this.at < this.from) this.at = this.from;
        const { to } = this, k = Math.min(to - this.at, size - this.n), end = this.n + k;
        for (let i = this.n, j = this.at; i < end; i++, j++) { si[i] = row; bi[i] = j; }
        this.n = end; this.at += k;
        if (end === size) {
          if (this.at === to) this.groupMatched = true;
          this.freezeAll();
          if (this.at < to) return 'room';
          this.at = 0;
          if (++this.row >= streamRows) return 'streamed';
          return 'room';
        }
        this.groupMatched = true;
        this.at = 0;
      }
      if (++this.row >= streamRows) return 'streamed';
    }
  }
  finish(): void {
    this.freezeAll();
    this.finishStreamed();
    this.putLate();
    this.out.finish();
  }
}

export async function* runMergeJoin(plan: SortMergeJoinExec, partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  const m = metricsOf(plan, partition, ctx), join = new Merge(plan, ctx.batchSize), { out } = join, leftStreams = !plan.type.startsWith('Right');
  const streamed = new Reader(leftStreams ? plan.left : plan.right, partition, ctx, m), buffered = new Reader(leftStreams ? plan.right : plan.left, partition, ctx, m);
  try {
    join.setStreamed(await streamed.next());
    for (let need: Need = join.ended ? 'end' : 'buffered'; need !== 'end';) {
      if (need === 'streamed') join.setStreamed(await streamed.next()); else if (need === 'buffered') await join.loadGroup(buffered, m);
      const stop = m?.joinTime.time();
      need = join.advance();
      stop?.();
      for (let r = out.take(); r !== null; r = out.take()) yield r;
      await ctx.breathe();
    }
    join.finish();
    for (let r = out.take(); r !== null; r = out.take()) yield r;
  } finally { await streamed.close(); await buffered.close(); }
}
