// Ported from Apache DataFusion's physical-plan/joins/sort_merge_join/{materializing_stream,bitwise_stream}.rs (Apache-2.0).
/* Running a sort merge join: both inputs are read side by side, and rows of one are paired with the group of equal keys of the other. */
import { RecordBatch, concatBatches } from '../arrow/batch.ts';
import { batchSize, sizeExact } from '../arrow/size.ts';
import { type Vector, concat } from '../arrow/vector.ts';
import type { Metric } from '../physical/metrics.ts';
import type { ExecutionPlan, TaskContext } from '../physical/plan.ts';
import { Coalescer } from './batches.ts';
import { type KeyOrder, keyOrder } from './join-keys.ts';
import { Part, PartMemory, existenceOnDisk, gather, partsOf, putExisting } from './join-merge-spill.ts';
import type { SortMergeJoinExec } from './join-merge.ts';
import { rowsWhere } from './join-rows.ts';
import { type JoinShape, combine, filterPairs, isExistence, passing } from './join-utils.ts';

interface Metrics { readonly joinTime: Metric; readonly inputBatches: Metric; readonly inputRows: Metric; readonly memory: Metric }
function metricsOf(plan: ExecutionPlan, partition: number, ctx: TaskContext): Metrics | null {
  if (!ctx.analyze) return null;
  const m = ctx.metrics(plan), rows = { category: 'rows' } as const;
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
type Need = 'streamed' | 'buffered' | 'room' | 'disk' | 'end';
/**
 * The state of the join. One input is streamed: its rows come out in order. Of the other one, the group of rows with the
 * current key is kept, and all of the batches that it is in.
 */
class Merge {
  private readonly plan: SortMergeJoinExec;
  /** The output, which may still have columns that the projection drops. */
  private readonly shape: JoinShape;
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

  /** The buffered rows in one batch, unless they stay `apart`. */
  private buffered: RecordBatch | null = null;
  /** Their number and their keys. */
  private count = 0;
  private held: readonly Vector[] = [];
  /** Where the original batches end that the buffered rows are from. */
  private ends: number[] = [];
  /** A batch that begins with another key than the current group. */
  private ahead: Part | null = null;
  /** When memory is limited, batches stay as they are, so that each of them can go to disk. */
  private readonly apart: boolean;
  /** Keeps count of the memory for buffered batches, if anyone wants to know. */
  private readonly memory: PartMemory | null;
  /** With `memory`: the original batches, and `ahead`. */
  private parts: Part[] = [];
  /** Batches to bring back from disk before the join can go on. */
  private wanted: Part[] = [];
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
  constructor(plan: SortMergeJoinExec, shape: JoinShape, size: number, memory: PartMemory | null, limited: boolean) {
    const { type, filter } = plan;
    this.plan = plan; this.shape = shape; this.size = size; this.memory = memory;
    this.leftStreams = !type.startsWith('Right');
    this.existence = isExistence(type); this.full = type === 'Full'; this.outer = this.full || type === 'Left' || type === 'Right';
    this.deferred = filter !== null && this.outer;
    this.apart = limited && !this.existence;
    this.out = new Coalescer(shape.schema, size);
    this.si = new Int32Array(size); this.bi = new Int32Array(size);
  }
  private keys(b: RecordBatch, streamed: boolean): Vector[] { return this.plan.on.map(([l, r]) => (streamed === this.leftStreams ? l : r).column(b)); }
  get ended(): boolean { return (this.streamEnded && (this.bufferEnded || !this.full)) || (this.bufferEnded && (this.plan.type === 'Inner' || this.plan.type.endsWith('Semi'))); }

  // ---- the streamed input ----
  async setStreamed(b: RecordBatch | null): Promise<void> {
    if (this.wants()) await this.load();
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
    putExisting(this.plan.type, this.shape, b, this.matched, this.out);
  }

  // ---- the buffered input ----
  /** Reads a batch and takes memory for it. */
  private async read(input: Reader): Promise<Part | null> {
    const b = await input.next();
    if (b === null) return null;
    const p = new Part(b, this.keys(b, false));
    if (this.memory !== null) { if (!this.existence) await this.memory.add(p); this.parts.push(p); }
    return p;
  }
  /** Finds the batches on disk that are needed to put out the pairs so far and those with rows from `from` up to `to`. A full join wants the batches from `first` up to `last` as well. */
  private wants(from = 0, to = 0, first = 0, last = this.parts.length): boolean {
    const { memory, parts, ends } = this;
    if (memory === null || memory.onDisk === 0) return false;
    const used = new Uint8Array(parts.length);
    partsOf(ends, this.bi, this.n, used);
    for (let p = 0; p < ends.length; p++) if (from < ends[p]! && to > (p === 0 ? 0 : ends[p - 1]!)) used[p] = 1;
    if (this.full) used.fill(1, first, last);
    this.wanted = parts.filter((p, i) => used[i] === 1 && p.batch === null);
    return this.wanted.length > 0;
  }
  async load(): Promise<void> { for (const p of this.wanted) await this.memory!.load(p); this.wanted = []; }
  /** Gives back all memory and removes files. */
  async close(): Promise<void> { for (const p of this.parts.splice(0)) await this.memory!.drop(p); }

  /** The end of the group that begins at `i`. */
  private groupEnd(i: number): number {
    const { count: n, held } = this, same = (this.same ??= keyOrder(held, held, this.plan.sortOptions, true));
    let e = i + 1;
    while (e < n && same(i, e) === 0) e++;
    return e;
  }
  /** Moves to the next group if it ends within the batch. */
  private nextGroup(): boolean {
    if (this.count === 0 || this.ends.length !== 1 || this.to === this.count) return false;
    const e = this.groupEnd(this.to);
    if (e === this.count) return false;
    this.from = this.to; this.to = e; this.groupMatched = false;
    return true;
  }
  /** Moves to the next group, reading as many batches as it takes to find its end. */
  async loadGroup(input: Reader): Promise<void> {
    this.groupMatched = false;
    await this.release();
    if (this.count === 0) {
      const p = this.ahead ?? (await this.read(input));
      this.ahead = null;
      if (p === null) { this.bufferEnded = true; return; }
      this.addBuffered([p]);
      this.from = 0;
    } else this.from = this.to;
    this.to = this.groupEnd(this.from);
    if (this.to < this.count) return;
    const parts: Part[] = [], head = this.held.map((k) => k.slice(this.from, 1));
    for (;;) {
      const p = await this.read(input);
      if (p === null) break;
      const c = keyOrder(head, p.keys, this.plan.sortOptions, true);
      if (c(0, 0) !== 0) { this.ahead = p; break; }
      parts.push(p);
      if (c(0, p.rows - 1) !== 0) break;
    }
    if (parts.length > 0) { const start = this.to; this.addBuffered(parts); this.to = this.groupEnd(start); }
  }
  private addBuffered(parts: readonly Part[]): void {
    const { buffered, count, ends } = this;
    if (count === 0) ends.length = 0;
    for (const p of parts) ends.push((this.count += p.rows));
    if (count === 0 && parts.length === 1) { this.buffered = this.apart ? null : parts[0]!.batch; this.held = parts[0]!.keys; }
    else if (this.apart) this.held = this.plan.on.map((_, i) => concat([...(count === 0 ? [] : [this.held[i]!]), ...parts.map((p) => p.keys[i]!)]));
    else {
      const all = parts.map((p) => p.batch!);
      if (buffered !== null) all.unshift(buffered);
      this.buffered = concatBatches(all[0]!.schema, all);
      this.held = this.keys(this.buffered, false);
    }
    if (this.full && this.plan.filter !== null) { const t = new Uint8Array(this.count); if (count > 0) t.set(this.tested); this.tested = t; }
    this.order = this.same = null;
  }
  /** Lets go of the batches that the last group was the end of. */
  private async release(): Promise<void> {
    if (this.count === 0 || this.ends[0]! > this.to) return;
    let gone = 0, k = 0;
    for (; k < this.ends.length && this.ends[k]! <= this.to; k++) {
      const end = this.ends[k]!;
      if (this.wants(0, 0, k, k + 1)) await this.load();
      this.freezeStreamed();
      if (this.full) {
        const some = this.alone.findIndex((i) => i >= end);
        this.putAlone(this.alone.splice(0, some < 0 ? this.alone.length : some));
        if (this.plan.filter !== null) this.putAlone(rowsWhere(this.tested.subarray(gone, end), 1).map((i) => i + gone));
      }
      if (this.memory !== null) await this.memory.drop(this.parts[k]!);
      gone = end;
    }
    this.order = this.same = null;
    this.parts.splice(0, k);
    this.count -= gone;
    if (this.count === 0) { this.buffered = null; this.held = this.ends = []; return; }
    this.buffered = this.buffered?.slice(gone) ?? null;
    this.held = this.held.map((v) => v.slice(gone, this.count));
    this.ends = this.ends.slice(k).map((e) => e - gone);
    this.alone = this.alone.map((i) => i - gone);
    this.tested = this.tested.slice(gone);
    this.from -= gone; this.to -= gone;
  }
  /** Bytes of the current group. Where it goes up to the end of a batch, all of that batch counts. */
  private groupBytes(): number {
    let sum = 0;
    this.ends.forEach((end, p) => {
      const { batch, rows } = this.parts[p]!, start = Math.max(this.from, end - rows), stop = Math.min(this.to, end);
      if (start < stop) { const whole = batchSize(batch!.columns); sum += stop < end ? Math.ceil(whole / rows) * (stop - start) : whole; }
    });
    return sum;
  }
  /** The buffered batch that some rows are in, and where they are there. */
  private rowsIn(rows: Int32Array): { readonly batch: RecordBatch; readonly rows: Int32Array } {
    const empty = (): RecordBatch => RecordBatch.empty((this.leftStreams ? this.plan.right : this.plan.left).schema);
    return this.apart ? gather(this.parts, this.ends, rows, empty) : { batch: this.buffered ?? empty(), rows };
  }

  // ---- output ----
  private put(b: RecordBatch, rows = b.numRows): void {
    sizeExact(b.columns);
    if (!this.deferred) { this.out.push(b); return; }
    this.lateRows += rows;
    if (b.numRows > 0) this.late.push(b);
  }
  private putAlone(rows: ArrayLike<number>): void {
    if (rows.length === 0) return;
    const { left } = this.plan, { schema, columns } = this.shape, { batch, rows: at } = this.rowsIn(Int32Array.from(rows));
    this.put(combine(schema, columns, RecordBatch.empty(left.schema), null, batch, at, rows.length, { left: true }));
  }
  /** Puts out the pairs collected so far. */
  private freezeStreamed(): void {
    const { n, plan: { filter }, shape: { schema, columns } } = this;
    if (n === 0) return;
    this.n = 0;
    const was = this.bi.subarray(0, n), { batch: b, rows } = this.rowsIn(was), s = this.streamed!;
    let si = this.si.subarray(0, n), bi = rows;
    const [l, r] = this.leftStreams ? [s, b] : [b, s];
    if (filter !== null && !this.outer) {
      const kept = this.leftStreams ? filterPairs(filter, l, si, r, bi) : filterPairs(filter, l, bi, r, si);
      [si, bi] = this.leftStreams ? [kept.li, kept.ri] : [kept.ri, kept.li];
    } else if (filter !== null && !this.bufferEnded) {
      // DataFusion evaluates the whole candidate batch, including null-extended rows.
      // Once the buffered side ends, the remaining streamed rows pass through directly.
      const pass = this.test(l, r, si, bi);
      if (this.full) for (let k = 0; k < n; k++) { const i = was[k]!; if (i >= 0 && this.tested[i] !== 2) this.tested[i] = 1 + pass[k]!; }
      [si, bi] = this.settle(si, bi, pass);
    }
    if (this.existence) { for (let k = 0; k < si.length; k++) this.matched[si[k]!] = 1; return; }
    const m = si.length;
    this.put(this.leftStreams ? combine(schema, columns, l, si, r, bi, m, { right: this.outer }) : combine(schema, columns, l, bi, r, si, m, { left: this.outer }), n);
  }
  /** One byte for each pair: whether it passes the filter. */
  private test(l: RecordBatch, r: RecordBatch, si: Int32Array, bi: Int32Array): Uint8Array {
    const out = new Uint8Array(si.length), filter = this.plan.filter!;
    const [li, ri] = this.leftStreams ? [si, bi] : [bi, si];
    const missing = bi.includes(-1);
    const batch = combine(filter.schema, filter.columns, l, li, r, ri, si.length, this.leftStreams ? { right: missing } : { left: missing });
    const rows = passing(filter.expr.evaluate(batch));
    if (rows === null) return out.fill(1);
    for (let k = 0; k < rows.length; k++) out[rows[k]!] = 1;
    return out;
  }
  /** Drops pairs that did not pass, except that the last one of a streamed row without a partner stays, with nulls. */
  private settle(si: Int32Array, bi: Int32Array, pass: Uint8Array): [Int32Array, Int32Array] {
    const n = si.length, s = new Int32Array(n), b = new Int32Array(n), open = this.from < this.to && this.at > this.from && this.at < this.to;
    let m = 0;
    for (let k = 0; k < n; k++) {
      const alone = bi[k]! < 0, last = alone || (k + 1 < n ? si[k + 1] !== si[k] : !open);
      if (alone) this.passed = false;
      if (alone || pass[k] === 1) { s[m] = si[k]!; b[m++] = bi[k]!; this.passed = true; } else if (last && !this.passed) { s[m] = si[k]!; b[m++] = -1; }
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
    if (this.late.length > 0) this.out.push(concatBatches(this.shape.schema, this.late));
    this.late = [];
  }

  /** Goes on until more input is needed or many rows are ready. */
  advance(): Need {
    const { outer, existence, size, si, bi, matched } = this, filter = this.plan.filter !== null;
    for (;;) {
      if (this.ended) return 'end';
      // Rows that wait for the filter come out once a streamed row is done with all of its group.
      if (this.deferred && this.n + this.lateRows >= size && !(this.at > this.from && this.at < this.to)) { if (this.wants()) return 'disk'; this.freezeAll(); this.putLate(); return 'room'; }
      const s = this.streamed!, streamRows = s === null ? 0 : s.numRows;
      if (existence && this.bufferEnded) return 'streamed';
      const { row } = this;
      let c = -1;
      if (this.streamEnded) c = 1;
      else if (!this.bufferEnded) { this.order ??= keyOrder(this.keys(s, true), this.held, this.plan.sortOptions, this.plan.nullEqualsNull); c = this.order(row, this.from); }
      if (c > 0) {
        if (this.full && !this.groupMatched) for (let i = this.from; i < this.to; i++) this.alone.push(i);
        if (!this.nextGroup()) return 'buffered';
        continue;
      }
      if (c < 0) {
        if (outer) { if (this.n + 1 >= size && this.wants()) return 'disk'; si[this.n] = row; bi[this.n++] = -1; if (this.n >= size) { this.at = 0; this.freezeAll(); if (++this.row >= streamRows) return 'streamed'; return 'room'; } }
      } else if (existence && (!filter || matched[row] === 1)) { matched[row] = 1; this.at = 0; }
      else {
        if (existence && !this.groupMatched && this.memory !== null) { this.memory.note(this.groupBytes()); this.groupMatched = true; }
        // Pairs with the rows of the group; `at` says how far that got before the space for pairs was used up.
        if (this.at < this.from) this.at = this.from;
        const { to } = this, k = Math.min(to - this.at, size - this.n), end = this.n + k;
        if (end === size && this.wants(this.at, this.at + k)) return 'disk';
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
  async finish(): Promise<void> {
    if (this.wants()) await this.load();
    this.freezeAll();
    this.finishStreamed();
    this.putLate();
    this.out.finish();
  }
}

export async function* runMergeJoin(plan: SortMergeJoinExec, partition: number, ctx: TaskContext, shape: JoinShape): AsyncGenerator<RecordBatch, void, undefined> {
  const { type, filter } = plan, leftStreams = !type.startsWith('Right'), [outer, inner] = leftStreams ? [plan.left, plan.right] : [plan.right, plan.left];
  const memory = ctx.reserve(`SMJStream[${partition}]`, true), spiller = ctx.spiller(plan, inner.schema, partition), m = metricsOf(plan, partition, ctx), { limited } = memory, peak = m?.memory ?? null;
  const streamed = new Reader(outer, partition, ctx, m), buffered = new Reader(inner, partition, ctx, m), counts = (limited || peak !== null) && (filter !== null || !isExistence(type));
  const join = new Merge(plan, shape, ctx.batchSize, counts ? new PartMemory(memory, spiller, peak) : null, limited), { out } = join;
  try {
    if (limited && isExistence(type) && filter !== null) { yield* existenceOnDisk(plan, shape, streamed, buffered, out, memory, spiller, peak, ctx); return; }
    await join.setStreamed(await streamed.next());
    for (let need: Need = join.ended ? 'end' : 'buffered'; need !== 'end';) {
      if (need === 'streamed') await join.setStreamed(await streamed.next()); else if (need === 'buffered') await join.loadGroup(buffered); else if (need === 'disk') await join.load();
      const stop = m?.joinTime.time();
      need = join.advance();
      stop?.();
      for (let r = out.take(); r !== null; r = out.take()) yield r;
      await ctx.breathe();
    }
    await join.finish();
    for (let r = out.take(); r !== null; r = out.take()) yield r;
  } finally { await streamed.close(); await buffered.close(); await join.close(); memory.close(); }
}
