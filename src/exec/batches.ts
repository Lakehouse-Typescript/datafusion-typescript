/* Helpers for operators that produce, collect or merge batches. */
import { RecordBatch, concatBatches } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import { sizeAs, sizeFor } from '../arrow/size.ts';
import type { ExecutionPlan, TaskContext } from '../physical/plan.ts';
import type { AggregateExec } from './aggregate.ts';

/**
 * Turns many small batches into batches of `size` rows, except the last. Large batches pass through as they are when
 * nothing is waiting. Call `push` for each input and then drain `take()` until it gives null; call `finish()` at the end.
 */
export class Coalescer {
  private readonly schema: Schema;
  private readonly size: number;
  /** Rows still allowed out. */
  private left: number;
  private waiting: RecordBatch[] = [];
  private rows = 0;
  private readonly ready: RecordBatch[] = [];
  /** Batches with more rows are not split or joined with others. */
  private readonly large: number;
  constructor(schema: Schema, size: number, fetch: number | null = null, large = size >> 1) { this.schema = schema; this.size = size; this.left = fetch ?? Infinity; this.large = large; }
  /** Set once the limit is reached: more input changes nothing. */
  get isFull(): boolean { return this.left <= 0; }
  push(b: RecordBatch): void {
    const n = Math.min(b.numRows, this.left), { size, large } = this;
    if (n === 0) return;
    this.left -= n;
    const kept = b.slice(0, n);
    if (n > large && (this.rows === 0 || this.rows > large)) { this.flush(); this.ready.push(kept); return; }
    let at = 0;
    for (let room = size - this.rows; n - at > room; room = size) { this.add(kept.slice(at, room)); at += room; this.flush(); }
    this.add(at === 0 ? kept : kept.slice(at, n - at));
    if (this.rows >= size) this.flush();
  }
  private add(b: RecordBatch): void { this.waiting.push(b); this.rows += b.numRows; }
  private flush(): void {
    if (this.rows === 0) return;
    let b = concatBatches(this.schema, this.waiting);
    // The columns of a single batch may belong to somebody else, whose size must not change.
    if (this.waiting.length === 1) b = new RecordBatch(b.schema, b.columns.map((c) => c.withValidity(c.validity)), b.numRows);
    for (const c of b.columns) sizeFor(c, this.size);
    this.ready.push(b);
    this.waiting = [];
    this.rows = 0;
  }
  finish(): void { this.flush(); }
  take(): RecordBatch | null { return this.ready.shift() ?? null; }
  /** Everything that is ready. */
  *drain(): Generator<RecordBatch, void, undefined> { for (let b = this.take(); b !== null; b = this.take()) yield b; }
}

/** Splits a large batch into batches of at most `size` rows. */
export function* splitBatch(b: RecordBatch, size: number): Generator<RecordBatch, void, undefined> {
  if (b.numRows <= size) { if (b.numRows > 0) yield b; return; }
  for (let at = 0; at < b.numRows; at += size) { const s = b.slice(at, Math.min(size, b.numRows - at)); s.columns.forEach((c, i) => sizeAs(c, b.columns[i]!)); yield s; }
}
/** Reads one partition to its end. */
export async function collectPartition(p: ExecutionPlan, partition: number, ctx: TaskContext): Promise<RecordBatch[]> {
  const out: RecordBatch[] = [];
  for await (const b of p.execute(partition, ctx)) if (b.numRows > 0) out.push(b);
  return out;
}

/** A queue between producers that run on their own and one reader, holding at most `capacity` items. */
export class Channel<T> {
  private readonly items: T[] = [];
  private readonly capacity: number;
  private closed = false;
  private failure: { readonly error: unknown } | null = null;
  private reader: (() => void) | null = null;
  private writers: (() => void)[] = [];
  /** Set when the reader has gone: producers should stop. */
  abandoned = false;
  constructor(capacity = 4) { this.capacity = capacity; }
  /** Resolves when there is room for more. False means that nobody reads any longer. */
  async send(v: T): Promise<boolean> {
    if (this.abandoned) return false;
    this.items.push(v);
    this.wake();
    while (this.items.length > this.capacity && !this.abandoned) await new Promise<void>((r) => this.writers.push(r));
    return !this.abandoned;
  }
  close(): void { this.closed = true; this.wake(); }
  fail(error: unknown): void { this.failure ??= { error }; this.closed = true; this.wake(); }
  private wake(): void { const r = this.reader; this.reader = null; r?.(); }
  private release(): void { for (const w of this.writers.splice(0)) w(); }
  abandon(): void { this.abandoned = true; this.items.length = 0; this.release(); }
  async *[Symbol.asyncIterator](): AsyncGenerator<T, void, undefined> {
    try {
      for (;;) {
        while (this.items.length > 0) { const v = this.items.shift()!; if (this.items.length <= this.capacity) this.release(); yield v; }
        if (this.failure !== null) throw this.failure.error;
        if (this.closed) return;
        await new Promise<void>((r) => { this.reader = r; });
      }
    } finally { this.abandon(); }
  }
}
const ROWWISE = new Set(['ProjectionExec', 'FilterExec', 'SortExec', 'SortExec(TopK)', 'CooperativeExec']);
/** Lets an aggregation below know that it does not matter which partition a group ends up in. */
export function mixPartitions(p: ExecutionPlan, ctx: TaskContext): void {
  while (ROWWISE.has(p.name) || (p as AggregateExec).mode === 'Partial') p = p.children[0]!;
  if (p.name === 'AggregateExec') ctx.shared(p, () => true, 'mixed');
}
/** Reads all partitions at the same time, in whatever order rows arrive. */
export async function* mergePartitions(p: ExecutionPlan, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  const n = p.partitioning.count;
  if (n === 1) { yield* p.execute(0, ctx); return; }
  mixPartitions(p, ctx);
  // All partitions get what they reserve before the first one runs.
  const ch = new Channel<RecordBatch>(n), all = Array.from({ length: n }, (_, i) => p.execute(i, ctx));
  let open = n;
  for (const rows of all) {
    void (async () => {
      try { for await (const b of rows) if (!(await ch.send(b))) return; } catch (e) { ch.fail(e); return; }
      if (--open === 0) ch.close();
    })();
  }
  if (n === 0) ch.close();
  yield* ch;
}
/** Runs a whole plan, all partitions together. */
export async function collect(p: ExecutionPlan, ctx: TaskContext): Promise<RecordBatch[]> {
  const out: RecordBatch[] = [];
  for await (const b of mergePartitions(p, ctx)) if (b.numRows > 0) out.push(b);
  return out;
}
