/* What a nested loop join sends on. */
import { RecordBatch } from '../arrow/batch.ts';
import { DataType as D } from '../arrow/datatype.ts';
import { Vector } from '../arrow/vector.ts';
import type { Metric } from '../physical/metrics.ts';
import type { TaskContext } from '../physical/plan.ts';
import { Coalescer } from './batches.ts';
import type { NestedLoopJoinExec } from './join-nested.ts';
import type { PairFinder, PairSink } from './join-pairwise.ts';
import { rowsWhere } from './join-rows.ts';
import { combine, isExistence } from './join-utils.ts';

/** Rows of one input that are kept with or without a partner, once it is known which have one. */
export function* kept({ type, schema, columns, left, right }: NestedLoopJoinExec, b: RecordBatch, side: 'left' | 'right', seen: Uint8Array, size: number): Generator<RecordBatch, void, undefined> {
  const other = RecordBatch.empty((side === 'left' ? right : left).schema), n = b.numRows;
  const make = (rows: Int32Array | null, count: number, mark: Vector | null): RecordBatch => (side === 'left' ? combine(schema, columns, b, rows, other, null, count, { right: true }, mark) : combine(schema, columns, other, null, b, rows, count, { left: true }, mark));
  if (type.endsWith('Mark')) { if (n > 0) yield make(null, n, new Vector(D.Boolean, n, seen)); return; }
  const rows = rowsWhere(seen, type.endsWith('Semi') ? 1 : 0);
  for (let at = 0; at < rows.length; at += size) { const part = rows.subarray(at, at + size); yield make(part.length === n ? null : part, part.length, null); }
}

/** What one partition gives, put together to full batches. */
export class NestedOutput {
  private readonly plan: NestedLoopJoinExec;
  private readonly batches: Coalescer;
  private readonly selectivity: Metric | null;
  private rows = 0;
  constructor(plan: NestedLoopJoinExec, partition: number, ctx: TaskContext) {
    this.plan = plan; this.batches = new Coalescer(plan.schema, ctx.batchSize, null, Infinity);
    this.selectivity = ctx.analyze ? ctx.metrics(plan).ratio('selectivity', partition, { level: 'summary' }) : null;
  }
  push(b: RecordBatch): void { this.batches.push(b); }
  tried(pairs: number): void { this.selectivity?.addRatio(0, pairs); }
  /** Finds the pairs of a batch and marks the rows that have a partner. */
  find(finder: PairFinder, left: RecordBatch, visited: Uint8Array | null, b: RecordBatch, seen: Uint8Array | null, ctx: TaskContext): Promise<void> {
    const { type, schema, columns } = this.plan;
    const sink: PairSink | null = isExistence(type) ? null : (li, ri) => this.push(combine(schema, columns, left, li, b, ri, li.length));
    this.tried(left.numRows * b.numRows);
    return finder.run(b, { left: visited, right: seen }, sink, ctx);
  }
  *ready(): Generator<RecordBatch, void, undefined> {
    for (let r = this.batches.take(); r !== null; r = this.batches.take()) { this.rows += r.numRows; this.selectivity?.addRatio(r.numRows, 0); yield r; }
  }
  *end(): Generator<RecordBatch, void, undefined> {
    this.batches.finish();
    yield* this.ready();
    // The original sends a batch without rows then. It shows in metrics and as a batch of a table that is made from the result.
    if (this.rows === 0) yield RecordBatch.empty(this.plan.schema);
  }
}
