// Ported from Apache DataFusion's physical-plan/joins/nested_loop_join.rs (Apache-2.0).
/* Running a nested loop join: each batch of the right input is tried with every row of the left one. */
import { RecordBatch } from '../arrow/batch.ts';
import { DataType as D } from '../arrow/datatype.ts';
import { Vector } from '../arrow/vector.ts';
import type { TaskContext } from '../physical/plan.ts';
import { Coalescer } from './batches.ts';
import { readBuildSide } from './join-build.ts';
import type { NestedLoopJoinExec } from './join-nested.ts';
import { PairFinder, type PairSink } from './join-pairwise.ts';
import { rowsWhere } from './join-rows.ts';
import { type JoinMetrics, combine, emitsLeftAtEnd, isExistence, joinMetrics } from './join-utils.ts';

interface Build { readonly batch: RecordBatch; readonly visited: Uint8Array | null; readers: number }
async function build(plan: NestedLoopJoinExec, ctx: TaskContext, m: JoinMetrics | null): Promise<Build> {
  const { left, right, filter, columns } = plan, used = [...columns, ...(filter?.columns ?? [])].flatMap((c) => (c.side === 'left' ? [c.index] : []));
  const batch = await readBuildSide(left, 0, ctx, m, used);
  return { batch, visited: emitsLeftAtEnd(plan.type) ? new Uint8Array(batch.numRows) : null, readers: right.partitioning.count };
}
/** Rows of one input that are kept with or without a partner, once it is known which have one. */
function* kept({ type, schema, columns, left, right }: NestedLoopJoinExec, b: RecordBatch, side: 'left' | 'right', seen: Uint8Array, size: number): Generator<RecordBatch, void, undefined> {
  const other = RecordBatch.empty((side === 'left' ? right : left).schema), n = b.numRows;
  const make = (rows: Int32Array | null, count: number, mark: Vector | null): RecordBatch => (side === 'left' ? combine(schema, columns, b, rows, other, null, count, { right: true }, mark) : combine(schema, columns, other, null, b, rows, count, { left: true }, mark));
  if (type.endsWith('Mark')) { if (n > 0) yield make(null, n, new Vector(D.Boolean, n, seen)); return; }
  const rows = rowsWhere(seen, type.endsWith('Semi') ? 1 : 0);
  for (let at = 0; at < rows.length; at += size) { const part = rows.subarray(at, at + size); yield make(part.length === n ? null : part, part.length, null); }
}

export async function* runNestedLoop(plan: NestedLoopJoinExec, partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  const { type, schema, columns, right, filter } = plan, m = joinMetrics(plan, partition, ctx);
  const selectivity = ctx.analyze ? ctx.metrics(plan).ratio('selectivity', partition, { level: 'summary' }) : null;
  if (ctx.analyze) ctx.metrics(plan).spills(partition);
  const b = await ctx.shared(plan, () => build(plan, ctx, m)), finder = new PairFinder(b.batch, filter, ctx.batchSize), out = new Coalescer(schema, ctx.batchSize, null, Infinity);
  const tracksRight = type === 'Full' || type.startsWith('Right');
  let rows = 0;
  const count = (r: RecordBatch): RecordBatch => { rows += r.numRows; selectivity?.addRatio(r.numRows, 0); return r; };
  for await (const batch of right.execute(partition, ctx)) {
    const n = batch.numRows;
    if (m !== null) { m.inputBatches.value++; m.inputRows.value += n; }
    if (n === 0) continue;
    const stop = m?.joinTime.time(), seen = tracksRight ? new Uint8Array(n) : null;
    const sink: PairSink | null = isExistence(type) ? null : (li, ri) => out.push(combine(schema, columns, b.batch, li, batch, ri, li.length));
    await finder.run(batch, { left: b.visited, right: seen }, sink, ctx);
    selectivity?.addRatio(0, b.batch.numRows * n);
    if (seen !== null) for (const part of kept(plan, batch, 'right', seen, ctx.batchSize)) out.push(part);
    stop?.();
    for (let r = out.take(); r !== null; r = out.take()) yield count(r);
  }
  if (b.visited !== null && --b.readers === 0) {
    for (const part of kept(plan, b.batch, 'left', b.visited, ctx.batchSize)) {
      out.push(part);
      for (let r = out.take(); r !== null; r = out.take()) yield count(r);
      await ctx.breathe();
    }
  }
  out.finish();
  for (let r = out.take(); r !== null; r = out.take()) yield count(r);
  // The original sends a batch without rows then. It shows in metrics and as a batch of a table that is made from the result.
  if (rows === 0) yield RecordBatch.empty(schema);
}
