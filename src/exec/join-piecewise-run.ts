// Ported from Apache DataFusion's physical-plan/joins/piecewise_merge_join/*.rs (Apache-2.0).
/* Running a piecewise merge join: the left input is sorted so that the matches of a row are all rows from some position on. */
import { RecordBatch } from '../arrow/batch.ts';
import { compare } from '../arrow/compare.ts';
import { DataType as D } from '../arrow/datatype.ts';
import { batchSize, sizeCopied } from '../arrow/size.ts';
import { sortIndices } from '../arrow/sort.ts';
import { Scalar, Vector, toVector } from '../arrow/vector.ts';
import type { TaskContext } from '../physical/plan.ts';
import { Coalescer } from './batches.ts';
import { readBuildSide } from './join-build.ts';
import { type KeyOrder, keyOrder } from './join-keys.ts';
import type { PiecewiseMergeJoinExec } from './join-piecewise.ts';
import { BuildMemory } from './join-memory.ts';
import { rowsWhere } from './join-rows.ts';
import { type ColumnIndex, type JoinMetrics, combine, joinMetrics, joinShape, passing, pick } from './join-utils.ts';

/** The left input, sorted. */
interface Buffered {
  readonly batch: RecordBatch;
  readonly keys: Vector;
  /** Where the rows are whose key is not null. */
  readonly start: number;
  readonly end: number;
  /** All rows from here up to `end` have a match. */
  matched: number;
  /** How many partitions of the right input have not been read to their end. */
  readers: number;
}
async function buffer(plan: PiecewiseMergeJoinExec, ctx: TaskContext, m: JoinMetrics | null): Promise<Buffered> {
  const { buffered, streamed, on, sort } = plan, memory = new BuildMemory(ctx, 'PiecewiseMergeJoinInput', m?.buildMemory ?? null), side = await readBuildSide(buffered, 0, ctx, m, memory), { batch } = side, keys = on[0].column(batch), n = batch.numRows, nulls = keys.type.kind === 'Null' ? n : keys.nullCount;
  if (memory.counts) memory.take(side.size + batchSize([keys]));
  const [start, end] = sort.nullsFirst ? [nulls, n] : [0, n - nulls];
  return { batch, keys, start, end, matched: end, readers: streamed.partitioning.count };
}
/** The first of the rows from `lo` up to `hi` that matches, given that all rows after it do too. */
function firstMatch(order: KeyOrder, row: number, lo: number, hi: number, onEqual: boolean): number {
  while (lo < hi) { const mid = (lo + hi) >> 1, c = order(row, mid); if (c < 0 || (c === 0 && onEqual)) hi = mid; else lo = mid + 1; }
  return lo;
}
/** The position of the value that sorts first, or null if all are null. */
function extremeRow(v: Vector, descending: boolean): number | null {
  const order = keyOrder([v], [v], [{ descending, nullsFirst: !descending }], true), valid = v.nullCount === 0 ? null : v.validBytes();
  let best = -1;
  for (let i = 0; i < v.length; i++) if (valid === null || valid[i] === 1) if (best < 0 || order(i, best) < 0) best = i;
  return best < 0 ? null : best;
}
const columnsOf = (plan: PiecewiseMergeJoinExec): readonly ColumnIndex[] => joinShape(plan.buffered.schema, plan.streamed.schema, plan.type).columns;

/** Notes that the rows of the left input were copied in ranges. */
function copied(b: RecordBatch, columns: readonly ColumnIndex[]): RecordBatch { b.columns.forEach((c, i) => { if (columns[i]!.side === 'left') sizeCopied(c); }); return b; }
/** Inner, left, right and full joins. */
async function* pairs(plan: PiecewiseMergeJoinExec, partition: number, ctx: TaskContext, m: JoinMetrics | null): AsyncGenerator<RecordBatch, void, undefined> {
  const { type, schema, streamed, on, op, sort } = plan, b = await ctx.shared(plan, () => buffer(plan, ctx, m)), { batch: left, start, end } = b;
  const size = ctx.batchSize, columns = columnsOf(plan), onEqual = op.endsWith('='), li = new Int32Array(size), ri = new Int32Array(size), outer = type === 'Right' || type === 'Full';
  for await (const batch of streamed.execute(partition, ctx)) {
    const n = batch.numRows, keys = on[1].column(batch), order = keyOrder([keys], [b.keys], [sort], false), can = new Uint8Array(n), valid = keys.type.kind !== 'Null' && keys.nullCount === 0 ? null : keys.validBytes();
    if (m !== null) { m.inputBatches.value++; m.inputRows.value += n; }
    // The last row on the left is the one that matches most easily: rows that do not match it match nothing.
    if (start < end) for (let i = 0; i < n; i++) { if (valid !== null && valid[i] === 0) continue; const c = order(i, end - 1); if (c < 0 || (c === 0 && onEqual)) can[i] = 1; }
    if (outer) { const alone = rowsWhere(can, 0); for (let at = 0; at < alone.length; at += size) { const rows = alone.subarray(at, at + size); yield combine(schema, columns, left, null, batch, rows.length === n ? null : rows, rows.length, { left: true }); } }
    const some = rowsWhere(can, 1), k = some.length === n ? keys : keys.take(some), rows = pick(some, sortIndices([{ values: k, ...sort }], some.length));
    let from = start, p = 0;
    for (let i = 0; i < rows.length; i++) {
      const row = rows[i]!;
      from = firstMatch(order, row, from, end, onEqual);
      if (from < b.matched) b.matched = from;
      for (let at = from; at < end;) {
        const c = Math.min(size - p, end - at), to = p + c;
        ri.fill(row, p, to);
        for (; p < to; p++) li[p] = at++;
        if (p === size) { p = 0; yield copied(combine(schema, columns, left, li, batch, ri, size), columns); await ctx.breathe(); }
      }
      if ((i & 1023) === 1023) await ctx.breathe();
    }
    if (p > 0) yield copied(combine(schema, columns, left, li.subarray(0, p), batch, ri.subarray(0, p), p), columns);
  }
  if (--b.readers > 0 || type === 'Inner' || type === 'Right') return;
  const rest = outsideOf(b), none = RecordBatch.empty(streamed.schema);
  for (let at = 0; at < rest.length; at += size) { const rows = rest.subarray(at, at + size); yield combine(schema, columns, left, rows, none, null, rows.length, { right: true }); }
}
/** The rows of the left input without a match. */
function outsideOf({ batch, matched, end }: Buffered): Int32Array {
  const out = new Int32Array(matched + batch.numRows - end);
  for (let i = 0; i < out.length; i++) out[i] = i < matched ? i : i - matched + end;
  return out;
}

/** Semi, anti and mark joins that keep rows of the left input. */
async function* leftExistence(plan: PiecewiseMergeJoinExec, partition: number, ctx: TaskContext, m: JoinMetrics | null): AsyncGenerator<RecordBatch, void, undefined> {
  const { type, schema, streamed, on, op, sort } = plan, b = await ctx.shared(plan, () => buffer(plan, ctx, m)), { batch: left, end } = b, columns = columnsOf(plan);
  if (b.matched > b.start) for await (const batch of streamed.execute(partition, ctx)) {
    if (m !== null) { m.inputBatches.value++; m.inputRows.value += batch.numRows; }
    const keys = on[1].column(batch), best = extremeRow(keys, sort.descending);
    if (best !== null) b.matched = firstMatch(keyOrder([keys], [b.keys], [sort], false), best, b.start, b.matched, op.endsWith('='));
    if (b.matched <= b.start) break;
  }
  if (--b.readers > 0) return;
  const out = new Coalescer(schema, ctx.batchSize, null, Infinity), n = left.numRows, { matched } = b;
  if (type === 'LeftSemi') out.push(new RecordBatch(schema, left.columns, n).slice(matched, end - matched));
  else if (type === 'LeftAnti') { const rows = outsideOf(b); out.push(combine(schema, columns, left, rows, left, null, rows.length)); }
  else out.push(combine(schema, columns, left, null, left, null, n, {}, new Vector(D.Boolean, n, new Uint8Array(n).fill(1, matched, end))));
  out.finish();
  for (let r = out.take(); r !== null; r = out.take()) yield r;
}

/** The value of the left input that matches most rows; null if there is none. */
async function extreme(plan: PiecewiseMergeJoinExec, ctx: TaskContext, m: JoinMetrics | null): Promise<Scalar | null> {
  const { buffered, on, op } = plan, descending = op.startsWith('>'), memory = new BuildMemory(ctx, 'PiecewiseMergeJoinBufferedExtreme', m?.buildMemory ?? null);
  let best: Vector | null = null;
  for (let p = 0; p < buffered.partitioning.count; p++) {
    const held = ctx.reserve(`PiecewiseMergeJoinBufferedFold[${p}]`);
    for await (const batch of buffered.execute(p, ctx)) {
      if (m !== null) { m.buildBatches.value++; m.buildRows.value += batch.numRows; }
      const keys = on[0].column(batch);
      if (held.limited) held.mustResize(batchSize([keys]));
      const i = extremeRow(keys, descending);
      if (i === null) continue;
      const next = keys.slice(i, 1);
      if (best === null || keyOrder([next], [best], [{ descending, nullsFirst: !descending }], true)(0, 0) < 0) best = next;
    }
    held.close();
  }
  if (memory.counts) memory.take(batchSize([best === null ? Vector.nulls(on[0].field(buffered.schema).type, 1) : Vector.from(best.type, [best.get(0)])]));
  return best === null ? null : Scalar.fromVector(best, 0);
}
/** Semi, anti and mark joins that keep rows of the right input. */
async function* rightExistence(plan: PiecewiseMergeJoinExec, partition: number, ctx: TaskContext, m: JoinMetrics | null): AsyncGenerator<RecordBatch, void, undefined> {
  const { type, schema, streamed, on, op } = plan, most = await ctx.shared(plan, () => extreme(plan, ctx, m)), columns = columnsOf(plan), out = new Coalescer(schema, ctx.batchSize, null, Infinity);
  if (most === null && type === 'RightSemi') return;
  for await (const batch of streamed.execute(partition, ctx)) {
    const n = batch.numRows;
    if (m !== null) { m.inputBatches.value++; m.inputRows.value += n; }
    if (n === 0) continue;
    const rows = most === null ? new Int32Array(0) : passing(toVector(compare(op, most, on[1].column(batch), n), n));
    const has = new Uint8Array(n);
    if (rows === null) has.fill(1); else for (let k = 0; k < rows.length; k++) has[rows[k]!] = 1;
    if (type === 'RightMark') out.push(combine(schema, columns, batch, null, batch, null, n, {}, new Vector(D.Boolean, n, has)));
    else { const kept = rowsWhere(has, type === 'RightSemi' ? 1 : 0); out.push(combine(schema, columns, batch, null, batch, kept.length === n ? null : kept, kept.length)); }
    for (let r = out.take(); r !== null; r = out.take()) yield r;
  }
  out.finish();
  for (let r = out.take(); r !== null; r = out.take()) yield r;
}

export function runPiecewiseMerge(plan: PiecewiseMergeJoinExec, partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  const m = joinMetrics(plan, partition, ctx);
  return plan.isRightExistence ? rightExistence(plan, partition, ctx, m) : (plan.type.startsWith('Left') && plan.type !== 'Left' ? leftExistence : pairs)(plan, partition, ctx, m);
}
