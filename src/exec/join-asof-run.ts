// Ported from Apache DataFusion's physical-plan/joins/asof_join.rs (Apache-2.0).
/* Running an as-of join: both inputs are sorted by group and value, so that one pass over the right one is enough. */
import type { RecordBatch } from '../arrow/batch.ts';
import { type Vector, andValidity } from '../arrow/vector.ts';
import { internalErr } from '../util/errors.ts';
import { columnsOf } from '../physical/expr.ts';
import { ASC } from '../physical/order.ts';
import type { TaskContext } from '../physical/plan.ts';
import { Coalescer } from './batches.ts';
import type { AsOfJoinExec } from './join-asof.ts';
import { readBuildSide } from './join-build.ts';
import { keyOrder } from './join-keys.ts';
import { BuildMemory } from './join-memory.ts';
import { combine } from './join-utils.ts';

/** One byte per row: 1 if none of the values is null. Null if there are no nulls. */
const validRows = (vs: readonly Vector[]): Uint8Array | null => vs.reduce<Uint8Array | null>((valid, v) => andValidity(valid, v.type.kind === 'Null' ? new Uint8Array(v.length) : v.validBytes()), null);

/** The right input, which all partitions of the left one share. */
class Right {
  readonly batch: RecordBatch;
  readonly keys: readonly Vector[];
  readonly values: Vector;
  readonly keyValid: Uint8Array | null;
  readonly valueValid: Uint8Array | null;
  constructor(plan: AsOfJoinExec, batch: RecordBatch) {
    this.batch = batch;
    this.keys = plan.on.map(([, r]) => r.column(batch)); this.values = plan.match.right.column(batch);
    this.keyValid = validRows(this.keys); this.valueValid = validRows([this.values]);
  }
}

export async function* runAsOfJoin(plan: AsOfJoinExec, partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  const { left, right, on, match, schema, columns } = plan, partitions = right.partitioning.count;
  if (partitions !== 1) throw internalErr(`Assertion failed: right_partitions == 1 (left: ${partitions}, right: 1): AsOfJoinExec requires one right partition, found ${partitions}`);
  const memory = ctx.analyze ? ctx.metrics(plan).peak('build_mem_used', partition) : null;
  const r = await ctx.shared(plan, async () => {
    const used = [...columns.flatMap((c) => (c.side === 'right' ? [c.index] : [])), ...[...on.map((p) => p[1]), match.right].flatMap((e) => columnsOf(e).map((c) => c.index))], side = await readBuildSide(right, 0, ctx, null, new BuildMemory(ctx, 'AsOfJoinInput', memory), used);
    return new Right(plan, side.batch);
  });
  const { keyValid, valueValid } = r, end = r.batch.numRows, options = on.map(() => ASC), out = new Coalescer(schema, ctx.batchSize, null, Infinity);
  const strict = !match.op.endsWith('='), above = match.op.startsWith('<');
  // The next row on the right, and the last one that is near enough to the current row on the left.
  let row = 0, best = -1;
  for await (const b of left.execute(partition, ctx)) {
    const n = b.numRows, keys = on.map(([l]) => l.column(b)), values = match.left.column(b), valid = validRows([...keys, values]);
    const group = on.length === 0 ? null : keyOrder(r.keys, keys, options, false), order = keyOrder([r.values], [values], [ASC], false), rows = new Int32Array(n).fill(-1);
    for (let i = 0; i < n; i++) {
      if ((i & 4095) === 4095) await ctx.breathe();
      if (valid !== null && valid[i] === 0) { best = -1; continue; }
      if (best >= 0 && group !== null && group(best, i) !== 0) best = -1;
      for (; row < end; row++) {
        if (keyValid !== null && keyValid[row] === 0) continue;
        const g = group === null ? 0 : group(row, i);
        if (g < 0) continue;
        if (g > 0) break;
        if (valueValid !== null && valueValid[row] === 0) continue;
        const c = order(row, i);
        if (c === 0 ? strict : above ? c < 0 : c > 0) break;
        best = row;
      }
      rows[i] = best;
    }
    out.push(combine(schema, columns, b, null, r.batch, rows, n, { right: true }));
    for (let o = out.take(); o !== null; o = out.take()) yield o;
  }
  out.finish();
  for (let o = out.take(); o !== null; o = out.take()) yield o;
}
