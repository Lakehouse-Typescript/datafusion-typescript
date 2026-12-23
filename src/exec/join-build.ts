/* Reading the input that a join keeps in memory. */
import { RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import { SharedBytes, batchSize, copyBytes, joinedBytes } from '../arrow/size.ts';
import { Vector, concat } from '../arrow/vector.ts';
import type { ExecutionPlan, TaskContext } from '../physical/plan.ts';
import type { BuildMemory } from './join-memory.ts';
import type { JoinMetrics } from './join-utils.ts';

/** Collects batches and makes one of them. Only the columns in `used` are kept; the others stay empty. */
export class BuildRows {
  private readonly schema: Schema;
  private readonly kept: readonly number[] | null;
  private parts: RecordBatch[] = [];
  rows = 0;
  constructor(schema: Schema, used: readonly number[] | null) {
    const kept = used === null ? null : [...new Set(used)].sort((a, b) => a - b);
    this.schema = schema; this.kept = kept === null || kept.length === schema.fields.length ? null : kept;
  }
  add(b: RecordBatch): void {
    if (b.numRows === 0) return;
    const { kept } = this;
    this.rows += b.numRows;
    this.parts.push(kept === null ? b : new RecordBatch(this.schema.project(kept), kept.map((i) => b.columns[i]!), b.numRows));
  }
  /** Gives away the batches as they came. */
  drain(): readonly RecordBatch[] { const { parts } = this; this.parts = []; this.rows = 0; return parts; }
  /** All rows as one batch. Other work gets a turn after each column. */
  async finish(ctx: TaskContext): Promise<RecordBatch> {
    const { schema, kept, rows, parts } = this;
    this.parts = [];
    if (rows === 0 || (parts.length === 1 && kept === null)) return parts[0] ?? RecordBatch.empty(schema);
    const columns: Vector[] = [];
    for (const [i, f] of schema.fields.entries()) {
      const at = kept === null ? i : kept.indexOf(i);
      columns.push(at < 0 ? Vector.empty(f.type) : concat(parts.map((p) => p.columns[at]!), f.type));
      await ctx.breathe();
    }
    return new RecordBatch(schema, columns, rows);
  }
}
/** The rows of an input. Sizes are 0 if nobody asks for them. */
export interface BuildSide {
  readonly batch: RecordBatch;
  /** Bytes taken for the batches that were read. */
  readonly taken: number;
  /** Bytes that are copied to make one batch of them. */
  readonly copied: number;
  /** Bytes of that batch. */
  readonly size: number;
}
/** All rows of one partition as one batch, whose columns that are not in `used` are left empty. `whole` counts arrays with everything around the data. */
export async function readBuildSide(input: ExecutionPlan, partition: number, ctx: TaskContext, m: JoinMetrics | null, memory: BuildMemory, used: readonly number[] | null = null, whole = false): Promise<BuildSide> {
  const rows = new BuildRows(input.schema, used), { counts } = memory, shared = new SharedBytes(), parts: (readonly Vector[])[] = [];
  let batches = 0, taken = 0;
  for await (const b of input.execute(partition, ctx)) {
    batches++;
    if (counts) {
      const bytes = whole ? batchSize(b.columns) : shared.add(b.columns);
      memory.take(bytes);
      taken += bytes;
      if (!whole) parts.push(b.columns);
    }
    if (m !== null) { m.buildBatches.value++; m.buildRows.value += b.numRows; }
    rows.add(b);
  }
  const stop = m?.buildTime.time(), batch = await rows.finish(ctx);
  stop?.();
  if (batches < 2 || !counts || whole) return { batch, taken, copied: 0, size: taken };
  const copied = parts.reduce((sum, cs) => cs.reduce((n, c) => n + copyBytes(c), sum), 0);
  return { batch, taken, copied, size: batch.columns.reduce((sum, c, i) => { const of = parts.map((cs) => cs[i]!); return sum + (c.length === batch.numRows ? joinedBytes(c, of) : of.reduce((n, p) => n + copyBytes(p), 0)); }, 0) };
}
