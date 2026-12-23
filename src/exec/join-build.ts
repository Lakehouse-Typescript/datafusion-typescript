/* Reading the input that a join keeps in memory. */
import { RecordBatch, concatBatches } from '../arrow/batch.ts';
import { Vector } from '../arrow/vector.ts';
import type { ExecutionPlan, TaskContext } from '../physical/plan.ts';
import type { JoinMetrics } from './join-utils.ts';

/** All rows of one partition as one batch. Columns that are not in `used` are left empty. */
export async function readBuildSide(input: ExecutionPlan, partition: number, ctx: TaskContext, m: JoinMetrics | null, used: readonly number[] | null = null): Promise<RecordBatch> {
  const parts: RecordBatch[] = [], { schema } = input, kept = used === null ? null : [...new Set(used)].sort((a, b) => a - b);
  let rows = 0;
  for await (const b of input.execute(partition, ctx)) {
    if (m !== null) { m.buildBatches.value++; m.buildRows.value += b.numRows; m.buildMemory.value += b.byteSize(); }
    if (b.numRows === 0) continue;
    rows += b.numRows;
    parts.push(kept === null || kept.length === schema.fields.length ? b : new RecordBatch(schema.project(kept), kept.map((i) => b.columns[i]!), b.numRows));
  }
  const stop = m?.buildTime.time(), all = concatBatches(parts[0]?.schema ?? schema, parts);
  stop?.();
  if (parts.length === 0 || all.numColumns === schema.fields.length) return all;
  return new RecordBatch(schema, schema.fields.map((f, i) => { const at = kept!.indexOf(i); return at < 0 ? Vector.empty(f.type) : all.columns[at]!; }), rows);
}
