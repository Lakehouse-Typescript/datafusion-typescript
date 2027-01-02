// Ported from Apache DataFusion's physical-plan/sorts/sort.rs (Apache-2.0).
/* Sorting any number of rows. Without memory for all of them, sorted parts go to disk and are merged at the end. */
import { type RecordBatch, concatBatches } from '../arrow/batch.ts';
import type { DataType, Schema } from '../arrow/datatype.ts';
import { SharedBytes, batchBytes, sizeExact, sliceBytes } from '../arrow/size.ts';
import type { Ordering } from '../physical/equivalence.ts';
import type { TaskContext } from '../physical/plan.ts';
import { DataFusionError } from '../util/errors.ts';
import type { MemoryReservation } from './memory.ts';
import { mergeSpills } from './merge-spills.ts';
import { sortInSteps } from './sort-steps.ts';
import { sortColumns } from './sort-columns.ts';
import type { SpillFile, Spiller } from './spill.ts';

const ADVICE = "Not enough memory to continue external sort. Consider increasing the memory limit config: 'datafusion.runtime.memory_limit', or decreasing the config: 'datafusion.execution.sort_spill_reservation_bytes'.";
function reserve(r: MemoryReservation, bytes: number): void {
  try { r.mustResize(bytes); } catch (e) { throw e instanceof DataFusionError ? e.context(ADVICE) : e; }
}
/** Whether a sorted copy of a column of this type still needs the memory of the original. */
function keepsMemory(t: DataType): boolean {
  switch (t.kind) {
    case 'Utf8View': case 'BinaryView': case 'Dictionary': case 'ListView': case 'LargeListView': return true;
    case 'List': case 'LargeList': case 'FixedSizeList': return keepsMemory(t.item.type);
    case 'Map': return keepsMemory(t.entries.type);
    case 'Struct': return t.fields.some((f) => keepsMemory(f.type));
    case 'Union': return t.fields.some(([, f]) => keepsMemory(f.type));
    case 'RunEndEncoded': return keepsMemory(t.values.type);
    default: return false;
  }
}

export class ExternalSorter {
  private readonly keys: Ordering;
  private readonly schema: Schema;
  private readonly ctx: TaskContext;
  private readonly spiller: Spiller;
  /** Pays for the rows in memory: once for the rows and once for their sorted copy. */
  private readonly memory: MemoryReservation;
  /** Set aside from the start, so that a merge of the files can begin when everything else is taken. */
  private readonly merging: MemoryReservation;
  private readonly workspace: number;
  private readonly batches: RecordBatch[] = [];
  private readonly files: SpillFile[] = [];
  private readonly shares: boolean;
  private counted = new SharedBytes();
  constructor(keys: Ordering, schema: Schema, ctx: TaskContext, spiller: Spiller, partition: number) {
    this.keys = keys;
    this.schema = schema;
    this.ctx = ctx;
    this.spiller = spiller;
    this.memory = ctx.reserve(`ExternalSorter[${partition}]`, true);
    this.merging = ctx.reserve(`ExternalSorterMerge[${partition}]`);
    this.workspace = ctx.config.num('execution.sort_spill_reservation_bytes');
    this.shares = !schema.fields.some((f) => keepsMemory(f.type));
  }
  private bytesOf({ columns }: RecordBatch): number { return (this.shares ? this.counted.add(columns) : batchBytes(columns)) + columns.reduce((n, c) => n + sliceBytes(c), 0); }
  async insert(b: RecordBatch): Promise<void> {
    if (b.numRows === 0) return;
    const { memory, merging, workspace, batches } = this;
    if (memory.limited) {
      if (merging.size !== workspace) reserve(merging, workspace);
      const bytes = this.bytesOf(b);
      if (!memory.tryGrow(bytes)) {
        if (batches.length === 0) reserve(memory, bytes);
        await this.spill();
        reserve(memory, this.bytesOf(b));
      }
    }
    batches.push(b);
  }
  /** The rows in memory in order. They are not kept here any longer. */
  private async *sorted(): AsyncGenerator<RecordBatch, void, undefined> {
    if (this.batches.length === 0) return;
    const { batchSize } = this.ctx, all = concatBatches(this.schema, this.batches.splice(0)), order = await sortInSteps(sortColumns(this.keys, all), all.numRows, this.ctx);
    for (let i = 0; i < order.length; i += batchSize) { const b = all.take(order.subarray(i, i + batchSize)); sizeExact(b.columns); yield b; }
  }
  private async spill(): Promise<void> {
    const f = await this.spiller.write(this.sorted(), 'Sorting');
    if (f !== null) this.files.push(f);
    this.memory.free();
    this.counted = new SharedBytes();
  }
  /** All rows in order. */
  async *finish(): AsyncGenerator<RecordBatch, void, undefined> {
    const { memory, merging, files, keys, ctx, spiller, workspace: keep } = this;
    if (files.length > 0) {
      await this.spill();
      yield* mergeSpills(files, keys, ctx, { spiller, memory: merging, keep });
      return;
    }
    merging.free();
    if (!memory.limited) { yield* this.sorted(); return; }
    const out: RecordBatch[] = [];
    for await (const b of this.sorted()) out.push(b);
    const sizes = out.map((b) => batchBytes(b.columns));
    reserve(memory, sizes.reduce((a, b) => a + b, 0));
    for (const bytes of sizes) { memory.shrink(bytes); yield out.shift()!; }
  }
  async close(): Promise<void> {
    for (const f of this.files) await f.remove();
    this.memory.close();
    this.merging.close();
  }
}
