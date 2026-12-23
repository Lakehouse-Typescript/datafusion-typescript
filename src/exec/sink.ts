// Ported from Apache DataFusion's datasource/{sink,memory}.rs (Apache-2.0).
/* Writing rows somewhere: the operator all writers share, and the writer for tables in memory. */
import { RecordBatch } from '../arrow/batch.ts';
import { canCast } from '../arrow/coercion.ts';
import { type DataType, DataType as D, Field, Schema, type StructType, isList, typeEquals, typeToString } from '../arrow/datatype.ts';
import { Vector } from '../arrow/vector.ts';
import { EquivalenceProperties, type Ordering, type OrderingRequirements, hardRequirement } from '../physical/equivalence.ts';
import { type InputDistributions, UnknownPartitioning } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, PlanProperties, type TaskContext, executeInput } from '../physical/plan.ts';
import { internalErr, planErr } from '../util/errors.ts';

/** What statements that change rows return: how many there were. */
export const COUNT = new Schema([new Field('count', D.UInt64, false)]);
export const countBatch = (n: number): RecordBatch => new RecordBatch(COUNT, [Vector.from(D.UInt64, [n])], 1);

/** Takes rows and puts them somewhere. */
export interface DataSink {
  readonly schema: Schema;
  display(format: DisplayFormat): string;
  /** Writes everything and returns the number of rows. `plan` is where metrics belong. */
  write(rows: AsyncGenerator<RecordBatch, void, undefined>, ctx: TaskContext, plan: ExecutionPlan): Promise<number>;
}
export class DataSinkExec extends ExecutionPlan {
  readonly name = 'DataSinkExec';
  readonly input: ExecutionPlan;
  readonly sink: DataSink;
  /** Order the rows must arrive in. */
  readonly order: Ordering | null;
  constructor(input: ExecutionPlan, sink: DataSink, order: Ordering | null = null) { super(); this.input = input; this.sink = sink; this.order = order; }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new DataSinkExec(c[0]!, this.sink, this.order); }
  protected computeProperties(): PlanProperties {
    const { emission, boundedness } = this.input.properties;
    return new PlanProperties(new EquivalenceProperties(COUNT), new UnknownPartitioning(1), { emission, boundedness, eager: true, cooperative: true });
  }
  display(format: DisplayFormat): string { return (format === 'tree' ? '' : 'DataSinkExec: sink=') + this.sink.display(format); }
  override inputDistribution(): InputDistributions { return { each: ['single'] }; }
  override inputOrdering(): readonly (OrderingRequirements | null)[] { return [this.order === null ? null : hardRequirement(this.order)]; }
  override maintainsOrder(): readonly boolean[] { return [true]; }
  override benefitsFromPartitioning(): readonly boolean[] { return [false]; }
  protected override get measured(): boolean { return false; }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    if (partition !== 0) throw internalErr('Assertion failed: partition == 0: DataSinkExec can only be called on partition 0!');
    const rows = executeInput(this.input, this.sink.schema, 0, ctx);
    let n: number;
    try { n = await this.sink.write(rows, ctx, this); } finally { await rows.return(); }
    yield countBatch(n);
  }
}

/** Where a table in memory keeps its batches. */
export interface MemoryRows { readonly schema: Schema; readonly partitions: (readonly RecordBatch[])[] }
/** Appends to a table in memory, or replaces what is there. New batches go to its partitions in turn. */
export class MemorySink implements DataSink {
  readonly table: MemoryRows;
  readonly overwrite: boolean;
  constructor(table: MemoryRows, overwrite = false) {
    if (table.partitions.length === 0) throw planErr('Cannot insert into MemTable with zero partitions');
    this.table = table;
    this.overwrite = overwrite;
  }
  get schema(): Schema { return this.table.schema; }
  display(format: DisplayFormat): string { return format === 'tree' ? '' : `MemoryTable (partitions=${this.table.partitions.length})`; }
  async write(rows: AsyncGenerator<RecordBatch, void, undefined>): Promise<number> {
    const { partitions, schema } = this.table, added: RecordBatch[][] = partitions.map(() => []);
    let i = 0, n = 0;
    for await (const b of rows) { n += b.numRows; added[i++ % added.length]!.push(b.withSchema(schema)); }
    added.forEach((bs, p) => { partitions[p] = this.overwrite ? bs : [...partitions[p]!, ...bs]; });
    return n;
  }
}

/** Whether two types hold the same values, however they are stored. */
export function sameValues(a: DataType, b: DataType): boolean {
  if (a.kind === 'Dictionary') return sameValues(a.value, b.kind === 'Dictionary' ? b.value : b);
  if (b.kind === 'Dictionary') return sameValues(b.value, a);
  if (a.kind === 'RunEndEncoded') return sameValues(a.values.type, b.kind === 'RunEndEncoded' ? b.values.type : b);
  if (b.kind === 'RunEndEncoded') return sameValues(b.values.type, a);
  if (isList(a) && a.kind === b.kind && isList(b)) return sameValues(a.item.type, b.item.type);
  if (a.kind === 'Map' && b.kind === 'Map') { const x = a.entries.type as StructType, y = b.entries.type as StructType; return x.fields.length === y.fields.length && x.fields.every((f, i) => sameValues(f.type, y.fields[i]!.type)); }
  if (a.kind === 'Struct' && b.kind === 'Struct') return a.fields.length === b.fields.length && a.fields.every((f, i) => f.name === b.fields[i]!.name && sameValues(f.type, b.fields[i]!.type));
  if (a.kind === 'Union' && b.kind === 'Union') return a.fields.length === b.fields.length && a.fields.every(([t, f], i) => { const [u, g] = b.fields[i]!; return t === u && f.name === g.name && sameValues(f.type, g.type); });
  return (a.kind === 'Utf8' && b.kind === 'Utf8View') || (a.kind === 'Utf8View' && b.kind === 'Utf8') || typeEquals(a, b);
}
/** Refuses rows whose columns are not those of the table. */
export function checkInsert(table: Schema, input: Schema): void {
  if (table.fields.length !== input.fields.length) throw planErr(`Inserting query must have the same schema length as the table. Expected table schema length: ${table.fields.length}, got: ${input.fields.length}`);
  table.fields.forEach((f, i) => {
    const g = input.fields[i]!;
    if (f.name !== g.name || (!sameValues(f.type, g.type) && !canCast(g.type, f.type))) throw planErr(`Inserting query schema mismatch: Expected table field '${f.name}' with type ${typeToString(f.type)}, but got '${g.name}' with type ${typeToString(g.type)}.`);
  });
}
