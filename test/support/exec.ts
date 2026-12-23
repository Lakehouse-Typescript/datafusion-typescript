/* Inputs that tests control, and results as short text. */
import { castVector } from '../../src/arrow/cast.ts';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D, Field, Schema, type DataType } from '../../src/arrow/datatype.ts';
import { type Raw, Vector } from '../../src/arrow/vector.ts';
import { StreamingTableExec } from '../../src/exec/stream.ts';
import { Column, PhysicalSortKey } from '../../src/physical/expr.ts';
import { type ExecutionPlan, TaskContext } from '../../src/physical/plan.ts';
import { TestSession } from './engine.ts';
import { type OracleResult, session } from './oracle.ts';

export const schemaOf = (types: Readonly<Record<string, DataType>>): Schema => new Schema(Object.entries(types).map(([n, t]) => new Field(n, t, true)));
/** A batch from its columns. */
export const batchOf = (schema: Schema, columns: readonly (readonly Raw[])[]): RecordBatch => new RecordBatch(schema, columns.map((c, i) => Vector.from(schema.fields[i]!.type, c)), columns[0]!.length);
/** Sort keys such as `0`, `1 desc` or `2 first`, where the number is that of a column and `first` puts nulls there. */
export const keysOf = (schema: Schema, ...keys: readonly string[]): PhysicalSortKey[] => keys.map((k) => { const at = parseInt(k); return new PhysicalSortKey(new Column(schema.fields[at]!.name, at), k.includes('desc'), k.includes('first')); });

/** What became of the streams of a `feed`: batches read from each, and whether each is closed, or was never opened. */
export interface Log { readonly read: number[]; readonly closed: boolean[] }
/** A plan over batches that come one at a time, each partition from its own iterable. */
export function feed(schema: Schema, parts: readonly (() => Iterable<RecordBatch>)[], { order = null, infinite = false }: { readonly order?: readonly PhysicalSortKey[] | null; readonly infinite?: boolean } = {}): { plan: ExecutionPlan; log: Log } {
  const log: Log = { read: parts.map(() => 0), closed: parts.map(() => true) };
  const streams = parts.map((batches, i) => ({
    schema,
    async *open() {
      log.closed[i] = false;
      try { for (const b of batches()) { log.read[i]!++; yield b; await null; } } finally { log.closed[i] = true; }
    },
  }));
  return { plan: new StreamingTableExec(schema, streams, { orderings: order === null ? [] : [order], infinite }), log };
}

/** A context to run plans in, and what is left of its memory and files. */
export function context(settings: Readonly<Record<string, string | number | boolean>> = {}, signal: AbortSignal | null = null): { ctx: TaskContext; left: () => { memory: number; files: number; bytes: number } } {
  const { state } = new TestSession(settings);
  return { ctx: new TaskContext(state, session, { signal }), left: () => ({ memory: state.memory.reserved, files: state.disk.files, bytes: state.disk.bytes }) };
}
export async function collect(rows: AsyncIterable<RecordBatch>): Promise<RecordBatch[]> { const out: RecordBatch[] = []; for await (const b of rows) out.push(b); return out; }

const show = (v: unknown): string => (v === null ? '-' : String(v));
const lines = (columns: readonly (readonly unknown[])[]): string[] => (columns.length === 0 ? [] : columns[0]!.map((_, i) => columns.map((c) => show(c[i])).join(',')));
/** All rows as text: values with commas between, rows with spaces. Null is `-`. */
export const text = (batches: readonly RecordBatch[]): string => batches.flatMap((b) => lines(b.columns.map((c) => [...castVector(c, D.Utf8)]))).join(' ');
/** The same for what the real engine gave. */
export const oracleText = (r: OracleResult): string => ('error' in r ? r.error.replace(/^DataFusion error: /, '') : lines(r.cols.map((c) => c.map((v) => (v === 'nan' ? 'NaN' : v)))).join(' '));
