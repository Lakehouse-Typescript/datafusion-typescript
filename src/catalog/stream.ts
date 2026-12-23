// Ported from Apache DataFusion's catalog/stream.rs (Apache-2.0).
/* Tables over a file or pipe that may never end. */
import { createReadStream, existsSync } from 'node:fs';
import type { RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import { CsvWriter, readCsv } from '../datasource/csv.ts';
import { JsonWriter, readJson } from '../datasource/json.ts';
import { FileSink, ioError } from '../datasource/source.ts';
import { type DataSink, DataSinkExec } from '../exec/sink.ts';
import { type PartitionStream, StreamingTableExec } from '../exec/stream.ts';
import type { Constraint } from '../logical/deps.ts';
import type { SortKey } from '../logical/expr.ts';
import type { CreateExternalTable } from '../logical/plan.ts';
import { DFSchema } from '../logical/schema.ts';
import { type Ordering, ordering } from '../physical/equivalence.ts';
import { planSortKey } from '../physical/expr-planner.ts';
import type { ExecutionPlan, SessionState, TaskContext } from '../physical/plan.ts';
import { projectOrdering } from '../physical/projection.ts';
import { configErr, planErr } from '../util/errors.ts';
import type { ScanRequest, TableProvider } from './provider.ts';

/** A file whose rows are read from start to end by each query, and which grows by those that are inserted. */
class FileStream implements PartitionStream, DataSink {
  readonly schema: Schema;
  private readonly path: string;
  private readonly encoding: 'Csv' | 'Json';
  private readonly hasHeader: boolean;
  private readonly batchSize: number;
  constructor(schema: Schema, path: string, encoding: 'Csv' | 'Json', hasHeader: boolean, batchSize: number) { this.schema = schema; this.path = path; this.encoding = encoding; this.hasHeader = hasHeader; this.batchSize = batchSize; }
  display(): string { return `StreamWrite { location: ${JSON.stringify(this.path)}, batch_size: ${this.batchSize}, encoding: ${this.encoding}, header: ${this.hasHeader}, .. }`; }
  private async *chunks(signal: AbortSignal | null): AsyncGenerator<Uint8Array> {
    const bytes = createReadStream(this.path, { highWaterMark: 1 << 18, ...(signal !== null && { signal }) });
    try { yield* bytes as AsyncIterable<Uint8Array>; } catch (e) { signal?.throwIfAborted(); throw ioError(e); }
  }
  open({ signal }: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { schema, batchSize, hasHeader } = this, chunks = this.chunks(signal);
    return this.encoding === 'Csv' ? readCsv(chunks, schema, { hasHeader, batchSize }) : readJson(chunks, schema, { batchSize });
  }
  async write(rows: AsyncGenerator<RecordBatch, void, undefined>): Promise<number> {
    const header = this.hasHeader && !existsSync(this.path), out = await FileSink.create(this.path, 'a');
    const encoder = this.encoding === 'Csv' ? new CsvWriter(this.schema, { hasHeader: header }) : new JsonWriter(this.schema);
    let n = 0;
    try { for await (const b of rows) { n += b.numRows; await out.write(encoder.encode(b)); } } finally { await out.close(); }
    return n;
  }
}
export class StreamTable implements TableProvider {
  readonly type = 'base';
  readonly schema: Schema;
  readonly constraints: readonly Constraint[];
  readonly definition: string | null;
  private readonly source: FileStream;
  private readonly sortOrder: readonly (readonly SortKey[])[];
  constructor(source: FileStream, { constraints, definition, orders }: Pick<CreateExternalTable, 'constraints' | 'definition' | 'orders'>) {
    this.source = source; this.schema = source.schema; this.constraints = constraints; this.definition = definition; this.sortOrder = orders;
  }
  /** The table CREATE UNBOUNDED EXTERNAL TABLE asks for. */
  static create(op: CreateExternalTable, state: SessionState): StreamTable {
    const [location, ...more] = op.locations, type = op.fileType.toLowerCase(), header = op.options['format.has_header']?.toLowerCase() ?? 'false';
    if (location === undefined || more.length > 0) throw configErr('Stream tables support exactly one location; use a listing table to read multiple files');
    if (type !== 'csv' && type !== 'json') throw planErr(`Unrecognized StreamEncoding ${op.fileType}`);
    if (header !== 'true' && header !== 'false') throw configErr("Valid values for format.has_header option are 'true' or 'false'");
    return new StreamTable(new FileStream(op.schema.toArrow(), location, type === 'csv' ? 'Csv' : 'Json', header === 'true', state.config.num('execution.batch_size')), op);
  }
  private orderings(session: SessionState, projection: readonly number[] | null): Ordering[] {
    const s = DFSchema.fromSchema(this.schema), ctx = { session: session.functionSession() };
    return this.sortOrder.flatMap((o) => {
      const keys = o.map((k) => planSortKey(k, s, ctx)), known = ordering(projection === null ? keys : projectOrdering(keys, this.schema.project(projection)));
      return known === null ? [] : [known];
    });
  }
  async scan(session: SessionState, { projection, limit }: ScanRequest): Promise<ExecutionPlan> {
    return new StreamingTableExec(this.schema, [this.source], { projection, orderings: this.orderings(session, projection), infinite: true, fetch: limit });
  }
  async insertInto(session: SessionState, input: ExecutionPlan): Promise<ExecutionPlan> { return new DataSinkExec(input, this.source, this.orderings(session, null)[0] ?? null); }
}
