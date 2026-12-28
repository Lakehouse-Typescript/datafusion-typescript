// Ported from Apache DataFusion's datasource-{csv,json,arrow,avro}/source.rs and datasource/boundary_stream.rs (Apache-2.0).
/* Scans of CSV, JSON, Arrow and Avro files, which are read from start to end. */
import type { RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import { sizeRead } from '../arrow/size.ts';
import { AvroReader } from '../datasource/avro.ts';
import { type Compression, decompress, sourceChunks } from '../datasource/compression.ts';
import { type CsvOptions, readCsv } from '../datasource/csv.ts';
import { IpcFileReader, IpcStreamReader } from '../datasource/ipc.ts';
import { readJson } from '../datasource/json.ts';
import type { ByteSource } from '../datasource/source.ts';
import type { DisplayFormat } from '../physical/plan.ts';
import type { ProjectionExpr } from '../physical/projection.ts';
import { batchAdapter } from '../physical/schema-adapter.ts';
import type { Chunks } from '../util/bytequeue.ts';
import { execErr, notImpl } from '../util/errors.ts';
import type { FileRange, PartitionedFile } from './file-group.ts';
import { type FileRun, FormatSource, SplitProjection, type TableSchema } from './file-scan.ts';

const CHUNK = 1 << 20;
/** Bytes looked at to find the end of a line. */
const LOOK = 1 << 14;
type Batches = AsyncIterable<RecordBatch>;
/** How to read what a scan needs of one file. */
interface Reading { readonly columns: readonly number[]; readonly batchSize: number; readonly compression: Compression; readonly file: PartitionedFile }

/** A format without filters: reads whole columns and computes the rest of the projection afterwards. */
abstract class PlainSource extends FormatSource {
  /** Gives the columns at the asked for positions of the table's files. */
  protected abstract batches(source: ByteSource, r: Reading): Batches;
  /** Tells how much memory a batch would have in the original. */
  protected sized(_: RecordBatch): void { /* Not known for all formats. */ }
  reader({ scan, ctx }: FileRun): (file: PartitionedFile) => AsyncGenerator<RecordBatch, void, undefined> {
    const split = new SplitProjection(this.projection, this.table), { columns } = split, { compression, store } = scan, { batchSize } = ctx, batches = this.batches.bind(this), sized = this.sized.bind(this);
    return async function* (file) {
      const finish = split.finisher(file), source = await store.open(file.path);
      try { for await (const b of batches(source, { columns, batchSize, compression, file })) { sized(b); yield finish(b); } } finally { await source.close?.(); }
    };
  }
}
/** The place after the first `terminator` at or after `from`. */
async function lineStart(source: ByteSource, from: number, terminator: number): Promise<number> {
  for (let at = from; at < source.size; at += LOOK) {
    const i = (await source.read(at, Math.min(LOOK, source.size - at))).indexOf(terminator);
    if (i >= 0) return at + i + 1;
  }
  return source.size;
}
/** The lines that begin in a range of a file. */
async function* linesIn(source: ByteSource, { start, end }: FileRange, terminator: number): AsyncGenerator<Uint8Array> {
  if (start >= end || start >= source.size) return;
  const from = start === 0 ? 0 : await lineStart(source, start - 1, terminator), to = end >= source.size ? source.size : await lineStart(source, end - 1, terminator);
  yield* sourceChunks(source, CHUNK, from, to);
}
function textOf(source: ByteSource, { file, compression }: Reading, terminator = 10): Chunks {
  if (file.range === null) return decompress(sourceChunks(source, CHUNK), compression);
  if (compression !== 'uncompressed') throw notImpl('Reading a part of a compressed file');
  return linesIn(source, file.range, terminator);
}

export class CsvSource extends PlainSource {
  readonly type = 'csv';
  readonly options: CsvOptions;
  private readonly newlinesInValues: boolean;
  constructor(table: TableSchema, options: CsvOptions & { readonly newlinesInValues?: boolean }, projection: readonly ProjectionExpr[] | null = null) { super(table, projection); this.options = options; this.newlinesInValues = options.newlinesInValues ?? false; }
  override get splits(): boolean { return !this.newlinesInValues; }
  override detail(format: DisplayFormat): string { return format === 'tree' ? '' : `, has_header=${this.options.hasHeader !== false}`; }
  withProjection(ps: readonly ProjectionExpr[]): FormatSource { return new CsvSource(this.table, { ...this.options, newlinesInValues: this.newlinesInValues }, ps); }
  protected override sized(b: RecordBatch): void { for (const c of b.columns) sizeRead(c, 'csv'); }
  protected batches(source: ByteSource, r: Reading): Batches {
    const { options: o } = this, { columns: projection, batchSize, file } = r;
    return readCsv(textOf(source, r, o.terminator?.charCodeAt(0)), this.table.file, { ...o, hasHeader: o.hasHeader !== false && file.start === 0, projection, batchSize });
  }
}
export class JsonSource extends PlainSource {
  readonly type = 'json';
  private readonly newlineDelimited: boolean;
  private readonly wideIntegers: boolean;
  constructor(table: TableSchema, newlineDelimited = true, projection: readonly ProjectionExpr[] | null = null, wideIntegers = false) { super(table, projection); this.newlineDelimited = newlineDelimited; this.wideIntegers = wideIntegers; }
  override get splits(): boolean { return this.newlineDelimited; }
  withProjection(ps: readonly ProjectionExpr[]): FormatSource { return new JsonSource(this.table, this.newlineDelimited, ps, this.wideIntegers); }
  protected override sized(b: RecordBatch): void { for (const c of b.columns) sizeRead(c, 'json'); }
  protected batches(source: ByteSource, r: Reading): Batches {
    const { newlineDelimited } = this, { columns: projection, batchSize, file } = r;
    if (!newlineDelimited && file.range !== null) throw notImpl('JSON array format does not support range-based file scanning. Disable repartition_file_scans or use newline-delimited JSON format.');
    return readJson(textOf(source, r), this.table.file, { newlineDelimited, strictArray: true, wideIntegers: this.wideIntegers, projection, batchSize });
  }
}

/** Columns of a file that stores its own schema: their positions in the file, and how to make the table's columns of them. */
function matched(table: Schema, columns: readonly number[], file: Schema): { readonly projection: readonly number[]; readonly adapt: (b: RecordBatch) => RecordBatch } {
  const wanted = table.project(columns), projection = wanted.fields.map((f) => file.indexOf(f.name)).filter((i) => i >= 0);
  return { projection, adapt: batchAdapter(wanted, file.project(projection)) ?? ((b) => b) };
}
export class ArrowSource extends PlainSource {
  readonly type: 'arrow' | 'arrow_stream';
  constructor(table: TableSchema, type: 'arrow' | 'arrow_stream' = 'arrow', projection: readonly ProjectionExpr[] | null = null) { super(table, projection); this.type = type; }
  override get splits(): boolean { return this.type === 'arrow'; }
  withProjection(ps: readonly ProjectionExpr[]): FormatSource { return new ArrowSource(this.table, this.type, ps); }
  protected batches(source: ByteSource, r: Reading): Batches { return this.type === 'arrow' ? this.fileBatches(source, r) : this.streamBatches(source, r); }
  private async *fileBatches(source: ByteSource, { columns, file: { range } }: Reading): AsyncGenerator<RecordBatch> {
    const f = await IpcFileReader.open(source), { projection, adapt } = matched(this.table.file, columns, f.schema);
    for (let i = 0; i < f.numBatches; i++) if (range === null || (f.offset(i) >= range.start && f.offset(i) < range.end)) yield adapt(await f.batch(i, { projection }));
  }
  private async *streamBatches(source: ByteSource, { columns, file: { range } }: Reading): AsyncGenerator<RecordBatch> {
    if (range !== null) throw execErr('ArrowStreamFileOpener does not support range-based reading');
    const s = await IpcStreamReader.open(sourceChunks(source, CHUNK)), { projection, adapt } = matched(this.table.file, columns, s.schema);
    for await (const b of s.batches({ projection })) yield adapt(b);
  }
}
export class AvroSource extends PlainSource {
  readonly type = 'avro';
  override get splits(): boolean { return false; }
  withProjection(ps: readonly ProjectionExpr[]): FormatSource { return new AvroSource(this.table, ps); }
  constructor(table: TableSchema, projection: readonly ProjectionExpr[] | null = null) { super(table, projection); }
  protected async *batches(source: ByteSource, { columns, batchSize }: Reading): AsyncGenerator<RecordBatch> {
    if (source.size === 0) return;
    const a = await AvroReader.open(sourceChunks(source, CHUNK)), { projection, adapt } = matched(this.table.file, columns, a.schema);
    for await (const b of a.batches({ projection, batchSize })) yield adapt(b);
  }
}
