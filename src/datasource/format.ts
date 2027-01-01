// Ported from Apache DataFusion's datasource-{csv,json,parquet,arrow,avro}/file_format.rs (Apache-2.0).
/* What tables need to know about the format of their files: how to find the schema, how to scan and how to write. */
import type { RecordBatch } from '../arrow/batch.ts';
import { type DataType as DT, DataType as D, Field, Schema } from '../arrow/datatype.ts';
import type { PartitionedFile } from '../exec/file-group.ts';
import { ParquetSource } from '../exec/file-parquet.ts';
import type { FormatSource, TableSchema } from '../exec/file-scan.ts';
import { FileSink, type FileSinkOptions, type RowWriter, fileSchema } from '../exec/file-sink.ts';
import { DataSinkExec } from '../exec/sink.ts';
import { ArrowSource, AvroSource, CsvSource, JsonSource } from '../exec/file-text.ts';
import type { Ordering } from '../physical/equivalence.ts';
import type { ExecutionPlan, SessionState } from '../physical/plan.ts';
import { type Statistics, unknownStatistics } from '../physical/statistics.ts';
import type { Config } from '../session/config.ts';
import { DataFusionError, internalErr, notImpl } from '../util/errors.ts';
import { AvroWriter, inferAvroSchema } from './avro.ts';
import { type Compression, compressedSink, compressionExtension, compressionOfPath, decompress, sourceChunks } from './compression.ts';
import { CsvWriter, inferCsvSchema } from './csv.ts';
import { IpcFileReader, IpcStreamReader, IpcWriter, type IpcWriteOptions, isIpcFile } from './ipc.ts';
import { JsonWriter, inferJsonSchema, mergeJsonNumbers } from './json.ts';
import { type TextOptions, formatOptions, textOptions } from './options.ts';
import { CryptoSettings } from './parquet/crypto-options.ts';
import { uniformDictionaries, withDictionaries } from './parquet/dictionaries.ts';
import type { FileEncryption } from './parquet/crypto.ts';
import { openTableFile, parquetOrdering, parquetStatistics } from './parquet/files.ts';
import { ParquetWriter, type ParquetWriteOptions, parseWriteOptions } from './parquet/index.ts';
import { checkUniqueNames, mergeSchemas } from './schema-merge.ts';
import type { ByteSink, ByteSource } from './source.ts';
import type { FileInfo, FileStore } from './store.ts';

/** What the metadata of a file says about its rows. */
export interface FileFacts { readonly statistics: Statistics; readonly ordering: Ordering | null }
/** Files whose metadata is read at the same time. */
const AT_ONCE = 16;
const INFER_ROWS = 1000;

async function withFile<T>(store: FileStore, path: string, f: (s: ByteSource) => Promise<T>): Promise<T> {
  const s = await store.open(path);
  try { return await f(s); } finally { await s.close?.(); }
}
const inFile = async <T>(kind: string, { path }: FileInfo, p: Promise<T> | T): Promise<T> => { try { return await p; } catch (e) { throw e instanceof DataFusionError ? e.context(`Error when processing ${kind} file ${path}`) : e; } };

/** Turns batches into the bytes of a file, piece by piece. */
interface Encoder { encode(b: RecordBatch): Uint8Array; finish(): Uint8Array }
const encoding = (e: Encoder, sink: ByteSink): RowWriter => ({ write: async (b) => { await sink.write(e.encode(b)); }, close: async () => { await sink.write(e.finish()); await sink.close?.(); return null; } });

export abstract class FileFormat {
  /** Name of what writes the files, and of the format in errors. */
  protected abstract readonly sink: string;
  protected abstract readonly label: string;
  /** Usual ending of file names, without a dot. */
  abstract readonly extension: string;
  /** How whole files are compressed. Null for formats that compress their contents instead. */
  readonly compression: Compression | null = null;
  /** The extension with that of the compression, or null if the format has none. */
  get fullExtension(): string | null { return this.compression === null ? null : this.extension + compressionExtension(this.compression); }
  /** The schema that holds the columns of all files. */
  abstract inferSchema(files: readonly FileInfo[], store: FileStore, state: SessionState): Promise<Schema>;
  async facts(_file: FileInfo, _store: FileStore, schema: Schema, _state: SessionState): Promise<FileFacts> { return { statistics: unknownStatistics(schema), ordering: null }; }
  /** What scans files of the format. `first` is one of them. */
  abstract source(table: TableSchema, state: SessionState, first: PartitionedFile, store: FileStore): FormatSource | Promise<FormatSource>;
  /** Prepares writing files with the columns of `schema`. `sorted` are positions of columns in it by which the rows are sorted. */
  protected abstract writer(schema: Schema, state: SessionState, sorted: readonly SortedColumn[]): (sink: ByteSink) => RowWriter;
  /** Plans writing the rows of `input` to new files. `url` is the location as it was given. */
  planWrite(input: ExecutionPlan, state: SessionState, op: 'append' | 'overwrite' | 'replace', to: Omit<FileSinkOptions, 'name' | 'tree' | 'open'>, order: Ordering | null, url = ''): ExecutionPlan {
    if (op !== 'append') throw notImpl(`Overwrites are not implemented yet for ${this.label}`);
    const schema = fileSchema(to.schema, to.partitionBy, to.keepPartitionColumns), open = this.writer(schema, state, sortedColumns(order, to.schema, schema));
    return new DataSinkExec(input, new FileSink({ ...to, name: this.sink, tree: this.extension === 'parquet' ? '' : `format: ${this.extension}\nfile=${url}`, open }), order);
  }
}
type SortedColumn = NonNullable<ParquetWriteOptions['sortingColumns']>[number];
/** An order in terms of a file's columns. Nothing if it is not one of plain columns. */
function sortedColumns(order: Ordering | null, from: Schema, to: Schema): SortedColumn[] {
  const out: SortedColumn[] = [];
  for (const { expr, descending, nullsFirst } of order ?? []) {
    if (expr.kind !== 'column') return [];
    const column = to.indexOf(from.fields[expr.index]!.name);
    if (column >= 0) out.push({ column, descending, nullsFirst });
  }
  return out;
}

abstract class TextFormat extends FileFormat {
  readonly options: TextOptions;
  override readonly compression: Compression;
  constructor(options: TextOptions) { super(); this.options = options; this.compression = options.compression; }
  protected compressed(sink: ByteSink): ByteSink { return compressedSink(sink, this.compression, this.options.compressionLevel ?? undefined); }
  protected abstract infer(chunks: AsyncIterable<Uint8Array>, max: number, state: SessionState): Promise<{ readonly schema: Schema; readonly rows: number }>;
  /** Looks at the first rows of the files, up to a number of rows for all of them. */
  protected async inferred(files: readonly FileInfo[], store: FileStore, state: SessionState, checked: <T>(f: FileInfo, p: Promise<T>) => Promise<T>): Promise<Schema> {
    const schemas: Schema[] = [];
    let left = this.options.schemaInferMaxRec ?? INFER_ROWS;
    for (const f of files) {
      const { schema, rows } = await checked(f, withFile(store, f.path, async (s) => { const r = await this.infer(decompress(sourceChunks(s, 1 << 16), this.compression), left, state); checkUniqueNames(r.schema); return r; }));
      schemas.push(schema);
      left -= rows;
      if (left <= 0) break;
    }
    return mergeSchemas(schemas, this.options.wideIntegers ? mergeJsonNumbers : undefined);
  }
}
export class CsvFormat extends TextFormat {
  readonly extension = 'csv';
  protected readonly sink = 'CsvSink';
  protected readonly label = 'CSV';
  hasHeader(state: SessionState): boolean { return this.options.hasHeader ?? state.config.bool('catalog.has_header'); }
  inferSchema(files: readonly FileInfo[], store: FileStore, state: SessionState): Promise<Schema> { return this.inferred(files, store, state, (f, p) => inFile('CSV', f, p)); }
  protected infer(chunks: AsyncIterable<Uint8Array>, max: number, state: SessionState): Promise<{ readonly schema: Schema; readonly rows: number }> {
    return inferCsvSchema(chunks, { ...this.reading, hasHeader: this.hasHeader(state), chunkSize: this.compression === 'uncompressed' ? 8192 : 4096 }, max);
  }
  private get reading(): { delimiter: string; quote: string; escape: string | null; terminator: string | null; comment: string | null; nullRegex: string | null; truncatedRows: boolean; checkHeader: boolean } {
    const { delimiter, quote, escape, terminator, comment, nullRegex, truncatedRows, checkHeader } = this.options;
    return { delimiter, quote, escape, terminator, comment, nullRegex, truncatedRows: truncatedRows ?? false, checkHeader };
  }
  source(table: TableSchema, state: SessionState): FormatSource {
    return new CsvSource(table, { ...this.reading, hasHeader: this.hasHeader(state), newlinesInValues: this.options.newlinesInValues ?? state.config.bool('catalog.newlines_in_values') });
  }
  protected writer(schema: Schema, state: SessionState): (sink: ByteSink) => RowWriter {
    const o = this.options, { doubleQuote, ignoreLeadingWhitespace: lead, ignoreTrailingWhitespace: trail } = o;
    const options = { ...o, hasHeader: this.hasHeader(state), ...{ doubleQuote: doubleQuote ?? true, ignoreLeadingWhitespace: lead ?? false, ignoreTrailingWhitespace: trail ?? false } };
    return (sink) => encoding(new CsvWriter(schema, options), this.compressed(sink));
  }
}
export class JsonFormat extends TextFormat {
  readonly extension = 'json';
  protected readonly sink = 'JsonSink';
  protected readonly label = 'Json';
  inferSchema(files: readonly FileInfo[], store: FileStore, state: SessionState): Promise<Schema> { return this.inferred(files, store, state, (_, p) => p); }
  protected infer(chunks: AsyncIterable<Uint8Array>, max: number): Promise<{ readonly schema: Schema; readonly rows: number }> { return inferJsonSchema(chunks, { newlineDelimited: this.options.newlineDelimited, strictArray: true, wideIntegers: this.options.wideIntegers }, max); }
  source(table: TableSchema): FormatSource { return new JsonSource(table, this.options.newlineDelimited, null, this.options.wideIntegers); }
  protected writer(schema: Schema): (sink: ByteSink) => RowWriter {
    return (sink) => encoding(new JsonWriter(schema, { rejectNonFinite: this.options.rejectNonFinite }), this.compressed(sink));
  }
}
export class ArrowFormat extends FileFormat {
  readonly extension = 'arrow';
  protected readonly sink = 'ArrowFileSink';
  protected readonly label = 'Arrow format';
  readonly options: TextOptions;
  constructor(options: TextOptions) { super(); this.options = options; }
  async inferSchema(files: readonly FileInfo[], store: FileStore): Promise<Schema> {
    const schemas: Schema[] = [];
    for (const f of files) schemas.push(await withFile(store, f.path, arrowSchema));
    return mergeSchemas(schemas);
  }
  async source(table: TableSchema, _state: SessionState, first: PartitionedFile, store: FileStore): Promise<FormatSource> { return new ArrowSource(table, (await withFile(store, first.path, isIpcFile)) ? 'arrow' : 'arrow_stream'); }
  protected writer(schema: Schema): (sink: ByteSink) => RowWriter {
    const { ipcCompression: compression, compressionLevel, alignment } = this.options;
    return (sink) => encoding(new IpcWriter(schema, { compression, compressionLevel, alignment: alignment as IpcWriteOptions['alignment'] & number }), sink);
  }
}
async function arrowSchema(s: ByteSource): Promise<Schema> {
  const text = (e: unknown): string => (e instanceof DataFusionError ? e.detail : String(e));
  try { return (await IpcFileReader.open(s)).schema; } catch (file) {
    try { return (await IpcStreamReader.open(sourceChunks(s, 1 << 16))).schema; } catch (stream) { throw internalErr(`Failed to parse Arrow file as either file format or stream format. File format error: ${text(file)}. Stream format error: ${text(stream)}`); }
  }
}
export class AvroFormat extends FileFormat {
  readonly extension = 'avro';
  protected readonly sink = 'AvroFileSink';
  protected readonly label = 'Avro format';
  async inferSchema(files: readonly FileInfo[], store: FileStore): Promise<Schema> {
    const schemas: Schema[] = [];
    for (const f of files) schemas.push(await withFile(store, f.path, (s) => inferAvroSchema(sourceChunks(s, 1 << 16))));
    return mergeSchemas(schemas);
  }
  source(table: TableSchema): FormatSource { return new AvroSource(table); }
  protected writer(schema: Schema): (sink: ByteSink) => RowWriter { return (sink) => encoding(new AvroWriter(schema), sink); }
}

const KEPT = new Set(['ARROW:extension:name', 'ARROW:extension:metadata']);
const plain = (s: Schema): Schema => new Schema(s.fields.map((f) => (Object.keys(f.metadata).length === 0 ? f : f.withMetadata(Object.fromEntries(Object.entries(f.metadata).filter(([k]) => KEPT.has(k)))))));
/** Fields that some files lack hold nulls for those files, in structs and lists too. */
function widened(fields: readonly Field[], sources: readonly (readonly Field[])[]): Field[] {
  return fields.map((f) => { const all = sources.flatMap((s) => s.find((x) => x.name === f.name) ?? []); return f.withType(widenedType(f.type, all.map((x) => x.type))).withNullable(f.nullable || all.length === 0 || all.length < sources.length); });
}
function widenedType(t: DT, sources: readonly DT[]): DT {
  if (t.kind === 'Struct') return { ...t, fields: widened(t.fields, sources.flatMap((s) => (s.kind === 'Struct' ? [s.fields] : []))) };
  if (t.kind !== 'List' && t.kind !== 'LargeList') return t;
  return { ...t, item: t.item.withType(widenedType(t.item.type, sources.flatMap((s) => (s.kind === 'List' || s.kind === 'LargeList' ? [s.item.type] : [])))) };
}
const TO_STRING: Partial<Record<DT['kind'], DT>> = { Binary: D.Utf8, LargeBinary: D.LargeUtf8, BinaryView: D.Utf8View };
const TO_VIEW: Partial<Record<DT['kind'], DT>> = { Utf8: D.Utf8View, LargeUtf8: D.Utf8View, Binary: D.BinaryView, LargeBinary: D.BinaryView };
const retyped = (s: Schema, to: Partial<Record<DT['kind'], DT>>): Schema => new Schema(s.fields.map((f) => f.withType(to[f.type.kind] ?? f.type)), s.metadata);
export class ParquetFormat extends FileFormat {
  readonly extension = 'parquet';
  protected readonly sink = 'ParquetSink';
  protected readonly label = 'Parquet';
  /** Settings under the names the session has for them, with the table's own values. */
  readonly settings: Config;
  /** The options that were given, for the writer. */
  readonly given: readonly (readonly [string, string])[];
  readonly crypto: CryptoSettings;
  constructor(settings: Config, given: readonly (readonly [string, string])[] = [], crypto = new CryptoSettings()) { super(); this.settings = settings; this.given = given; this.crypto = crypto; }
  static of(state: SessionState, options: Readonly<Record<string, string>>): ParquetFormat {
    const settings = state.config.clone(), crypto = new CryptoSettings(), given: (readonly [string, string])[] = [];
    for (const [k, v] of formatOptions(options)) {
      if (k.startsWith('crypto.')) { crypto.set(k.slice(7), v); continue; }
      given.push([k, v]);
      if (k.includes('::')) parseWriteOptions([[k, v]]); else settings.assign(`execution.parquet.${k}`, v);
    }
    return new ParquetFormat(settings, given, crypto);
  }
  async inferSchema(files: readonly FileInfo[], store: FileStore, state: SessionState): Promise<Schema> {
    const sorted = [...files].sort((a, b) => (a.path < b.path ? -1 : 1)), dictionaries = this.settings.bool('execution.parquet.enable_rle_to_dictionary'), keys = this.crypto.decryption();
    let schemas: readonly Schema[] = [];
    for (let i = 0; i < sorted.length; i += AT_ONCE) {
      schemas = schemas.concat(await Promise.all(sorted.slice(i, i + AT_ONCE).map(async (f) => { const p = await openTableFile(state, store, f, this.settings, null, keys); await p.close(); return dictionaries ? withDictionaries(p.schema, p.metadata) : p.schema; })));
    }
    for (const [i, s] of schemas.entries()) await inFile('Parquet', sorted[i]!, new Promise<void>((done) => { checkUniqueNames(s); done(); }));
    if (dictionaries) schemas = uniformDictionaries(schemas);
    const on = (k: 'skip_metadata' | 'binary_as_string' | 'schema_force_view_types'): boolean => this.settings.bool(`execution.parquet.${k}`), sources = on('skip_metadata') ? schemas.map(plain) : schemas;
    let s = mergeSchemas(sources);
    if (schemas.length > 1) s = new Schema(widened(s.fields, schemas.map((x) => x.fields)), s.metadata);
    if (on('binary_as_string')) s = new Schema(retyped(s, TO_STRING).fields.map((f) => { const t = f.type; return t.kind === 'Dictionary' ? f.withType(D.Dictionary(t.key, TO_STRING[t.value.kind] ?? t.value)) : f; }), s.metadata);
    return on('schema_force_view_types') ? retyped(s, TO_VIEW) : s;
  }
  override async facts(file: FileInfo, store: FileStore, schema: Schema, state: SessionState): Promise<FileFacts> {
    const f = await openTableFile(state, store, file, this.settings, schema, this.crypto.decryption());
    try { return { statistics: parquetStatistics(f, schema), ordering: parquetOrdering(f, schema) }; } finally { await f.close(); }
  }
  source(table: TableSchema): FormatSource { this.crypto.checkFactory(); return new ParquetSource(table, this.settings, { crypto: this.crypto }); }
  protected writer(schema: Schema, _state: SessionState, sortingColumns: readonly SortedColumn[]): (sink: ByteSink) => RowWriter {
    const settings = this.settings.entries().flatMap(({ name, value }): [string, string][] => (name.startsWith(SETTINGS) && value !== null ? [[name.slice(SETTINGS.length), value]] : []));
    const options = parseWriteOptions([...settings, ...this.given.filter(([k]) => k.includes('::'))], sortingColumns.length === 0 ? {} : { sortingColumns });
    let encryption: FileEncryption | null | undefined;
    return (sink) => { const w = new ParquetWriter(sink, schema, { ...options, encryption: (encryption ??= this.crypto.encryption()) }); return { write: (b) => w.write(b), close: async () => (await w.close()).rowGroups.reduce((n, g) => n + g.columns.reduce((m, c) => m + c.compressedSize, 0), 0) }; };
  }
}
const SETTINGS = 'datafusion.execution.parquet.';

/** Options of CSV and JSON files with the compression that all their names end with, unless one is given: `gzip` for `orders.csv.gz`. */
export function withCompression(type: string, options: Readonly<Record<string, string>>, files: readonly string[]): Readonly<Record<string, string>> {
  if (!/^(csv|(nd)?json)$/i.test(type) || Object.keys(options).some((k) => /^(format\.)?compression$/i.test(k))) return options;
  const all = new Set(files.map(compressionOfPath)), [kind] = all;
  return all.size !== 1 || kind === 'uncompressed' ? options : { ...options, 'format.compression': kind! };
}
/** The format for a file name extension, or null if there is none. Options have names such as `format.delimiter`. */
export function formatFor(extension: string, options: Readonly<Record<string, string>>, state: SessionState): FileFormat | null {
  switch (extension.toLowerCase()) {
    case 'csv': return new CsvFormat(textOptions('csv', options));
    case 'json': return new JsonFormat(textOptions('json', options));
    case 'parquet': return ParquetFormat.of(state, options);
    case 'arrow': return new ArrowFormat(textOptions('arrow', options));
    case 'avro': return new AvroFormat();
    default: return null;
  }
}
