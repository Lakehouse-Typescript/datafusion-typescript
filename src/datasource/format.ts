// Ported from Apache DataFusion's datasource-{csv,json,parquet,arrow,avro}/file_format.rs (Apache-2.0).
/* What tables need to know about the format of their files: how to find the schema, how to scan and how to write. */
import { type DataType as DT, DataType as D, Field, Schema } from '../arrow/datatype.ts';
import type { PartitionedFile } from '../exec/file-group.ts';
import { ParquetSource } from '../exec/file-parquet.ts';
import type { FormatSource, TableSchema } from '../exec/file-scan.ts';
import { ArrowSource, AvroSource, CsvSource, JsonSource } from '../exec/file-text.ts';
import type { Ordering } from '../physical/equivalence.ts';
import type { SessionState } from '../physical/plan.ts';
import { type Statistics, unknownStatistics } from '../physical/statistics.ts';
import type { Config } from '../session/config.ts';
import { DataFusionError, arrowErr, configErr, internalErr } from '../util/errors.ts';
import { inferAvroSchema } from './avro.ts';
import { type Compression, compressionExtension, decompress, sourceChunks } from './compression.ts';
import { inferCsvSchema } from './csv.ts';
import { IpcFileReader, IpcStreamReader, isIpcFile } from './ipc.ts';
import { inferJsonSchema } from './json.ts';
import { type TextOptions, formatOptions, textOptions } from './options.ts';
import { openTableFile, parquetOrdering, parquetStatistics } from './parquet/files.ts';
import { parseWriteOptions } from './parquet/index.ts';
import { checkUniqueNames, mergeSchemas } from './schema-merge.ts';
import type { ByteSource } from './source.ts';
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

export abstract class FileFormat {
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
}

abstract class TextFormat extends FileFormat {
  readonly options: TextOptions;
  override readonly compression: Compression;
  constructor(options: TextOptions) { super(); this.options = options; this.compression = options.compression; }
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
    return mergeSchemas(schemas);
  }
}
export class CsvFormat extends TextFormat {
  readonly extension = 'csv';
  hasHeader(state: SessionState): boolean { return this.options.hasHeader ?? state.config.bool('catalog.has_header'); }
  inferSchema(files: readonly FileInfo[], store: FileStore, state: SessionState): Promise<Schema> { return this.inferred(files, store, state, (f, p) => inFile('CSV', f, p)); }
  protected infer(chunks: AsyncIterable<Uint8Array>, max: number, state: SessionState): Promise<{ readonly schema: Schema; readonly rows: number }> {
    return inferCsvSchema(chunks, { ...this.reading, hasHeader: this.hasHeader(state), chunkSize: this.compression === 'uncompressed' ? 8192 : 4096 }, max);
  }
  private get reading(): { delimiter: string; quote: string; escape: string | null; terminator: string | null; comment: string | null; nullRegex: string | null; truncatedRows: boolean } {
    const { delimiter, quote, escape, terminator, comment, nullRegex, truncatedRows } = this.options;
    return { delimiter, quote, escape, terminator, comment, nullRegex, truncatedRows: truncatedRows ?? false };
  }
  source(table: TableSchema, state: SessionState): FormatSource {
    return new CsvSource(table, { ...this.reading, hasHeader: this.hasHeader(state), newlinesInValues: this.options.newlinesInValues ?? state.config.bool('catalog.newlines_in_values') });
  }
}
export class JsonFormat extends TextFormat {
  readonly extension = 'json';
  inferSchema(files: readonly FileInfo[], store: FileStore, state: SessionState): Promise<Schema> { return this.inferred(files, store, state, (_, p) => p); }
  protected infer(chunks: AsyncIterable<Uint8Array>, max: number): Promise<{ readonly schema: Schema; readonly rows: number }> { return inferJsonSchema(chunks, { newlineDelimited: this.options.newlineDelimited }, max); }
  source(table: TableSchema): FormatSource { return new JsonSource(table, this.options.newlineDelimited); }
}
export class ArrowFormat extends FileFormat {
  readonly extension = 'arrow';
  readonly options: TextOptions;
  constructor(options: TextOptions) { super(); this.options = options; }
  async inferSchema(files: readonly FileInfo[], store: FileStore): Promise<Schema> {
    const schemas: Schema[] = [];
    for (const f of files) schemas.push(await withFile(store, f.path, arrowSchema));
    return mergeSchemas(schemas);
  }
  async source(table: TableSchema, _state: SessionState, first: PartitionedFile, store: FileStore): Promise<FormatSource> { return new ArrowSource(table, (await withFile(store, first.path, isIpcFile)) ? 'arrow' : 'arrow_stream'); }
}
async function arrowSchema(s: ByteSource): Promise<Schema> {
  const text = (e: unknown): string => (e instanceof DataFusionError ? e.detail : String(e));
  try { return (await IpcFileReader.open(s)).schema; } catch (file) {
    try { return (await IpcStreamReader.open(sourceChunks(s, 1 << 16))).schema; } catch (stream) { throw internalErr(`Failed to parse Arrow file as either file format or stream format. File format error: ${text(file)}. Stream format error: ${text(stream)}`); }
  }
}
export class AvroFormat extends FileFormat {
  readonly extension = 'avro';
  async inferSchema(files: readonly FileInfo[], store: FileStore): Promise<Schema> {
    const schemas: Schema[] = [];
    for (const f of files) schemas.push(await withFile(store, f.path, (s) => inferAvroSchema(sourceChunks(s, 1 << 16))));
    return mergeSchemas(schemas);
  }
  source(table: TableSchema): FormatSource { return new AvroSource(table); }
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
  /** Settings under the names the session has for them, with the table's own values. */
  readonly settings: Config;
  /** The options that were given, for the writer. */
  readonly given: readonly (readonly [string, string])[];
  constructor(settings: Config, given: readonly (readonly [string, string])[] = []) { super(); this.settings = settings; this.given = given; }
  static of(state: SessionState, options: Readonly<Record<string, string>>): ParquetFormat {
    const settings = state.config.clone(), given = [...formatOptions(options)];
    for (const [k, v] of given) if (k.startsWith('metadata::') || k.includes('::')) parseWriteOptions([[k, v]]); else if (!k.startsWith('crypto.')) settings.assign(`execution.parquet.${k}`, v);
    return new ParquetFormat(settings, given);
  }
  async inferSchema(files: readonly FileInfo[], store: FileStore, state: SessionState): Promise<Schema> {
    const sorted = [...files].sort((a, b) => (a.path < b.path ? -1 : 1)), schemas: Schema[] = [];
    for (let i = 0; i < sorted.length; i += AT_ONCE) {
      schemas.push(...await Promise.all(sorted.slice(i, i + AT_ONCE).map(async (f) => { const p = await openTableFile(state, store, f, this.settings, null); await p.close(); return p.schema; })));
    }
    for (const [i, s] of schemas.entries()) await inFile('Parquet', sorted[i]!, new Promise<void>((done) => { checkUniqueNames(s); done(); }));
    const on = (k: 'skip_metadata' | 'binary_as_string' | 'schema_force_view_types'): boolean => this.settings.bool(`execution.parquet.${k}`), sources = on('skip_metadata') ? schemas.map(plain) : schemas;
    let s = mergeSchemas(sources);
    if (schemas.length > 1) s = new Schema(widened(s.fields, schemas.map((x) => x.fields)), s.metadata);
    if (on('binary_as_string')) s = retyped(s, TO_STRING);
    return on('schema_force_view_types') ? retyped(s, TO_VIEW) : s;
  }
  override async facts(file: FileInfo, store: FileStore, schema: Schema, state: SessionState): Promise<FileFacts> {
    const f = await openTableFile(state, store, file, this.settings, schema);
    try { return { statistics: parquetStatistics(f, schema), ordering: parquetOrdering(f, schema) }; } finally { await f.close(); }
  }
  source(table: TableSchema): FormatSource { return new ParquetSource(table, this.settings); }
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
