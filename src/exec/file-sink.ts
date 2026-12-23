// Ported from Apache DataFusion's datasource/{file_sink_config,write/demux}.rs (Apache-2.0).
/* Writing rows to files: one file, several in a directory, or a directory for each value of some columns. */
import { randomInt } from 'node:crypto';
import { RecordBatch } from '../arrow/batch.ts';
import { type DataType, Schema, isString, typeToString, valueType } from '../arrow/datatype.ts';
import type { Raw, Vector } from '../arrow/vector.ts';
import type { TableUrl } from '../catalog/url.ts';
import type { ByteSink } from '../datasource/source.ts';
import type { FileStore } from '../datasource/store.ts';
import type { DisplayFormat, ExecutionPlan, TaskContext } from '../physical/plan.ts';
import { arrowErr, execErr, notImpl } from '../util/errors.ts';
import { rustFloat } from '../util/num.ts';
import { formatDate } from '../util/time.ts';
import { type FileGroup, groupText } from './file-group.ts';
import type { DataSink } from './sink.ts';

/** Writes the rows of one file. */
export interface RowWriter {
  write(b: RecordBatch): Promise<void>;
  /** Completes the file. Returns the size of its data if the format counts it. */
  close(): Promise<number | null>;
}
export interface FileSinkOptions {
  /** Name of the writer that plans show. */
  readonly name: string;
  /** What tree plans show, or an empty string. */
  readonly tree: string;
  /** The files the table has already. */
  readonly existing: FileGroup;
  readonly target: TableUrl;
  readonly store: () => FileStore;
  /** Columns of the rows that come in. */
  readonly schema: Schema;
  readonly partitionBy: readonly string[];
  /** Whether files hold the partition columns too. */
  readonly keepPartitionColumns: boolean;
  /** Without a dot. */
  readonly extension: string;
  /** Whether `target` is the file itself. */
  readonly single: boolean;
  readonly open: (sink: ByteSink) => RowWriter;
}
/** Columns of the files that rows of a schema are written to. */
export const fileSchema = (s: Schema, partitionBy: readonly string[], keep: boolean): Schema => (keep || partitionBy.length === 0 ? s : new Schema(s.fields.filter((f) => !partitionBy.includes(f.name)), s.metadata));

const LETTERS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';
const randomName = (): string => Array.from({ length: 16 }, () => LETTERS[randomInt(LETTERS.length)]!).join('');

/** A file being written, with how much went into it. */
class OutputFile {
  rows = 0;
  bytes = 0;
  private readonly sink: ByteSink;
  private readonly writer: RowWriter;
  constructor(o: FileSinkOptions, path: string) {
    const out = o.store().create(path);
    this.sink = out;
    this.writer = o.open({ write: (c) => { this.bytes += c.length; return out.write(c); }, close: async () => { await out.close?.(); } });
  }
  async write(b: RecordBatch): Promise<void> { this.rows += b.numRows; await this.writer.write(b); }
  close(): Promise<number | null> { return this.writer.close(); }
  async abort(): Promise<void> { try { await this.sink.abort?.(); } catch { /* What made this necessary is reported. */ } }
}

export class FileSink implements DataSink {
  readonly options: FileSinkOptions;
  constructor(options: FileSinkOptions) { this.options = options; }
  get schema(): Schema { return this.options.schema; }
  display(format: DisplayFormat): string { const { name, tree, existing } = this.options; return format === 'tree' ? tree : `${name}(file_groups=${groupText(existing, format === 'verbose')})`; }
  async write(rows: AsyncGenerator<RecordBatch, void, undefined>, ctx: TaskContext, plan: ExecutionPlan): Promise<number> {
    const { options: o } = this, open = new Set<OutputFile>(), parquet = o.name === 'ParquetSink', m = ctx.metrics(plan);
    const written = parquet ? m.count('rows_written', null, { category: 'rows' }) : null, size = parquet ? m.bytes('bytes_written', null) : null, elapsed = parquet ? m.elapsed(0) : null;
    let n = 0;
    const start = (path: string): OutputFile => { const f = new OutputFile(o, path); open.add(f); return f; };
    const finish = async (f: OutputFile): Promise<void> => { const stop = elapsed?.time(), bytes = await f.close(); stop?.(); open.delete(f); n += f.rows; written?.add(f.rows); if (bytes !== null) size?.add(bytes); };
    const put = async (f: OutputFile, b: RecordBatch): Promise<void> => { const stop = elapsed?.time(); await f.write(b); stop?.(); await ctx.breathe(); };
    try {
      await (o.partitionBy.length > 0 ? this.byValue(rows, ctx, start, put) : this.inTurn(rows, ctx, start, put, finish));
      for (const f of [...open]) await finish(f);
    } catch (e) { for (const f of open) await f.abort(); throw e; }
    return n;
  }
  /** Gives batches to several files in turn, and starts new ones when they become large. */
  private async inTurn(rows: AsyncGenerator<RecordBatch, void, undefined>, { config }: TaskContext, start: (path: string) => OutputFile, put: (f: OutputFile, b: RecordBatch) => Promise<void>, finish: (f: OutputFile) => Promise<void>): Promise<void> {
    const { target, extension, single, schema } = this.options, files: OutputFile[] = [], id = randomName();
    const count = single ? 1 : config.num('execution.minimum_parallel_output_files'), maxRows = single ? Infinity : config.num('execution.soft_max_rows_per_output_file'), maxBytes = single ? Infinity : config.num('execution.soft_max_bytes_per_output_file');
    let part = 0, next = 0, any = false;
    const create = (): OutputFile => start(single ? target.prefix : below(target.prefix, `${id}_${part++}.${extension}`));
    if (single) files.push(create());
    for await (const b of rows) {
      any = true;
      if (files.length < count) files.push(create());
      const f = files[next]!;
      if (f.rows >= maxRows || f.bytes >= maxBytes) { await finish(f); files[next] = create(); }
      await put(files[next]!, b);
      next = (next + 1) % count;
    }
    if (single && !any) await put(files[0]!, RecordBatch.empty(schema));
  }
  /** Writes to one file for each combination of values that the partition columns have. */
  private async byValue(rows: AsyncGenerator<RecordBatch, void, undefined>, { config }: TaskContext, start: (path: string) => OutputFile, put: (f: OutputFile, b: RecordBatch) => Promise<void>): Promise<void> {
    const { target, extension, schema, partitionBy, keepPartitionColumns } = this.options, files = new Map<string, OutputFile>(), id = randomName(), missing = config.get('execution.listing_table_hive_default_partition_name') ?? '';
    const at = partitionBy.map((c) => { const i = schema.indexOf(c); if (i < 0) throw arrowErr(`Schema error: Unable to get field named "${c}". Valid fields: [${schema.names().map((n) => `"${n}"`).join(', ')}]`); return i; });
    const kept = keepPartitionColumns ? null : schema.fields.flatMap((f, i) => (partitionBy.includes(f.name) ? [] : [i]));
    if (kept?.length === 0) throw arrowErr('Invalid argument error: must either specify a row count or at least one column');
    for await (const b of rows) {
      const names = at.map((i) => directories(schema.fields[i]!.name, b.columns[i]!, schema.fields[i]!.type, missing)), groups = new Map<string, number[]>();
      for (let r = 0; r < b.numRows; r++) {
        let key = names[0]!(r);
        for (let c = 1; c < names.length; c++) key += `/${names[c]!(r)}`;
        const g = groups.get(key);
        if (g === undefined) groups.set(key, [r]); else g.push(r);
      }
      const columns = kept === null ? b : b.project(kept);
      for (const [key, g] of groups) {
        let f = files.get(key);
        if (f === undefined) files.set(key, (f = start(below(target.prefix, `${key}/${id}.${extension}`))));
        await put(f, g.length === b.numRows ? columns : columns.take(Int32Array.from(g)));
      }
    }
  }
}
const below = (directory: string, path: string): string => (directory === '' ? path : `${directory}/${path}`);

/** Characters that cannot be part of a file's name in every store. */
const UNSAFE = /[^\x20-\x7e]|[/\\{^}%`\]">[~<#|*?]/gu;
const escaped = (s: string): string => s.replace(UNSAFE, (c) => Array.from(Buffer.from(c), (x) => `%${x.toString(16).toUpperCase().padStart(2, '0')}`).join(''));
/** Gives the directory that stands for the value a column has in a row. */
function directories(name: string, v: Vector, type: DataType, missing: string): (row: number) => string {
  if (v.nullCount > 0) throw execErr(`NULL values are not supported for partition column '${name}'`);
  const text = textOf(type), known = new Map<Raw, string>(), { codes } = v, dict = v.dict;
  const directory = (x: Raw): string => {
    const s = text(x);
    if (missing !== '' && s === missing) throw execErr(`Cannot write value '${missing}' for partition column '${name}': it is the null partition name and would be read back as NULL`);
    return escaped(`${name}=${s}`);
  };
  // A map does not tell -0 from 0.
  const of = (x: Raw): string => { if (Object.is(x, -0)) return directory(x); let s = known.get(x); if (s === undefined) known.set(x, (s = directory(x))); return s; };
  if (codes === null || dict === null) return (row) => of(v.get(row));
  const byCode = new Array<string | undefined>(dict.length);
  return (row) => { const c = codes[row]!; return (byCode[c] ??= of(dict.get(c))); };
}
function textOf(t: DataType): (v: Raw) => string {
  const base = valueType(t);
  if (t.kind === 'Dictionary' && base.kind !== 'Utf8') throw execErr(`it is not yet supported to write to hive partitions with datatype ${typeToString(t)}`);
  if (isString(base)) return String;
  switch (base.kind) {
    case 'Boolean': case 'Int8': case 'Int16': case 'Int32': case 'Int64': case 'UInt8': case 'UInt16': case 'UInt32': case 'UInt64': return String;
    case 'Float16': case 'Float32': return (v) => rustFloat(v as number, true);
    case 'Float64': return (v) => rustFloat(v as number);
    case 'Date32': return (v) => formatDate(v as number);
    case 'Date64': return (v) => formatDate(Math.trunc(Number(v) / 86_400_000));
    default: throw notImpl(`it is not yet supported to write to hive partitions with datatype ${typeToString(t)}`);
  }
}
