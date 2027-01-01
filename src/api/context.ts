/* Sessions: tables, functions and settings that queries share. */
import { availableParallelism } from 'node:os';
import type { RecordBatch } from '../arrow/batch.ts';
import { Schema } from '../arrow/datatype.ts';
import type { CatalogProvider } from '../catalog/catalog.ts';
import { MemTable } from '../catalog/memory.ts';
import type { TableProvider } from '../catalog/provider.ts';
import { TableUrl, locate } from '../catalog/url.ts';
import { ViewTable } from '../catalog/view.ts';
import { sourceChunks } from '../datasource/compression.ts';
import { IpcFileReader, IpcStreamReader, isIpcFile } from '../datasource/ipc.ts';
import { type ByteSource, type RangeSource, MemorySource } from '../datasource/source.ts';
import { type FileStore, borrowedParquetFile } from '../datasource/store.ts';
import { listingTable } from '../datasource/external.ts';
import type { MemoryPool } from '../exec/memory.ts';
import { MOST_THREADS, Pool } from '../exec/parallel/pool.ts';
import { scan } from '../logical/builder.ts';
import { LiteralExpr } from '../logical/expr.ts';
import { Bindings } from '../logical/params.ts';
import type { LogicalPlan } from '../logical/plan.ts';
import { PATHLESS, TableRef } from '../logical/schema.ts';
import { Config, type SettingKey } from '../session/config.ts';
import { Engine } from '../session/engine.ts';
import { SessionState } from '../session/state.ts';
import type { Statement } from '../sql/ast.ts';
import { ByteQueue } from '../util/bytequeue.ts';
import { DataFusionError, execErr, planErr } from '../util/errors.ts';
import { DataFrame, type FrameHost } from './dataframe.ts';
import { type Literal, literalNode, planOf } from './expr.ts';
import { type CsvReadOptions, type JsonReadOptions, type ReadOptions, externalTable } from './files.ts';
import { type ColumnValues, columnsToBatches, rowsToBatches } from './rows.ts';
import { Query } from './query.ts';
import { inZoneOf } from './resolve.ts';
import type { Table } from './tables.ts';
import { type InputRow, type Row, type RowOf, type SchemaLike, type Stored, type StoredRow, toSchema } from './types.ts';
import type { AnyFunction } from './udf.ts';

/** Locations, or one stable file borrowed for the lifetime of the query. */
export type ParquetInput = string | readonly string[] | ByteSource | RangeSource | Uint8Array | ArrayBuffer;
const isLocation = (input: ParquetInput): input is string | readonly string[] => typeof input === 'string' || Array.isArray(input);

/** What to keep when reading an Arrow IPC file or stream into memory. */
export interface ArrowReadOptions {
  /** Exact field names, in output order. An empty list keeps just the row count. */
  readonly columns?: readonly string[];
}

/** What a session can be made with. */
export interface SessionOptions {
  /** Settings by name, as SET takes them: `{ 'execution.time_zone': 'Europe/Paris' }`. */
  readonly settings?: { readonly [K in SettingKey]?: string | number | boolean | undefined } | undefined;
  /** Whose functions SQL finds. `spark` adds those that behave as in Apache Spark, in place of others of the same name. */
  readonly functions?: 'datafusion' | 'spark' | undefined;
  /** Lets queries read files by name: `SELECT * FROM 'orders.parquet'`. Leave it off when others write the queries. */
  readonly filesAsTables?: boolean | undefined;
  /** Memory for queries, to share a limit between sessions. The setting `runtime.memory_limit` limits one session. */
  readonly memoryPool?: MemoryPool | undefined;
  /**
   * How many worker threads run queries; `'auto'` takes one per core. With 1, the default, everything runs on the thread of the
   * session. Small queries and those with functions of your own run there in any case. The setting
   * `execution.target_partitions` is the same number unless it is given.
   */
  readonly threads?: number | 'auto' | undefined;
}
function threadsOf(n: number | 'auto'): number {
  if (n === 'auto') return Math.min(MOST_THREADS, availableParallelism());
  if (!Number.isInteger(n) || n < 1 || n > MOST_THREADS) throw planErr(`threads must be 'auto' or a whole number from 1 to ${MOST_THREADS}, got ${String(n)}`);
  return n;
}
/** Values for the placeholders of a query: a list for `$1`, `$2`, …, or an object for `$name`. */
export type Parameters = readonly Literal[] | Readonly<Record<string, Literal>>;

/** A frame whose rows can be of any type. */
export type AnyFrame = DataFrame<any>;
const isText = (x: unknown): x is TemplateStringsArray => Array.isArray(x) && 'raw' in x;
/** Statements that change something. They run at once, not when their rows are asked for. */
const changes = (p: LogicalPlan): boolean => p.kind === 'dml' || p.kind === 'copy';
/** Statements that only read, so that nothing is lost if they never run. */
const reads = (s: Statement): boolean => s.k === 'query' || s.k.startsWith('describe') || s.k.startsWith('show') || (s.k === 'explain' && reads(s.statement));

/**
 * Where queries run: it knows the tables, functions and settings.
 *
 * ```ts
 * await using ctx = new SessionContext();
 * await ctx.registerCsv('orders', 'orders.csv');
 * await ctx.sql('SELECT city, sum(price) AS sales FROM orders GROUP BY city').show();
 * ```
 */
export class SessionContext implements AsyncDisposable {
  /** What the session consists of, for extensions of the engine. */
  readonly state: SessionState;
  private readonly engine: Engine;
  private readonly host: FrameHost;
  private readonly abort = new AbortController();
  constructor(options: SessionOptions = {}) {
    const threads = threadsOf(options.threads ?? 1), config = new Config(options.settings);
    if (threads > 1 && options.settings?.['execution.target_partitions'] === undefined && options.settings?.['datafusion.execution.target_partitions'] === undefined) config.set('datafusion.execution.target_partitions', String(threads));
    this.state = new SessionState(config);
    if (threads > 1) { this.state.parallel = { ...this.state.parallel, threads }; Pool.hold(); }
    this.engine = new Engine(this.state);
    this.host = { engine: this.engine, signal: this.abort.signal };
    if (options.functions === 'spark') this.state.useSparkFunctions();
    if (options.memoryPool !== undefined) this.state.pool = options.memoryPool;
    this.state.urlTables = options.filesAsTables ?? false;
    if (!this.state.urlTables) this.state.adviceFor = (table) => (/\.(parquet|csv|tsv|json|ndjson|arrow|avro)(\.\w+)?$/i.test(table) ? '. To query files by name, use new SessionContext({ filesAsTables: true })' : '');
  }
  private open(): void { if (this.abort.signal.aborted) throw new DataFusionError('CANCELLED', 'The session is closed'); }
  private frame<T extends object>(plan: LogicalPlan): DataFrame<T> { return new DataFrame<T>(this.host, plan); }

  // ---- SQL ----
  /**
   * Runs a statement: ``ctx.sql`SELECT * FROM orders WHERE city = ${city}` `` or `ctx.sql('SELECT * FROM orders WHERE city = $1', [city])`.
   * Both forms bind values as data and keep them separate from the SQL text.
   *
   * A query runs when its rows are asked for. Statements that change something, such as CREATE TABLE, INSERT or SET, run at once.
   * SQL reads unquoted names in lower case. Use `"customerId"` to preserve capitals. Pass an array for a list, as in
   * ``ctx.sql`SELECT * FROM orders WHERE city IN (${cities})` ``.
   */
  sql<T extends object = Row>(text: string, parameters?: Parameters): Query<T>;
  sql<T extends object = Row>(text: TemplateStringsArray, ...values: readonly Literal[]): Query<T>;
  sql<T extends object = Row>(text: string | TemplateStringsArray, ...rest: readonly unknown[]): Query<T> {
    const tagged = isText(text), sql = tagged ? text.reduce((s, part, i) => `${s}$${i}${part}`) : text;
    const parameters = tagged ? (rest as readonly Literal[]) : (rest[0] as Parameters | undefined);
    let s: Statement | null = null;
    try { s = this.engine.parseOne(sql); } catch (e) { return this.now(Promise.reject(e as Error)); }
    const run = (): Promise<DataFrame<T>> => this.statement<T>(s, parameters);
    return reads(s) ? new Query<T>(run) : this.now(run());
  }
  /** Runs statements separated by `;` one after the other, and gives the result of the last. */
  script<T extends object = Row>(text: string): Query<T> {
    return this.now((async () => {
      this.open();
      let last: DataFrame<T> | null = null;
      for (const s of this.state.parse(text)) last = await this.statement<T>(s);
      if (last === null) throw planErr('The script has no statements');
      return last;
    })());
  }
  /** A query for something that has begun. */
  private now<T extends object>(frame: Promise<DataFrame<T>>): Query<T> {
    // A statement can fail before the caller awaits its Query. Keep the original rejection for every reader.
    void frame.catch(() => undefined);
    return new Query<T>(() => frame);
  }
  private async statement<T extends object>(s: Statement, parameters?: Parameters): Promise<DataFrame<T>> {
    this.open();
    const literalOf = (v: Literal): LiteralExpr => literalNode(v), given = parameters === undefined ? null : new Bindings(Array.isArray(parameters) ? (parameters as readonly Literal[]).map(literalOf) : new Map(Object.entries(parameters as Readonly<Record<string, Literal>>).map(([k, v]) => [k, literalOf(v)])), (v, t) => inZoneOf(v, t) as LiteralExpr);
    const df = this.frame<T>(await this.engine.sql(s, given));
    return changes(df.plan) ? df.cache() : df;
  }

  // ---- tables ----
  /** A table by its name in SQL: `ctx.table('orders')`, `ctx.table('sales.orders')`. */
  table<T extends object = Row>(name: string): Query<T> {
    const find = async (): Promise<DataFrame<T>> => {
      this.open();
      const ref = TableRef.parse(name), t = await this.state.findTable(ref);
      if (t === null) throw planErr(`table '${this.state.resolve(ref)}' not found`);
      return this.frame<T>(scan(ref, t));
    };
    return new Query<T>(find);
  }
  /**
   * Gives a name in SQL to a table or a query, or makes a function known: `ctx.register('paid', orders.filter((o) => o.paid))`, `ctx.register(initials)`.
   * It replaces what had the name before.
   */
  register(name: string, table: AnyFrame | TableProvider): this;
  register(func: AnyFunction): this;
  /** A query first has to find its tables, so wait for it: `await ctx.register('orders', ctx.readCsv('orders.csv'))`. */
  register(name: string, query: Query<any>): Promise<this>;
  register(...args: readonly [string, AnyFrame | TableProvider | Query<any>] | readonly [AnyFunction]): this | Promise<this> {
    this.open();
    if (args[1] instanceof Query) return args[1].then((df: AnyFrame) => this.register(args[0] as string, df));
    if (args.length === 1) {
      const { definition: d } = args[0], f = this.state.functions;
      if ('call' in d) f.table.add(d); else if ('invoke' in d) f.scalar.add(d); else if ('returnField' in d && 'usesFrame' in d) f.window.add(d); else if ('create' in d && 'returnType' in d) f.aggregate.add(d); else f.window.add(d);
      return this;
    }
    const [name, what] = args as readonly [string, AnyFrame | TableProvider], ref = TableRef.parse(name), schema = this.state.schema(ref);
    if (schema.register === undefined) throw execErr(`The schema of ${ref} takes no tables`);
    const table = 'scan' in what ? what : tableOf(planOf(what));
    schema.deregister?.(ref.table);
    schema.register(ref.table, table);
    return this;
  }
  /** Removes a table or view. Returns whether there was one. */
  deregister(name: string): boolean { const ref = TableRef.parse(name); return this.state.schema(ref).deregister?.(ref.table) !== undefined; }
  /** Names of the tables and views in a schema, or in the default one. */
  async tableNames(schema?: string): Promise<string[]> {
    const parts = schema === undefined ? [] : schema.split('.');
    return [...await this.state.schema(new TableRef('t', parts.at(-1) ?? null, parts.length > 1 ? parts[0]! : null)).tableNames()].sort();
  }
  /** Adds a catalog, which has schemas with tables: `SELECT * FROM catalog.schema.table`. */
  registerCatalog(name: string, catalog: CatalogProvider): this { this.state.catalogs.set(name, catalog); return this; }
  /** Says where files of URLs that start with, for example, `s3://bucket` are. */
  registerStore(url: string, store: FileStore): this {
    const m = /^([a-z][a-z0-9+.-]*):\/\/([^/]*)/i.exec(url);
    if (m === null) throw planErr(`A store needs a URL such as s3://bucket, not ${JSON.stringify(url)}`);
    this.state.stores.set(`${m[1]!.toLowerCase()}://${m[2]!}`, store);
    return this;
  }

  // ---- rows from JavaScript ----
  private memory<T extends object>(schema: Schema, batches: readonly RecordBatch[]): DataFrame<T> { this.open(); return this.frame<T>(scan(new TableRef(PATHLESS), new MemTable(schema, [batches]))); }
  /**
   * Creates a table from row objects. For empty input or columns that may be entirely null, supply a schema as in
   * `ctx.fromRows(rows, { id: DataType.Int64, note: DataType.Utf8 })`. By default, the values determine the columns and types.
   * Numeric columns use `Int64` for whole numbers and `Float64` when any value has a fraction. Dates become UTC timestamps.
   */
  fromRows<T extends object>(rows: readonly T[]): DataFrame<StoredRow<T>>;
  fromRows<const S extends SchemaLike>(rows: readonly InputRow<NoInfer<S>>[], schema: S): DataFrame<RowOf<S>>;
  fromRows(rows: readonly object[], schema?: SchemaLike): DataFrame<any> { const r = rowsToBatches(rows, schema === undefined ? null : toSchema(schema)); return this.memory(r.schema, r.batches); }
  /** A table of columns, which can be typed arrays: `ctx.fromColumns({ x: new Float64Array(1000) })`. */
  fromColumns<C extends Readonly<Record<string, ColumnValues>>>(columns: C): DataFrame<{ -readonly [K in keyof C]: C[K] extends BigInt64Array | BigUint64Array ? number : Stored<C[K][number]> }>;
  fromColumns<const S extends SchemaLike>(columns: S extends Schema ? Readonly<Record<string, ColumnValues>> : { readonly [K in keyof NoInfer<S>]: ColumnValues }, schema: S): DataFrame<RowOf<S>>;
  fromColumns(columns: Readonly<Record<string, ColumnValues>>, schema?: SchemaLike): DataFrame<any> { const r = columnsToBatches(columns, schema === undefined ? null : toSchema(schema)); return this.memory(r.schema, r.batches); }
  /** A table of your own as a query: `ctx.fromTable(defineTable({ … }))`. To give it a name in SQL, use `register`. */
  fromTable<T extends object = Row>(table: Table<T>): DataFrame<T> { this.open(); return this.frame<T>(scan(new TableRef(PATHLESS), table)); }
  /** Builds a table from Arrow batches with a shared schema. Supply the schema explicitly for an empty batch list. */
  fromBatches<T extends object = Row>(batches: readonly RecordBatch[], schema?: Schema): DataFrame<T> {
    const s = schema ?? batches[0]?.schema;
    if (s === undefined) throw planErr('A table without batches needs a schema');
    for (const b of batches) if (!b.schema.equals(s)) throw planErr(`The batches have different schemas: ${b.schema} and ${s}`); else b.checked();
    return this.memory<T>(s, batches);
  }
  /** Reads an Arrow IPC file or stream. Seekable sources stay open for the caller. */
  async fromArrow<T extends object = Row>(data: Uint8Array | AsyncIterable<Uint8Array> | ByteSource, options: ArrowReadOptions = {}): Promise<DataFrame<T>> {
    this.open();
    const batches: RecordBatch[] = [], source = await arrowBatches(data, batches, options.columns);
    return this.memory<T>(source, batches);
  }

  // ---- files ----
  private files<T extends object>(type: string, paths: string | readonly string[], options: ReadOptions): Query<T> {
    return new Query<T>(async () => {
      this.open();
      const ref = new TableRef(PATHLESS), given = typeof paths === 'string' ? [paths] : paths;
      if (given.length === 0) throw planErr('A path is needed. To read a list of files that may be empty, check its length first');
      const found = await Promise.all(given.map((p) => locate(p, this.state)));
      try { return this.frame<T>(scan(ref, await this.engine.externalTable(externalTable(ref, found, type, options)))); } catch (e) {
        if (!(e instanceof DataFusionError) || !e.detail.startsWith('No files found at')) throw e;
        throw new DataFusionError('IO', `There are no ${type} files at ${given.join(', ')}. Give a schema if that is right`, { cause: e });
      }
    });
  }
  private named<T extends object>(name: string, q: Query<T>): Query<T> { return this.now(q.then((df) => { this.register(name, df); return this.table<T>(name); })); }
  /** Reads CSV files: a file, a folder, a pattern such as `logs/*.csv`, or a list of these. Columns and types are found in the files, or given by `schema`. */
  readCsv<const S extends SchemaLike>(paths: string | readonly string[], options: CsvReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  readCsv<T extends object = Row>(paths: string | readonly string[], options?: CsvReadOptions): Query<T>;
  readCsv(paths: string | readonly string[], options: CsvReadOptions = {}): Query<any> { return this.files('CSV', paths, { ...options, options: { 'format.check_header': true, ...options.options } }); }
  /** Reads JSON files that have one object in each line, or one array of objects with `{ layout: 'array' }`. */
  readJson<const S extends SchemaLike>(paths: string | readonly string[], options: JsonReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  readJson<T extends object = Row>(paths: string | readonly string[], options?: JsonReadOptions): Query<T>;
  readJson(paths: string | readonly string[], options: JsonReadOptions = {}): Query<any> { return this.files('JSON', paths, options); }
  /** Reads Parquet paths, bytes or a random-access source. Keep the source open until the last query finishes. */
  readParquet<const S extends SchemaLike>(input: ParquetInput, options: ReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  readParquet<T extends object = Row>(input: ParquetInput, options?: ReadOptions): Query<T>;
  readParquet(input: ParquetInput, options: ReadOptions = {}): Query<any> {
    if (isLocation(input)) { return this.files('PARQUET', input, options); }
    return new Query(async () => {
      this.open();
      const ref = new TableRef(PATHLESS), path = 'source.parquet';
      const url = new TableUrl(`range://file/${path}`, null, borrowedParquetFile(path, input, this.abort.signal));
      // Start with just the trailer on a remote source. Explicit session and per-file hints take precedence.
      const settings = 'readRange' in input && !this.state.config.isSet('execution.parquet.metadata_size_hint')
        ? { ...options, options: { metadata_size_hint: 8, ...options.options } } : options;
      const op = externalTable(ref, url.href, 'PARQUET', settings);
      return this.frame(scan(ref, await listingTable(op, this.state, [url])));
    });
  }
  /** Reads files in Arrow's own format, also called Feather. */
  readArrow<const S extends SchemaLike>(paths: string | readonly string[], options: ReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  readArrow<T extends object = Row>(paths: string | readonly string[], options?: ReadOptions): Query<T>;
  readArrow(paths: string | readonly string[], options: ReadOptions = {}): Query<any> { return this.files('ARROW', paths, options); }
  /** Reads Avro files. */
  readAvro<const S extends SchemaLike>(paths: string | readonly string[], options: ReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  readAvro<T extends object = Row>(paths: string | readonly string[], options?: ReadOptions): Query<T>;
  readAvro(paths: string | readonly string[], options: ReadOptions = {}): Query<any> { return this.files('AVRO', paths, options); }

  /** Makes CSV files a table with a name in SQL. The options are those of `readCsv`. */
  registerCsv<const S extends SchemaLike>(name: string, paths: string | readonly string[], options: CsvReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  registerCsv<T extends object = Row>(name: string, paths: string | readonly string[], options?: CsvReadOptions): Query<T>;
  registerCsv(name: string, paths: string | readonly string[], options?: CsvReadOptions): Query<any> { return this.named(name, this.readCsv<any>(paths, options)); }
  /** Makes JSON files a table with a name in SQL. The options are those of `readJson`. */
  registerJson<const S extends SchemaLike>(name: string, paths: string | readonly string[], options: JsonReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  registerJson<T extends object = Row>(name: string, paths: string | readonly string[], options?: JsonReadOptions): Query<T>;
  registerJson(name: string, paths: string | readonly string[], options?: JsonReadOptions): Query<any> { return this.named(name, this.readJson<any>(paths, options)); }
  /** Makes Parquet files a table with a name in SQL. */
  registerParquet<const S extends SchemaLike>(name: string, input: ParquetInput, options: ReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  registerParquet<T extends object = Row>(name: string, input: ParquetInput, options?: ReadOptions): Query<T>;
  registerParquet(name: string, input: ParquetInput, options?: ReadOptions): Query<any> { return this.named(name, this.readParquet<any>(input, options)); }
  /** Makes Arrow files a table with a name in SQL. */
  registerArrow<const S extends SchemaLike>(name: string, paths: string | readonly string[], options: ReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  registerArrow<T extends object = Row>(name: string, paths: string | readonly string[], options?: ReadOptions): Query<T>;
  registerArrow(name: string, paths: string | readonly string[], options?: ReadOptions): Query<any> { return this.named(name, this.readArrow<any>(paths, options)); }
  /** Makes Avro files a table with a name in SQL. */
  registerAvro<const S extends SchemaLike>(name: string, paths: string | readonly string[], options: ReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  registerAvro<T extends object = Row>(name: string, paths: string | readonly string[], options?: ReadOptions): Query<T>;
  registerAvro(name: string, paths: string | readonly string[], options?: ReadOptions): Query<any> { return this.named(name, this.readAvro<any>(paths, options)); }

  // ---- settings ----
  /** Returns the setting as text, or null for an unset value. */
  get(setting: SettingKey): string | null { return this.state.config.get(setting); }
  /** Changes a setting: `ctx.set('execution.time_zone', 'Asia/Tokyo')`. */
  set(setting: SettingKey, value: string | number | boolean): this { this.state.config.set(setting.startsWith('datafusion.') ? setting : `datafusion.${setting}`, String(value)); return this; }

  // ---- end ----
  /** Stops active queries and closes the session to new queries. `await using` calls it at the end of the block. */
  async close(): Promise<void> {
    if (this.abort.signal.aborted) return;
    this.abort.abort(new DataFusionError('CANCELLED', 'The session was closed'));
    if (this.state.parallel.threads > 1) await Pool.release();
  }
  [Symbol.asyncDispose](): Promise<void> { return this.close(); }
}
/** What a frame is registered as: its table, if it is nothing but one, or a view. */
const tableOf = (p: LogicalPlan): TableProvider => (p.kind === 'tableScan' && p.projection === null && p.filters.length === 0 && p.fetch === null ? p.source : new ViewTable(p));
function arrowProjection(schema: Schema, columns: readonly string[]): number[] {
  const indices = new Map<string, number>(), seen = new Set<string>();
  schema.fields.forEach(({ name }, index) => indices.set(name, indices.has(name) ? -1 : index));
  return columns.map((name) => {
    const index = indices.get(name);
    if (index === undefined) throw planErr(`No Arrow field named ${name}`);
    if (index < 0) throw planErr(`Ambiguous Arrow field ${name}`);
    if (seen.has(name)) throw planErr(`Repeated Arrow field ${name}`);
    seen.add(name);
    return index;
  });
}

async function arrowBatches(data: Uint8Array | AsyncIterable<Uint8Array> | ByteSource, out: RecordBatch[], columns?: readonly string[]): Promise<Schema> {
  const read = async (reader: IpcFileReader | IpcStreamReader): Promise<Schema> => {
    const projection = columns === undefined ? undefined : arrowProjection(reader.schema, columns);
    for await (const b of reader.batches(projection ? { projection } : {})) out.push(b);
    return projection ? reader.schema.project(projection) : reader.schema;
  };
  const seekable = data instanceof Uint8Array || ('size' in data && 'read' in data);
  let q: ByteQueue;
  if (seekable) {
    const source = data instanceof Uint8Array ? new MemorySource(data) : data;
    if (await isIpcFile(source)) return read(await IpcFileReader.open(source));
    q = new ByteQueue(data instanceof Uint8Array ? [data] : sourceChunks(source));
  } else {
    q = new ByteQueue(data);
  }
  try {
    // A file stores its schema and block offsets at the end. Only files need buffering.
    if (!seekable && await isIpcFile(q)) {
      while (await q.more()) { /* collect the footer */ }
      return read(await IpcFileReader.open(new MemorySource(q.buf.subarray(q.pos, q.end))));
    }
    return await read(await IpcStreamReader.open(q));
  } catch (error) {
    await q.close().catch(() => {});
    throw error;
  }
}
