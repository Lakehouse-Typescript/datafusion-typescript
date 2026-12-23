/* Sessions: tables, functions and settings that queries share. */
import { availableParallelism } from 'node:os';
import type { RecordBatch } from '../arrow/batch.ts';
import { Schema } from '../arrow/datatype.ts';
import type { CatalogProvider } from '../catalog/catalog.ts';
import { MemTable } from '../catalog/memory.ts';
import type { TableProvider } from '../catalog/provider.ts';
import { ViewTable } from '../catalog/view.ts';
import { IpcFileReader, IpcStreamReader } from '../datasource/ipc.ts';
import { MemorySource } from '../datasource/source.ts';
import type { FileStore } from '../datasource/store.ts';
import type { MemoryPool } from '../exec/memory.ts';
import { MOST_THREADS, Pool } from '../exec/parallel/pool.ts';
import { scan } from '../logical/builder.ts';
import { LiteralExpr } from '../logical/expr.ts';
import { replaceParameters } from '../logical/params.ts';
import type { LogicalPlan } from '../logical/plan.ts';
import { TableRef } from '../logical/schema.ts';
import { Config, type SettingKey } from '../session/config.ts';
import { Engine } from '../session/engine.ts';
import { SessionState } from '../session/state.ts';
import type { Statement } from '../sql/ast.ts';
import { DataFusionError, execErr, planErr } from '../util/errors.ts';
import { DataFrame, type ExplainOptions, type FrameHost, type RunOptions } from './dataframe.ts';
import { type Literal, literalNode } from './expr.ts';
import { type CsvReadOptions, type JsonReadOptions, type ReadOptions, externalTable } from './files.ts';
import { type ColumnValues, columnsToBatches, rowsToBatches } from './rows.ts';
import { type Row, type RowOf, type RowOptions, type RowsAs, type SchemaLike, type Stored, type StoredRow, toSchema } from './types.ts';
import type { AnyFunction } from './udf.ts';

/** What a session can be made with. */
export interface SessionOptions {
  /** Settings by name, as SET takes them: `{ 'execution.time_zone': 'Europe/Paris' }`. */
  readonly settings?: { readonly [K in SettingKey]?: string | number | boolean };
  /** Whose functions SQL finds. `spark` adds those that behave as in Apache Spark, in place of others of the same name. */
  readonly functions?: 'datafusion' | 'spark';
  /** Lets queries read files by name: `SELECT * FROM 'orders.parquet'`. Leave it off when others write the queries. */
  readonly filesAsTables?: boolean;
  /** Memory for queries, to share a limit between sessions. The setting `runtime.memory_limit` limits one session. */
  readonly memoryPool?: MemoryPool;
  /**
   * How many worker threads run queries; `'auto'` takes one per core. With 1, the default, everything runs on the thread of the
   * session. Small queries and those with functions or tables of your own run there in any case. The setting
   * `execution.target_partitions` is the same number unless it is given.
   */
  readonly threads?: number | 'auto';
}
function threadsOf(n: number | 'auto'): number {
  if (n === 'auto') return Math.min(MOST_THREADS, availableParallelism());
  if (!Number.isInteger(n) || n < 1 || n > MOST_THREADS) throw planErr(`threads must be 'auto' or a whole number from 1 to ${MOST_THREADS}, got ${String(n)}`);
  return n;
}
/** Values for the placeholders of a query: a list for `$1`, `$2`, …, or an object for `$name`. */
export type Parameters = readonly Literal[] | Readonly<Record<string, Literal>>;

/** A query that is being planned. Await it for a `DataFrame`, or call one of these to run it at once. */
export class Query<T extends object = Row> implements PromiseLike<DataFrame<T>> {
  private readonly frame: Promise<DataFrame<T>>;
  constructor(frame: Promise<DataFrame<T>>) { this.frame = frame; }
  then<A = DataFrame<T>, B = never>(done?: ((df: DataFrame<T>) => A | PromiseLike<A>) | null, failed?: ((reason: unknown) => B | PromiseLike<B>) | null): Promise<A | B> { return this.frame.then(done, failed); }
  catch<B = never>(failed?: ((reason: unknown) => B | PromiseLike<B>) | null): Promise<DataFrame<T> | B> { return this.frame.catch(failed); }
  finally(f?: (() => void) | null): Promise<DataFrame<T>> { return this.frame.finally(f); }
  /** Runs the query and gives all rows. */
  async toRows<const O extends RowOptions & RunOptions = RowOptions>(options?: O): Promise<RowsAs<T, O>[]> { return (await this.frame).toRows(options); }
  /** Runs the query and gives the first row, or undefined if there is none. */
  async first<const O extends RowOptions & RunOptions = RowOptions>(options?: O): Promise<RowsAs<T, O> | undefined> { return (await this.frame).first(options); }
  /** Runs the query and gives the values of every column. */
  async toColumns<const O extends RowOptions & RunOptions = RowOptions>(options?: O): Promise<{ [K in keyof RowsAs<T, O>]: RowsAs<T, O>[K][] }> { return (await this.frame).toColumns(options); }
  /** Runs the query and gives all rows in Arrow batches. */
  async collect(options?: RunOptions): Promise<RecordBatch[]> { return (await this.frame).collect(options); }
  /** Runs the query and gives the rows in Arrow's own format. */
  async toArrow(options?: RunOptions & { readonly format?: 'stream' | 'file' }): Promise<Uint8Array> { return (await this.frame).toArrow(options); }
  /** Runs the query and gives the number of rows. */
  async count(options?: RunOptions): Promise<number> { return (await this.frame).count(options); }
  /** Runs the query and gives the first rows as a table of text. */
  async toText(limit?: number, options?: RunOptions): Promise<string> { return (await this.frame).toText(limit, options); }
  /** Runs the query and prints the first rows. */
  async show(limit?: number, options?: RunOptions): Promise<void> { return (await this.frame).show(limit, options); }
  /** Text of the logical and the physical plan. */
  async explain(options?: ExplainOptions): Promise<string> { return (await this.frame).explain(options); }
  /** Runs the query and gives its rows in Arrow batches, as they are computed. */
  async *batches(options?: RunOptions): AsyncGenerator<RecordBatch, void, undefined> { yield* (await this.frame).batches(options); }
  /** Runs the query and gives its rows one by one, as they are computed. Leaving the loop stops the query. */
  async *rows<const O extends RowOptions & RunOptions = RowOptions>(options?: O): AsyncGenerator<RowsAs<T, O>, void, undefined> { yield* (await this.frame).rows(options); }
  [Symbol.asyncIterator](): AsyncGenerator<T, void, undefined> { return this.rows() as AsyncGenerator<T, void, undefined>; }
}
/** A frame whose rows can be of any type. */
export type AnyFrame = DataFrame<any>;
const isText = (x: unknown): x is TemplateStringsArray => Array.isArray(x) && 'raw' in x;
/** Statements that change something. They run at once, not when their rows are asked for. */
const changes = (p: LogicalPlan): boolean => p.kind === 'dml' || p.kind === 'copy';
const PATHLESS = '?table?';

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
    if (threads > 1 && options.settings?.['execution.target_partitions'] === undefined) config.set('datafusion.execution.target_partitions', String(threads));
    this.state = new SessionState(config);
    if (threads > 1) { this.state.parallel = { ...this.state.parallel, threads }; Pool.hold(); }
    this.engine = new Engine(this.state);
    this.host = { engine: this.engine, signal: this.abort.signal };
    if (options.functions === 'spark') this.state.useSparkFunctions();
    if (options.memoryPool !== undefined) this.state.pool = options.memoryPool;
    this.state.urlTables = options.filesAsTables ?? false;
  }
  private open(): void { if (this.abort.signal.aborted) throw execErr('The session is closed'); }
  private frame<T extends object>(plan: LogicalPlan): DataFrame<T> { return new DataFrame<T>(this.host, plan); }

  // ---- SQL ----
  /**
   * Runs a statement: ``ctx.sql`SELECT * FROM orders WHERE city = ${city}` `` or `ctx.sql('SELECT * FROM orders WHERE city = $1', [city])`.
   * Values given either way are never read as SQL.
   *
   * A query runs when its rows are asked for. Statements that change something, such as CREATE TABLE, INSERT or SET, run at once.
   * Names without quotes are read in lower case: write `"customerId"` for a column with capitals.
   */
  sql<T extends object = Row>(text: string, parameters?: Parameters): Query<T>;
  sql<T extends object = Row>(text: TemplateStringsArray, ...values: readonly Literal[]): Query<T>;
  sql<T extends object = Row>(text: string | TemplateStringsArray, ...rest: readonly unknown[]): Query<T> {
    const tagged = isText(text), sql = tagged ? text.reduce((s, part, i) => `${s}$${i}${part}`) : text;
    return new Query<T>(this.statement<T>(sql, tagged ? (rest as readonly Literal[]) : (rest[0] as Parameters | undefined)));
  }
  /** Runs statements separated by `;` one after the other, and gives the result of the last. */
  script<T extends object = Row>(text: string): Query<T> {
    return new Query<T>((async () => {
      this.open();
      let last: DataFrame<T> | null = null;
      for (const s of this.state.parse(text)) last = await this.statement<T>(s);
      if (last === null) throw planErr('The script has no statements');
      return last;
    })());
  }
  private async statement<T extends object>(s: string | Statement, parameters?: Parameters): Promise<DataFrame<T>> {
    this.open();
    let plan = await this.state.plan(typeof s === 'string' ? this.engine.parseOne(s) : s);
    if (parameters !== undefined) {
      const value = (v: Literal): LiteralExpr => new LiteralExpr(literalNode(v).value);
      plan = replaceParameters(plan, Array.isArray(parameters) ? (parameters as readonly Literal[]).map(value) : new Map(Object.entries(parameters as Readonly<Record<string, Literal>>).map(([k, v]) => [k, value(v)])));
    }
    const df = this.frame<T>(await this.engine.begin(plan));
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
    return new Query<T>(find());
  }
  /**
   * Gives a name in SQL to a table or a query, or makes a function known: `ctx.register('paid', orders.filter((o) => o.paid))`, `ctx.register(initials)`.
   * It replaces what had the name before.
   */
  register(name: string, table: AnyFrame | TableProvider): this;
  register(func: AnyFunction): this;
  register(...args: readonly [string, AnyFrame | TableProvider] | readonly [AnyFunction]): this {
    this.open();
    if (args.length === 1) {
      const { definition: d } = args[0], f = this.state.functions;
      if ('call' in d) f.table.add(d); else if ('invoke' in d) f.scalar.add(d); else if ('returnField' in d && 'usesFrame' in d) f.window.add(d); else if ('create' in d && 'returnType' in d) f.aggregate.add(d); else f.window.add(d);
      return this;
    }
    const [name, what] = args, ref = TableRef.parse(name), schema = this.state.schema(ref);
    if (schema.register === undefined) throw execErr(`The schema of ${ref} takes no tables`);
    const table = what instanceof DataFrame ? tableOf(what.plan) : what;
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
  /** A table of row objects. Column types are found in the values, or given by a schema: `ctx.fromRows(rows, { id: DataType.Int64 })`. */
  fromRows<T extends object>(rows: readonly T[]): DataFrame<StoredRow<T>>;
  fromRows<const S extends SchemaLike>(rows: readonly object[], schema: S): DataFrame<RowOf<S>>;
  fromRows(rows: readonly object[], schema?: SchemaLike): DataFrame<any> { const r = rowsToBatches(rows, schema === undefined ? null : toSchema(schema)); return this.memory(r.schema, r.batches); }
  /** A table of columns, which can be typed arrays: `ctx.fromColumns({ x: new Float64Array(1000) })`. */
  fromColumns<const C extends Readonly<Record<string, ColumnValues>>>(columns: C): DataFrame<{ -readonly [K in keyof C]: Stored<C[K][number]> }>;
  fromColumns<const S extends SchemaLike>(columns: Readonly<Record<string, ColumnValues>>, schema: S): DataFrame<RowOf<S>>;
  fromColumns(columns: Readonly<Record<string, ColumnValues>>, schema?: SchemaLike): DataFrame<any> { const r = columnsToBatches(columns, schema === undefined ? null : toSchema(schema)); return this.memory(r.schema, r.batches); }
  /** A table of Arrow batches, which must have the same schema. The schema is needed when there are none. */
  fromBatches<T extends object = Row>(batches: readonly RecordBatch[], schema?: Schema): DataFrame<T> {
    const s = schema ?? batches[0]?.schema;
    if (s === undefined) throw planErr('A table without batches needs a schema');
    for (const b of batches) if (!b.schema.equals(s)) throw planErr(`The batches have different schemas: ${b.schema} and ${s}`);
    return this.memory<T>(s, batches);
  }
  /** A table in Arrow's own format, a stream or a file, as other libraries write it: `tableToIPC(table)` of apache-arrow, for example. */
  async fromArrow<T extends object = Row>(data: Uint8Array | AsyncIterable<Uint8Array>): Promise<DataFrame<T>> {
    const batches: RecordBatch[] = [], source = await arrowBatches(data, batches);
    return this.memory<T>(source, batches);
  }

  // ---- files ----
  private files<T extends object>(type: string, paths: string | readonly string[], options: ReadOptions): Query<T> {
    return new Query<T>((async () => { this.open(); const ref = new TableRef(PATHLESS); return this.frame<T>(scan(ref, await this.engine.externalTable(externalTable(ref, paths, type, options)))); })());
  }
  private named<T extends object>(name: string, q: Query<T>): Query<T> { return new Query<T>(q.then((df) => { this.register(name, df); return this.table<T>(name); })); }
  /** Reads CSV files: a file, a folder, a pattern such as `logs/*.csv`, or a list of these. Columns and types are found in the files, or given by `schema`. */
  readCsv<const S extends SchemaLike>(paths: string | readonly string[], options: CsvReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  readCsv<T extends object = Row>(paths: string | readonly string[], options?: CsvReadOptions): Query<T>;
  readCsv(paths: string | readonly string[], options: CsvReadOptions = {}): Query<any> { return this.files('CSV', paths, options); }
  /** Reads JSON files that have one object in each line, or one array of objects with `{ layout: 'array' }`. */
  readJson<const S extends SchemaLike>(paths: string | readonly string[], options: JsonReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  readJson<T extends object = Row>(paths: string | readonly string[], options?: JsonReadOptions): Query<T>;
  readJson(paths: string | readonly string[], options: JsonReadOptions = {}): Query<any> { return this.files('JSON', paths, options); }
  /** Reads Parquet files: a file, a folder, a pattern such as `events/*.parquet`, or a list of these. */
  readParquet<const S extends SchemaLike>(paths: string | readonly string[], options: ReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  readParquet<T extends object = Row>(paths: string | readonly string[], options?: ReadOptions): Query<T>;
  readParquet(paths: string | readonly string[], options: ReadOptions = {}): Query<any> { return this.files('PARQUET', paths, options); }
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
  registerParquet<const S extends SchemaLike>(name: string, paths: string | readonly string[], options: ReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  registerParquet<T extends object = Row>(name: string, paths: string | readonly string[], options?: ReadOptions): Query<T>;
  registerParquet(name: string, paths: string | readonly string[], options?: ReadOptions): Query<any> { return this.named(name, this.readParquet<any>(paths, options)); }
  /** Makes Arrow files a table with a name in SQL. */
  registerArrow<const S extends SchemaLike>(name: string, paths: string | readonly string[], options: ReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  registerArrow<T extends object = Row>(name: string, paths: string | readonly string[], options?: ReadOptions): Query<T>;
  registerArrow(name: string, paths: string | readonly string[], options?: ReadOptions): Query<any> { return this.named(name, this.readArrow<any>(paths, options)); }
  /** Makes Avro files a table with a name in SQL. */
  registerAvro<const S extends SchemaLike>(name: string, paths: string | readonly string[], options: ReadOptions & { readonly schema: S }): Query<RowOf<S>>;
  registerAvro<T extends object = Row>(name: string, paths: string | readonly string[], options?: ReadOptions): Query<T>;
  registerAvro(name: string, paths: string | readonly string[], options?: ReadOptions): Query<any> { return this.named(name, this.readAvro<any>(paths, options)); }

  // ---- settings ----
  /** The value of a setting as text, or null if it has none. */
  get(setting: SettingKey): string | null { return this.state.config.get(setting); }
  /** Changes a setting: `ctx.set('execution.time_zone', 'Asia/Tokyo')`. */
  set(setting: SettingKey, value: string | number | boolean): this { this.state.config.set(setting.startsWith('datafusion.') ? setting : `datafusion.${setting}`, String(value)); return this; }

  // ---- end ----
  /** Stops all queries of the session and refuses new ones. `await using` calls it at the end of the block. */
  async close(): Promise<void> {
    if (this.abort.signal.aborted) return;
    this.abort.abort(new DataFusionError('CANCELLED', 'The session was closed'));
    if (this.state.parallel.threads > 1) await Pool.release();
  }
  [Symbol.asyncDispose](): Promise<void> { return this.close(); }
}
/** What a frame is registered as: its table, if it is nothing but one, or a view. */
const tableOf = (p: LogicalPlan): TableProvider => (p.kind === 'tableScan' && p.projection === null && p.filters.length === 0 && p.fetch === null ? p.source : new ViewTable(p));
async function arrowBatches(data: Uint8Array | AsyncIterable<Uint8Array>, out: RecordBatch[]): Promise<Schema> {
  const once = async function* (b: Uint8Array): AsyncGenerator<Uint8Array> { yield b; };
  if (data instanceof Uint8Array && Buffer.from(data.buffer, data.byteOffset, Math.min(6, data.length)).toString('latin1') === 'ARROW1') {
    const file = await IpcFileReader.open(new MemorySource(data));
    for await (const b of file.batches()) out.push(b);
    return file.schema;
  }
  const r = await IpcStreamReader.open(data instanceof Uint8Array ? once(data) : data);
  for await (const b of r.batches()) out.push(b);
  return r.schema;
}
