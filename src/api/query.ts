/* Queries whose tables still have to be found. */
import type { RecordBatch } from '../arrow/batch.ts';
import type { Typed } from '../arrow/datatype.ts';
import { unlessAborted } from '../util/turns.ts';
import type { Added, AsOfOptions, Chosen, Columns, CrossOptions, DataFrame, Either, ExplainOptions, Grouped, Joined, JoinedByName, JoinedOn, JoinKind, JoinOn, JoinOptions, JoinResult, ListName, Name, NeedsSuffix, Other, Renamed, RowIn, RunOptions, Selected, Selection, SortKeys, Unnested, WithoutNulls } from './dataframe.ts';
import { type Expr, type SortExpr, inspect } from './expr.ts';
import type { ArrowWriteOptions, CsvWriteOptions, JsonWriteOptions, ParquetWriteOptions } from './files.ts';
import type { Flat, Input, Members, Only, Row, RowOptions, RowsAs } from './types.ts';

type Reading = RowOptions & RunOptions;
/** What `pipe` gives for a function that gives `X`: a query if that is a frame, and otherwise a promise. */
export type Piped<X> = X extends PromiseLike<DataFrame<infer U>> | DataFrame<infer U> ? Query<U> : Promise<Awaited<X>>;

/**
 * A query whose tables and files still have to be looked up: what `sql`, `table` and methods such as `readCsv` give.
 *
 * It has the methods of a `DataFrame`, so steps can follow at once: `ctx.readCsv<{ price: number }>('orders.csv').filter((o) => o.price.gt(5)).toRows()`.
 * Await it for the `DataFrame`, for example to use it several times or to look at its columns. Until then nothing is read.
 */
export class Query<T extends object = Row> implements PromiseLike<DataFrame<T>> {
  declare readonly rowType: Typed<Members<T>>;
  readonly #make: () => Promise<DataFrame<T>>;
  private frame: Promise<DataFrame<T>> | null = null;
  constructor(make: () => Promise<DataFrame<T>>) { this.#make = make; }
  private get(signal?: AbortSignal): Promise<DataFrame<T>> {
    signal?.throwIfAborted();
    // Other readers can still use the same plan after this reader leaves.
    const plan = (this.frame ??= this.#make());
    return signal ? unlessAborted(plan, signal) : plan;
  }
  then<A = DataFrame<T>, B = never>(done?: ((df: DataFrame<T>) => A | PromiseLike<A>) | null, failed?: ((reason: unknown) => B | PromiseLike<B>) | null): Promise<A | B> { return this.get().then(done, failed); }
  catch<B = never>(failed?: ((reason: unknown) => B | PromiseLike<B>) | null): Promise<DataFrame<T> | B> { return this.get().catch(failed); }
  finally(f?: (() => void) | null): Promise<DataFrame<T>> { return this.get().finally(f); }

  [inspect](): string { return 'Query (await it for its DataFrame, or read its rows with toRows())'; }

  /** A method of the frame, once there is one. Queries among the arguments are awaited too. */
  private step(method: keyof DataFrame & string, ...args: readonly unknown[]): Query<any> {
    return new Query<any>(async () => {
      const df = await this.get(), ready = await Promise.all(args.map((a) => (a instanceof Query ? (a as Query).get() : a)));
      return (df as unknown as Record<string, (...args: readonly unknown[]) => DataFrame<object>>)[method]!(...ready);
    });
  }

  // ---- steps, as DataFrame has them ----
  /** Chooses columns by name, or computes new ones: `select('id', 'name')` or `select((o) => ({ id: o.id, total: o.price.mul(o.quantity) }))`. */
  select<U extends object = Row>(expressions: readonly [Expr, ...Expr[]]): Query<U>;
  select<T extends object, const S extends Name<T> | readonly Name<T>[] | ((columns: Columns<T>) => Selection), const K extends Name<T> = never>(this: Query<T>, columns: S, ...names: readonly K[]): Query<NoInfer<Chosen<T, S, K>>>;
  select(...args: readonly unknown[]): Query<any> { return this.step('select', ...args); }
  /** Adds columns, or replaces those of the same name. */
  withColumns<T extends object, const S extends Selection>(this: Query<T>, selection: (columns: Columns<T>) => S): Query<Added<T, S>> { return this.step('withColumns', selection); }
  /** Leaves out columns: `drop('note', 'draft')`. */
  drop<T extends object, const K extends Name<T>>(this: Query<T>, ...names: readonly K[] | readonly [readonly K[]]): Query<Flat<Omit<T, K>>> { return this.step('drop', ...names); }
  /** Gives columns new names: `rename({ old: 'new' })`. */
  rename<T extends object, const M extends { readonly [K in Name<T>]?: string }>(this: Query<T>, names: M): Query<Renamed<T, M>> { return this.step('rename', names); }
  /** Keeps the rows for which a condition is true: `filter((o) => o.price.gt(10))`. */
  filter<T extends object>(this: Query<T>, condition: Expr<boolean | null> | ((columns: Columns<T>) => Expr<boolean | null>)): Query<T> { return this.step('filter', condition); }
  /** One row for each element of the arrays in these columns. Rows with an empty array or null are left out, unless `keepEmpty` is set. */
  unnest<T extends object, const K extends ListName<T>>(this: Query<T>, names: K | readonly K[], options: { readonly keepEmpty?: boolean | undefined } = {}): Query<Unnested<T, K>> { return this.step('unnest', names, options); }
  /** Replaces nulls: `fillNull({ city: 'unknown' })`. */
  fillNull<T extends object, const V extends { readonly [K in Name<T>]?: Input<NonNullable<T[K]>> }>(this: Query<T>, values: V): Query<WithoutNulls<T, keyof V>> { return this.step('fillNull', values); }
  /** Leaves out rows with a null in one of these columns, or in any column if none is given. */
  dropNulls<T extends object, const K extends Name<T> = Name<T>>(this: Query<T>, ...names: readonly K[]): Query<NoInfer<WithoutNulls<T, K>>> { return this.step('dropNulls', ...names); }
  /** Sorts by columns, smallest first, or by any keys: `sort((o) => [o.total.desc(), o.name])`. */
  sort<T extends object>(this: Query<T>, ...args: readonly [by: Name<T> | readonly (Name<T> | Expr | SortExpr)[] | ((columns: Columns<T>) => SortKeys), ...names: Name<T>[]]): Query<T> { return this.step('sort', ...args); }
  /** The first `count` rows, after leaving out `offset`. */
  limit(count: number, offset = 0): Query<T> { return this.step('limit', count, offset); }
  /** Leaves out rows that are equal to another one. */
  distinct(): Query<T> { return this.step('distinct'); }
  /** The first row for each value of the given columns, in the order of `sort`. */
  distinctOn<T extends object>(this: Query<T>, on: readonly Name<T>[] | ((columns: Columns<T>) => readonly Expr[]), sort?: (columns: Columns<T>) => SortKeys): Query<T> { return this.step('distinctOn', on, sort); }
  /** One row for each group: `aggregate('city', (o) => ({ sales: f.sum(o.price), orders: f.count() }))`. An empty list makes one group of all rows. */
  aggregate<T extends object, const By extends Name<T> | readonly Name<T>[] | ((columns: Columns<T>) => Selection), const S extends Selection>(this: Query<T>, by: By, measures: (columns: Columns<T>) => S): Query<Grouped<T, By, S>> { return this.step('aggregate', by, measures); }
  /** Combines rows of two queries: `orders.join(customers, { on: 'customerId' })`, or with a condition `{ on: (o, c) => o.customer.eq(c.id) }`. */
  join<T extends object, R extends Other, const On extends JoinOn<T, RowIn<R>>, How extends JoinKind = 'inner', const S extends string = ''>(this: Query<T>, right: R, options: JoinOptions<T, RowIn<R>, On, How, S> & NeedsSuffix<T, RowIn<R>, On, How>): Query<NoInfer<JoinResult<T, RowIn<R>, On, How, S>>> { return this.step('join', right, options); }
  /** Every row of this query with every row of another. `suffix` is the ending for the names of right columns that this query has too. */
  crossJoin<T extends object, R extends Other, const S extends string = ''>(this: Query<T>, right: R, ...options: CrossOptions<T, RowIn<R>, S>): Query<NoInfer<Joined<T, RowIn<R>, 'inner', S>>> { return this.step('crossJoin', right, ...options); }
  /** The closest earlier row of another query for each row: `orders.joinAsOf(prices, { on: ['item'], match: (o, p) => o.time.gtEq(p.time) })`. */
  joinAsOf<T extends object, R extends Other, const K extends Name<T> & Name<RowIn<R>> = never, const S extends string = ''>(this: Query<T>, right: R, options: AsOfOptions<T, RowIn<R>, K, S> & NeedsSuffix<T, RowIn<R>, K>): Query<NoInfer<JoinedOn<T, RowIn<R>, K, 'left', S>>> { return this.step('joinAsOf', right, options); }
  /** The rows of both queries. Columns are matched by position; if both have the same names, these must be in the same order. */
  union<T extends object, R extends Other>(this: Query<T>, other: R): Query<Either<T, RowIn<R>>> { return this.step('union', other); }
  /** The rows of both queries, equal ones once. */
  unionDistinct<T extends object, R extends Other>(this: Query<T>, other: R): Query<Either<T, RowIn<R>>> { return this.step('unionDistinct', other); }
  /** The rows of both queries. Columns are matched by name; those that one side lacks are null there. */
  unionByName<T extends object, R extends Other>(this: Query<T>, other: R): Query<JoinedByName<T, RowIn<R>>> { return this.step('unionByName', other); }
  /** Returns each shared row once. With `all`, each copy matches one copy in the other query. */
  intersect(other: Other, options: { readonly all?: boolean | undefined } = {}): Query<T> { return this.step('intersect', other, options); }
  /** Returns distinct rows exclusive to this query. Use `all` to subtract matching occurrences and keep remaining duplicates. */
  except(other: Other, options: { readonly all?: boolean | undefined } = {}): Query<T> { return this.step('except', other, options); }
  /** Gives the query a name that columns can be qualified with. */
  alias(name: string): Query<T> { return this.step('alias', name); }
  /** Changes the query with a function of your own, so that steps can be shared: `orders.pipe(onlyPaid)`. The function gets the frame. */
  pipe<T extends object, X>(this: Query<T>, change: (df: DataFrame<T>) => X): Piped<X> { return new Query(async () => change(await this.get()) as DataFrame) as unknown as Piped<X>; }

  // ---- running ----
  /** Runs the query and gives all rows. */
  async toRows<T extends object, const O extends Reading = {}>(this: Query<T>, options?: Only<O, Reading>): Promise<RowsAs<T, O>[]> { return (await this.get(options?.signal)).toRows(options); }
  /** Runs the query and gives the first row, or undefined if there is none. */
  async first<T extends object, const O extends Reading = {}>(this: Query<T>, options?: Only<O, Reading>): Promise<RowsAs<T, O> | undefined> { return (await this.get(options?.signal)).first(options); }
  /** Runs the query and gives the values of every column. */
  async toColumns<T extends object, const O extends Reading = {}>(this: Query<T>, options?: Only<O, Reading>): Promise<{ [K in keyof RowsAs<T, O>]: RowsAs<T, O>[K][] }> { return (await this.get(options?.signal)).toColumns(options); }
  /** Runs the query and gives all rows in Arrow batches. */
  async collect(options?: RunOptions): Promise<RecordBatch[]> { return (await this.get(options?.signal)).collect(options); }
  /** Gives Arrow IPC stream bytes, starting with the schema. Leaving the loop stops the query. */
  async *arrowStream(options?: RunOptions): AsyncGenerator<Uint8Array, void, undefined> {
    yield* (await this.get(options?.signal)).arrowStream(options);
  }
  /** Runs the query and gives the rows in Arrow's own format. */
  async toArrow(options?: RunOptions & { readonly format?: 'stream' | 'file' | undefined }): Promise<Uint8Array> { return (await this.get(options?.signal)).toArrow(options); }
  /** Runs the query and gives the number of rows. */
  async count(options?: RunOptions): Promise<number> { return (await this.get(options?.signal)).count(options); }
  /** Runs the query and gives the first rows as a table of text. */
  async toText(limit?: number, options?: RunOptions): Promise<string> { return (await this.get(options?.signal)).toText(limit, options); }
  /** Runs the query and prints the first rows. */
  async show(limit?: number, options?: RunOptions): Promise<void> { return (await this.get(options?.signal)).show(limit, options); }
  /** Text of the logical and the physical plan. */
  async explain(options?: ExplainOptions): Promise<string> { return (await this.get(options?.signal)).explain(options); }
  /** Runs the query and keeps the rows in memory for queries that build on the result. */
  async cache(options?: RunOptions): Promise<DataFrame<T>> { return (await this.get(options?.signal)).cache(options); }
  /** Statistics of every column: number of values and nulls, mean, deviation, smallest, largest and median. */
  async describe(options?: RunOptions): Promise<DataFrame<Row & { describe: string }>> { return (await this.get(options?.signal)).describe(options); }
  /** Runs the query and gives its rows in Arrow batches, as they are computed. */
  async *batches(options?: RunOptions): AsyncGenerator<RecordBatch, void, undefined> { yield* (await this.get(options?.signal)).batches(options); }
  /** Runs the query and gives its rows one by one, as they are computed. Leaving the loop stops the query. */
  async *rows<T extends object, const O extends Reading = {}>(this: Query<T>, options?: Only<O, Reading>): AsyncGenerator<RowsAs<T, O>, void, undefined> { yield* (await this.get(options?.signal)).rows(options); }
  [Symbol.asyncIterator](): AsyncGenerator<Members<T>, void, undefined> { return this.rows() as AsyncGenerator<Members<T>, void, undefined>; }
  /** Writes the rows to Parquet files and gives their number. */
  async writeParquet<T extends object>(this: Query<T>, path: string, options?: ParquetWriteOptions<Name<T>> & RunOptions): Promise<number> { return (await this.get(options?.signal)).writeParquet(path, options); }
  /** Writes the rows to CSV files and gives their number. */
  async writeCsv<T extends object>(this: Query<T>, path: string, options?: CsvWriteOptions<Name<T>> & RunOptions): Promise<number> { return (await this.get(options?.signal)).writeCsv(path, options); }
  /** Writes the rows to files with one JSON object in each line and gives their number. */
  async writeJson<T extends object>(this: Query<T>, path: string, options?: JsonWriteOptions<Name<T>> & RunOptions): Promise<number> { return (await this.get(options?.signal)).writeJson(path, options); }
  /** Writes the rows to Arrow files and gives their number. */
  async writeArrow<T extends object>(this: Query<T>, path: string, options?: ArrowWriteOptions<Name<T>> & RunOptions): Promise<number> { return (await this.get(options?.signal)).writeArrow(path, options); }
  /** Adds the rows to a table and gives their number. Columns are matched by position. `overwrite` replaces what the table has. */
  async writeTable(name: string, options?: RunOptions & { readonly mode?: 'append' | 'overwrite' | undefined }): Promise<number> { return (await this.get(options?.signal)).writeTable(name, options); }
}
