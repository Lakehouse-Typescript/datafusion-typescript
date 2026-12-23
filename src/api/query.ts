/* Queries whose tables still have to be found. */
import type { RecordBatch } from '../arrow/batch.ts';
import type { Columns, DataFrame, Either, ExplainOptions, Joined, JoinedByName, JoinedOn, JoinKind, ListName, Name, RunOptions, Selected, Selection, Unnested } from './dataframe.ts';
import type { Expr, SortExpr } from './expr.ts';
import type { ArrowWriteOptions, CsvWriteOptions, JsonWriteOptions, ParquetWriteOptions } from './files.ts';
import type { Flat, Input, Only, Row, RowOptions, RowsAs } from './types.ts';

type Keys<T> = (columns: Columns<T>) => Expr | SortExpr | readonly (Expr | SortExpr)[];
type Reading = RowOptions & RunOptions;
/** The right side of a join: a frame, or a query that will be one. */
export type Other<U extends object> = DataFrame<U> | Query<U>;

/**
 * A query whose tables and files still have to be looked up: what `sql`, `table` and methods such as `readCsv` give.
 *
 * It has the methods of a `DataFrame`, so steps can follow at once: `ctx.readCsv('orders.csv').filter((o) => o.price.gt(5)).toRows()`.
 * Await it for the `DataFrame`, for example to use it several times or to look at its columns. Until then nothing is read.
 */
export class Query<T extends object = Row> implements PromiseLike<DataFrame<T>> {
  private readonly make: () => Promise<DataFrame<T>>;
  private frame: Promise<DataFrame<T>> | null = null;
  constructor(make: () => Promise<DataFrame<T>>) { this.make = make; }
  private get(): Promise<DataFrame<T>> { return (this.frame ??= this.make()); }
  then<A = DataFrame<T>, B = never>(done?: ((df: DataFrame<T>) => A | PromiseLike<A>) | null, failed?: ((reason: unknown) => B | PromiseLike<B>) | null): Promise<A | B> { return this.get().then(done, failed); }
  catch<B = never>(failed?: ((reason: unknown) => B | PromiseLike<B>) | null): Promise<DataFrame<T> | B> { return this.get().catch(failed); }
  finally(f?: (() => void) | null): Promise<DataFrame<T>> { return this.get().finally(f); }

  /** A method of the frame, once there is one. Queries among the arguments are awaited too. */
  private step(method: keyof DataFrame & string, ...args: readonly unknown[]): Query<any> {
    return new Query<object>(async () => {
      const df = await this.get(), ready = await Promise.all(args.map((a) => (a instanceof Query ? (a as Query).get() : a)));
      return (df as unknown as Record<string, (...args: readonly unknown[]) => DataFrame<object>>)[method]!(...ready);
    });
  }

  // ---- steps, as DataFrame has them ----
  /** Chooses columns by name, or computes new ones: `select('id', 'name')` or `select((o) => ({ id: o.id, total: o.price.mul(o.quantity) }))`. */
  select<U extends object = Row>(expressions: readonly [Expr, ...Expr[]]): Query<U>;
  select<const S extends Selection>(selection: (columns: Columns<T>) => S): Query<Selected<S>>;
  select<const K extends Name<T>>(names: readonly K[]): Query<Flat<Pick<T, K>>>;
  select<const K extends Name<T>>(...names: readonly [K, ...K[]]): Query<Flat<Pick<T, K>>>;
  select(...args: readonly unknown[]): Query<any> { return this.step('select', ...args); }
  /** Adds columns, or replaces those of the same name. */
  withColumns<const S extends Selection>(selection: (columns: Columns<T>) => S): Query<Flat<Omit<T, keyof S> & Selected<S>>> { return this.step('withColumns', selection); }
  /** Leaves out columns: `drop('note', 'draft')`. */
  drop<const K extends Name<T>>(...names: readonly K[] | readonly [readonly K[]]): Query<Flat<Omit<T, K>>> { return this.step('drop', ...names); }
  /** Gives columns new names: `rename({ old: 'new' })`. */
  rename<const M extends { readonly [K in Name<T>]?: string }>(names: M): Query<Flat<{ [K in keyof T as K extends keyof M ? (M[K] extends string ? M[K] : K) : K]: T[K] }>> { return this.step('rename', names); }
  /** Keeps the rows for which a condition is true: `filter((o) => o.price.gt(10))`. */
  filter(condition: Expr<boolean | null> | ((columns: Columns<T>) => Expr<boolean | null>)): Query<T> { return this.step('filter', condition); }
  /** One row for each element of the arrays in these columns. */
  unnest<const K extends ListName<T>>(names: K | readonly K[], options: { readonly keepEmpty?: boolean | undefined } = {}): Query<Unnested<T, K>> { return this.step('unnest', names, options); }
  /** Replaces nulls: `fillNull({ city: 'unknown' })`. */
  fillNull<const V extends { readonly [K in Name<T>]?: Input<NonNullable<T[K]>> }>(values: V): Query<Flat<{ [K in keyof T]: K extends keyof V ? NonNullable<T[K]> : T[K] }>> { return this.step('fillNull', values); }
  /** Leaves out rows with a null in one of these columns, or in any column if none is given. */
  dropNulls<const K extends Name<T> = Name<T>>(...names: readonly K[]): Query<Flat<{ [C in keyof T]: C extends K ? NonNullable<T[C]> : T[C] }>> { return this.step('dropNulls', ...names); }
  /** Sorts by columns, smallest first, or by any keys: `sort((o) => [o.total.desc(), o.name])`. */
  sort(keys: Keys<T> | readonly (Expr | SortExpr)[]): Query<T>;
  sort(names: readonly Name<T>[]): Query<T>;
  sort(...names: readonly [Name<T>, ...Name<T>[]]): Query<T>;
  sort(...args: readonly unknown[]): Query<T> { return this.step('sort', ...args); }
  /** The first `count` rows, after leaving out `offset`. */
  limit(count: number, offset = 0): Query<T> { return this.step('limit', count, offset); }
  /** Leaves out rows that are equal to another one. */
  distinct(): Query<T> { return this.step('distinct'); }
  /** The first row for each value of the given columns, in the order of `sort`. */
  distinctOn(on: readonly Name<T>[] | ((columns: Columns<T>) => readonly Expr[]), sort?: Keys<T>): Query<T> { return this.step('distinctOn', on, sort); }
  /** One row for each group: `aggregate('city', (o) => ({ sales: f.sum(o.price), orders: f.count() }))`. */
  aggregate<const G extends Selection, const S extends Selection>(by: (columns: Columns<T>) => G, measures: (columns: Columns<T>) => S): Query<Flat<Selected<G> & Selected<S>>>;
  aggregate<const K extends Name<T>, const S extends Selection>(by: K | readonly K[], measures: (columns: Columns<T>) => S): Query<Flat<Pick<T, K> & Selected<S>>>;
  aggregate(by: unknown, measures: unknown): Query<any> { return this.step('aggregate', by, measures); }
  /** Combines rows of two queries: `orders.join(customers, { on: 'customerId' })`, or with a condition `{ on: (o, c) => o.customer.eq(c.id) }`. */
  join<U extends object, How extends JoinKind = 'inner', const S extends string = ''>(right: Other<U>, options: { readonly on: (left: Columns<T>, right: Columns<U>) => Expr<boolean | null>; readonly how?: How | undefined; readonly suffix?: S | undefined }): Query<Joined<T, U, How, S>>;
  join<U extends object, const K extends Name<T> & Name<U>, How extends JoinKind = 'inner', const S extends string = ''>(right: Other<U>, options: { readonly on: K | readonly K[]; readonly how?: How | undefined; readonly suffix?: S | undefined }): Query<JoinedOn<T, U, K, How, S>>;
  join(right: Other<object>, options: object): Query<any> { return this.step('join', right, options); }
  /** Every row of this query with every row of another. */
  crossJoin<U extends object>(right: Other<U>): Query<Joined<T, U, 'inner'>> { return this.step('crossJoin', right); }
  /** The closest earlier row of another query for each row: `orders.joinAsOf(prices, { on: ['item'], match: (o, p) => o.time.gtEq(p.time) })`. */
  joinAsOf<U extends object, const K extends Name<T> & Name<U> = never, const S extends string = ''>(right: Other<U>, options: { readonly on?: readonly K[] | undefined; readonly match: (left: Columns<T>, right: Columns<U>) => Expr<boolean | null>; readonly suffix?: S | undefined }): Query<JoinedOn<T, U, K, 'left', S>> { return this.step('joinAsOf', right, options); }
  /** The rows of both queries. Columns are matched by position. */
  union<U extends object>(other: Other<U>): Query<Either<T, U>> { return this.step('union', other); }
  /** The rows of both queries, equal ones once. */
  unionDistinct<U extends object>(other: Other<U>): Query<Either<T, U>> { return this.step('unionDistinct', other); }
  /** The rows of both queries. Columns are matched by name; those that one side lacks are null there. */
  unionByName<U extends object>(other: Other<U>): Query<JoinedByName<T, U>> { return this.step('unionByName', other); }
  /** The rows that the other query has too, equal ones once. `all` keeps duplicates. */
  intersect(other: Other<any>, options: { readonly all?: boolean | undefined } = {}): Query<T> { return this.step('intersect', other, options); }
  /** The rows that the other query does not have, equal ones once. `all` keeps duplicates. */
  except(other: Other<any>, options: { readonly all?: boolean | undefined } = {}): Query<T> { return this.step('except', other, options); }
  /** Gives the query a name that columns can be qualified with. */
  alias(name: string): Query<T> { return this.step('alias', name); }
  /** Changes the query with a function of your own, so that steps can be shared: `orders.pipe(onlyPaid)`. */
  pipe<U extends object>(change: (df: DataFrame<T>) => DataFrame<U>): Query<U> { return new Query(async () => change(await this.get())); }

  // ---- running ----
  /** Runs the query and gives all rows. */
  async toRows<const O extends Reading = RowOptions>(options?: Only<O, Reading>): Promise<RowsAs<T, O>[]> { return (await this.get()).toRows(options); }
  /** Runs the query and gives the first row, or undefined if there is none. */
  async first<const O extends Reading = RowOptions>(options?: Only<O, Reading>): Promise<RowsAs<T, O> | undefined> { return (await this.get()).first(options); }
  /** Runs the query and gives the values of every column. */
  async toColumns<const O extends Reading = RowOptions>(options?: Only<O, Reading>): Promise<{ [K in keyof RowsAs<T, O>]: RowsAs<T, O>[K][] }> { return (await this.get()).toColumns(options); }
  /** Runs the query and gives all rows in Arrow batches. */
  async collect(options?: RunOptions): Promise<RecordBatch[]> { return (await this.get()).collect(options); }
  /** Runs the query and gives the rows in Arrow's own format. */
  async toArrow(options?: RunOptions & { readonly format?: 'stream' | 'file' | undefined }): Promise<Uint8Array> { return (await this.get()).toArrow(options); }
  /** Runs the query and gives the number of rows. */
  async count(options?: RunOptions): Promise<number> { return (await this.get()).count(options); }
  /** Runs the query and gives the first rows as a table of text. */
  async toText(limit?: number, options?: RunOptions): Promise<string> { return (await this.get()).toText(limit, options); }
  /** Runs the query and prints the first rows. */
  async show(limit?: number, options?: RunOptions): Promise<void> { return (await this.get()).show(limit, options); }
  /** Text of the logical and the physical plan. */
  async explain(options?: ExplainOptions): Promise<string> { return (await this.get()).explain(options); }
  /** Runs the query and keeps the rows in memory for queries that build on the result. */
  async cache(options?: RunOptions): Promise<DataFrame<T>> { return (await this.get()).cache(options); }
  /** Statistics of every column: number of values and nulls, mean, deviation, smallest, largest and median. */
  async describe(options?: RunOptions): Promise<DataFrame<Row & { describe: string }>> { return (await this.get()).describe(options); }
  /** Runs the query and gives its rows in Arrow batches, as they are computed. */
  async *batches(options?: RunOptions): AsyncGenerator<RecordBatch, void, undefined> { yield* (await this.get()).batches(options); }
  /** Runs the query and gives its rows one by one, as they are computed. Leaving the loop stops the query. */
  async *rows<const O extends Reading = RowOptions>(options?: Only<O, Reading>): AsyncGenerator<RowsAs<T, O>, void, undefined> { yield* (await this.get()).rows(options); }
  [Symbol.asyncIterator](): AsyncGenerator<T, void, undefined> { return this.rows() as AsyncGenerator<T, void, undefined>; }
  /** Writes the rows to Parquet files and gives their number. */
  async writeParquet(path: string, options?: ParquetWriteOptions & RunOptions): Promise<number> { return (await this.get()).writeParquet(path, options); }
  /** Writes the rows to CSV files and gives their number. */
  async writeCsv(path: string, options?: CsvWriteOptions & RunOptions): Promise<number> { return (await this.get()).writeCsv(path, options); }
  /** Writes the rows to files with one JSON object in each line and gives their number. */
  async writeJson(path: string, options?: JsonWriteOptions & RunOptions): Promise<number> { return (await this.get()).writeJson(path, options); }
  /** Writes the rows to Arrow files and gives their number. */
  async writeArrow(path: string, options?: ArrowWriteOptions & RunOptions): Promise<number> { return (await this.get()).writeArrow(path, options); }
  /** Adds the rows to a table and gives their number. Columns are matched by position. `overwrite` replaces what the table has. */
  async writeTable(name: string, options?: RunOptions & { readonly mode?: 'append' | 'overwrite' | undefined }): Promise<number> { return (await this.get()).writeTable(name, options); }
}
