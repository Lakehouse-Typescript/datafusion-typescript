/* Queries, built step by step. */
import { RecordBatch } from '../arrow/batch.ts';
import { castVector } from '../arrow/cast.ts';
import { DataType, Field, Schema, type Typed, isBinary, isList, isNumeric } from '../arrow/datatype.ts';
import { formatValue } from '../arrow/display.ts';
import type { Raw } from '../arrow/vector.ts';
import { Vector, concat } from '../arrow/vector.ts';
import { MemTable } from '../catalog/memory.ts';
import type { FunctionRegistry } from '../functions/registry.ts';
import { IpcWriter } from '../datasource/ipc.ts';
import * as plans from '../logical/builder.ts';
import { AliasExpr, BinaryExpr, ColumnExpr, type Expr as Node, ScalarFnExpr, SortKey, UnaryExpr, UnnestExpr, andAll, exprKey } from '../logical/expr.ts';
import { Analyze, CopyTo, Distinct, Dml, Explain, type JoinType, Limit, type LogicalPlan } from '../logical/plan.ts';
import { DFSchema, PATHLESS, TableRef } from '../logical/schema.ts';
import { castTo } from '../logical/types.ts';
import type { ExecutionPlan } from '../physical/plan.ts';
import type { Engine } from '../session/engine.ts';
import { formatTable } from '../session/format.ts';
import { aggregatesIn, projectUnnest, windowsIn } from '../sql/planner-query.ts';
import { planErr, schemaErr } from '../util/errors.ts';
import { avg, count, max, median, min, stddev } from './functions.ts';
import { type Computed, Expr, SortExpr, type ValueIn, hasAggregate, literalNode, sortKeyOf, toNode } from './expr.ts';
import { type ArrowWriteOptions, type CsvWriteOptions, type JsonWriteOptions, type ParquetWriteOptions, type WriteOptions, formatSettings } from './files.ts';
import { Resolver } from './resolve.ts';
import { Query } from './query.ts';
import { batchRows, checkRowNames, vectorValues } from './rows.ts';
import type { Flat, Input, Only, Row, RowOptions, RowsAs } from './types.ts';

/** Names of the columns of a row. */
export type Name<T> = keyof T & string;
/** Names of the columns that hold arrays, or values of a type that is not known. */
export type ListName<T> = { [K in Name<T>]: unknown extends T[K] ? K : NonNullable<T[K]> extends readonly unknown[] ? K : never }[Name<T>];
/** Values whose type is not known count as anything in expressions. */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Loose<V> = unknown extends V ? any : V;
/** The columns of a query, for building expressions: `(o) => o.price.mul(o.quantity)`. Spread them to keep all: `(o) => ({ ...o, total: … })`. */
export type Columns<T> = { readonly [K in keyof T]-?: Expr<Loose<T[K]>> };
/** New columns by name. */
export type Selection = Readonly<Record<string, Computed>>;
type Known<V> = 0 extends 1 & V ? unknown : V;
/** Rows that a selection gives. */
export type Selected<S> = { -readonly [K in keyof S]: Known<ValueIn<S[K]>> } & {};
/** The rows of a query: `type Sale = RowIn<typeof sales>`. */
export type RowIn<Q> = Q extends PromiseLike<infer D> ? RowIn<D> : Q extends DataFrame<infer T> ? T : never;
/**
 * Which rows a join gives: pairs only (`inner`), also rows without a partner of one or both sides (`left`, `right`, `full`), or
 * rows of one side that have a partner (`leftSemi`, `rightSemi`) or have none (`leftAnti`, `rightAnti`). `semi` and `anti` mean the
 * left side.
 */
export type JoinKind = 'inner' | 'left' | 'right' | 'full' | 'semi' | 'anti' | 'leftSemi' | 'rightSemi' | 'leftAnti' | 'rightAnti';
type OrNull<T> = { [K in keyof T]: T[K] | null };
type Suffixed<T, U, S extends string> = { [K in keyof U as K extends keyof T ? (S extends '' ? never : `${K & string}${S}`) : K]: U[K] };
/** Rows of a join. */
export type Joined<T, U, How extends JoinKind, S extends string = ''> =
  How extends 'semi' | 'anti' | 'leftSemi' | 'leftAnti' ? T
  : How extends 'rightSemi' | 'rightAnti' ? U
  : Flat<(How extends 'right' | 'full' ? OrNull<T> : T) & Suffixed<T, How extends 'left' | 'full' ? OrNull<U> : U, S>>;
/** Rows of a join on columns that both sides have. These are there once, and have the value of the side that has a row. */
export type JoinedOn<T, U, K, How extends JoinKind, S extends string = ''> =
  How extends 'semi' | 'anti' | 'leftSemi' | 'leftAnti' ? T
  : How extends 'rightSemi' | 'rightAnti' ? U
  : Flat<{ [C in keyof T]: C extends K & keyof U ? (How extends 'right' ? U[C] : How extends 'full' ? T[C] | U[C] : T[C]) : How extends 'right' | 'full' ? T[C] | null : T[C] } & Suffixed<T, How extends 'left' | 'full' ? OrNull<Omit<U, K & keyof U>> : Omit<U, K & keyof U>, S>>;
/** Rows of either of two queries whose columns are matched by position. */
export type Either<T, U> = { [K in keyof T]: T[K] | (K extends keyof U ? U[K] : U[keyof U]) };
/** The plan of a frame that a method was given. */
function planOf(x: DataFrame<any>): LogicalPlan {
  if ((x as unknown) instanceof Query) throw planErr('A DataFrame can only be combined with another DataFrame. Await the query first, as in `orders.join(await ctx.table(\'cities\'), …)`');
  return x.plan;
}
const JOINS: Record<JoinKind, JoinType> = { inner: 'Inner', left: 'Left', right: 'Right', full: 'Full', semi: 'LeftSemi', anti: 'LeftAnti', leftSemi: 'LeftSemi', rightSemi: 'RightSemi', leftAnti: 'LeftAnti', rightAnti: 'RightAnti' };

/** Rows of either of two queries whose columns are matched by name. */
export type JoinedByName<T, U> = Flat<{ [K in keyof T & keyof U]: T[K] | U[K] } & OrNull<Omit<T, keyof U>> & OrNull<Omit<U, keyof T>>>;
/** Rows with one element of the arrays in the columns `K`. */
export type Unnested<T, K> = { [C in keyof T]: C extends K ? (NonNullable<T[C]> extends readonly (infer E)[] ? E | null : unknown) : T[C] } & {};
/** How two frames are joined. */
export interface JoinOptions<T, U, How extends JoinKind = 'inner', S extends string = '', K extends string = string> {
  /** Columns that both sides have and that must be equal, or a condition: `(l, r) => l.customer.eq(r.id)`. */
  readonly on: K | readonly K[] | ((left: Columns<T>, right: Columns<U>) => Expr<boolean | null>);
  /** Which rows without a partner to keep. The default, `inner`, keeps none. `semi` and `anti` keep the left rows that have a partner, or have none. */
  readonly how?: How | undefined;
  /** Ending for the names of right columns that the left side has too. Without it, such names are an error. */
  readonly suffix?: S | undefined;
}
/** What every method takes that runs a query. */
export interface RunOptions {
  /** Stops the query when it is aborted. The query then fails with the reason of the signal. */
  readonly signal?: AbortSignal | undefined;
}
/** What `explain` shows. */
export interface ExplainOptions extends RunOptions {
  /** Run the query and show what every step did: rows, times and memory. */
  readonly analyze?: boolean | undefined;
  /** Show the plan after every optimization. */
  readonly verbose?: boolean | undefined;
  readonly format?: 'indent' | 'tree' | 'pgjson' | 'graphviz' | undefined;
}

/** What an option stands for, or an error that lists what it can be. */
function oneOf<V>(option: string, given: string, known: Readonly<Record<string, V>>): V {
  if (!Object.hasOwn(known, given)) throw planErr(`${option} cannot be ${JSON.stringify(given)}. It is one of ${Object.keys(known).join(', ')}`);
  return known[given]!;
}
const inspect = Symbol.for('nodejs.util.inspect.custom');
const missing = (s: DFSchema, name: string): Error => (s.length > 0 ? s.notFound(null, name) : schemaErr(`There is no column ${JSON.stringify(name)}: the table was made from no rows, so its columns are not known. Give a schema, as in fromRows(rows, { ${name}: DataType.Utf8 })`));
/** An object whose members are the columns of a plan. */
export function columnsOf<T>(s: DFSchema, qualified = false): Columns<T> {
  const make = (name: string): Expr => {
    const i = s.tryIndexOf(null, name);
    if (i < 0) throw missing(s, name);
    return new Expr(new ColumnExpr(qualified ? s.fields[i]!.qualifier : null, name));
  };
  const names = [...new Set(s.fields.map((f) => f.field.name))], known = new Set(names);
  const target = Object.defineProperty(Object.create(null) as object, inspect, { value: () => `Columns { ${names.join(', ')} }`, configurable: true });
  return new Proxy(target, {
    get: (_, k) => (typeof k === 'symbol' ? undefined : make(k)),
    has: (_, k) => typeof k === 'string' && known.has(k),
    ownKeys: () => names,
    getOwnPropertyDescriptor: (_, k) => (typeof k === 'string' && known.has(k) ? { value: make(k), enumerable: true, configurable: true, writable: false } : undefined),
    set: () => { throw planErr('The columns of a query cannot be changed. Use withColumns() to add or replace some'); },
  }) as Columns<T>;
}
const named = (name: string, v: unknown): Node => {
  const n = toNode(v);
  return (n.kind === 'column' || n.kind === 'alias') && n.name === name ? n : new AliasExpr(n.kind === 'alias' ? n.expr : n, name);
};
/** Everything a frame needs from its session. */
export interface FrameHost { readonly engine: Engine; readonly signal: AbortSignal }

/**
 * A query over a table or another query. `T` is the type of its rows.
 *
 * Methods such as `filter` return a new frame and compute nothing. Methods that return a promise or an iterator run the
 * query, every time they are called; `cache` keeps the rows.
 */
export class DataFrame<T extends object = Row> {
  declare readonly rowType: Typed<T>;
  private readonly host: FrameHost;
  /** The query as a logical plan, before optimization. */
  readonly plan: LogicalPlan;
  constructor(host: FrameHost, plan: LogicalPlan) { this.host = host; this.plan = plan; }

  /** Names and Arrow types of the columns. */
  get schema(): Schema { return this.plan.schema.toArrow(); }
  /** Names of the columns. */
  get columns(): Name<T>[] { return this.schema.names() as Name<T>[]; }

  private next<U extends object>(plan: LogicalPlan): DataFrame<U> { return new DataFrame<U>(this.host, plan); }
  /** The session's functions, which can depend on its time zone. */
  private get functions(): FunctionRegistry { const { state } = this.host.engine; state.followTimeZone(); return state.functions; }
  private resolve(e: Node): Node { return new Resolver([this.plan.schema], this.functions).resolve(e); }
  /** Exact column names, as plan nodes. */
  private named(names: readonly string[]): ColumnExpr[] {
    const s = this.plan.schema;
    return names.map((n) => { const c = this.resolve(new ColumnExpr(null, n)) as ColumnExpr; if (s.length === 0) throw missing(s, n); return plans.columnAt(s, s.indexOf(c.relation, c.name)); });
  }
  /** A projection, with nodes below it for the window functions and `unnest` in it. */
  private project(exprs: readonly Node[]): LogicalPlan {
    const es = exprs.map((e) => this.resolve(e));
    for (const e of es) if (hasAggregate(e)) throw planErr(`${e} is computed for groups of rows. Use aggregate(), or over() to compute it for every row`);
    const windows = windowsIn(es);
    return projectUnnest(windows.length === 0 ? this.plan : plans.windowPlan(this.plan, windows), es);
  }
  private selection(f: ((columns: Columns<T>) => Selection) | Selection): Node[] {
    const s: Selection = typeof f === 'function' ? f(columnsOf<T>(this.plan.schema)) : f;
    return Object.entries(s).map(([name, v]) => named(name, v));
  }

  // ---- rows and columns ----
  /**
   * Chooses columns by name, or computes new ones: `select('id', 'name')` or `select((o) => ({ id: o.id, total: o.price.mul(o.quantity) }))`.
   * A list of expressions works too, and names columns as SQL does.
   */
  select<U extends object = Row>(expressions: readonly [Expr, ...Expr[]]): DataFrame<U>;
  select<const S extends Selection>(selection: (columns: Columns<T>) => S): DataFrame<Selected<S>>;
  select<const K extends Name<T>>(names: readonly K[]): DataFrame<Flat<Pick<T, K>>>;
  select<const K extends Name<T>>(...names: readonly [K, ...K[]]): DataFrame<Flat<Pick<T, K>>>;
  select(...args: readonly unknown[]): DataFrame<any> {
    const [first] = args;
    if (typeof first === 'function') return this.next(this.project(this.selection(first as (c: Columns<T>) => Selection)));
    if (Array.isArray(first) && first.every((n) => typeof n === 'string')) return this.next(plans.project(this.plan, this.named(first as readonly string[])));
    if (Array.isArray(first)) return this.next(this.project((first as readonly Expr[]).map(toNode)));
    return this.next(plans.project(this.plan, this.named(args as readonly string[])));
  }
  /** Adds columns, or replaces those of the same name. */
  withColumns<const S extends Selection>(selection: (columns: Columns<T>) => S): DataFrame<Flat<Omit<T, keyof S> & Selected<S>>> {
    const fresh = new Map(this.selection(selection).map((e) => [(e as AliasExpr | ColumnExpr).name, e])), used = new Set<string>();
    const kept = this.plan.schema.fields.map(({ field }, i): Node => {
      const e = fresh.get(field.name);
      if (e === undefined) return plans.columnAt(this.plan.schema, i);
      if (used.has(field.name)) throw planErr(`Two columns are called ${JSON.stringify(field.name)}, so it is not clear which one to replace`);
      used.add(field.name);
      return e;
    });
    return this.next(this.project([...kept, ...[...fresh].filter(([n]) => !used.has(n)).map(([, e]) => e)]));
  }
  /** Leaves out columns: `drop('note', 'draft')`. */
  drop<const K extends Name<T>>(...names: readonly K[] | readonly [readonly K[]]): DataFrame<Flat<Omit<T, K>>> {
    const gone = new Set(this.named(names.flat() as readonly string[]).map(exprKey));
    return this.next(plans.project(this.plan, plans.columnsIn(this.plan.schema).filter((c) => !gone.has(exprKey(c)))));
  }
  /** Gives columns new names: `rename({ old: 'new' })`. */
  rename<const M extends { readonly [K in Name<T>]?: string }>(names: M): DataFrame<{ [K in keyof T as K extends keyof M ? (M[K] extends string ? M[K] : K) : K]: T[K] } & {}> {
    const old = Object.keys(names), to = new Map(this.named(old).map((c, i) => [exprKey(c), (names as Record<string, string>)[old[i]!]!]));
    return this.next(plans.project(this.plan, plans.columnsIn(this.plan.schema).map((c) => { const n = to.get(exprKey(c)); return n === undefined ? c : new AliasExpr(c, n); })));
  }
  /** Keeps the rows for which a condition is true: `filter((o) => o.price.gt(10))`. */
  filter(condition: Expr<boolean | null> | ((columns: Columns<T>) => Expr<boolean | null>)): DataFrame<T> {
    const e = this.resolve(toNode(typeof condition === 'function' ? condition(columnsOf<T>(this.plan.schema)) : condition));
    if (hasAggregate(e) || windowsIn([e]).length > 0) throw planErr(`A filter sees one row at a time, so it cannot have ${e}. Compute it in a step before`);
    return this.next(plans.filter(this.plan, e));
  }
  /** One row for each element of the arrays in these columns. Rows with an empty array or null are left out, unless `keepEmpty` is set. */
  unnest<const K extends ListName<T>>(names: K | readonly K[], { keepEmpty = false }: { readonly keepEmpty?: boolean | undefined } = {}): DataFrame<Unnested<T, K>> {
    const lists = this.named(typeof names === 'string' ? [names] : names);
    for (const c of lists) { const { type } = this.plan.schema.fieldOf(c.relation, c.name); if (!isList(type) && type.kind !== 'Null') throw planErr(`Column ${JSON.stringify(c.name)} holds ${type.kind}, not arrays, so it cannot be unnested`); }
    const which = new Set(lists.map(exprKey));
    return this.next(projectUnnest(this.plan, plans.columnsIn(this.plan.schema).map((c) => (which.has(exprKey(c)) ? new AliasExpr(new UnnestExpr(c, keepEmpty), c.name) : c))));
  }
  /** Replaces nulls: `fillNull({ city: 'unknown' })`. */
  fillNull<const V extends { readonly [K in Name<T>]?: Input<NonNullable<T[K]>> }>(values: V): DataFrame<{ [K in keyof T]: K extends keyof V ? NonNullable<T[K]> : T[K] } & {}> {
    const given = values as Readonly<Record<string, unknown>>, schema = this.plan.schema;
    this.named(Object.keys(given));
    return this.next(this.project(plans.columnsIn(schema).map((c, i): Node => (Object.hasOwn(given, c.name) ? new AliasExpr(this.coalesce(c, literalNode(given[c.name], schema.field(i).type)), c.name) : c))));
  }
  /** Leaves out rows with a null in one of these columns, or in any column if none is given. */
  dropNulls<const K extends Name<T> = Name<T>>(...names: readonly K[]): DataFrame<{ [C in keyof T]: C extends K ? NonNullable<T[C]> : T[C] } & {}> {
    const columns = names.length === 0 ? plans.columnsIn(this.plan.schema) : this.named(names), all = andAll(columns.map((c) => new UnaryExpr('isNotNull', c)));
    return this.next(all === null ? this.plan : plans.filter(this.plan, all));
  }
  private coalesce(...args: Node[]): Node { return new ScalarFnExpr(this.functions.scalar.get('coalesce')!, args); }

  // ---- order and number of rows ----
  /** Sorts by columns, smallest first, or by any keys: `sort((o) => [o.total.desc(), o.name])`. */
  sort(keys: ((columns: Columns<T>) => Expr | SortExpr | readonly (Expr | SortExpr)[]) | readonly (Expr | SortExpr)[]): DataFrame<T>;
  sort(names: readonly Name<T>[]): DataFrame<T>;
  sort(...names: readonly [Name<T>, ...Name<T>[]]): DataFrame<T>;
  sort(...args: readonly unknown[]): DataFrame<T> { return this.next(plans.sort(this.plan, this.keys(args))); }
  private keys(args: readonly unknown[]): SortKey[] {
    const [first] = args;
    if (typeof first === 'string') return this.named(args as readonly string[]).map((c) => new SortKey(c));
    if (Array.isArray(first) && typeof first[0] === 'string') return this.keys(first);
    const keys = typeof first === 'function' ? (first as (c: Columns<T>) => unknown)(columnsOf<T>(this.plan.schema)) : first;
    return (Array.isArray(keys) ? (keys as readonly (Expr | SortExpr)[]) : [keys as Expr | SortExpr]).map((k) => { const s = sortKeyOf(k); return s.withExpr(this.resolve(s.expr)); });
  }
  /** The first `count` rows, after leaving out `offset`. */
  limit(count: number, offset = 0): DataFrame<T> {
    for (const n of [count, offset]) if (!Number.isInteger(n) || n < 0) throw planErr(`A limit must be a whole number of at least 0, not ${n}`);
    return this.next(Limit.of(this.plan, offset, count));
  }
  /** Leaves out rows that are equal to another one. */
  distinct(): DataFrame<T> { return this.next(new Distinct(this.plan)); }
  /** The first row for each value of the given columns, in the order of `sort`. */
  distinctOn(on: readonly Name<T>[] | ((columns: Columns<T>) => readonly Expr[]), sort?: (columns: Columns<T>) => Expr | SortExpr | readonly (Expr | SortExpr)[]): DataFrame<T> {
    const keys = typeof on === 'function' ? on(columnsOf<T>(this.plan.schema)).map((e) => this.resolve(e.node)) : this.named(on), order = sort === undefined ? null : this.keys([sort]);
    const all = order === null || order.length === 0 ? order : [...keys.filter((k) => !order.some((o) => exprKey(plans.normalize(o.expr, this.plan)) === exprKey(plans.normalize(k, this.plan)))).map((k) => new SortKey(k)), ...order];
    return this.next(plans.distinctOn(this.plan, keys, plans.columnsIn(this.plan.schema), all));
  }

  // ---- groups ----
  /**
   * One row for each group: `aggregate('city', (o) => ({ sales: f.sum(o.price), orders: f.count() }))`, or `aggregate(['city', 'day'], …)`.
   * Groups can be computed too, `(o) => ({ month: f.dateTrunc('month', o.day) })`. An empty list makes one group of all rows.
   */
  aggregate<const G extends Selection, const S extends Selection>(by: (columns: Columns<T>) => G, measures: (columns: Columns<T>) => S): DataFrame<Flat<Selected<G> & Selected<S>>>;
  aggregate<const K extends Name<T>, const S extends Selection>(by: K | readonly K[], measures: (columns: Columns<T>) => S): DataFrame<Flat<Pick<T, K> & Selected<S>>>;
  aggregate(by: string | readonly string[] | ((columns: Columns<T>) => Selection), measures: (columns: Columns<T>) => Selection): DataFrame<any> {
    const groups = typeof by === 'function' ? this.selection(by).map((e) => this.resolve(e)) : this.named(typeof by === 'string' ? [by] : by), wanted = this.selection(measures).map((e) => this.resolve(e));
    const plan = plans.aggregate(this.plan, groups, aggregatesIn(plans.normalizeAll(wanted, this.plan))), keys = groups.map((_, i) => plans.columnAt(plan.schema, i));
    for (const e of wanted) if (!hasAggregate(e)) { const inner = e.kind === 'alias' ? e.expr : e; if (inner.kind === 'column' && !plan.schema.has(inner.relation, inner.name)) throw planErr(`Column ${inner} is neither a group nor inside an aggregate function such as f.max()`); }
    const windows = windowsIn(wanted);
    return this.next(plans.project(windows.length === 0 ? plan : plans.windowPlan(plan, windows.map((w) => plans.columnize(plans.normalize(w, this.plan), plan))), [...keys, ...wanted.map((e) => (hasAggregate(e) ? plans.columnize(plans.normalize(e, this.plan), plan) : e))]));
  }

  // ---- more than one query ----
  /**
   * Combines rows of two queries: `orders.join(customers, { on: 'customerId' })`, or with a condition
   * `orders.join(customers, { on: (o, c) => o.customer.eq(c.id), how: 'left' })`.
   */
  join<U extends object, How extends JoinKind = 'inner', const S extends string = ''>(right: DataFrame<U>, options: { readonly on: (left: Columns<T>, right: Columns<U>) => Expr<boolean | null>; readonly how?: How | undefined; readonly suffix?: S | undefined }): DataFrame<Joined<T, U, How, S>>;
  join<U extends object, const K extends Name<T> & Name<U>, How extends JoinKind = 'inner', const S extends string = ''>(right: DataFrame<U>, options: { readonly on: K | readonly K[]; readonly how?: How | undefined; readonly suffix?: S | undefined }): DataFrame<JoinedOn<T, U, K, How, S>>;
  join(right: DataFrame<object>, { on, how = 'inner', suffix = '' }: JoinOptions<never, never, JoinKind, string>): DataFrame<any> {
    const type = oneOf('how', how, JOINS), both = !/(semi|anti)$/i.test(how), names = typeof on === 'function' ? [] : typeof on === 'string' ? [on] : on, shared = new Set(names);
    if (typeof on !== 'function' && names.length === 0) throw planErr('A join needs a column in on, or a condition. For every row with every other, use crossJoin()');
    let l = this.plan, r = planOf(right);
    if (typeof on !== 'function') { this.named(names); right.named(names); }
    if (both && suffix !== '') {
      const taken = new Set(this.schema.names()), clash = r.schema.fields.filter(({ field: { name } }) => taken.has(name) && !shared.has(name));
      if (clash.length > 0) r = plans.project(r, plans.columnsIn(r.schema).map((c) => (taken.has(c.name) && !shared.has(c.name) ? new AliasExpr(c, c.name + suffix) : c)));
    }
    const original = r === right.plan ? null : right.plan.schema;
    const [a, b] = plans.requalify(l, r), renamed = a !== l;
    if (renamed && both) for (const { field: { name } } of l.schema.fields) if (!shared.has(name) && r.schema.has(null, name)) throw schemaErr(`Both sides of the join have a column called ${JSON.stringify(name)}. Set suffix to rename the right one, or select the columns you need first`);
    l = a; r = b;
    let out: LogicalPlan;
    if (typeof on === 'function') {
      const rightColumns = original === null ? columnsOf<never>(r.schema, true) : renamedColumns(original, r.schema, new Set(this.schema.names()), suffix);
      const e = new Resolver([l.schema, r.schema], this.functions).resolve(toNode(on(columnsOf<never>(l.schema, true), rightColumns)));
      out = plans.joinOn(l, r, type, e);
    } else {
      const pairs = names.map((n) => [plans.columnAt(l.schema, l.schema.indexOf(null, n)), plans.columnAt(r.schema, r.schema.indexOf(null, n))] as const);
      out = plans.joinColumns(l, r, type, pairs);
      if (both) {
        const keep = plans.columnsIn(out.schema), at = l.schema.length, key = new Map(pairs.map(([x, y]) => [exprKey(x), y]));
        const picked = how === 'right' ? (c: ColumnExpr): Node => { const y = key.get(exprKey(c)); return y === undefined ? c : new AliasExpr(y, c.name); } : how === 'full' ? (c: ColumnExpr): Node => { const y = key.get(exprKey(c)); return y === undefined ? c : new AliasExpr(this.coalesce(c, y), c.name); } : (c: ColumnExpr): Node => c;
        out = plans.project(out, keep.flatMap((c, i): Node[] => (i < at ? [picked(c)] : shared.has(c.name) && pairs.some(([, y]) => exprKey(y) === exprKey(c)) ? [] : [c])));
      }
    }
    return this.next(renamed ? unqualified(out) : out);
  }
  /** Every row of this query with every row of another. */
  crossJoin<U extends object>(right: DataFrame<U>): DataFrame<Joined<T, U, 'inner'>> {
    const [l, r] = plans.requalify(this.plan, planOf(right));
    if (l !== this.plan) for (const { field: { name } } of l.schema.fields) if (r.schema.has(null, name)) throw schemaErr(`Both sides of the join have a column called ${JSON.stringify(name)}. Rename one of them first`);
    const out = plans.crossJoin(l, r);
    return this.next(l === this.plan ? out : unqualified(out));
  }
  /**
   * The closest earlier row of another query for each row, for example the last known price at the time of an order:
   * `orders.joinAsOf(prices, { on: ['item'], match: (o, p) => o.time.gtEq(p.time) })`. Rows without one get nulls.
   */
  joinAsOf<U extends object, const K extends Name<T> & Name<U> = never, const S extends string = ''>(right: DataFrame<U>, options: { readonly on?: readonly K[] | undefined; readonly match: (left: Columns<T>, right: Columns<U>) => Expr<boolean | null>; readonly suffix?: S | undefined }): DataFrame<JoinedOn<T, U, K, 'left', S>> {
    const { on = [], match, suffix = '' } = options, taken = new Set(this.schema.names()), shared = new Set<string>(on);
    planOf(right); this.named(on); right.named(on);
    const clash = suffix === '' ? [] : right.schema.names().filter((n) => taken.has(n) && !shared.has(n));
    const other = clash.length === 0 ? right.plan : plans.project(right.plan, plans.columnsIn(right.plan.schema).map((c) => (clash.includes(c.name) ? new AliasExpr(c, c.name + suffix) : c)));
    const l = plans.alias(this.plan, 'left'), r = plans.alias(other, 'right');
    for (const n of r.schema.toArrow().names()) if (taken.has(n) && !shared.has(n)) throw schemaErr(`Both sides of the join have a column called ${JSON.stringify(n)}. Set suffix to rename the right one`);
    const cols = clash.length === 0 ? columnsOf<U>(r.schema, true) : (renamedColumns(right.plan.schema, r.schema, taken, suffix) as Columns<U>);
    const pairs = on.map((n) => new BinaryExpr(new ColumnExpr(l.alias, n), '=', new ColumnExpr(r.alias, n)));
    const out = plans.asofOn(l, r, andAll(pairs), new Resolver([l.schema, r.schema], this.functions).resolve(match(columnsOf<T>(l.schema, true), cols).node));
    return this.next(plans.project(out, plans.columnsIn(out.schema).filter((c) => !(c.relation?.table === 'right' && shared.has(c.name))).map((c) => new AliasExpr(c, c.name))));
  }
  /** The rows of both queries. Columns are matched by position. */
  union<U extends object>(other: DataFrame<U>): DataFrame<Either<T, U>> { return this.next(plans.union(this.plan, planOf(other), false)); }
  /** The rows of both queries, equal ones once. */
  unionDistinct<U extends object>(other: DataFrame<U>): DataFrame<Either<T, U>> { return this.next(plans.union(this.plan, planOf(other), true)); }
  /** The rows of both queries. Columns are matched by name; those that one side lacks are null there. */
  unionByName<U extends object>(other: DataFrame<U>): DataFrame<JoinedByName<T, U>> { return this.next(plans.union(this.plan, planOf(other), false, true)); }
  /** The rows that the other query has too, equal ones once. `all` keeps duplicates. */
  intersect(other: DataFrame<any>, { all = false }: { readonly all?: boolean | undefined } = {}): DataFrame<T> { return this.next(plans.intersectOrExcept(this.plan, planOf(other), 'LeftSemi', all)); }
  /** The rows that the other query does not have, equal ones once. `all` keeps duplicates. */
  except(other: DataFrame<any>, { all = false }: { readonly all?: boolean | undefined } = {}): DataFrame<T> { return this.next(plans.intersectOrExcept(this.plan, planOf(other), 'LeftAnti', all)); }

  // ---- details ----
  /** Gives the query a name that columns can be qualified with: `df.alias('o')` makes `col('o.id')` possible. */
  alias(name: string): DataFrame<T> { return this.next(plans.alias(this.plan, new TableRef(name))); }
  /** Reads an expression in SQL that uses columns of this query: `df.filter(df.expr('price * 2 > 100'))`. Do not build the text from input you do not trust. */
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  expr<V = any>(sql: string): Expr<V> { return new Expr<V>(this.host.engine.state.expression(sql, this.plan.schema)); }
  /** Changes the query with a function of your own, so that steps can be shared: `orders.pipe(onlyPaid)`. */
  pipe<R>(change: (df: this) => R): R { return change(this); }

  // ---- running ----
  private async physical(plan: LogicalPlan): Promise<ExecutionPlan> { return this.host.engine.physical(plan); }
  private signal(o: RunOptions): AbortSignal { return o.signal === undefined ? this.host.signal : AbortSignal.any([this.host.signal, o.signal]); }
  /** Runs the query and gives its rows in Arrow batches, as they are computed. Leaving the loop stops the query. */
  async *batches(options: RunOptions = {}): AsyncGenerator<RecordBatch, void, undefined> { yield* this.host.engine.stream(await this.physical(this.plan), { signal: this.signal(options) }); }
  /** Runs the query and gives its rows one by one, as they are computed. Leaving the loop stops the query. */
  async *rows<const O extends RowOptions & RunOptions = RowOptions>(options?: Only<O, RowOptions & RunOptions>): AsyncGenerator<RowsAs<T, O>, void, undefined> {
    checkRowNames(this.schema);
    for await (const b of this.batches(options)) yield* batchRows(b, options) as RowsAs<T, O>[];
  }
  [Symbol.asyncIterator](): AsyncGenerator<T, void, undefined> { return this.rows() as AsyncGenerator<T, void, undefined>; }
  /** Runs the query and gives all rows. */
  async toRows<const O extends RowOptions & RunOptions = RowOptions>(options?: Only<O, RowOptions & RunOptions>): Promise<RowsAs<T, O>[]> {
    checkRowNames(this.schema);
    const out: RowsAs<T, O>[] = [];
    for await (const b of this.batches(options)) for (const r of batchRows(b, options)) out.push(r as RowsAs<T, O>);
    return out;
  }
  /** Runs the query and gives the first row, or undefined if there is none. */
  async first<const O extends RowOptions & RunOptions = RowOptions>(options?: Only<O, RowOptions & RunOptions>): Promise<RowsAs<T, O> | undefined> {
    const [row] = await this.head(1).toRows(options);
    return row as RowsAs<T, O> | undefined;
  }
  /** Runs the query and gives the values of every column. */
  async toColumns<const O extends RowOptions & RunOptions = RowOptions>(options?: Only<O, RowOptions & RunOptions>): Promise<{ [K in keyof RowsAs<T, O>]: RowsAs<T, O>[K][] }> {
    checkRowNames(this.schema);
    const all = await this.collect(options);
    return Object.fromEntries(this.schema.fields.map((f, i) => [f.name, all.flatMap((b) => vectorValues(b.columns[i]!, options, f.name))])) as { [K in keyof RowsAs<T, O>]: RowsAs<T, O>[K][] };
  }
  /** Runs the query and gives all rows in Arrow batches. */
  async collect(options: RunOptions = {}): Promise<RecordBatch[]> { const out: RecordBatch[] = []; for await (const b of this.batches(options)) if (b.numRows > 0) out.push(b); return out; }
  /** Runs the query and gives the rows in Arrow's own format, for other programs and libraries: a stream, or a file with `{ format: 'file' }`. */
  async toArrow(options: RunOptions & { readonly format?: 'stream' | 'file' | undefined } = {}): Promise<Uint8Array> {
    const w = new IpcWriter(this.schema, { format: options.format ?? 'stream', compression: 'uncompressed', alignment: 64 }), parts: Uint8Array[] = [];
    for await (const b of this.batches(options)) if (b.numRows > 0) parts.push(w.encode(b));
    parts.push(w.finish());
    return Buffer.concat(parts);
  }
  /** Runs the query and gives the number of rows. */
  async count(options: RunOptions = {}): Promise<number> {
    const [b] = await this.next(plans.aggregate(this.plan, [], [count().node])).collect(options);
    return Number(b!.columns[0]!.get(0));
  }
  /** The first rows. EXPLAIN gives few and has to come last. */
  private head(limit: number): DataFrame<T> { return this.plan.kind === 'explain' || this.plan.kind === 'analyze' ? this : this.limit(limit); }
  /** Runs the query and gives the first rows as a table of text. */
  async toText(limit = 20, options: RunOptions = {}): Promise<string> { const some = this.head(limit); return formatTable(await some.collect(options), some.schema, this.host.engine.state.config); }
  /** Runs the query and prints the first rows. */
  async show(limit = 20, options: RunOptions = {}): Promise<void> { console.log(await this.toText(limit, options)); }
  /** Runs the query and keeps the rows in memory for queries that build on the result. */
  async cache(options: RunOptions = {}): Promise<DataFrame<T>> {
    const parts = await this.host.engine.partitions(await this.physical(this.plan), { signal: this.signal(options) }), names = this.plan.schema.fields.map((_, i) => `c${i}`);
    const inner = new Schema(this.schema.fields.map((f, i) => f.withName(names[i]!))), table = plans.scan(new TableRef('cache'), new MemTable(inner, parts.map((p) => p.map((b) => b.withSchema(inner)))));
    return this.next(plans.project(table, this.plan.schema.fields.map(({ qualifier, field }, i) => new AliasExpr(plans.columnAt(table.schema, i), field.name, qualifier))));
  }
  /** Statistics of every column: number of values and nulls, mean, deviation, smallest, largest and median. Not of booleans, except the numbers. */
  async describe(options: RunOptions = {}): Promise<DataFrame<Row & { describe: string }>> {
    const { fields } = this.schema, at = plans.columnsIn(this.plan.schema), numeric = (f: Field): boolean => isNumeric(f.type), ordered = (f: Field): boolean => f.type.kind !== 'Boolean';
    const wanted: readonly (readonly [string, (f: Field) => boolean, (e: Expr) => Expr])[] = [
      ['count', () => true, (e) => count(e)], ['null_count', () => true, (e) => count(e)], ['mean', numeric, (e) => avg(e)], ['std', numeric, (e) => stddev(e)], ['min', ordered, (e) => min(e)], ['max', ordered, (e) => max(e)], ['median', numeric, (e) => median(e)],
    ];
    const calls = wanted.flatMap(([what, fits, make], k) => fields.flatMap((f, i) => (what === 'null_count' || !fits(f) ? [] : [{ k, i, node: make(new Expr(at[i]!)).as(`${k}_${i}`).node }])));
    const all = plans.aggregate(this.plan, [], [count().as('all').node, ...calls.map((c) => c.node)]), [b] = await this.next(all).collect(options), total = Number(b!.columns[0]!.get(0));
    const columns = fields.map((f, i) => {
      const t = numeric(f) ? DataType.Float64 : DataType.Utf8, own = new Map(calls.flatMap((c, j) => (c.i === i ? [[c.k, b!.columns[j + 1]!] as const] : [])));
      const text = (v: Vector): Vector => (isBinary(f.type) && isBinary(v.type) ? Vector.from(DataType.Utf8, [v.isNull(0) ? null : formatValue(v.type, v.get(0))]) : castVector(v, t));
      return concat(wanted.map(([what], k) => {
        const none = Vector.from(t, [t === DataType.Utf8 ? ('null' as Raw) : null]);
        if (what === 'null_count') return castVector(Vector.from(DataType.Int64, [total - Number(own.get(0)!.get(0))]), t);
        const v = own.get(k);
        return v === undefined || v.type.kind === 'Null' ? none : text(v);
      }), t);
    });
    const schema = new Schema([new Field('describe', DataType.Utf8, false), ...fields.map((f, i) => new Field(f.name, columns[i]!.type))]);
    return this.next(plans.scan(new TableRef(PATHLESS), new MemTable(schema, [[new RecordBatch(schema, [Vector.from(DataType.Utf8, wanted.map(([w]) => w)), ...columns], wanted.length)]])));
  }
  /** Text of the logical and the physical plan. With `analyze`, the query runs and the plan shows what every step did. */
  async explain(options: ExplainOptions = {}): Promise<string> {
    const { analyze = false, verbose = false, format = 'indent' } = options;
    oneOf('format', format, { indent: 1, tree: 1, pgjson: 1, graphviz: 1 });
    const plan = analyze ? new Analyze(this.plan, verbose, format) : new Explain(this.plan, verbose, format);
    const all = await this.next<{ plan_type: string; plan: string }>(plan).toRows({ signal: options.signal });
    return all.map((r) => `${r.plan_type}\n${r.plan}`).join('\n\n');
  }
  /** The logical plan after optimization. */
  optimizedPlan(): LogicalPlan { return this.host.engine.optimize(this.plan); }
  /** The operators the query would run as. */
  physicalPlan(): Promise<ExecutionPlan> { return this.physical(this.plan); }

  // ---- writing ----
  private async write(path: string, format: string, o: WriteOptions & RunOptions): Promise<number> {
    const { signal: _, ...rest } = o, by = o.partitionBy ?? [];
    this.named(by);
    return this.changed(new CopyTo(this.plan, path, format, by, formatSettings(rest)), o);
  }
  private async changed(plan: LogicalPlan, o: RunOptions): Promise<number> { const all = await this.next(plan).collect(o); return all.reduce((n, b) => { for (let i = 0; i < b.numRows; i++) n += Number(b.columns[0]!.get(i)); return n; }, 0); }
  /** Writes the rows to Parquet files and gives their number. A path with an ending, such as `out.parquet`, is one file; others are folders. */
  writeParquet(path: string, options: ParquetWriteOptions & RunOptions = {}): Promise<number> { return this.write(path, 'parquet', options); }
  /** Writes the rows to CSV files and gives their number. */
  writeCsv(path: string, options: CsvWriteOptions & RunOptions = {}): Promise<number> { return this.write(path, 'csv', options); }
  /** Writes the rows to files with one JSON object in each line and gives their number. */
  writeJson(path: string, options: JsonWriteOptions & RunOptions = {}): Promise<number> { return this.write(path, 'json', options); }
  /** Writes the rows to Arrow files and gives their number. */
  writeArrow(path: string, options: ArrowWriteOptions & RunOptions = {}): Promise<number> { return this.write(path, 'arrow', options); }
  /** Adds the rows to a table and gives their number. Columns are matched by position. `overwrite` replaces what the table has. */
  async writeTable(name: string, options: RunOptions & { readonly mode?: 'append' | 'overwrite' | undefined } = {}): Promise<number> {
    const { state } = this.host.engine, ref = TableRef.parse(name), target = await state.findTable(ref), mode = options.mode ?? 'append';
    oneOf('mode', mode, { append: 1, overwrite: 1 });
    if (target === null) throw planErr(`table '${state.resolve(ref)}' not found`);
    const { fields } = target.schema, from = this.plan.schema;
    if (fields.length !== from.length) throw planErr(`The query has ${from.length} columns, but the table ${ref} has ${fields.length}`);
    const input = plans.project(this.plan, fields.map((f, i) => new AliasExpr(castTo(plans.columnAt(from, i), f.type, from), f.name)));
    return this.changed(new Dml(ref, target, { k: mode }, input), options);
  }
  /** The query as it stands. */
  toString(): string { return this.plan.toString(); }
  [inspect](): string { return `DataFrame [${this.schema.fields.map((f) => `${f.name}: ${f.type.kind}`).join(', ')}]`; }
}
/** Columns of the right side of a join under the names they had before the suffix. */
function renamedColumns(before: DFSchema, after: DFSchema, taken: ReadonlySet<string>, suffix: string): Columns<never> {
  const now = columnsOf<Record<string, unknown>>(after, true);
  return new Proxy(Object.create(null) as object, { get: (_, k) => (typeof k === 'symbol' ? undefined : before.has(null, k) ? now[after.has(null, taken.has(k) ? k + suffix : k) ? (taken.has(k) ? k + suffix : k) : k] : now[k]) }) as Columns<never>;
}
/** Takes away the names that the sides of a join got to tell them apart. */
const unqualified = (p: LogicalPlan): LogicalPlan => plans.project(p, plans.columnsIn(p.schema).map((c) => new AliasExpr(c, c.name)));
