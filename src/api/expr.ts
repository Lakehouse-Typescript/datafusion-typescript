/* Expressions, the way queries are written in TypeScript. */
import type { Operator } from '../arrow/coercion.ts';
import { DataType, type Decimal, Field, type Interval, type Typed, type ValueOf } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import { arrayFunctions } from '../functions/array.ts';
import { coreFunctions } from '../functions/core.ts';
import { AggregateExpr, AliasExpr, BetweenExpr, BinaryExpr, type Bound, CaseExpr, CastExpr, ColumnExpr, type Expr as Node, ExistsExpr, InListExpr, InSubqueryExpr, LikeExpr, LiteralExpr, type NullTreatment, ScalarFnExpr, ScalarSubqueryExpr, SortKey, SubqueryPlan, UnaryExpr, type UnaryKind, WindowExpr, type WindowFunc, WindowFrame, exprKey, literal, walk } from '../logical/expr.ts';
import type { LogicalPlan } from '../logical/plan.ts';
import { windowFunctions } from '../functions/window.ts';
import { TableRef } from '../logical/schema.ts';
import { planErr } from '../util/errors.ts';
import { parseInterval } from '../util/time.ts';
import { encode, inferType } from './rows.ts';

/** What `console.log` calls. */
export const inspect = Symbol.for('nodejs.util.inspect.custom');

/** JavaScript values that can stand in a query. Arrays become lists and plain objects structs. */
export type Literal = string | number | bigint | boolean | Date | Uint8Array | null | readonly Literal[] | { readonly [name: string]: Literal };
/** What can be computed: a constant, an expression, or an object or array of these, `{ name: o.name, at: [o.x, o.y] }`. */
export type Computed = Expr | Literal | readonly Computed[] | { readonly [name: string]: Computed };
/** Null, if values of the type can be null. */
export type NullOf<T> = unknown extends T ? null : Extract<T, null>;
/** What an operand or a member of a selection stands for. */
export type ValueIn<X> =
  X extends Expr<infer T> ? T
  : X extends number ? number
  : X extends bigint ? number | Decimal
  : X extends string ? string
  : X extends boolean ? boolean
  : X extends null | Date | Uint8Array ? X
  : X extends readonly (infer E)[] ? ValueIn<E>[]
  : X extends object ? { -readonly [K in keyof X]: ValueIn<X[K]> }
  : X;
type Same<T> =
  unknown extends T ? unknown
  : T extends null ? never
  : T extends number | Decimal ? number | Decimal | null
  : T extends string ? string | null
  : T extends Date ? Date | string | null
  : T extends boolean ? boolean | null
  : T extends Uint8Array ? Uint8Array | string | null
  : unknown;
type Plain<T> =
  unknown extends T ? Exclude<Literal, null>
  : T extends null ? never
  : T extends number ? number | bigint
  : T extends Decimal ? string | number | bigint
  : T extends string ? string
  : T extends Date ? Date | string
  : T extends boolean ? boolean
  : T extends Uint8Array ? Uint8Array
  : Exclude<Literal, null>;
/** What a value of type `T` can be compared with: a plain value, or an expression of a type that SQL compares it with. */
export type Operand<T> = Plain<T> | Expr<Same<T>>;
/** A text that a column of type `T` can have. If its rows are typed as some texts, `'open' | 'closed'`, then only these. */
type Equal<T> = T extends Decimal | Interval ? Operand<T> : T extends string ? T | Expr<Same<T>> : Operand<T>;
/** What can be added to a value: spans of time to dates, numbers to numbers. */
type Addend<T> = unknown extends T ? Operand<T> : NonNullable<T> extends Date ? Date | Expr<Date | Interval | null> : NonNullable<T> extends Interval ? Expr<Date | Interval | null> : Operand<T>;
type Numeric = number | Decimal | null;
/** What an operand stands for. A bigint is a whole number for certain, so that a decimal stays one. */
type Operated<U> = U extends bigint ? U : ValueIn<U>;
/** Result of arithmetic. Whether a mix of decimals with other numbers is a decimal depends on the Arrow types. */
type Arith<T, U> =
  unknown extends T ? T
  : unknown extends U ? U
  : [U] extends [bigint] ? T | Decimal
  : NullOf<T> | NullOf<U> | (
    NonNullable<T> extends Date ? (NonNullable<U> extends Date ? Interval : Date)
    : NonNullable<U> extends Date ? Date
    : NonNullable<T> extends Interval ? Interval
    : NonNullable<T> extends number ? (NonNullable<U> extends number ? number : number | Decimal)
    : NonNullable<T> extends Decimal ? (NonNullable<U> extends Decimal ? Decimal : number | Decimal) : number | Decimal);

/** ORDER BY key: an expression with a direction. Made by `expr.asc()` and `expr.desc()`. */
export class SortExpr {
  /** The key in terms of a logical plan. */
  readonly key: SortKey;
  constructor(key: SortKey) { this.key = key; }
  toString(): string { return this.key.toString(); }
  [inspect](): string { return `SortExpr ${this.key}`; }
}
/** How `like` reads a pattern. */
export interface LikeOptions { /** Character that takes the meaning from a `%` or `_` after it. */ readonly escape?: string | undefined }
/** How `sort` orders a column. */
export interface SortOptions { /** Where nulls go. The default is `last` for ascending and `first` for descending order, as in PostgreSQL. */ readonly nulls?: 'first' | 'last' | undefined }

/** End of a window frame: rows before or after the current one, `0` for the current row, or null for no end. */
export type FrameBound = number | FrameOffset | null;
/** A distance to the current row, such as an interval. */
export interface FrameOffset { readonly side: 'preceding' | 'following'; readonly distance: number | bigint | string }
/** So far before the current row: `preceding(2)`, or `preceding('1 day')` for a frame over dates. */
export const preceding = (distance: number | bigint | string): FrameOffset => ({ side: 'preceding', distance });
/** So far after the current row. */
export const following = (distance: number | bigint | string): FrameOffset => ({ side: 'following', distance });
/** Which rows a function `over` a window sees, and in which order. */
export interface WindowOptions {
  /** Rows with the same values belong to one window. */
  readonly partitionBy?: Expr | readonly Expr[] | undefined;
  readonly orderBy?: Expr | SortExpr | readonly (Expr | SortExpr)[] | undefined;
  /** Frame counted in rows: `[-2, 0]` are the two rows before and the current one, `[null, 0]` all rows so far. */
  readonly rows?: readonly [FrameBound, FrameBound] | undefined;
  /** Frame of all rows whose ORDER BY value is within a distance. */
  readonly range?: readonly [FrameBound, FrameBound] | undefined;
  /** Frame counted in groups of rows with equal ORDER BY values. */
  readonly groups?: readonly [FrameBound, FrameBound] | undefined;
}
const list = <T>(v: T | readonly T[] | undefined): readonly T[] => (v === undefined ? [] : Array.isArray(v) ? (v as readonly T[]) : [v as T]);
function bound(b: FrameBound, start: boolean, units: 'ROWS' | 'RANGE' | 'GROUPS'): Bound {
  if (b === null) return { kind: start ? 'preceding' : 'following', value: Scalar.uint64(null) };
  if (typeof b === 'number') { if (b === 0) return { kind: 'current' }; b = b < 0 ? preceding(-b) : following(b); }
  const { side, distance } = b;
  if (units === 'RANGE') return { kind: side, value: Scalar.utf8(String(distance)) };
  const n = typeof distance === 'string' ? Number.NaN : Number(distance);
  if (!Number.isSafeInteger(n) || n < 0) throw planErr(`A frame of ${units} needs a whole number of at least 0, not ${JSON.stringify(String(distance))}`);
  return { kind: side, value: Scalar.uint64(n) };
}
function frameOf(o: WindowOptions, keys: SortKey[]): WindowFrame {
  const given = ([['ROWS', o.rows], ['RANGE', o.range], ['GROUPS', o.groups]] as const).filter(([, f]) => f !== undefined);
  if (given.length === 0) return WindowFrame.default(keys.length > 0);
  if (given.length > 1) throw planErr('A window can have only one of rows, range and groups');
  const [units, ends] = given[0]!, f = new WindowFrame(units, bound(ends![0], true, units), bound(ends![1], false, units));
  if (units === 'RANGE' && f.freeRange && keys.length === 0) keys.push(new SortKey(literal(1), true, false));
  if (units === 'RANGE' && !f.freeRange && keys.length !== 1) throw planErr('RANGE requires exactly one ORDER BY column');
  if (units === 'GROUPS' && keys.length === 0) throw planErr('GROUPS requires an ORDER BY clause');
  return f;
}
/** Divisions that keep the fraction also between whole numbers. The types of the operands are known only when a frame uses them. */
export const divisions = new WeakSet<Node>();
const core = (name: string): (typeof coreFunctions)[number] => coreFunctions.find((f) => f.name === name)!;
const makeArray = arrayFunctions.find((f) => f.name === 'make_array')!;
const byName = new Map(windowFunctions.map((f) => [f.name, f]));

type MemberName<T> = unknown extends T ? string | number : NonNullable<T> extends ReadonlyMap<infer K, unknown> ? K : keyof NonNullable<T> & string;
type MemberValue<T, K> = unknown extends T ? T : NonNullable<T> extends ReadonlyMap<unknown, infer V> ? V | null : NullOf<T> | (K extends keyof NonNullable<T> ? NonNullable<T>[K] : never);
/** A query as far as expressions need it. */
export interface Subquery { readonly plan: LogicalPlan }
/** The plan of a frame that something was given. */
export function planOf(x: Subquery): LogicalPlan {
  if (x instanceof Object && 'then' in x) throw planErr('A DataFrame is needed here, not a query that is one later. Await it first, as in `orders.join(await ctx.table(\'cities\'), …)`');
  if (!(x instanceof Object && 'plan' in x)) throw planErr(`A DataFrame is needed here, not ${x === null ? 'null' : typeof x}`);
  return x.plan;
}

// An expression whose type is not known is an Expr<any>, which fits wherever another is expected. Rows show such values as unknown.
/**
 * An expression over the columns of a row. `T` is the JavaScript type of its value, with `null` if it can be null.
 *
 * Expressions do nothing by themselves: pass them to methods of a `DataFrame`. They never change: every method gives a new one.
 * Columns come from the callbacks of a frame, or from `col`. Combine them with methods, `o.price.mul(o.quantity).gt(100)`, or with
 * the functions in `f`.
 */
export class Expr<out T = any> {
  declare readonly value: Typed<T>;
  /** The expression in terms of a logical plan. */
  readonly node: Node;
  constructor(node: Node) { this.node = node; }

  private op<R>(op: Operator, o: unknown): Expr<R> { return new Expr<R>(new BinaryExpr(this.node, op, toNode(o))); }
  private is(k: UnaryKind): Expr<boolean> { return new Expr<boolean>(new UnaryExpr(k, this.node)); }

  /** Names the column. */
  as(name: string): Expr<T> { return new Expr<T>(new AliasExpr(this.node, name)); }

  // ---- comparisons ----
  /** `=`. The result is null when either side is null; see `isNotDistinctFrom`. */
  eq<V, const U extends Equal<V>>(this: Expr<V>, other: U): Expr<boolean | NullOf<V> | NullOf<ValueIn<U>>> { return this.op('=', other); }
  /** `<>` */
  notEq<V, const U extends Equal<V>>(this: Expr<V>, other: U): Expr<boolean | NullOf<V> | NullOf<ValueIn<U>>> { return this.op('!=', other); }
  /** `<` */
  lt<V, const U extends Operand<V>>(this: Expr<V>, other: U): Expr<boolean | NullOf<V> | NullOf<ValueIn<U>>> { return this.op('<', other); }
  /** `<=` */
  ltEq<V, const U extends Operand<V>>(this: Expr<V>, other: U): Expr<boolean | NullOf<V> | NullOf<ValueIn<U>>> { return this.op('<=', other); }
  /** `>` */
  gt<V, const U extends Operand<V>>(this: Expr<V>, other: U): Expr<boolean | NullOf<V> | NullOf<ValueIn<U>>> { return this.op('>', other); }
  /** `>=` */
  gtEq<V, const U extends Operand<V>>(this: Expr<V>, other: U): Expr<boolean | NullOf<V> | NullOf<ValueIn<U>>> { return this.op('>=', other); }
  /** Tests for different values. Two nulls compare equal. The result is always a boolean. */
  isDistinctFrom<V>(this: Expr<V>, other: Operand<V> | null): Expr<boolean> { return this.op('IS DISTINCT FROM', other); }
  /** Tests for equal values, treating two nulls as equal. The result is always a boolean. */
  isNotDistinctFrom<V>(this: Expr<V>, other: Operand<V> | null): Expr<boolean> { return this.op('IS NOT DISTINCT FROM', other); }
  /** From `low` to `high`, both included. */
  between<V>(this: Expr<V>, low: Operand<V>, high: Operand<V>): Expr<boolean | null> { return new Expr(new BetweenExpr(this.node, false, toNode(low), toNode(high))); }
  /** Less than `low` or more than `high`. */
  notBetween<V>(this: Expr<V>, low: Operand<V>, high: Operand<V>): Expr<boolean | null> { return new Expr(new BetweenExpr(this.node, true, toNode(low), toNode(high))); }
  /** Whether the value is in a list, or in the only column of a query. */
  in<V>(this: Expr<V>, values: readonly NoInfer<Equal<V> | null>[] | Subquery): Expr<boolean | null> { return this.member(values, false); }
  /** SQL `NOT IN`. Returns false for a match. An unmatched value gives null when the list includes null, or true otherwise. */
  notIn<V>(this: Expr<V>, values: readonly NoInfer<Equal<V> | null>[] | Subquery): Expr<boolean | null> { return this.member(values, true); }
  private member(v: readonly unknown[] | Subquery, negated: boolean): Expr<boolean | null> {
    return new Expr(Array.isArray(v) ? new InListExpr(this.node, v.map(toNode), negated) : new InSubqueryExpr(this.node, new SubqueryPlan(planOf(v as Subquery)), negated));
  }
  /** Tests for null directly. `eq(null)` evaluates to SQL unknown. */
  isNull(): Expr<boolean> { return this.is('isNull'); }
  /** True for any value but null. */
  isNotNull(): Expr<boolean> { return this.is('isNotNull'); }
  /** True for true, false for false and null. */
  isTrue(): Expr<boolean> { return this.is('isTrue'); }
  /** True for false, false for true and null. */
  isFalse(): Expr<boolean> { return this.is('isFalse'); }

  // ---- logic ----
  /** Combines both conditions with SQL `AND`. JavaScript evaluates `a && b` to the expression object `b`. */
  and(this: Expr<boolean | null>, other: Operand<boolean>): Expr<boolean | null> { return this.op('AND', other); }
  /** Accepts either condition or both with SQL `OR`. JavaScript evaluates `a || b` to the expression object `a`. */
  or(this: Expr<boolean | null>, other: Operand<boolean>): Expr<boolean | null> { return this.op('OR', other); }
  /** True for false, false for true, null for null. */
  not<V extends boolean | null>(this: Expr<V>): Expr<V> { return new Expr<V>(new UnaryExpr('not', this.node)); }

  // ---- arithmetic ----
  /** `+`. Dates take `interval('1 day')`. Whole numbers wrap at the end of their range, as in DataFusion. */
  add<V extends Numeric | Date | Interval, const U extends Addend<V>>(this: Expr<V>, other: U): Expr<Arith<V, Operated<U>>> { return this.op('+', other); }
  /** `-`. The difference of two dates is a span of time. */
  sub<V extends Numeric | Date | Interval, const U extends Addend<V>>(this: Expr<V>, other: U): Expr<Arith<V, Operated<U>>> { return this.op('-', other); }
  /** `*` */
  mul<V extends Numeric, const U extends Operand<V>>(this: Expr<V>, other: U): Expr<Arith<V, Operated<U>>> { return this.op('*', other); }
  /**
   * Division as in JavaScript: 7 divided by 2 is 3.5, also between columns of whole numbers. Unlike `/` in SQL, which leaves out the
   * fraction there; see `intDiv`. Decimals stay decimals.
   */
  div<V extends Numeric, const U extends Operand<V>>(this: Expr<V>, other: U): Expr<Arith<V, Operated<U>>> { const e = this.op<Arith<V, Operated<U>>>('/', other); divisions.add(e.node); return e; }
  /** `/` as in SQL: between whole numbers it leaves out the fraction, so 7 divided by 2 is 3. Dividing by 0 is then an error. */
  intDiv<V extends Numeric, const U extends Operand<V>>(this: Expr<V>, other: U): Expr<Arith<V, Operated<U>>> { return this.op('/', other); }
  /** Remainder of a division, with the sign of the first value. */
  mod<V extends Numeric, const U extends Operand<V>>(this: Expr<V>, other: U): Expr<Arith<V, Operated<U>>> { return this.op('%', other); }
  /** The value with the other sign. */
  neg<V extends Numeric | Interval>(this: Expr<V>): Expr<V> { return new Expr<V>(new UnaryExpr('negative', this.node)); }
  /** `&`: the bits that both whole numbers have. */
  bitAnd<V extends number | null, const U extends Operand<V>>(this: Expr<V>, other: U): Expr<V | NullOf<ValueIn<U>>> { return this.op('&', other); }
  /** `|`: the bits that at least one of the whole numbers has. */
  bitOr<V extends number | null, const U extends Operand<V>>(this: Expr<V>, other: U): Expr<V | NullOf<ValueIn<U>>> { return this.op('|', other); }
  /** The bits that just one of the whole numbers has. */
  bitXor<V extends number | null, const U extends Operand<V>>(this: Expr<V>, other: U): Expr<V | NullOf<ValueIn<U>>> { return this.op('BIT_XOR', other); }
  /** `<<`: moves the bits to the left, which doubles the value each time. */
  shiftLeft<V extends number | null, const U extends number | Expr<number | null>>(this: Expr<V>, bits: U): Expr<V | NullOf<ValueIn<U>>> { return this.op('<<', bits); }
  /** `>>`: moves the bits to the right, which halves the value each time. */
  shiftRight<V extends number | null, const U extends number | Expr<number | null>>(this: Expr<V>, bits: U): Expr<V | NullOf<ValueIn<U>>> { return this.op('>>', bits); }

  // ---- text ----
  /** `||`: joins texts, or arrays. Null if one of them is null; `f.concat` leaves nulls out. */
  concat<V extends string | readonly unknown[] | null, const U extends string | number | Expr>(this: Expr<V>, other: U): Expr<V | NullOf<ValueIn<U>>> { return this.op('||', other); }
  /** `%` stands for any text and `_` for one character. */
  like<V extends string | null, const U extends string | Expr<string | null>>(this: Expr<V>, pattern: U, options: LikeOptions = {}): Expr<boolean | NullOf<V> | NullOf<ValueIn<U>>> { return this.matches(pattern, false, false, options.escape); }
  /** True where `like` is false. */
  notLike<V extends string | null, const U extends string | Expr<string | null>>(this: Expr<V>, pattern: U, options: LikeOptions = {}): Expr<boolean | NullOf<V> | NullOf<ValueIn<U>>> { return this.matches(pattern, true, false, options.escape); }
  /** `like` without regard to upper and lower case. */
  ilike<V extends string | null, const U extends string | Expr<string | null>>(this: Expr<V>, pattern: U, options: LikeOptions = {}): Expr<boolean | NullOf<V> | NullOf<ValueIn<U>>> { return this.matches(pattern, false, true, options.escape); }
  /** True where `ilike` is false. */
  notIlike<V extends string | null, const U extends string | Expr<string | null>>(this: Expr<V>, pattern: U, options: LikeOptions = {}): Expr<boolean | NullOf<V> | NullOf<ValueIn<U>>> { return this.matches(pattern, true, true, options.escape); }
  private matches(p: unknown, negated: boolean, ignoreCase: boolean, escape: string | undefined): Expr { return new Expr(new LikeExpr(this.node, toNode(p), negated, escape ?? null, ignoreCase)); }

  // ---- types ----
  /** Converts to another type and reports conversion errors to the caller. Use `tryCast` for a null fallback. */
  cast<V, const D extends DataType>(this: Expr<V>, type: D): Expr<ValueOf<D> | NullOf<V>> { return new Expr(new CastExpr(this.node, new Field('', type, true), false)); }
  /** Converts to another type with a null fallback for conversion errors. */
  tryCast<const D extends DataType>(type: D): Expr<ValueOf<D> | null> { return new Expr(new CastExpr(this.node, new Field('', type, true), true)); }
  /** A member of a struct, or the value for a key of a map. */
  field<V, const K extends MemberName<V>>(this: Expr<V>, name: K): Expr<MemberValue<V, K>> {
    return new Expr(new ScalarFnExpr(core('get_field'), [this.node, toNode(name)]));
  }

  // ---- order ----
  /** Smallest first. */
  asc({ nulls = 'last' }: SortOptions = {}): SortExpr { return new SortExpr(new SortKey(this.node, true, nulls === 'first')); }
  /** Largest first. */
  desc({ nulls = 'first' }: SortOptions = {}): SortExpr { return new SortExpr(new SortKey(this.node, false, nulls === 'first')); }

  // ---- aggregates and windows ----
  private call(what: string): AggregateExpr | WindowExpr {
    if (this.node.kind !== 'aggregate' && this.node.kind !== 'window') throw planErr(`${what} belongs to a call of an aggregate or window function, not to ${this.node}`);
    return this.node;
  }
  /** Lets an aggregate count equal values once: `f.count(o.city).distinct()`. */
  distinct(): Expr<T> { return new Expr<T>(this.call('distinct()').with({ distinct: true })); }
  /** Gives an aggregate only the rows that pass: `f.sum(o.price).filter(o.paid)`. */
  filter(condition: Expr<boolean | null>): Expr<T> { return new Expr<T>(this.call('filter()').with({ filter: condition.node })); }
  /** Order in which an aggregate such as `f.arrayAgg` or `f.firstValue` sees the rows. */
  orderBy(...keys: readonly (Expr | SortExpr)[]): Expr<T> {
    const c = this.call('orderBy()');
    if (c.kind !== 'aggregate') throw planErr('The order of a window belongs to over()');
    return new Expr<T>(c.with({ orderBy: keys.map(sortKeyOf) }));
  }
  /** Skips nulls in functions such as `f.lag` and `f.firstValue`. */
  ignoreNulls(): Expr<T> {
    const c = this.call('ignoreNulls()'), nulls: NullTreatment = 'IGNORE NULLS';
    return new Expr<T>(c.kind === 'window' ? c.with({ nullTreatment: nulls }) : new AggregateExpr(c.func, c.args, c.distinct, c.filter, c.orderBy, nulls));
  }
  /** Computes the function over a window of rows around each row, instead of once for a group. */
  over(options: WindowOptions = {}): Expr<T> {
    const c = this.call('over()'), partition = list(options.partitionBy).map((e) => e.node), keys = list<Expr | SortExpr>(options.orderBy).map(sortKeyOf), frame = frameOf(options, keys);
    if (c.kind === 'window') return new Expr<T>(c.with({ partitionBy: partition, orderBy: keys, frame }));
    const same = byName.get(c.func.name), func: WindowFunc = same === undefined ? { aggregate: c.func } : { window: same };
    if (c.orderBy.length > 0) throw planErr('The order of a window belongs to over()');
    return new Expr<T>(new WindowExpr(func, c.args, partition, keys, frame, c.filter, c.nullTreatment, c.distinct));
  }
  /** Changes the expression with a function of your own, for example `price.pipe(withTax)`. */
  pipe<R>(change: (e: this) => R): R { return change(this); }
  /** How plans print the expression. */
  toString(): string { return this.node.toString(); }
  /** `a > 5`, `a + 1` or `${a}` in JavaScript would work with the text of an expression, so it is an error. */
  [Symbol.toPrimitive](hint: string): never {
    if (hint === 'string') throw planErr(`An expression such as ${this.node} has no value to put into a text. Use f.concat(a, ' ', b), or toString() for how plans print it`);
    throw planErr(`JavaScript operators do not work on expressions such as ${this.node}. Use methods: a.gt(5), a.add(1), a.eq(b)`);
  }
  [inspect](): string { return `Expr ${this.node}`; }
}

/** The key for something to sort by. */
export function sortKeyOf(k: Expr | SortExpr): SortKey { return k instanceof SortExpr ? k.key : new SortKey(k.node); }
const isObject = (v: unknown): v is Readonly<Record<string, unknown>> => v !== null && typeof v === 'object' && !(v instanceof Date) && !(v instanceof Uint8Array) && !(v instanceof Map);
/** Whether a value is an expression or has some inside. */
export const hasExpr = (v: unknown): boolean => v instanceof Expr || v instanceof SortExpr || v instanceof CaseBuilder || (Array.isArray(v) ? v.some(hasExpr) : isObject(v) && Object.values(v).some(hasExpr));
/** Any value as a node of a logical plan. Plain values become literals. */
export function toNode(v: unknown): Node {
  if (v instanceof Expr) return v.node;
  if (v instanceof SortExpr) throw planErr('An order such as desc() can only be used to sort');
  if (v instanceof CaseBuilder) throw planErr('A when() needs otherwise() or end() after its last condition');
  if (hasExpr(v)) return Array.isArray(v) ? new ScalarFnExpr(makeArray, v.map(toNode)) : new ScalarFnExpr(core('named_struct'), Object.entries(v as object).flatMap(([k, x]) => [literal(k), toNode(x)]));
  return literalNode(v);
}
export function literalNode(v: unknown, type?: DataType, what = 'A literal'): LiteralExpr {
  if (v === undefined) throw planErr('undefined is not a value for a query. Use null for a missing value');
  if (type !== undefined) return new LiteralExpr(Scalar.fromVector(encode(type, [v], what), 0));
  if (v === null || typeof v !== 'object' || v instanceof Date || v instanceof Uint8Array) {
    if (typeof v === 'function' || typeof v === 'symbol') throw planErr(`A ${typeof v} is not a value for a query`);
    if (v instanceof Date && Number.isNaN(v.getTime())) throw planErr('An invalid Date is not a value for a query');
    return literal(v as string);
  }
  if ('then' in v) throw planErr('A promise is not a value for a query. Await it first');
  return new LiteralExpr(Scalar.fromVector(encode(inferType([v], 'literal'), [v], 'A literal'), 0));
}

/**
 * A column by name: `col('price')`, or `col('price', 'orders')` if several tables have it. Capital letters matter. If no column has
 * the name and there is a dot in it, what comes before the dot is the table: `col('orders.id')`. The callbacks of a frame give the
 * same with types: `df.filter((r) => r.price.gt(5))`.
 */
export const col = <T = any>(name: string, table?: string): Expr<T> => new Expr<T>(new ColumnExpr(table === undefined ? null : TableRef.parse(table), name));
/** A constant. Plain values can be used in place of expressions almost everywhere, so this is only needed to start an expression or to choose a type. */
export function lit<const D extends DataType>(value: Literal | Date, type: D): Expr<ValueOf<D>>;
export function lit<V extends Literal>(value: V): Expr<ValueIn<V>>;
export function lit(value: unknown, type?: DataType): Expr { return new Expr(literalNode(value, type)); }
/** A span of time, such as `interval('1 month 2 days')`. Add it to a date or timestamp. */
export const interval = (text: string): Expr<Interval> => new Expr(new LiteralExpr(new Scalar(DataType.Interval('MonthDayNano'), parseInterval(text, 'Second'))));

/** CASE: the value of the first condition that is true. Made by `when`. */
export class CaseBuilder<out T> {
  declare readonly value: Typed<T>;
  private readonly pairs: readonly (readonly [when: Node, then: Node])[];
  constructor(pairs: readonly (readonly [Node, Node])[]) { this.pairs = pairs; }
  when<const V extends Literal | Expr>(condition: Expr<boolean | null>, value: V): CaseBuilder<T | ValueIn<V>> { return new CaseBuilder([...this.pairs, [condition.node, toNode(value)]]); }
  /** The value when no condition is true. */
  otherwise<const V extends Literal | Expr>(value: V): Expr<T | ValueIn<V>> { return new Expr(new CaseExpr(null, this.pairs, toNode(value))); }
  /** Ends without another value: null when no condition is true. */
  end(): Expr<T | null> { return new Expr(new CaseExpr(null, this.pairs, null)); }
}
/** `when(o.age.lt(18), 'child').otherwise('adult')` */
export const when = <const V extends Literal | Expr>(condition: Expr<boolean | null>, value: V): CaseBuilder<ValueIn<V>> => new CaseBuilder([[condition.node, toNode(value)]]);
/** Conditions for `and` and `or`. Those that are `undefined` are left out. */
export type Conditions = readonly (Expr<boolean | null> | undefined)[];
/** Combines conditions two by two, so that thousands of them do not make a deep expression. */
function combined(op: 'AND' | 'OR', conditions: Conditions): Expr<boolean | null> {
  let all = conditions.filter((c) => c !== undefined).map(toNode);
  if (all.length === 0) return lit(op === 'AND');
  while (all.length > 1) all = all.flatMap((c, i) => (i % 2 === 1 ? [] : [i + 1 < all.length ? new BinaryExpr(c, op, all[i + 1]!) : c]));
  return new Expr(all[0]!);
}
/**
 * All of these conditions, for a list that is made at run time: `and(o.paid, city === undefined ? undefined : o.city.eq(city))`.
 * Conditions that are `undefined` are left out. Without any, it is true.
 */
export const and = (...conditions: Conditions): Expr<boolean | null> => combined('AND', conditions);
/** At least one of these conditions: `or(...words.map((w) => o.note.like(`%${w}%`)))`. Those that are `undefined` are left out. Without any, it is false. */
export const or = (...conditions: Conditions): Expr<boolean | null> => combined('OR', conditions);
/** Whether a query has any rows. */
export const exists = (query: Subquery): Expr<boolean> => new Expr(new ExistsExpr(new SubqueryPlan(planOf(query)), false));
/** The type of the columns of a query, all together. */
type InColumns<Q> = Q extends { readonly rowType: Typed<infer T> } ? (string extends keyof T ? any : T[keyof T]) : any;
/** The only value of a query that gives one row with one column. Null if it gives no row. */
export function scalarSubquery<const Q extends Subquery>(query: Q): Expr<InColumns<Q> | null>;
export function scalarSubquery<T>(query: Subquery): Expr<T | null>;
export function scalarSubquery(query: Subquery): Expr { return new Expr(new ScalarSubqueryExpr(new SubqueryPlan(planOf(query)))); }
/** Whether an expression contains an aggregate that is not part of a window. */
export function hasAggregate(e: Node): boolean { let found = false; walk(e, (x) => { if (x.kind === 'aggregate') found = true; return !found; }); return found; }
export { exprKey };
