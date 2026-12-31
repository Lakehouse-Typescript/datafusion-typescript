/* Functions of your own, for SQL and for DataFrames. */
import { DataType, Field, type ValueOf } from '../arrow/datatype.ts';
import { type Datum, Scalar, Vector, toVector } from '../arrow/vector.ts';
import type { TableProvider } from '../catalog/provider.ts';
import { type Volatility, sig, signature } from '../functions/signature.ts';
import type { TableFunction } from '../functions/registry.ts';
import type { Accumulator, AggregateFunction, FunctionDoc, FunctionSession, ScalarFunction, WindowFunction, WindowPartition } from '../functions/types.ts';
import { perPartition } from '../functions/window.ts';
import { AggregateExpr, type Expr as Node, ScalarFnExpr, WindowExpr } from '../logical/expr.ts';
import { DataFusionError, planErr } from '../util/errors.ts';
import { Expr, type Operand, hasExpr, literalNode, toNode } from './expr.ts';
import { encode, vectorValues } from './rows.ts';
import type { RowOptions, RowsAs } from './types.ts';

type Types = readonly DataType[];
/** What functions get for arguments of these types. */
type Values<A extends Types, O = {}, N = null> = { -readonly [I in keyof A]: RowsAs<{ v: ValueOf<A[I]> }, O>['v'] | N };
/** What a function may return for a type. */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Result<R extends DataType> = (unknown extends ValueOf<R> ? any : ValueOf<R> extends number ? number | bigint : ValueOf<R> extends readonly (infer E)[] ? ArrayLike<E> : ValueOf<R>) | null | undefined;
/** Row options, one by one: only so does the compiler see them before it looks at the function. */
type Shown<I extends RowOptions['integers'], D extends RowOptions['decimals'], X extends RowOptions['dates']> = { readonly integers: I; readonly decimals: D; readonly dates: X };
type Shows<I extends RowOptions['integers'], D extends RowOptions['decimals'], X extends RowOptions['dates']> = { readonly integers?: I; readonly decimals?: D; readonly dates?: X };
type Operands<A extends Types> = { readonly [I in keyof A]: Operand<ValueOf<A[I]>> | null };

/** What all kinds of functions have. */
export interface FunctionInfo<A extends Types, R extends DataType> {
  /** Name in SQL. It should be in lower case, since SQL reads names without quotes that way. */
  readonly name: string;
  readonly aliases?: readonly string[] | undefined;
  /** Types of the arguments. Others are converted if that loses nothing: whole numbers of any size, text for a date. A number too large for its type is an error. */
  readonly args: A;
  /** Names of the arguments, for calls such as `f(width => 3)`. */
  readonly argNames?: readonly string[] | undefined;
  readonly returns: R;
  readonly description?: string | undefined;
}
/** A function that can be called on expressions, and registered to be used in SQL. */
export interface UserFunction<A extends Types, R extends DataType, F> {
  (...args: Operands<A>): Expr<ValueOf<R> | null>;
  /** The function as the engine calls it. */
  readonly definition: F;
}

function documented(i: FunctionInfo<Types, DataType>): { readonly doc?: FunctionDoc } {
  return i.description === undefined ? {} : { doc: { description: i.description, syntax: `${i.name}(${(i.argNames ?? i.args.map((_, k) => `arg${k + 1}`)).join(', ')})` } };
}
function common(i: FunctionInfo<Types, DataType>, volatility: Volatility): Pick<ScalarFunction, 'name' | 'aliases' | 'signature' | 'lenient' | 'doc'> {
  if (i.name === '') throw planErr('A function needs a name');
  if (i.argNames !== undefined && i.argNames.length !== i.args.length) throw planErr(`${i.name} has ${i.args.length} arguments but ${i.argNames.length} names for them`);
  return { name: i.name, aliases: i.aliases ?? [], signature: signature(i.args.length === 0 ? sig.nullary : sig.exact(...i.args), volatility, i.argNames), lenient: true, ...documented(i) };
}
/** Says in which function an error happened. */
function failed(name: string, e: unknown): unknown { return e instanceof DataFusionError ? e : new DataFusionError('EXTERNAL', `The function ${name} failed: ${e instanceof Error ? e.message : String(e)}`, { cause: e }); }
const callable = <A extends Types, R extends DataType, F extends { readonly name: string }>(definition: F, types: Types, make: (args: readonly Node[]) => Expr): UserFunction<A, R, F> => {
  // Plain values get the type of their argument, so 1.5 can go where a Float32 or a Decimal is wanted, and text where a date is.
  const f = (...args: readonly unknown[]): Expr => make(args.map((a, i) => (types[i] === undefined || hasExpr(a) ? toNode(a) : literalNode(a, types[i], `Argument ${i + 1} of ${definition.name}`))));
  Object.defineProperty(f, 'name', { value: definition.name, configurable: true });
  return Object.assign(f, { definition }) as unknown as UserFunction<A, R, F>;
};
const scalarCall = <A extends Types, R extends DataType>(d: ScalarFunction, types: Types): UserFunction<A, R, ScalarFunction> => callable(d, types, (args) => new Expr(new ScalarFnExpr(d, args)));
/** The rows in which every argument has a value. */
function complete(vs: readonly Vector[], n: number): Uint8Array | null {
  let out: Uint8Array | null = null;
  for (const v of vs) if (v.nullCount > 0) { out ??= new Uint8Array(n).fill(1); for (let i = 0; i < n; i++) if (v.isNull(i)) out[i] = 0; }
  return out;
}
// Only repeatable functions can share one result across rows with constant arguments.
function over(args: readonly Datum[], n: number, type: DataType, volatility: Volatility, run: (vs: readonly Vector[], n: number) => Vector): Datum {
  if (volatility === 'volatile' || args.length === 0 || !args.every((a) => a instanceof Scalar)) {
    return run(args.map((a) => toVector(a, n)), n);
  }
  return new Scalar(type, run(args.map((a) => toVector(a, 1)), 1).get(0));
}

/** Defines a function of single rows, for `udf`. */
export interface UdfOptions<A extends Types, R extends DataType, N extends boolean = false, O = {}> extends FunctionInfo<A, R>, RowOptions {
  /** Enable to pass null arguments to `run`. By default, a null argument returns null directly. */
  readonly nulls?: N | undefined;
  /**
   * `immutable` (the default): equal arguments always give equal results, so calls can be computed early or left out.
   * `stable`: that is so within a query. A `volatile` function runs for each row even when all arguments are constants.
   */
  readonly volatility?: Volatility | undefined;
  /** Computes the result of one row. */
  readonly run: (...args: Values<A, O, N extends true ? null : never>) => Result<R>;
}
/**
 * A function of one row.
 *
 * ```ts
 * const initials = udf({ name: 'initials', args: [DataType.Utf8], returns: DataType.Utf8, run: (s) => s.split(' ').map((w) => w[0]).join('') });
 * df.select((p) => ({ short: initials(p.name) }));
 * ctx.register(initials); // then in SQL: SELECT initials(name) FROM people
 * ```
 */
export function udf<const A extends Types, const R extends DataType, const N extends boolean = false, const I extends RowOptions['integers'] = undefined, const D extends RowOptions['decimals'] = undefined, const X extends RowOptions['dates'] = undefined>(options: UdfOptions<A, R, N, Shown<I, D, X>> & Shows<I, D, X>): UserFunction<A, R, ScalarFunction> {
  const { returns, name, nulls = false, volatility = 'immutable' } = options, run = options.run as (...args: unknown[]) => unknown;
  return scalarCall({
    ...common(options, volatility), strict: !nulls, returnType: () => returns,
    invoke: (args, ctx) => over(args, ctx.n, returns, volatility, (vs, n) => {
      const cols = vs.map((v) => vectorValues(v, options, name)), live = nulls ? null : complete(vs, n), out: unknown[] = new Array(n);
      try {
        const [a, b] = cols;
        if (live === null && cols.length === 1) for (let i = 0; i < n; i++) out[i] = run(a![i]);
        else if (live === null && cols.length === 2) for (let i = 0; i < n; i++) out[i] = run(a![i], b![i]);
        else for (let i = 0; i < n; i++) out[i] = live !== null && live[i] === 0 ? null : run(...cols.map((c) => c[i]));
      } catch (e) { throw failed(name, e); }
      return encode(returns, out, name);
    }),
  }, options.args);
}
/** What a function that is awaited gets after its arguments. */
export interface AsyncCallInfo { readonly signal: AbortSignal }
/** Defines a function that is awaited, for `asyncUdf`. */
export interface AsyncUdfOptions<A extends Types, R extends DataType, N extends boolean = false, O = {}> extends Omit<UdfOptions<A, R, N, O>, 'run' | 'volatility'> {
  /**
   * `volatile` runs every call by default. With `stable`, the planner can reuse equal calls within a query and run independent
   * filters first. Use `immutable` for results that stay constant for the same arguments across queries.
   */
  readonly volatility?: Volatility | undefined;
  /** Computes one result per row. Pass the trailing cancellation signal to downstream work, as in `run: (id, { signal }) => fetch(url(id), { signal })`. */
  readonly run: (...args: [...Values<A, O, N extends true ? null : never>, call: AsyncCallInfo]) => PromiseLike<Result<R>>;
  /** Most calls at a time. The default is 16. */
  readonly concurrency?: number | undefined;
}
/** A function of one row that has to be awaited, such as a call to a service. */
export function asyncUdf<const A extends Types, const R extends DataType, const N extends boolean = false, const I extends RowOptions['integers'] = undefined, const D extends RowOptions['decimals'] = undefined, const X extends RowOptions['dates'] = undefined>(options: AsyncUdfOptions<A, R, N, Shown<I, D, X>> & Shows<I, D, X>): UserFunction<A, R, ScalarFunction> {
  const { returns, name, nulls = false, concurrency = 16 } = options, run = options.run as (...args: unknown[]) => PromiseLike<unknown>;
  if (!Number.isInteger(concurrency) || concurrency < 1) throw planErr(`The concurrency of ${name} must be a whole number of at least 1, not ${concurrency}`);
  return scalarCall({
    ...common(options, options.volatility ?? 'volatile'), returnType: () => returns,
    invoke: () => { throw planErr(`${name} has to be awaited, which is not possible here`); },
    async invokeAsync(args, ctx) {
      const vs = args.map((a) => toVector(a, ctx.n)), cols = vs.map((v) => vectorValues(v, options, name)), live = nulls ? null : complete(vs, ctx.n), out: unknown[] = new Array(ctx.n).fill(null);
      const failure = new AbortController(), signal = ctx.signal === undefined ? failure.signal : AbortSignal.any([ctx.signal, failure.signal]), call: AsyncCallInfo = { signal };
      let next = 0;
      const work = async (): Promise<void> => { while (next < ctx.n && !signal.aborted) { const i = next++; if (live === null || live[i] === 1) out[i] = await run(...cols.map((c) => c[i]), call); } };
      try { await Promise.all(Array.from({ length: Math.min(concurrency, ctx.n) }, work)); } catch (e) {
        if (signal.aborted) throw e;
        const why = failed(name, e);
        failure.abort(why);
        throw why;
      }
      return encode(returns, out, name);
    },
  }, options.args);
}
/** Defines a function of whole columns, for `columnUdf`. */
export interface ColumnUdfOptions<A extends Types, R extends DataType> extends FunctionInfo<A, R> {
  /** A `volatile` function receives the full batch even when all arguments are constants. */
  readonly volatility?: Volatility | undefined;
  /**
   * Computes the results of `rows` rows from whole columns: a column of the type `returns`, or its values. `column.data` has the values
   * as they are stored: 250 for the decimal 2.50, days since 1970 for a date. `column.isNull(i)` tells which are null.
   */
  readonly run: (columns: { readonly [I in keyof A]: Vector }, rows: number) => Vector | ArrayLike<Result<R>>;
}
/** A function that gets whole columns. This is the fastest kind, and has to take care of nulls itself. */
export function columnUdf<const A extends Types, const R extends DataType>(options: ColumnUdfOptions<A, R>): UserFunction<A, R, ScalarFunction> {
  const { returns, name, volatility = 'immutable' } = options, run = options.run as (columns: readonly Vector[], rows: number) => Vector | ArrayLike<unknown>;
  return scalarCall({
    ...common(options, volatility), returnType: () => returns,
    invoke: (args, ctx) => over(args, ctx.n, returns, volatility, (vs, n) => {
      let r: Vector | ArrayLike<unknown>;
      try { r = run(vs.map((v) => v.plain()), n); } catch (e) { throw failed(name, e); }
      if (r.length !== n) throw failed(name, new Error(`it returned ${r.length} values for ${n} rows`));
      return r instanceof Vector ? r : encode(returns, r, name);
    }),
  }, options.args);
}

/** Defines an aggregate function, for `udaf`. `S` is the state it keeps for each group. */
export interface UdafOptions<A extends Types, R extends DataType, S, O = {}> extends FunctionInfo<A, R>, RowOptions {
  /** The state of a group before its first row. */
  readonly init: () => S;
  /** Adds a row. Return the new state, or change the one given and return nothing. Rows with a null are left out, unless `nulls` is set. */
  readonly update: (state: S, ...args: Values<A, O, never>) => S | void;
  /** The result of a group. The state must not change, since windows ask for the result again after adding more rows. */
  readonly result: (state: S) => Result<R>;
  /** Call `update` for nulls too. */
  readonly nulls?: boolean | undefined;
  /**
   * Type of the state, if a column can hold it. Together with `merge`, partitions can then compute states of their own
   * that are put together at the end. Without them, the engine sends all rows of a group to one place.
   */
  readonly state?: DataType | undefined;
  /** Adds the rows that went into another state. */
  readonly merge?: ((state: S, other: S) => S | void) | undefined;
}
/**
 * A function of many rows, such as `sum`. It can be called with GROUP BY and as a window function.
 *
 * ```ts
 * const product = udaf({ name: 'product', args: [DataType.Float64], returns: DataType.Float64, init: () => 1, update: (p, x) => p * x, result: (p) => p });
 * ```
 */
export function udaf<const A extends Types, const R extends DataType, S, const I extends RowOptions['integers'] = undefined, const D extends RowOptions['decimals'] = undefined, const X extends RowOptions['dates'] = undefined>(options: UdafOptions<A, R, S, Shown<I, D, X>> & Shows<I, D, X>): UserFunction<A, R, AggregateFunction> {
  const { name, returns, init, result, nulls = false, state, merge } = options, update = options.update as (state: S, ...args: unknown[]) => S | void;
  if ((state === undefined) !== (merge === undefined)) throw planErr(`${name} needs both state and merge, or neither`);
  const create = (): Accumulator => {
    const states: S[] = [], upTo = (n: number): void => { while (states.length < n) states.push(init()); };
    const values = (n: number, f: (s: S) => unknown): unknown[] => Array.from({ length: n }, (_, g) => f(states[g]!));
    return {
      update(args, groups, numGroups) {
        upTo(numGroups);
        const n = args[0]?.length ?? groups.length, cols = args.map((v) => vectorValues(v, options, name)), live = nulls ? null : complete(args, n);
        try { for (let i = 0; i < n; i++) if (live === null || live[i] === 1) { const g = groups[i]!, next = update(states[g]!, ...cols.map((c) => c[i])); if (next !== undefined) states[g] = next as S; } } catch (e) { throw failed(name, e); }
      },
      evaluate(numGroups) { upTo(numGroups); try { return encode(returns, values(numGroups, result), name); } catch (e) { throw failed(name, e); } },
      ...(state !== undefined && merge !== undefined && {
        state: (numGroups: number) => { upTo(numGroups); return [encode(state, values(numGroups, (s) => s), name)]; },
        merge(columns: readonly Vector[], groups: Int32Array, numGroups: number) {
          upTo(numGroups);
          const others = vectorValues(columns[0]!, options, name);
          try { others.forEach((o, i) => { const g = groups[i]!, next = merge(states[g]!, o as S); if (next !== undefined) states[g] = next as S; }); } catch (e) { throw failed(name, e); }
        },
      }),
    };
  };
  const definition: AggregateFunction = { ...common(options, 'immutable'), returnType: () => returns, create, ...(state !== undefined && { stateTypes: () => [state] }) };
  return callable(definition, options.args, (args) => new Expr(new AggregateExpr(definition, args)));
}

/** The rows a window function sees: one partition, in the order of the window. */
export interface WindowRowsOf<A extends Types, O = {}> {
  readonly rows: number;
  /** Values of each argument. */
  readonly args: { readonly [I in keyof A]: readonly Values<A, O>[I][] };
  /** First row of the window frame of each row, and the one after its last. */
  readonly frameStart: ArrayLike<number>;
  readonly frameEnd: ArrayLike<number>;
}
/** Defines a window function, for `udwf`. */
export interface UdwfOptions<A extends Types, R extends DataType, O = {}> extends FunctionInfo<A, R>, RowOptions {
  /** Computes the results of all rows of a partition. */
  readonly run: (partition: WindowRowsOf<A, O>) => ArrayLike<Result<R>>;
}
/** A window function: one result for each row, computed from its partition. Use it with OVER, or with `.over(...)`. */
export function udwf<const A extends Types, const R extends DataType, const I extends RowOptions['integers'] = undefined, const D extends RowOptions['decimals'] = undefined, const X extends RowOptions['dates'] = undefined>(options: UdwfOptions<A, R, Shown<I, D, X>> & Shows<I, D, X>): UserFunction<A, R, WindowFunction> {
  const { name, returns } = options, run = options.run as unknown as (p: unknown) => ArrayLike<unknown>;
  const definition: WindowFunction = {
    ...common(options, 'immutable'), usesFrame: true, returnField: (_, n) => new Field(n, returns),
    create: perPartition((p: WindowPartition) => {
      const f = p.frame();
      let out: ArrayLike<unknown>;
      try { out = run({ rows: p.n, args: p.args.map((v) => vectorValues(v, options, name)), frameStart: f.start, frameEnd: f.end }); } catch (e) { throw failed(name, e); }
      if (out.length !== p.n) throw failed(name, new Error(`it returned ${out.length} values for ${p.n} rows`));
      return encode(returns, out, name);
    }),
  };
  return callable(definition, options.args, (args) => new Expr(new WindowExpr({ window: definition }, args)));
}

/** A function in FROM: `SELECT * FROM lines('a.txt')`. It gets the values of its arguments and returns a table, for example from `defineTable`. */
export function udtf(name: string, call: (args: readonly unknown[], session: FunctionSession) => TableProvider): { readonly definition: TableFunction } {
  return {
    definition: {
      name,
      call: (args, session) => call(args.map((a, i) => {
        if (a.kind !== 'literal') throw planErr(`Argument ${i + 1} of ${name} must be a constant, not ${a}`);
        return vectorValues(Vector.constant(a.value.type, a.value.value, 1), {}, name)[0];
      }), session),
    },
  };
}
/** Every kind of function that can be registered. */
export type AnyFunction = { readonly definition: ScalarFunction | AggregateFunction | WindowFunction | TableFunction };
