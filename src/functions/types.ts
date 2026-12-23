import type { DataType, Field } from '../arrow/datatype.ts';
import type { Datum, Scalar, Vector } from '../arrow/vector.ts';
import type { SortOptions } from '../arrow/sort.ts';
import type { Signature } from './signature.ts';
import type { AggregateExpr, Expr, WindowExpr } from '../logical/expr.ts';

/** What a function may read from the session it runs in. */
export interface FunctionSession {
  /** When the query started, in nanoseconds since the epoch. Every call in a query sees the same instant. */
  readonly now: bigint;
  /** `datafusion.execution.time_zone`, or null when unset. */
  readonly timeZone: string | null;
  /** Any other session setting. */
  get(key: string): string | null;
}

/** What is known about a call before it runs. `scalars[i]` is the argument's value when it is a literal. */
export interface ReturnArgs { readonly fields: readonly Field[]; readonly types: readonly DataType[]; readonly scalars: readonly (Scalar | null)[] }

export interface CallContext {
  /** Number of rows. Arguments that are vectors have this length, and so must a returned vector. */
  readonly n: number;
  readonly returnField: Field;
  readonly returnType: DataType;
  readonly argFields: readonly Field[];
  readonly session: FunctionSession;
}

/** A function of one row, called on whole columns at a time. */
export interface ScalarFunction {
  readonly name: string;
  readonly aliases?: readonly string[];
  readonly signature: Signature;
  /** For signatures declared `userDefined`: the types the arguments must be cast to. */
  coerceTypes?(types: readonly DataType[]): DataType[];
  /** Type of the result, given the coerced arguments. */
  returnType(args: ReturnArgs): DataType;
  /** Overrides name-independent parts of the result field (nullability, metadata). The default is a nullable field of `returnType`. */
  returnField?(args: ReturnArgs): Field;
  /**
   * Computes the result. Arguments already have the coerced types. When every argument is a Scalar, return a Scalar;
   * otherwise a Vector of `ctx.n` rows (a Scalar is accepted and stands for every row).
   */
  invoke(args: readonly Datum[], ctx: CallContext): Datum;
  /** Rewrites a call at planning time, for example `coalesce` into CASE. Return null to keep the call. */
  simplify?(args: readonly Expr[], info: SimplifyInfo): Expr | null;
  /** Set when arguments must not be evaluated eagerly for every row (CASE-like functions). */
  readonly shortCircuits?: boolean;
  /** Name of the result column, when it is not `name(arg,arg)`. */
  schemaName?(args: readonly Expr[]): string;
  readonly doc?: FunctionDoc;
}
export interface SimplifyInfo { readonly session: FunctionSession; typeOf(e: Expr): DataType; nullable(e: Expr): boolean }
export interface FunctionDoc { readonly description: string; readonly syntax: string; readonly example?: string; readonly section?: string }

/** The lambda argument of a higher-order function. */
export interface LambdaArg {
  readonly lambda: true;
  readonly paramCount: number;
  /**
   * Runs the body over `n` elements. `params` are the element-level columns, in the order of the lambda's parameters;
   * `rows[i]` is the outer row that element `i` came from (used for columns the body captures).
   */
  evaluate(params: readonly Vector[], n: number, rows: Int32Array): Datum;
}
export type FieldOrLambda = { readonly field: Field } | { /** What the body returns. */ readonly lambda: Field };
export interface HigherOrderFunction {
  readonly name: string;
  readonly aliases?: readonly string[];
  readonly volatility?: 'immutable' | 'stable' | 'volatile';
  /** Which positions take a value and which take a lambda. */
  readonly args: readonly ('value' | 'lambda')[];
  /** The types the value arguments must be cast to. */
  coerceValueTypes(types: readonly DataType[]): DataType[];
  /** Fields the parameters of each lambda can bind, one list per lambda, in order. A lambda may use fewer. */
  lambdaParameters(values: readonly Field[], step: number, lambdaReturns: readonly (Field | null)[]): Field[][];
  /** Later rounds may cast value arguments again once the lambdas' types are known. */
  coerceForLambdas?(args: readonly FieldOrLambda[]): DataType[] | null;
  returnField(args: readonly FieldOrLambda[], scalars: readonly (Scalar | null)[]): Field;
  invoke(args: readonly (Datum | LambdaArg)[], ctx: CallContext): Datum;
  readonly doc?: FunctionDoc;
}

export interface AggregateArgs {
  readonly argFields: readonly Field[];
  readonly argTypes: readonly DataType[];
  /** Values of arguments that are literals, such as the fraction of a percentile. */
  readonly scalars: readonly (Scalar | null)[];
  readonly returnField: Field;
  readonly distinct: boolean;
  readonly ignoreNulls: boolean;
  /** ORDER BY inside the call. Rows reach an order-sensitive accumulator already sorted this way within each group. */
  readonly orderBy: readonly SortOptions[];
  readonly orderByTypes: readonly DataType[];
  readonly session: FunctionSession;
}
/** Keeps the running state of an aggregate for every group. */
export interface Accumulator {
  /**
   * Adds rows: row `i` belongs to group `groups[i]`. Group numbers are below `numGroups`, which only grows between calls.
   * Nulls are not removed. Filtered-out rows never arrive.
   */
  update(args: readonly Vector[], groups: Int32Array, numGroups: number, orderBy?: readonly Vector[]): void;
  /** Takes rows out again. Implement it when that is cheap; sliding windows are then much faster. */
  retract?(args: readonly Vector[], groups: Int32Array, numGroups: number): void;
  /** One result per group. Must not change the state: windows call it repeatedly. */
  evaluate(numGroups: number): Vector;
  /** Intermediate state, one row per group, for two-phase aggregation. */
  state?(numGroups: number): Vector[];
  /** Merges rows of intermediate state produced by `state`. */
  merge?(state: readonly Vector[], groups: Int32Array, numGroups: number): void;
  /** Bytes held, roughly. */
  byteSize?(): number;
}
export interface AggregateFunction {
  readonly name: string;
  readonly aliases?: readonly string[];
  readonly signature: Signature;
  coerceTypes?(types: readonly DataType[]): DataType[];
  returnType(args: readonly DataType[]): DataType;
  /** The default is a nullable field of `returnType`. */
  returnField?(args: readonly Field[]): Field;
  create(args: AggregateArgs): Accumulator;
  /** Types of the columns `state` returns. */
  stateTypes?(args: AggregateArgs): DataType[];
  /** The result depends on the order rows arrive in (array_agg, first_value). */
  readonly orderSensitive?: boolean;
  /** DISTINCT changes nothing (min, max, bit_and). */
  readonly ignoresDistinct?: boolean;
  /** Written as `f(x) WITHIN GROUP (ORDER BY y)`; the ordered expression is passed as the first argument. */
  readonly withinGroup?: boolean;
  /** Whether IGNORE NULLS / RESPECT NULLS is allowed. */
  readonly nullTreatment?: boolean;
  /** Value for no input rows, when not null (count gives 0). */
  emptyValue?(returnType: DataType): Scalar;
  /** Name of the result column, when it is not the usual `name(args)`. */
  schemaName?(e: AggregateExpr): string;
  windowSchemaName?(e: WindowExpr): string;
  /** Rewrites a call at planning time. Return null to keep it. */
  simplify?(e: AggregateExpr, info: SimplifyInfo): Expr | null;
  readonly doc?: FunctionDoc;
}

export interface WindowArgs {
  readonly argFields: readonly Field[];
  readonly scalars: readonly (Scalar | null)[];
  readonly returnField: Field;
  readonly ignoreNulls: boolean;
}
export interface WindowPartition {
  readonly n: number;
  readonly args: readonly Vector[];
  /** Start of each row's peer group, and its end (exclusive). */
  readonly peerStart: Int32Array;
  readonly peerEnd: Int32Array;
  /** Frame bounds per row, end exclusive. Computed on first use. */
  frame(): { start: Int32Array; end: Int32Array };
}
export interface WindowFunction {
  readonly name: string;
  readonly aliases?: readonly string[];
  readonly signature: Signature;
  coerceTypes?(types: readonly DataType[]): DataType[];
  returnField(args: readonly Field[], name: string): Field;
  /** Results for one partition whose rows are already in window order. */
  evaluate(p: WindowPartition, args: WindowArgs): Vector;
  readonly nullTreatment?: boolean;
  readonly doc?: FunctionDoc;
}

