import type { DataType, Field } from '../arrow/datatype.ts';
import type { Datum, Scalar, Vector } from '../arrow/vector.ts';
import type { SortOptions } from '../arrow/sort.ts';
import type { FunctionOrder } from '../physical/order.ts';
import type { Signature } from './signature.ts';
import type { Operator } from '../arrow/coercion.ts';
import type { AggregateExpr, Expr, LiteralExpr, WindowExpr } from '../logical/expr.ts';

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

/** What a scalar function learns about a call besides its arguments. */
export interface CallContext {
  /** Number of rows. Arguments that are vectors have this length, and so must a returned vector. */
  readonly n: number;
  readonly returnField: Field;
  readonly returnType: DataType;
  readonly argFields: readonly Field[];
  readonly session: FunctionSession;
  /** For `invokeAsync`: aborted when the query is aborted or ends early, so that the results are not needed any more. */
  readonly signal?: AbortSignal;
}

/**
 * Where an expression should be computed: a literal, a column, a cheap value that shrinks the data and belongs next to
 * the scan (`leaf`, such as one field of a struct), or anything else, which stays where it is written.
 */
export type Placement = 'literal' | 'column' | 'leaf' | 'keep';

/** A function of one row, called on whole columns at a time. */
export interface ScalarFunction {
  readonly name: string;
  readonly aliases?: readonly string[];
  readonly signature: Signature;
  /** For functions of the program: arguments may have any type that turns into the wanted one, such as whole numbers of any size. */
  readonly lenient?: boolean;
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
  /** For functions whose results have to be awaited, such as calls to a service. The engine then uses this instead of `invoke`. */
  invokeAsync?(args: readonly Datum[], ctx: CallContext): Promise<Datum>;
  /** Rewrites a call at planning time, for example `coalesce` into CASE. Return null to keep the call. */
  simplify?(args: readonly Expr[], info: SimplifyInfo): Expr | null;
  /** The values of an argument for which a call gives exactly `constant`, if they are one range. */
  preimage?(args: readonly Expr[], constant: Expr, info: SimplifyInfo): Preimage | null;
  /** Whether planning should not compute a call with these constants: it is costly, or `simplify` gives something that says more. */
  keepCall?(args: readonly Scalar[]): boolean;
  /** Set when arguments must not be evaluated eagerly for every row (CASE-like functions). `afterFirst` still evaluates the first one. */
  readonly shortCircuits?: boolean | 'afterFirst';
  /** What is known about the order and range of the results. */
  readonly ordering?: FunctionOrder;
  /** The result is null whenever an argument is null. */
  readonly strict?: boolean;
  /** Name of the result column, when it is not `name(arg,arg)`. */
  schemaName?(args: readonly Expr[]): string;
  /** Where a call should be computed, given the same about its arguments. The default is `keep`. */
  placement?(args: readonly Placement[]): Placement;
  /**
   * For functions that build structs: which argument each field holds. An argument that is not a literal is null in
   * `scalars`. Null when the fields are not known.
   */
  structFields?(scalars: readonly (Scalar | null)[]): readonly { readonly name: string; readonly arg: number }[] | null;
  readonly doc?: FunctionDoc;
}
/** Functions that some syntax calls instead of the built-in ones. */
export interface SyntaxFunctions { readonly extract?: ScalarFunction | undefined; readonly substring?: ScalarFunction | undefined }
/** Values of an argument from `lower` up to but not including `upper`. */
export interface Preimage { readonly arg: Expr; readonly lower: Scalar; readonly upper: Scalar }
export interface SimplifyInfo { readonly session: FunctionSession; /** Set when `now()` must stay a call. */ readonly keepNow?: boolean; field?(e: Expr): Field; typeOf(e: Expr): DataType; nullable(e: Expr): boolean }
/** What `SHOW FUNCTIONS` says about a function. */
export interface FunctionDoc {
  readonly description: string; readonly syntax: string; readonly example?: string; readonly section?: string;
  /** Names of the arguments, where the syntax line does not give them. */
  readonly args?: readonly string[];
}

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
/** A function with lambdas among its arguments, such as `array_transform`. */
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

/** What an aggregate function learns about a call. */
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
  /** There is a GROUP BY. Some functions treat ties or bad arguments a little differently then. */
  readonly grouped?: boolean;
  /** Rows given to `update` are known to arrive in ORDER BY order, within each group. */
  readonly presorted?: boolean;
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
  /** Bytes that DataFusion's implementation takes for the same groups. This decides when a memory limit is reached. */
  byteSize?(): number;
}
/** An aggregate function: how it computes its result over many groups at a time, and how partial results are put together. */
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
  /** Only that many rows of each group matter: the first ones, or the last if negative. */
  readonly rowsNeeded?: (args: AggregateArgs) => number;
  /** DISTINCT changes nothing (min, max, bit_and). */
  readonly ignoresDistinct?: boolean;
  /** DISTINCT is not implemented (stddev, corr, nth_value). */
  readonly rejectsDistinct?: boolean;
  /** Window frames whose start moves are an error. */
  readonly rejectsSliding?: boolean;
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
  /** Rewrites a call on `arg op constant` so that it aggregates `arg` alone, which other calls also do. Return null to keep it. */
  splitConstant?(e: AggregateExpr, arg: Expr, op: Operator, constant: LiteralExpr): Expr | null;
  readonly doc?: FunctionDoc;
}

/** What a window function learns about a call. */
export interface WindowArgs {
  readonly argFields: readonly Field[];
  readonly scalars: readonly (Scalar | null)[];
  readonly returnField: Field;
  readonly ignoreNulls: boolean;
  /** Rows arrive in the opposite of the order that was asked for. */
  readonly reversed: boolean;
}
/** One partition whose rows are all there, in window order. */
export interface WindowPartition {
  readonly n: number;
  readonly args: readonly Vector[];
  /** Start of each row's peer group, and its end (exclusive). */
  readonly peerStart: Int32Array;
  readonly peerEnd: Int32Array;
  /** Frame bounds per row, end exclusive. Computed on first use. */
  frame(): { start: Int32Array; end: Int32Array };
}
/**
 * Consecutive rows, by partition and then in window order. Rows that nothing needs any more are dropped from the front,
 * so that positions of earlier rows can be negative. Arrays have one entry per row.
 */
export interface WindowRows {
  readonly n: number;
  readonly args: readonly Vector[];
  /** Rows before this one belong to partitions that are complete. */
  readonly closed: number;
  /** Where each row's partition starts and ends (exclusive). The end is `n` as long as more rows can follow. */
  readonly partStart: Int32Array;
  readonly partEnd: Int32Array;
  /** The same for its peers. */
  readonly peerStart: Int32Array;
  readonly peerEnd: Int32Array;
  /** Number of peer groups before the row's own in its partition. */
  readonly peerIndex: Int32Array;
  /** Bounds of each row's frame. Known for the rows that are being answered. */
  readonly frameStart: Int32Array;
  readonly frameEnd: Int32Array;
  /** Every frame starts with its partition. */
  readonly anchored: boolean;
}
/** Answers rows as they come. Whatever it remembers must follow `shift`. */
export interface WindowEvaluator {
  /** Results of rows `from` to `to` (exclusive), which follow those of the call before. */
  evaluate(rows: WindowRows, from: number, to: number): Vector;
  /** Rows before this one can be answered now. All of them if it is left out. */
  ready?(rows: WindowRows): number;
  /** First row still needed after the rows before `next` were answered, besides the frames of later rows. The default is `next`. */
  needs?(rows: WindowRows, next: number): number;
  /** The first `count` rows were dropped. */
  shift?(count: number): void;
}
/** A window function: how it computes its result for each row of a partition. */
export interface WindowFunction {
  readonly name: string;
  readonly aliases?: readonly string[];
  readonly signature: Signature;
  coerceTypes?(types: readonly DataType[]): DataType[];
  returnField(args: readonly Field[], name: string): Field;
  /** Checks constant arguments and returns what computes the results. `perPartition` is the simple way to write one. */
  create(args: WindowArgs): WindowEvaluator;
  /** Can answer rows before their partition is complete. */
  readonly streams?: boolean;
  /** The results depend on the frame. */
  readonly usesFrame?: boolean;
  /** False if it makes no difference which rows are peers. The values of ORDER BY are then not even computed. */
  readonly usesPeers?: boolean;
  /** Results never go down within a partition. */
  readonly rises?: boolean;
  /** The function that gives the same results for rows in opposite order when `reversed` is set. */
  reverse?(): WindowFunction;
  /** How many rows after the current one it can look at, or null if there is no such number. Null is the default. */
  lookahead?(scalars: readonly (Scalar | null)[]): number | null;
  readonly nullTreatment?: boolean;
  readonly doc?: FunctionDoc;
}

