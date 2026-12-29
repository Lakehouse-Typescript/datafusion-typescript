// Ported from Apache DataFusion's physical-expr/aggregate.rs (Apache-2.0).
/* A call of an aggregate function within a physical plan. */
import { type DataType, Field, type Metadata, type Schema, typeEquals } from '../arrow/datatype.ts';
import { cast } from '../arrow/cast.ts';
import { Scalar, Vector } from '../arrow/vector.ts';
import { aggregateFunctions } from '../functions/aggregate/index.ts';
import { type CallShape, accumulatorFor, stateTypesFor } from '../functions/aggregate/wrap.ts';
import type { Accumulator, AggregateArgs, AggregateFunction, FunctionSession } from '../functions/types.ts';
import { DataFusionError, internalErr } from '../util/errors.ts';
import { ordering } from './equivalence.ts';
import { Column, type PhysicalExpr, PhysicalSortKey } from './expr.ts';
import { type ColumnStatistics, type Statistics, toSumType } from './statistics.ts';

/**
 * What the order of rows means to a function called with ORDER BY: nothing, a wish that a sort is added for, only a
 * faster way when it happens to be there, or a must.
 */
export type OrderSensitivity = 'insensitive' | 'soft' | 'beneficial' | 'hard';
interface Traits {
  readonly order?: OrderSensitivity;
  /** The function that gives the same result for rows in reverse. */
  readonly reverse?: 'same' | string;
  /** Names of the state columns, and which are never null. */
  readonly state?: readonly string[];
  readonly required?: number;
  /** Name of the state column that lists distinct values, and whether it can be null. */
  readonly distinct?: readonly [name: string, nullable: boolean];
  /** DISTINCT is accepted without effect. */
  readonly anyOrder?: boolean;
  /** Results only rise, or only fall, as rows are added. */
  readonly trend?: (result: DataType) => 'rises' | 'falls' | null;
  readonly fromStatistics?: (e: AggregateFunctionExpr, s: Statistics) => Scalar | null;
  /** Merging state rounds, so a result can depend on the steps it was computed in. */
  readonly rounds?: boolean;
}

const pair = ['count', 'mean1', 'mean2', 'algo_const'], digest = ['max_size', 'sum', 'count', 'max', 'min', 'centroids', 'percentile'];
const regression = ['count', 'mean_x', 'mean_y', 'm2_x', 'm2_y', 'algo_const'], variance = ['count', 'mean', 'm2'], exact = ['percentile_cont', 'percentile'], everDistinct = ['distinct_percentile_cont', true] as const;
const edge = (name: string, reverse?: string): Traits => ({ reverse, state: [name, `${name}_is_set`], anyOrder: true });
const TRAITS: Readonly<Record<string, Traits>> = {
  count: { order: 'insensitive', reverse: 'same', state: ['count'], required: 1, distinct: ['count distinct', false], trend: () => 'rises', fromStatistics: countFrom },
  // Even unsigned sums can wrap at the result type's upper bound.
  sum: { order: 'insensitive', reverse: 'same', state: ['sum'], distinct: ['sum distinct', false], fromStatistics: sumFrom },
  avg: { order: 'insensitive', reverse: 'same', state: ['count', 'sum'], distinct: ['avg distinct', false] },
  min: { order: 'insensitive', reverse: 'same', trend: () => 'falls', fromStatistics: (e, s) => boundFrom(e, s, 'min') },
  max: { order: 'insensitive', reverse: 'same', trend: () => 'rises', fromStatistics: (e, s) => boundFrom(e, s, 'max') },
  median: { order: 'insensitive', state: exact, distinct: everDistinct },
  percentile_cont: { state: exact, distinct: everDistinct },
  array_agg: { order: 'soft', reverse: 'array_agg', state: ['array_agg'], distinct: ['distinct_array_agg', true] },
  string_agg: { reverse: 'string_agg', state: ['string_agg'], distinct: ['distinct_array_agg', true] },
  nth_value: { reverse: 'nth_value', state: ['nth_value'] },
  first_value: { ...edge('first_value', 'last_value'), order: 'beneficial' },
  last_value: { ...edge('last_value', 'first_value'), order: 'beneficial' },
  arg_min: { order: 'beneficial' },
  arg_max: { order: 'beneficial' },
  mode: { order: 'insensitive' },
  any_value: { ...edge('any_value'), order: 'insensitive' },
  bit_and: { order: 'insensitive', reverse: 'same', state: ['bit_and'] },
  bit_or: { order: 'insensitive', reverse: 'same', state: ['bit_or'] },
  bit_xor: { order: 'insensitive', reverse: 'same', state: ['bit_xor'], distinct: ['bit_xor distinct', false] },
  bool_and: { order: 'insensitive', reverse: 'same', state: ['bool_and'] },
  bool_or: { order: 'insensitive', reverse: 'same', state: ['bool_or'] },
  stddev: { order: 'insensitive', state: variance },
  stddev_pop: { order: 'insensitive', state: variance },
  var: { order: 'insensitive', state: variance, distinct: ['distinct_var', true] },
  var_pop: { order: 'insensitive', state: variance, distinct: ['distinct_var', true] },
  corr: { order: 'insensitive', state: ['count', 'mean1', 'm2_1', 'mean2', 'm2_2', 'algo_const'] },
  covar_samp: { state: pair },
  covar_pop: { state: pair },
  approx_distinct: { order: 'insensitive', state: ['hll_registers'], required: 1 },
  approx_median: { state: digest, required: 6, rounds: true },
  approx_percentile_cont: { state: digest, required: 6, rounds: true },
  approx_percentile_cont_with_weight: { state: digest, required: 6, rounds: true },
};
const byFunction = new Map<AggregateFunction, Traits>(aggregateFunctions.map((f) => [f, TRAITS[f.name] ?? (f.name.startsWith('regr_') ? { state: regression, rounds: true } : {})]));
const NO_TRAITS: Traits = {};
/** Functions made elsewhere keep their input sorted when they say that they depend on it. */
const OTHER: Traits = { order: 'insensitive' };
export const traitsOf = (f: AggregateFunction): Traits => byFunction.get(f) ?? (f.orderSensitive === true ? NO_TRAITS : OTHER);
const byName = new Map(aggregateFunctions.map((f) => [f.name, f]));
const builtIn = (name: string): AggregateFunction => byName.get(name)!;

export interface AggregateOptions {
  /** Name of the result column. */
  readonly name: string;
  /** The call as people would write it, for plans that show less detail. */
  readonly display?: string | null;
  /** Set to the name if it is an alias, which plans then show after `display`. */
  readonly alias?: string | null;
  /** Schema of the rows that the arguments refer to. */
  readonly schema: Schema;
  readonly orderBy?: readonly PhysicalSortKey[];
  readonly distinct?: boolean;
  readonly ignoreNulls?: boolean;
  /** Added to the metadata of the result. */
  readonly metadata?: Metadata | null;
  /** Computes over the reverse of the order asked for, giving the same result. */
  readonly reversed?: boolean;
  /** Rows are known to arrive in ORDER BY order. */
  readonly preordered?: boolean;
}
interface Fixed { readonly argFields: readonly Field[]; readonly orderTypes: readonly DataType[]; readonly orderNames: readonly string[]; readonly returnField: Field }

export class AggregateFunctionExpr {
  readonly func: AggregateFunction;
  readonly args: readonly PhysicalExpr[];
  readonly name: string;
  readonly display: string | null;
  readonly alias: string | null;
  readonly schema: Schema;
  readonly orderBy: readonly PhysicalSortKey[];
  readonly distinct: boolean;
  readonly ignoreNulls: boolean;
  readonly reversed: boolean;
  readonly preordered: boolean;
  readonly returnField: Field;
  readonly argFields: readonly Field[];
  readonly orderTypes: readonly DataType[];
  readonly orderNames: readonly string[];
  private readonly traits: Traits;

  constructor(func: AggregateFunction, args: readonly PhysicalExpr[], o: AggregateOptions, fixed: Fixed | null = null) {
    if (args.length === 0) throw internalErr('Assertion failed: !args.is_empty(): args should not be empty');
    const display = o.display ?? null, alias = o.alias === '' ? null : o.alias ?? null;
    if (alias !== null && display === null) throw internalErr('AggregateExprBuilder::human_display must be provided when human_display_alias is set');
    if (alias !== null && display === '') throw internalErr('AggregateExprBuilder::human_display must be non-empty when human_display_alias is set');
    if (alias !== null && alias !== o.name) throw internalErr(`aggregate human_display_alias must match aggregate name \`${o.name}\`: ${alias}`);
    this.func = func;
    this.args = args;
    this.traits = traitsOf(func);
    this.name = o.name;
    this.display = display === '' ? null : display;
    this.alias = alias;
    this.schema = o.schema;
    this.distinct = o.distinct ?? false;
    this.ignoreNulls = o.ignoreNulls ?? false;
    this.reversed = o.reversed ?? false;
    this.preordered = o.preordered ?? false;
    this.orderBy = this.traits.order === 'insensitive' ? [] : ordering(o.orderBy ?? []) ?? [];
    this.argFields = fixed?.argFields ?? args.map((a) => a.field(o.schema));
    this.orderTypes = fixed?.orderTypes ?? this.orderBy.map((k) => k.expr.typeOf(o.schema));
    this.orderNames = fixed?.orderNames ?? this.orderBy.map((k) => k.expr.toString());
    if (fixed !== null) { this.returnField = fixed.returnField; return; }
    const f = func.returnField?.(this.argFields) ?? new Field(func.name, func.returnType(this.argFields.map((a) => a.type)), true);
    this.returnField = o.metadata != null && Object.keys(o.metadata).length > 0 ? f.withMetadata({ ...f.metadata, ...o.metadata }) : f;
  }
  private with(o: Partial<AggregateOptions>, func = this.func, args = this.args, fixed: Fixed | null = null): AggregateFunctionExpr {
    const { name, display, alias, schema, orderBy, distinct, ignoreNulls, reversed, preordered } = this;
    return new AggregateFunctionExpr(func, args, { name, display, alias, schema, orderBy, distinct, ignoreNulls, reversed, preordered, metadata: this.returnField.metadata, ...o }, fixed);
  }

  /** The result column. */
  get field(): Field { return this.returnField.withName(this.name); }
  /** The call as shown in plans: `call as alias` with an alias. */
  get text(): string { return this.alias === null ? this.name : `${this.display} as ${this.alias}`; }
  /** The same with less detail, for tree-shaped plans and the labels of metrics. */
  get shortText(): string { return this.display === null ? this.name : this.alias === null ? this.display : `${this.display} as ${this.alias}`; }
  /** All expressions the call evaluates: arguments, then ORDER BY keys. */
  get inputs(): readonly PhysicalExpr[] { return [...this.args, ...this.orderBy.map((k) => k.expr)]; }

  get orderSensitivity(): OrderSensitivity { return this.orderBy.length === 0 ? 'insensitive' : this.traits.order ?? 'hard'; }
  /** The same call, told whether rows arrive in ORDER BY order. Null if that makes no difference to it. */
  withBeneficialOrdering(preordered: boolean): AggregateFunctionExpr | null {
    const { order } = this.traits;
    return order !== 'soft' && order !== 'beneficial' ? null : preordered === this.preordered ? this : this.with({ preordered });
  }
  /** A call that gives the same result for rows in reverse order, or null if there is none. */
  reverse(keepName = false): AggregateFunctionExpr | null {
    const { reverse } = this.traits;
    if (reverse === undefined) return null;
    if (reverse === 'same') return this;
    const to = builtIn(reverse), from = this.func.name;
    const rename = (s: string): string => { const t = from === reverse ? s : reverseOrderBy(s); return t.startsWith(from) ? reverse + t.slice(from.length) : t; };
    return this.with({
      name: keepName || this.alias !== null ? this.name : rename(this.name), display: this.display === null ? null : rename(this.display),
      orderBy: this.orderBy.map((k) => k.reversed()), reversed: !this.reversed, preordered: false,
    }, to);
  }
  /** The same call over other expressions, which take the place of `inputs`. Null if their number differs. */
  withInputs(args: readonly PhysicalExpr[], orderBy: readonly PhysicalExpr[]): AggregateFunctionExpr | null {
    if (args.length !== this.args.length || orderBy.length !== this.orderBy.length) return null;
    return this.with({ orderBy: this.orderBy.map((k, i) => k.withExpr(orderBy[i]!)), reversed: false }, this.func, args, this);
  }
  /** Whether both compute the same result under the same name. */
  equals(o: AggregateFunctionExpr): boolean {
    return this === o || (this.name === o.name && this.returnField.equals(o.returnField) && this.func === o.func && this.preordered === o.preordered && this.args.length === o.args.length && this.args.every((a, i) => a.equals(o.args[i]!)));
  }

  /** For min and max: whether the largest value wins. Null for other functions. */
  get descending(): boolean | null { return this.func === builtIn('max') ? true : this.func === builtIn('min') ? false : null; }
  /** The order in which results of growing windows come out, for the result at column `index`. */
  resultOrdering(index: number): PhysicalSortKey | null {
    const t = this.trend;
    // Empty and all-null prefixes precede the first non-null result.
    return t === null ? null : new PhysicalSortKey(new Column(this.name, index), t === 'falls', true);
  }
  /** Whether the result only rises (or falls) as rows are added. */
  get trend(): 'rises' | 'falls' | null { return this.traits.trend?.(this.returnField.type) ?? null; }
  /** Counts rows, whatever is in them. */
  get countsRows(): boolean { const a = this.args[0]!; return this.func === builtIn('count') && !this.distinct && this.args.length === 1 && a.kind === 'literal' && !a.value.isNull; }
  /** The state of rows takes much more room than the result, or time to make: duplicates have to be found, or rows kept. */
  get hasLargeState(): boolean { const s = this.shape(true); return s.distinct || this.func.stateTypes === undefined || this.func.orderSensitive === true; }
  get roundsWhenMerged(): boolean { return this.traits.rounds === true; }
  /** The result for no rows. */
  get emptyValue(): Scalar { return this.func.emptyValue?.(this.returnField.type) ?? new Scalar(this.returnField.type, null); }
  /** The result if statistics of the input already tell it. */
  valueFrom(s: Statistics): Scalar | null { return this.traits.fromStatistics?.(this, s) ?? null; }

  /** Columns that hold the state between the steps of a computation. */
  get stateFields(): Field[] {
    const t = this.traits, shape = this.shape(true), types = stateTypesFor(this.func, this.accumulatorArgs(NO_SESSION), shape), of = (x: string): string => `${this.func === builtIn('nth_value') ? this.func.name : this.name}[${x}]`;
    if (shape.distinct) return types.map((x, i) => new Field(of(i === 1 ? 'percentile' : t.distinct?.[0] ?? `${this.func.name} distinct`), x, t.distinct?.[1] ?? true));
    const ordered = this.func.orderSensitive === true && this.orderBy.length > 0;
    if (ordered) { const list = this.func === builtIn('string_agg') ? 'array_agg' : this.func.name; return [new Field(of(list), types[0]!, list !== 'nth_value'), new Field(of(`${list}_orderings`), types[1]!, false)]; }
    let names = t.state ?? types.map((_, i) => (types.length === 1 ? 'value' : `value_${i}`));
    if (this.func === builtIn('sum') && this.returnField.type.kind === 'Float64') names = ['count', 'sum'];
    if (t.anyOrder === true) names = [names[0]!, ...this.orderNames.map((_, i) => `ordering_${i}`), names[1]!];
    if (names[0] === 'hll_registers' && types[0]!.kind !== 'Binary') names = [this.func.name];
    if (types[0]!.kind === 'Null' && t.required !== undefined) return [new Field(of(this.func.name), types[0]!, true)];
    if (this.func === builtIn('nth_value')) return [new Field(of(names[0]!), types[0]!, false)];
    return types.map((x, i) => new Field(of(names[i] ?? `value_${i}`), x, i >= (t.required ?? 0)));
  }
  private shape(partial: boolean): CallShape {
    const { rejectsDistinct, ignoresDistinct } = this.func;
    return {
      distinct: this.distinct && rejectsDistinct !== true && ignoresDistinct !== true && this.traits.anyOrder !== true, reversed: this.reversed, keyNames: this.orderNames, partial,
      ordersByArgument: this.orderBy.length > 0 && this.orderBy[0]!.expr.equals(this.args[0]!),
    };
  }
  /** Whether rows are used in the order they arrive in. The plan sees to it that this is the right one. */
  get trustsOrder(): boolean { return this.preordered || this.func === builtIn('nth_value'); }
  accumulatorArgs(session: FunctionSession, grouped = false): AggregateArgs {
    return {
      argFields: this.argFields, argTypes: this.argFields.map((f) => f.type), scalars: this.args.map((a) => (a.kind === 'literal' ? a.value : null)), returnField: this.returnField, distinct: this.distinct, ignoreNulls: this.ignoreNulls,
      orderBy: this.orderBy.map(({ descending, nullsFirst }) => ({ descending, nullsFirst })), orderByTypes: this.orderTypes, session, grouped, presorted: this.trustsOrder,
    };
  }
  /**
   * Runs the call. `update` takes the arguments and, as its last parameter, the ORDER BY keys. `partial` asks for one
   * whose `state` will be used.
   */
  createAccumulator(session: FunctionSession, partial = false, grouped = false): Accumulator {
    const args = this.accumulatorArgs(session, grouped), shape = this.shape(partial);
    try { return accumulatorFor(this.func, args, shape); } catch (e) {
      if (!grouped || !(e instanceof DataFusionError) || (EAGER.has(this.func.name) && !shape.distinct && (this.func.name !== 'string_agg' || this.orderBy.length === 0))) throw e;
      return new Refusal(e, args.returnField.type, () => stateTypesFor(this.func, args, shape));
    }
  }
  toString(): string { return this.text; }
}
/** Functions with their own accumulator for groups. For others the original makes one per group, and may complain only then. */
const EAGER: ReadonlySet<string> = new Set(['percentile_cont', 'avg', 'string_agg']);
/** Stands for an accumulator that cannot be made, which is an error only if there are groups. */
class Refusal implements Accumulator {
  private readonly error: DataFusionError;
  private readonly type: DataType;
  private readonly stateTypes: () => readonly DataType[];
  constructor(error: DataFusionError, type: DataType, stateTypes: () => readonly DataType[]) { this.error = error; this.type = type; this.stateTypes = stateTypes; }
  private check(numGroups: number): void { if (numGroups > 0) throw this.error; }
  update(_args: readonly Vector[], _groups: Int32Array, numGroups: number): void { this.check(numGroups); }
  merge(_state: readonly Vector[], _groups: Int32Array, numGroups: number): void { this.check(numGroups); }
  evaluate(numGroups: number): Vector { this.check(numGroups); return Vector.empty(this.type); }
  state(numGroups: number): Vector[] { this.check(numGroups); return this.stateTypes().map((t) => Vector.empty(t)); }
}
const NO_SESSION: FunctionSession = { now: 0n, timeZone: null, get: () => null };

const FLIPPED: readonly (readonly [string, string])[] = [[' DESC NULLS FIRST]', ' ASC NULLS LAST]'], [' ASC NULLS FIRST]', ' DESC NULLS LAST]'], [' DESC NULLS LAST]', ' ASC NULLS FIRST]'], [' ASC NULLS LAST]', ' DESC NULLS FIRST]']];
/** Turns the direction within `ORDER BY [x ASC NULLS LAST]` around. */
function reverseOrderBy(s: string): string {
  const start = s.indexOf('ORDER BY ['), end = start < 0 ? -1 : s.indexOf(']', start);
  if (end < 0) return s;
  const clause = s.slice(start + 9, end + 1), f = FLIPPED.find(([suffix]) => clause.endsWith(suffix));
  return f === undefined ? s : s.slice(0, start + 9) + clause.replaceAll(f[0], f[1]) + s.slice(end + 1);
}

const statisticsOfColumn = (e: PhysicalExpr, s: Statistics): ColumnStatistics | null => (e.kind === 'column' ? s.columns[e.index] ?? null : null);
function countFrom(e: AggregateFunctionExpr, s: Statistics): Scalar | null {
  const arg = e.args[0]!;
  if (e.args.length !== 1) return null;
  const c = statisticsOfColumn(arg, s);
  if (e.distinct) return c?.distinct?.exact === true ? Scalar.int64(c.distinct.value) : null;
  if (s.rows?.exact !== true) return null;
  if (c !== null) return c.nulls?.exact === true ? Scalar.int64(s.rows.value - c.nulls.value) : null;
  return arg.kind === 'literal' ? Scalar.int64(arg.value.isNull ? 0 : s.rows.value) : null;
}
function boundFrom(e: AggregateFunctionExpr, s: Statistics, which: 'min' | 'max'): Scalar | null {
  if (s.rows?.exact !== true) return null;
  if (s.rows.value === 0) return new Scalar(e.returnField.type, null);
  const b = e.args.length === 1 ? statisticsOfColumn(e.args[0]!, s)?.[which] ?? null : null;
  return b !== null && b.exact && !b.value.isNull ? b.value : null;
}
function sumFrom(e: AggregateFunctionExpr, s: Statistics): Scalar | null {
  const arg = e.args[0]!, to = e.returnField.type, inner = arg.kind === 'cast' ? arg.expr : arg;
  // A scalar statistic may already have rounded a sum of partition totals.
  if (e.distinct || e.args.length !== 1 || to.kind === 'Float64') return null;
  const sum = toSumType(statisticsOfColumn(inner, s)?.sum ?? null);
  if (sum === null || !sum.exact || sum.value.isNull) return null;
  if (arg.kind === 'cast') return typeEquals(arg.to, to) && typeEquals(sum.value.type, to) ? sum.value : null;
  if (typeEquals(sum.value.type, to)) return sum.value;
  try { return cast(sum.value, to) as Scalar; } catch { return null; }
}
