// Ported from Apache DataFusion's physical-expr/window and physical-plan/windows/mod.rs (Apache-2.0).
/* Window function calls of a physical plan, and what they tell about the order of their results. */
import { type Field, type Schema } from '../arrow/datatype.ts';
import type { Scalar } from '../arrow/vector.ts';
import type { WindowArgs, WindowEvaluator, WindowFunction } from '../functions/types.ts';
import { type Bound, WindowFrame } from '../logical/expr.ts';
import { AggregateFunctionExpr } from '../physical/aggregate.ts';
import { EquivalenceProperties, type Ordering, type OrderingRequirements, type SortRequirement, ordering, requirement } from '../physical/equivalence.ts';
import { Column, type PhysicalExpr, PhysicalSortKey } from '../physical/expr.ts';

export const isUnbounded = (b: Bound): boolean => b.kind !== 'current' && b.value.isNull;
const isZero = (v: Scalar): boolean => !v.isNull && (typeof v.value === 'number' || typeof v.value === 'bigint') && Number(v.value) === 0;
/** Whether frames never reach past the current row, as far as their kind alone tells. */
export function isCausal({ units, end }: WindowFrame): boolean {
  if (units === 'ROWS') return end.kind !== 'following' || isZero(end.value);
  return end.kind === 'preceding' && (end.value.isNull || (units === 'GROUPS' && !isZero(end.value)));
}
const flip = (b: Bound): Bound => (b.kind === 'current' ? b : { kind: b.kind === 'preceding' ? 'following' : 'preceding', value: b.value });
const reverseFrame = (f: WindowFrame): WindowFrame => new WindowFrame(f.units, flip(f.end), flip(f.start));

export interface Over { readonly partitionBy: readonly PhysicalExpr[]; readonly orderBy: Ordering; readonly frame: WindowFrame }
const reverseOver = ({ partitionBy, orderBy, frame }: Over): Over => ({ partitionBy, orderBy: orderBy.map((k) => k.reversed()), frame: reverseFrame(frame) });

abstract class WindowCall implements Over {
  readonly partitionBy: readonly PhysicalExpr[];
  readonly orderBy: Ordering;
  readonly frame: WindowFrame;
  constructor({ partitionBy, orderBy, frame }: Over) { this.partitionBy = partitionBy; this.orderBy = orderBy; this.frame = frame; }
  abstract readonly name: string;
  /** The result column. */
  abstract readonly field: Field;
  abstract readonly args: readonly PhysicalExpr[];
  abstract readonly filter: PhysicalExpr | null;
  /** Rows can be answered without holding their whole partition. */
  abstract readonly bounded: boolean;
  /** The call that gives the same results on rows in opposite order. */
  abstract reverse(): WindowCallExpr | null;
  /** How many rows after the current one it can look at besides its frame. Null when that is not known. */
  abstract readonly lookahead: number | null;
  get inputs(): PhysicalExpr[] { return [...this.args, ...this.partitionBy, ...this.orderBy.map((k) => k.expr), ...(this.filter === null ? [] : [this.filter])]; }
}

/** An aggregate over each row's frame. */
export class AggregateWindow extends WindowCall {
  readonly aggregate: AggregateFunctionExpr;
  readonly filter: PhysicalExpr | null;
  constructor(aggregate: AggregateFunctionExpr, over: Over, filter: PhysicalExpr | null = null) { super(over); this.aggregate = aggregate; this.filter = filter; }
  get name(): string { return this.aggregate.name; }
  get field(): Field { return this.aggregate.field; }
  get args(): readonly PhysicalExpr[] { return this.aggregate.args; }
  get bounded(): boolean { return !isUnbounded(this.frame.end); }
  get lookahead(): number { return 0; }
  /** Frames start with their partition, so that rows are only ever added. */
  get grows(): boolean { return isUnbounded(this.frame.start); }
  /** All rows of a partition have the same result. */
  get constant(): boolean {
    const { frame: { units, start, end }, orderBy } = this, whole = (b: Bound): boolean => isUnbounded(b) || (units === 'RANGE' && orderBy.length === 0 && b.kind === 'current');
    return whole(start) && whole(end);
  }
  reverse(): AggregateWindow | null { const a = this.aggregate.reverse(true); return a === null ? null : new AggregateWindow(a, reverseOver(this), this.filter); }
}

/** A call of a function that knows about windows. */
export class FunctionWindow extends WindowCall {
  readonly func: WindowFunction;
  readonly args: readonly PhysicalExpr[];
  readonly argFields: readonly Field[];
  readonly name: string;
  readonly ignoreNulls: boolean;
  readonly reversed: boolean;
  readonly field: Field;
  readonly filter = null;
  constructor(func: WindowFunction, args: readonly PhysicalExpr[], argFields: readonly Field[], name: string, over: Over, ignoreNulls = false, reversed = false) {
    super(over);
    this.func = func;
    this.args = args;
    this.argFields = argFields;
    this.name = name;
    this.ignoreNulls = ignoreNulls;
    this.reversed = reversed;
    this.field = func.returnField(argFields, name);
    this.evaluator();
  }
  private get scalars(): (Scalar | null)[] { return this.args.map((a) => (a.kind === 'literal' ? a.value : null)); }
  /** Fails if the constant arguments are not as the function wants them. */
  evaluator(): WindowEvaluator {
    const { argFields, scalars, field, ignoreNulls, reversed } = this, args: WindowArgs = { argFields, scalars, returnField: field, ignoreNulls, reversed };
    return this.func.create(args);
  }
  get bounded(): boolean { return this.func.streams === true && (this.func.usesFrame !== true || !isUnbounded(this.frame.end)); }
  get lookahead(): number | null { const n = this.func.lookahead?.(this.scalars) ?? null; return n !== null && n > 0 && this.ignoreNulls ? null : n; }
  reverse(): FunctionWindow | null {
    const f = this.func.reverse?.();
    return f === undefined ? null : new FunctionWindow(f, this.args, this.argFields, this.name, reverseOver(this), this.ignoreNulls, !this.reversed);
  }
}
export type WindowCallExpr = AggregateWindow | FunctionWindow;

/** The input order a window needs: by partition, then as in ORDER BY. In only that order partitions come mixed. */
export function windowRequirements(partitionBy: readonly PhysicalExpr[], orderBy: Ordering): OrderingRequirements | null {
  const order = orderBy.map((k): SortRequirement => ({ expr: k.expr, options: { descending: k.descending, nullsFirst: k.nullsFirst } }));
  const alternatives = [requirement([...partitionBy.map((expr): SortRequirement => ({ expr, options: null })), ...order]), requirement(order)].filter((r) => r !== null);
  return alternatives.length === 0 ? null : { alternatives, soft: false };
}

const ascLast = (e: PhysicalExpr): PhysicalSortKey => new PhysicalSortKey(e, false, false), descFirst = (e: PhysicalExpr): PhysicalSortKey => new PhysicalSortKey(e, true, true);
const allWays = (e: PhysicalExpr): PhysicalSortKey[] => [ascLast(e), new PhysicalSortKey(e, false, true), new PhysicalSortKey(e, true, false), descFirst(e)];
/** Extends an order with each expression in turn, one of the given ways. Stops at the first that is not ordered. */
function orderFollowing(exprs: readonly PhysicalExpr[], ways: (e: PhysicalExpr) => PhysicalSortKey[], eq: EquivalenceProperties): PhysicalSortKey[] {
  const out: PhysicalSortKey[] = [];
  for (const e of exprs) {
    const k = ways(e).find((w) => eq.satisfies(ordering([...out, w])!));
    if (k === undefined) break;
    out.push(k);
  }
  return out;
}
function addWithinPartitions(eq: EquivalenceProperties, partitionBy: readonly PhysicalExpr[], key: PhysicalSortKey): void {
  const { ordering: o } = eq.longestPermutation(partitionBy);
  if (o.length === partitionBy.length) eq.addOrdering([...o, key]);
}
/** What moving frames tell about the order of a result that only rises or falls as rows are added. */
function addSlidingOrder(eq: EquivalenceProperties, call: AggregateWindow, trend: 'rises' | 'falls', result: Column, partitions: Ordering): void {
  const single = call.partitionBy.length === 0;
  if (isUnbounded(call.frame.end)) { eq.addOrdering([...partitions, new PhysicalSortKey(result, trend === 'rises', true)]); return; }
  if (!isCausal(call.frame)) return;
  const { args } = call, sorted = orderFollowing(args, allWays, eq);
  if (args.length === 0 || sorted.length !== args.length) return;
  const asc = !sorted[0]!.descending;
  if (trend === 'rises' ? asc || single : !asc || single) eq.addOrdering([new PhysicalSortKey(result, trend === 'falls', false)]);
}
/** Orders and constants of the output: those of the input, and what the window functions add to them. */
export function windowEquivalence(schema: Schema, input: EquivalenceProperties, calls: readonly WindowCallExpr[]): EquivalenceProperties {
  const eq = new EquivalenceProperties(schema), first = schema.fields.length - calls.length;
  eq.extend(input);
  for (const [i, call] of calls.entries()) {
    const { partitionBy } = call, result = new Column(call.name, first + i);
    const partitions = orderFollowing(partitionBy, (e) => [ascLast(e), descFirst(e)], eq);
    if (partitions.length < partitionBy.length) return eq;
    if (call instanceof FunctionWindow) { if (call.func.rises === true) addWithinPartitions(eq, partitionBy, ascLast(result)); }
    else if (!call.grows) { const { trend } = call.aggregate; if (trend !== null) addSlidingOrder(eq, call, trend, result, partitions); }
    else if (!isUnbounded(call.frame.end)) { const k = call.aggregate.resultOrdering(first + i); if (k !== null) addWithinPartitions(eq, partitionBy, k); }
    else if (partitionBy.length === 0) eq.addConstants([{ expr: result, constant: 'perPartition' }]);
    else eq.addOrderings(allWays(result).map((k) => [...partitions, k]));
  }
  return eq;
}
