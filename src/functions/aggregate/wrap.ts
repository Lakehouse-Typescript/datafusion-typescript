/* What aggregate calls can ask of any function: DISTINCT, ORDER BY, and state for functions that have none of their own. */
import { DataType as D, type DataType, Field, valueType } from '../../arrow/datatype.ts';
import { KeyTable, PairTable } from '../../arrow/intern.ts';
import { GrowingBytes, room, tableBytes, widthOf } from '../../arrow/size.ts';
import { sortIndices } from '../../arrow/sort.ts';
import { Vector, concat } from '../../arrow/vector.ts';
import { execErr, notImpl } from '../../util/errors.ts';
import type { Accumulator, AggregateArgs, AggregateFunction } from '../types.ts';
import { median, percentileCont } from './collect.ts';
import { avg, count, sum } from './numeric.ts';
import { ObjectBytes } from './state.ts';

/** Row positions arranged by group, keeping the order of `from` within each. Group `g` has those from `offsets[g]` to `offsets[g + 1]`. */
export function byGroup(groups: Int32Array, numGroups: number, from: Int32Array | null = null): { rows: Int32Array; offsets: Int32Array } {
  const n = from === null ? groups.length : from.length, offsets = new Int32Array(numGroups + 1), rows = new Int32Array(n);
  for (let i = 0; i < n; i++) offsets[groups[i]! + 1]!++;
  for (let g = 0; g < numGroups; g++) offsets[g + 1]! += offsets[g]!;
  const next = offsets.slice(0, numGroups);
  for (let i = 0; i < n; i++) { const r = from === null ? i : from[i]!; rows[next[groups[r]!]!++] = r; }
  return { rows, offsets };
}
/** The elements of all lists, with the group of the list each belongs to. */
export function explode(lists: Vector, groups: Int32Array, backwards = false): { items: Vector; groups: Int32Array } {
  const v = lists.plain(), o = v.offsets!;
  let n = 0;
  for (let i = 0; i < v.length; i++) if (v.isValid(i)) n += o[i + 1]! - o[i]!;
  const at = new Int32Array(n), g = new Int32Array(n);
  for (let i = 0, k = 0; i < v.length; i++) {
    if (!v.isValid(i)) continue;
    const lo = o[i]!, hi = o[i + 1]!, mine = groups[i]!;
    for (let j = lo; j < hi; j++) { at[k] = backwards ? hi - 1 - (j - lo) : j; g[k++] = mine; }
  }
  return { items: v.children[0]!.take(at), groups: g };
}
const listOf = (type: DataType, items: Vector, offsets: Int32Array): Vector => Vector.list(D.List(type), offsets, items);
const packed = (types: readonly DataType[]): DataType => (types.length === 1 ? types[0]! : D.Struct(types.map((t, i) => new Field(`c${i}`, t, true))));
const pack = (type: DataType, cols: readonly Vector[], n: number): Vector => (cols.length === 1 ? cols[0]! : new Vector(type, n, new Float64Array(0), null, null, cols));
const unpack = (v: Vector, count: number): readonly Vector[] => (count === 1 ? [v] : v.plain().children);
/** Positions of the arguments that can differ between rows. */
const varying = (a: AggregateArgs): number[] => { const at = a.argTypes.flatMap((_, i) => (a.scalars[i] == null ? [i] : [])); return at.length === 0 ? [0] : at; };
/** All arguments, with the constant ones filled in. */
function complete(a: AggregateArgs, at: readonly number[], cols: readonly Vector[], n: number): Vector[] {
  return a.argTypes.map((t, i) => { const k = at.indexOf(i); return k >= 0 ? cols[k]! : Vector.constant(t, a.scalars[i]!.value, n); });
}

/** Rows collected with their groups, as columns. */
class Stored {
  private readonly types: readonly DataType[];
  private cols: Vector[][];
  private groups: Int32Array[] = [];
  length = 0;
  private readonly bytes: readonly GrowingBytes[];
  constructor(types: readonly DataType[]) { this.types = types; this.cols = types.map(() => []); this.bytes = types.map(() => new GrowingBytes()); }
  add(cols: readonly Vector[], groups: Int32Array, n: number): void {
    if (n === 0) return;
    cols.forEach((c, k) => this.cols[k]!.push(c));
    this.groups.push(groups.slice(0, n));
    this.length += n;
  }
  columns(): readonly Vector[] { this.cols = this.cols.map((c, k) => (c.length === 1 ? c : [concat(c, this.types[k]!)])); return this.cols.map((c) => c[0]!); }
  group(): Int32Array {
    if (this.groups.length !== 1) {
      const all = new Int32Array(this.length);
      let at = 0;
      for (const g of this.groups) { all.set(g, at); at += g.length; }
      this.groups = [all];
    }
    return this.groups[0]!;
  }
  /** Besides its values, each row has an entry in a list. */
  byteSize(): number { return this.length * 24 + this.cols.reduce((s, c, k) => s + this.bytes[k]!.of(c), 0); }
}

/** Types under which distinct values are kept: those of the arguments, or of the sums they go into. */
function distinctTypes(fn: AggregateFunction, a: AggregateArgs): DataType[] {
  if (fn === sum) return [a.returnField.type];
  if (fn === avg) return [fn.stateTypes!(a)[1]!];
  return varying(a).map((i) => (fn === count ? valueType(a.argTypes[i]!) : a.argTypes[i]!));
}
/** Percentiles tell their fraction next to the values. */
const hasFraction = (fn: AggregateFunction): boolean => fn === median || fn === percentileCont;
/** Passes each value on once per group. */
class Distinct implements Accumulator {
  private readonly fn: AggregateFunction;
  private readonly args: AggregateArgs;
  private readonly at: readonly number[];
  private readonly type: DataType;
  private readonly values: KeyTable;
  private readonly pairs = new PairTable();
  private readonly base: Accumulator;
  private readonly fixed: boolean;
  private readonly bytes = new ObjectBytes();
  constructor(fn: AggregateFunction, args: AggregateArgs) {
    if (fn === count && args.argTypes.length > 1) throw notImpl('COUNT DISTINCT with multiple arguments');
    this.fn = fn;
    this.args = args;
    this.at = varying(args);
    const types = distinctTypes(fn, args);
    this.type = packed(types);
    this.fixed = types.every((t) => widthOf(t) !== null);
    this.values = new KeyTable(types, true, true);
    this.base = fn.create(args);
  }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.add(this.at.map((i) => args[i]!), groups, numGroups); }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void {
    const { items, groups: g } = explode(state[0]!, groups);
    this.add(unpack(items, this.at.length), g, numGroups);
  }
  private add(cols: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.bytes.note(groups.length, numGroups);
    const n = cols[0]!.length, before = this.pairs.size, ids = this.pairs.ids(this.values.intern(cols, n), groups.length === n ? groups : groups.subarray(0, n), true), fresh = new Int32Array(this.pairs.size - before);
    for (let i = 0, next = before; i < n && next < this.pairs.size; i++) if (ids[i] === next) fresh[next++ - before] = i;
    if (this.args.orderBy.length > 0) return;
    const g = new Int32Array(fresh.length);
    for (let i = 0; i < g.length; i++) g[i] = groups[fresh[i]!]!;
    this.base.update(complete(this.args, this.at, cols.map((c) => c.take(fresh)), fresh.length), g, numGroups);
  }
  /** Every value of every group, in the order asked for if any. */
  private rows(): { cols: readonly Vector[]; groups: Int32Array } {
    const { size, a, b } = this.pairs, all = this.values.keys(), { orderBy } = this.args;
    let ids = a.slice(0, size), groups = b.slice(0, size);
    if (orderBy.length > 0) {
      const col = all[0]!.take(ids), order = sortIndices([{ values: col, ...orderBy[0]! }], size);
      ids = order.map((i) => ids[i]!);
      groups = order.map((i) => groups[i]!);
    }
    return { cols: all.map((v) => v.take(ids)), groups };
  }
  evaluate(numGroups: number): Vector {
    if (this.args.orderBy.length === 0) return this.base.evaluate(numGroups);
    const { cols, groups } = this.rows(), base = this.fn.create(this.args);
    base.update(complete(this.args, this.at, cols, groups.length), groups, numGroups);
    return base.evaluate(numGroups);
  }
  state(numGroups: number): Vector[] {
    const { cols, groups } = this.rows(), { rows, offsets } = byGroup(groups, numGroups);
    const values = listOf(this.type, pack(this.type, cols.map((c) => c.take(rows)), rows.length), offsets);
    return hasFraction(this.fn) ? [values, Vector.constant(D.Float64, this.fn === median ? 0.5 : this.args.scalars[1]?.value ?? null, numGroups)] : [values];
  }
  /** Counts of numbers and lists have one table for all groups, everything else has one per group. */
  byteSize(): number {
    const { fn, fixed, bytes, pairs: { size } } = this;
    if (fn === count && fixed) return (tableBytes(size, 23) / 8) * 7 + room(bytes.groups) * 8;
    const values = this.values.columnSizes().reduce((n, c) => n + c.bytes, 0);
    return fn.name === 'array_agg' ? tableBytes(size, 16) + this.values.size * (values + 24) : bytes.of(180 + tableBytes(size / Math.max(1, bytes.groups), fixed ? widthOf(this.args.argTypes[0]!) ?? 8 : 24)) + (fixed ? 0 : size * values);
  }
}

/** Rows group by group. */
interface Arranged { readonly cols: readonly Vector[]; readonly offsets: Int32Array }
/** Hands rows over sorted within each group, once they are all there. */
class Ordered implements Accumulator {
  private readonly fn: AggregateFunction;
  private readonly args: AggregateArgs;
  private readonly at: readonly number[];
  private readonly reversed: boolean;
  private readonly stored: Stored;
  private readonly keyType: DataType;
  private merged = false;
  private readonly bytes = new ObjectBytes();
  constructor(fn: AggregateFunction, args: AggregateArgs, reversed: boolean, keyNames: readonly string[]) {
    fn.create(args);
    this.fn = fn;
    this.args = args;
    this.at = varying(args);
    this.reversed = reversed;
    this.stored = new Stored([...this.at.map((i) => args.argTypes[i]!), ...args.orderByTypes]);
    this.keyType = orderingType(keyNames, args.orderByTypes);
  }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number, orderBy: readonly Vector[] = []): void { this.add([...this.at.map((i) => args[i]!), ...orderBy], groups, numGroups); }
  private add(cols: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.bytes.note(groups.length, numGroups);
    const v = cols[0]!, n = v.length;
    if (!this.args.ignoreNulls || v.nullCount === 0) { this.stored.add(cols, groups, n); return; }
    const keep = new Int32Array(n - v.nullCount);
    for (let i = 0, k = 0; i < n; i++) if (v.isValid(i)) keep[k++] = i;
    this.stored.add(cols.map((c) => c.take(keep)), keep.map((i) => groups[i]!), keep.length);
  }
  /** Rows of state are in the final order, which is backwards for a reversed call. */
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.merged = true;
    const values = explode(state[0]!, groups, this.reversed), keys = explode(state[1]!, groups, this.reversed);
    if (values.items.length !== keys.items.length) throw execErr(`ordered ${this.fn.name} payload and ordering state lengths differ: ${values.items.length} vs ${keys.items.length}`);
    this.add([...unpack(values.items, this.at.length), ...keys.items.plain().children], values.groups, numGroups);
  }
  private sorted(numGroups: number): Arranged {
    const cols = this.stored.columns(), k = this.at.length, keys = this.args.orderBy.map((o, i) => ({ values: cols[k + i]!, ...o }));
    const order = this.args.presorted === true && !this.merged ? Int32Array.from({ length: this.stored.length }, (_, i) => i) : sortIndices(keys, this.stored.length);
    if (this.reversed) order.reverse();
    const { rows, offsets } = byGroup(this.stored.group(), numGroups, order);
    return { cols: cols.map((c) => c.take(rows)), offsets };
  }
  /** Leaves out rows that cannot matter for the result. */
  private needed(all: Arranged): Arranged {
    const most = this.fn.rowsNeeded?.(this.args), from = all.offsets, numGroups = from.length - 1;
    if (most === undefined) return all;
    const offsets = new Int32Array(numGroups + 1), rows: number[] = [];
    for (let g = 0; g < numGroups; g++) {
      const lo = from[g]!, hi = from[g + 1]!;
      for (let i = most > 0 ? lo : Math.max(lo, hi + most), end = most > 0 ? Math.min(hi, lo + most) : hi; i < end; i++) rows.push(i);
      offsets[g + 1] = rows.length;
    }
    const at = Int32Array.from(rows);
    return { cols: all.cols.map((c) => c.take(at)), offsets };
  }
  evaluate(numGroups: number): Vector {
    const { cols, offsets } = this.sorted(numGroups), base = this.fn.create(this.args), n = this.stored.length, groups = new Int32Array(n);
    for (let g = 0; g < numGroups; g++) groups.fill(g, offsets[g]!, offsets[g + 1]!);
    base.update(complete(this.args, this.at, cols.slice(0, this.at.length), n), groups, numGroups);
    return base.evaluate(numGroups);
  }
  state(numGroups: number): Vector[] {
    const { cols, offsets } = this.needed(this.sorted(numGroups)), k = this.at.length, type = packed(this.at.map((i) => this.args.argTypes[i]!)), n = offsets[numGroups]!;
    return [listOf(type, pack(type, cols.slice(0, k), n), offsets), listOf(this.keyType, new Vector(this.keyType, n, new Float64Array(0), null, null, cols.slice(k)), offsets)];
  }
  byteSize(): number { return this.bytes.of(1000) + this.stored.byteSize(); }
}
/** A struct of the ORDER BY values of one row. */
export const orderingType = (names: readonly string[], types: readonly DataType[]): DataType => D.Struct(names.map((n, i) => new Field(n, types[i]!, true)));

/** For functions without state of their own: the rows themselves are the state. */
class Replayed implements Accumulator {
  private readonly args: AggregateArgs;
  private readonly at: readonly number[];
  private readonly base: Accumulator;
  private readonly stored: Stored | null;
  private readonly types: readonly DataType[];
  constructor(fn: AggregateFunction, args: AggregateArgs, keepRows: boolean) {
    this.args = args;
    this.at = varying(args);
    this.base = fn.create(args);
    this.types = [...this.at.map((i) => args.argTypes[i]!), ...args.orderByTypes];
    this.stored = keepRows ? new Stored(this.types) : null;
  }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number, orderBy: readonly Vector[] = []): void {
    if (this.stored !== null) this.stored.add([...this.at.map((i) => args[i]!), ...orderBy], groups, args[0]!.length);
    else this.base.update(args, groups, numGroups, orderBy);
  }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void {
    const { items, groups: g } = explode(state[0]!, groups), cols = unpack(items, this.types.length), k = this.at.length;
    if (this.stored !== null) this.stored.add(cols, g, g.length);
    else this.base.update(complete(this.args, this.at, cols.slice(0, k), g.length), g, numGroups, cols.slice(k));
  }
  evaluate(numGroups: number): Vector { return this.base.evaluate(numGroups); }
  state(numGroups: number): Vector[] {
    const { stored } = this, type = packed(this.types);
    if (stored === null) throw notImpl('State of an aggregate that is not computed in steps');
    const { rows, offsets } = byGroup(stored.group(), numGroups);
    return [listOf(type, pack(type, stored.columns().map((c) => c.take(rows)), rows.length), offsets)];
  }
  byteSize(): number { return (this.stored?.byteSize() ?? 0) + (this.base.byteSize?.() ?? 0); }
}

export interface CallShape {
  /** Remove duplicates before the function sees the values. */
  readonly distinct: boolean;
  /** ORDER BY keys are the reverse of what was asked for. */
  readonly reversed: boolean;
  /** Names of the ORDER BY keys within the state. */
  readonly keyNames: readonly string[];
  /** Results are passed on as state, to be merged elsewhere. */
  readonly partial: boolean;
  /** The ORDER BY expression, if any, is the first argument. */
  readonly ordersByArgument: boolean;
}
/** An accumulator for a call of `fn`, including its DISTINCT and ORDER BY. */
export function accumulatorFor(fn: AggregateFunction, args: AggregateArgs, s: CallShape): Accumulator {
  if (s.distinct) {
    if (args.orderBy.length > 0 && !(args.orderBy.length === 1 && s.ordersByArgument) && fn.orderSensitive === true) throw execErr('In an aggregate with DISTINCT, ORDER BY expressions must appear in argument list');
    const orderBy = fn.orderSensitive !== true ? [] : s.reversed ? args.orderBy.map((o) => ({ descending: !o.descending, nullsFirst: !o.nullsFirst })) : args.orderBy;
    return new Distinct(fn, { ...args, orderBy });
  }
  if (fn.orderSensitive === true && args.orderBy.length > 0) return new Ordered(fn, args, s.reversed, s.keyNames);
  const a = fn.stateTypes === undefined ? null : fn.create(args);
  return a !== null && a.state !== undefined && a.merge !== undefined ? a : new Replayed(fn, args, s.partial);
}
/** Types of the state columns of such an accumulator. */
export function stateTypesFor(fn: AggregateFunction, args: AggregateArgs, s: CallShape): DataType[] {
  const item = (): DataType => packed(varying(args).map((i) => args.argTypes[i]!));
  if (s.distinct) return [D.List(packed(distinctTypes(fn, args))), ...(hasFraction(fn) ? [D.Float64] : [])];
  if (fn.orderSensitive === true && args.orderBy.length > 0) return [D.List(item()), D.List(orderingType(s.keyNames, args.orderByTypes))];
  return fn.stateTypes === undefined ? [D.List(packed([...varying(args).map((i) => args.argTypes[i]!), ...args.orderByTypes]))] : fn.stateTypes(args);
}
