// Ported from the datafusion-spark crate of Apache DataFusion (Apache-2.0).
import { DataType as D, DECIMAL_MAX, isDecimal, isFloat, isInteger, isUnsigned, typeEquals, typeToString, type DataType } from '../../arrow/datatype.ts';
import { castVector } from '../../arrow/cast.ts';
import { KeyTable, PairTable } from '../../arrow/intern.ts';
import { Scalar, Vector, elementField, type WideData } from '../../arrow/vector.ts';
import { execErr, notImpl } from '../../util/errors.ts';
import { I64_MAX, I64_MIN, MAX_SAFE, pow10 } from '../../util/num.ts';
import { arrayAgg } from '../aggregate/collect.ts';
import { avg as standardAvg } from '../aggregate/numeric.ts';
import { counts, doc, doubles, fit, whereNonZero } from '../aggregate/state.ts';
import { byGroup, explode } from '../aggregate/lists.ts';
import { implicitly, native, sig, signature } from '../signature.ts';
import type { Accumulator, AggregateArgs, AggregateFunction } from '../types.ts';

// ---------------------------------------------------------------------------------------------------------------- avg

/** Sums doubles. The sum comes before the count in its state. */
class Average implements Accumulator {
  private readonly base: Accumulator;
  constructor(a: AggregateArgs) { this.base = standardAvg.create(a); }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.base.update(args, groups, numGroups); }
  evaluate(numGroups: number): Vector { return this.base.evaluate(numGroups); }
  state(numGroups: number): Vector[] { const [n, sum] = this.base.state!(numGroups) as [Vector, Vector]; return [sum, n.withType(D.Int64)]; }
  merge([sum, n]: readonly Vector[], groups: Int32Array, numGroups: number): void { this.base.merge!([n!.withType(D.UInt64), sum!], groups, numGroups); }
  byteSize(): number { return this.base.byteSize!(); }
}
const avg: AggregateFunction = {
  name: 'avg', signature: signature(sig.coercible(implicitly(native.Float64, ['Numeric'], native.Float64))), returnType: () => D.Float64,
  create(a) { if (a.distinct) throw notImpl('DistinctAvgAccumulator'); return new Average(a); },
  stateTypes: () => [D.Float64, D.Int64], rejectsDistinct: true, rejectsSliding: true,
  doc: doc('General', 'Returns the average of numeric values, as a double.', 'avg(expression)'),
};

// ------------------------------------------------------------------------------------------------------------ try_sum

/** Adds numbers until a sum of a group does not fit its type; the result of that group is then null for good. */
class TrySum implements Accumulator {
  private readonly type: DataType;
  /** The largest sum that a double holds exactly and the type has room for. */
  private readonly near: number;
  private readonly low: bigint;
  private readonly high: bigint;
  /** Sums as doubles. NaN marks those that are in `large` or do not fit the type. */
  private sums = new Float64Array(0);
  private readonly large = new Map<number, bigint>();
  private seen = new Uint8Array(0);
  private failed = new Uint8Array(0);
  constructor(type: DataType) {
    this.type = type;
    [this.low, this.high] = isDecimal(type) ? [1n - pow10(type.precision), pow10(type.precision) - 1n] : [I64_MIN, I64_MAX];
    this.near = this.high < MAX_SAFE ? Number(this.high) : MAX_SAFE;
  }
  private resize(n: number): void { this.sums = fit(this.sums, n); this.seen = fit(this.seen, n); this.failed = fit(this.failed, n); }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups);
    const v = args[0]!.plain(), d = v.data as Float64Array, valid = v.nullCount === 0 ? null : v.validity, { sums, seen, near } = this;
    if (this.type.kind === 'Float64') { for (let i = 0; i < d.length; i++) if (valid === null || valid[i] === 1) { const g = groups[i]!; sums[g]! += d[i]!; seen[g] = 1; } return; }
    if (!((d as WideData) instanceof Float64Array)) { for (let i = 0; i < d.length; i++) if (valid === null || valid[i] === 1) this.addLarge(groups[i]!, BigInt(d[i]!)); return; }
    for (let i = 0; i < d.length; i++) {
      if (valid !== null && valid[i] === 0) continue;
      const g = groups[i]!, s = sums[g]! + d[i]!;
      if (s <= near && s >= -near) { sums[g] = s; seen[g] = 1; } else this.addLarge(g, BigInt(d[i]!));
    }
  }
  private addLarge(g: number, x: bigint): void {
    if (this.failed[g] === 1) return;
    const s = (this.large.get(g) ?? BigInt(this.sums[g]!)) + x;
    this.seen[g] = 1;
    if (s <= this.near && s >= -this.near) { this.sums[g] = Number(s); this.large.delete(g); return; }
    this.sums[g] = NaN;
    if (s > this.high || s < this.low) { this.failed[g] = 1; this.large.delete(g); } else this.large.set(g, s);
  }
  evaluate(numGroups: number): Vector {
    this.resize(numGroups);
    const { sums, seen, failed, large } = this, valid = whereNonZero(seen.map((s, g) => s & (1 - failed[g]!)), numGroups);
    if (large.size === 0) { const out = sums.slice(0, numGroups); if (this.type.kind !== 'Float64') for (let g = 0; g < numGroups; g++) if (failed[g] === 1) out[g] = 0; return new Vector(this.type, numGroups, out, valid); }
    return Vector.from(this.type, Array.from({ length: numGroups }, (_, g) => (valid !== null && valid[g] === 0 ? null : large.get(g) ?? sums[g]!)));
  }
  state(numGroups: number): Vector[] { return [this.evaluate(numGroups), new Vector(D.Boolean, numGroups, this.failed.slice(0, numGroups))]; }
  merge([sum, failed]: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.update([sum!], groups, numGroups);
    for (let i = 0; i < failed!.length; i++) if (failed!.get(i) === true) { const g = groups[i]!; this.failed[g] = 1; this.sums[g] = NaN; this.large.delete(g); }
  }
  byteSize(): number { return this.sums.length * 10 + this.large.size * 48; }
}
/** The type that values are added in. */
function sumInput(t: DataType): DataType {
  if (t.kind === 'Null' || isFloat(t)) return D.Float64;
  if (t.kind === 'Decimal128') return t;
  if (isInteger(t) && !isUnsigned(t)) return D.Int64;
  throw execErr(`try_sum: unsupported type: ${typeToString(t)}`);
}
const try_sum: AggregateFunction = {
  name: 'try_sum', signature: signature(sig.userDefined),
  coerceTypes(types) { if (types.length !== 1) throw execErr(`try_sum: exactly 1 argument expected, got ${types.length}`); return [sumInput(types[0]!)]; },
  returnType([t]) { const s = sumInput(t!); return s.kind === 'Decimal128' ? D.Decimal128(Math.min(s.precision + 10, DECIMAL_MAX.Decimal128), s.scale) : s; },
  create: (a) => new TrySum(a.returnField.type), stateTypes: (a) => [a.returnField.type, D.Boolean], rejectsDistinct: true, rejectsSliding: true,
  doc: doc('General', 'Returns the sum of values, or NULL when it does not fit the result type.', 'try_sum(expression)'),
};

// ------------------------------------------------------------------------------------------ collect_list, collect_set

const emptyList = (t: DataType): Scalar => new Scalar(t, Vector.empty(elementField(t).type));
const collector = (name: string, create: (a: AggregateArgs) => Accumulator, description: string): AggregateFunction => ({
  name, signature: signature(sig.any(1)), returnType: ([t]) => D.List(t!), stateTypes: (a) => [a.returnField.type], create, emptyValue: emptyList,
  // DISTINCT has no effect here. A call that is alone still gets each value once, because planning groups by the argument first.
  orderSensitive: true, rejectsDistinct: true, doc: doc('General', description, `${name}(expression)`),
});
/** Values other than null, as `array_agg` collects them. */
class ListOfValues implements Accumulator {
  private readonly base: Accumulator;
  constructor(a: AggregateArgs) { this.base = arrayAgg.create({ ...a, ignoreNulls: true }); }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.base.update(args, groups, numGroups); }
  retract(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.base.retract!(args, groups, numGroups); }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void { this.base.merge!(state, groups, numGroups); }
  evaluate(numGroups: number): Vector { return this.base.evaluate(numGroups).withValidity(null); }
  state(numGroups: number): Vector[] { return this.base.state!(numGroups); }
  byteSize(): number { return this.base.byteSize!(); }
}
/** Each value once, in the order in which they first came. */
class SetOfValues implements Accumulator {
  private readonly type: DataType;
  private readonly item: DataType;
  private readonly values: KeyTable;
  /** The value and the group of each entry. */
  private readonly entries = new PairTable();
  /** How often each entry is there, and when it came, counted from 1. */
  private count = new Float64Array(0);
  private since = new Float64Array(0);
  private clock = 0;
  private removed = false;
  constructor(a: AggregateArgs) { this.item = a.argTypes[0]!; this.type = a.returnField.type; this.values = new KeyTable([this.item], true, true); }
  private ids(v0: Vector, groups: Int32Array, insert: boolean): Int32Array {
    const v = v0.nullCount === 0 ? v0 : v0.take(Int32Array.from(validRows(v0))), g = v0.nullCount === 0 ? groups.subarray(0, v.length) : Int32Array.from(validRows(v0), (i) => groups[i]!);
    return this.entries.ids(insert ? this.values.intern([v], v.length) : this.values.find([v], v.length), g, insert);
  }
  update(args: readonly Vector[], groups: Int32Array, _numGroups: number): void {
    const ids = this.ids(args[0]!, groups, true), count = (this.count = fit(this.count, this.entries.size)), since = (this.since = fit(this.since, this.entries.size));
    for (const id of ids) if (count[id]!++ === 0) since[id] = ++this.clock;
  }
  retract(args: readonly Vector[], groups: Int32Array): void {
    this.removed = true;
    for (const id of this.ids(args[0]!, groups, false)) if (id >= 0) this.count[id]!--;
  }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void { const { items, groups: g } = explode(state[0]!, groups); this.update([items], g, numGroups); }
  evaluate(numGroups: number): Vector {
    const { a, b, size } = this.entries, here = this.removed ? Int32Array.from({ length: size }, (_, i) => i).filter((i) => this.count[i]! > 0).sort((x, y) => this.since[x]! - this.since[y]!) : null;
    const { rows, offsets } = byGroup(b.subarray(0, size), numGroups, here), items = this.values.keys()[0]!.take(rows.map((i) => a[i]!));
    return Vector.list(this.type, offsets, typeEquals(items.type, this.item) ? items : castVector(items, this.item));
  }
  state(numGroups: number): Vector[] { return [this.evaluate(numGroups)]; }
  byteSize(): number { return this.values.byteSize() + this.entries.size * 32; }
}
function* validRows(v: Vector): Generator<number> { for (let i = 0; i < v.length; i++) if (v.isValid(i)) yield i; }

export const aggregateFunctions: readonly AggregateFunction[] = [
  avg,
  try_sum,
  collector('collect_list', (a) => new ListOfValues(a), 'Returns a list of the values that are not NULL.'),
  collector('collect_set', (a) => new SetOfValues(a), 'Returns a list of the distinct values that are not NULL, in no particular order.'),
];
