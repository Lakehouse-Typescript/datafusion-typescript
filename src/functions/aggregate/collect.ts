/* Aggregates that keep their input: array_agg, string_agg, nth_value, percentile_cont and median. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, type DataType, isDecimal, isNull, typeToString } from '../../arrow/datatype.ts';
import { Scalar, Vector, concat, type Raw } from '../../arrow/vector.ts';
import { cmpRaw } from '../../arrow/compare.ts';
import { decimalLimit } from '../../arrow/arith.ts';
import { cast } from '../../arrow/cast.ts';
import { scalarText } from '../../arrow/display.ts';
import { GrowingBytes, room, widthOf } from '../../arrow/size.ts';
import { exactly, implicitly, native, sig, signature } from '../signature.ts';
import type { Accumulator, AggregateArgs, AggregateFunction } from '../types.ts';
import { execErr, internalErr, notImpl, planErr } from '../../util/errors.ts';
import { norm, rustFloat } from '../../util/num.ts';
import { NullResult, max, min } from './minmax.ts';
import { ObjectBytes, allValid, doc, fit, fitWith, fromDoubles } from './state.ts';

/** Remembers every row, to lay them out group by group in arrival order. */
class Rows {
  private readonly type: DataType;
  private readonly skipNulls: boolean;
  private parts: Vector[] = [];
  /** The group of each row, per part. Null while there is only one group. */
  private groups: (Int32Array | null)[] = [];
  /** Rows taken out again, counted from each group's first. */
  private gone = new Int32Array(0);
  private readonly bytes = new GrowingBytes();
  constructor(type: DataType, skipNulls: boolean) { this.type = type; this.skipNulls = skipNulls; }
  get batches(): number { return this.parts.length; }
  private kept(v: Vector, groups: Int32Array): [Vector, Int32Array] {
    const valid = this.skipNulls && v.nullCount > 0 ? v.validBytes() : null;
    if (valid === null) return [v, groups];
    const idx = new Int32Array(v.length - v.nullCount), g = new Int32Array(idx.length);
    for (let i = 0, k = 0; i < valid.length; i++) if (valid[i] === 1) { idx[k] = i; g[k++] = groups[i]!; }
    return [v.take(idx), g];
  }
  add(v0: Vector, groups0: Int32Array, numGroups: number): void {
    const [v, groups] = this.kept(v0, groups0);
    if (v.length === 0) return;
    this.parts.push(v);
    this.groups.push(numGroups === 1 ? null : groups.slice(0, v.length));
  }
  /** Adds the elements of each list to the list's group. */
  addLists(v0: Vector, groups: Int32Array, numGroups: number): void {
    const v = v0.plain(), o = v.offsets!, rows: number[] = [], g: number[] = [];
    for (let i = 0; i < v.length; i++) if (v.isValid(i)) for (let j = o[i]!; j < o[i + 1]!; j++) { rows.push(j); g.push(groups[i]!); }
    this.add(v.children[0]!.take(Int32Array.from(rows)), Int32Array.from(g), numGroups);
  }
  remove(v0: Vector, groups0: Int32Array, numGroups: number): void {
    const [v, groups] = this.kept(v0, groups0), gone = (this.gone = fit(this.gone, numGroups));
    if (numGroups > 1) { for (let i = 0; i < v.length; i++) gone[groups[i]!]!++; return; }
    gone[0]! += v.length;
    while (this.parts.length > 0 && gone[0]! >= this.parts[0]!.length) { gone[0]! -= this.parts.shift()!.length; this.groups.shift(); }
  }
  /** All rows ordered by group; group `g` has those from `offsets[g]` to `offsets[g + 1]`. */
  layout(numGroups: number): { values: Vector; offsets: Int32Array } {
    const offsets = new Int32Array(numGroups + 1), gone = (this.gone = fit(this.gone, numGroups));
    if (this.parts.length > 1) {
      const n = this.parts.reduce((s, p) => s + p.length, 0);
      if (this.groups.some((g) => g !== null)) {
        const all = new Int32Array(n);
        let at = 0;
        this.parts.forEach((p, k) => { const g = this.groups[k]; if (g != null) all.set(g, at); at += p.length; });
        this.groups = [all];
      } else this.groups = [null];
      this.parts = [concat(this.parts, this.type)];
    }
    const joined = this.parts[0] ?? Vector.empty(this.type), groups = this.groups[0] ?? null;
    if (groups === null && numGroups > 0) {
      if (gone[0]! > 0) { this.parts = [joined.slice(gone[0]!, joined.length - gone[0]!)]; gone[0] = 0; }
      const values = this.parts[0] ?? joined;
      offsets.fill(values.length, 1);
      return { values, offsets };
    }
    const n = joined.length, next = new Int32Array(numGroups), skip = gone.slice(0, numGroups);
    for (let i = 0; i < n; i++) next[groups![i]!]!++;
    for (let g = 0; g < numGroups; g++) { offsets[g + 1] = offsets[g]! + next[g]! - skip[g]!; next[g] = offsets[g]!; }
    const order = new Int32Array(offsets[numGroups]!);
    for (let i = 0; i < n; i++) { const g = groups![i]!; if (skip[g] === 0) order[next[g]!++] = i; else skip[g]!--; }
    return { values: joined.take(order), offsets };
  }
  /** The number of rows. */
  get length(): number { return this.parts.reduce((n, p) => n + p.length, 0); }
  /** Bytes of the rows themselves. */
  valueBytes(): number { return this.bytes.of(this.parts); }
}

class ArrayAgg implements Accumulator {
  private readonly type: DataType;
  private readonly rows: Rows;
  constructor(item: DataType, type: DataType, ignoreNulls: boolean) { this.type = type; this.rows = new Rows(item, ignoreNulls); }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.rows.add(args[0]!, groups, numGroups); }
  retract(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.rows.remove(args[0]!, groups, numGroups); }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void { this.rows.addLists(state[0]!, groups, numGroups); }
  evaluate(numGroups: number): Vector {
    const { values, offsets } = this.rows.layout(numGroups);
    let valid: Uint8Array | null = null;
    for (let g = 0; g < numGroups; g++) if (offsets[g] === offsets[g + 1]) { valid ??= new Uint8Array(numGroups).fill(1); valid[g] = 0; }
    return Vector.list(this.type, offsets, values, valid);
  }
  state(numGroups: number): Vector[] { return [this.evaluate(numGroups)]; }
  byteSize(): number { const { rows } = this; return rows.valueBytes() + rows.length * 8 + room(rows.batches) * 40; }
}
export const arrayAgg: AggregateFunction = {
  name: 'array_agg',
  signature: signature(sig.any(1)),
  returnType: ([t]) => D.List(t!),
  create: (a) => new ArrayAgg(a.argTypes[0]!, a.returnField.type, a.ignoreNulls),
  stateTypes: (a) => [a.returnField.type],
  orderSensitive: true,
  nullTreatment: true,
  doc: doc('General', `Returns an array created from the expression elements. If ordering is required, elements are inserted in the specified order.
This aggregation function can only mix DISTINCT and ORDER BY if the ordering expression is exactly the same as the argument expression.`, 'array_agg(expression [ORDER BY expression])'),
};

class StringAgg implements Accumulator {
  private readonly sep: string;
  private readonly text: (string | null)[] = [];
  /** Length of all texts. */
  private chars = 0;
  constructor(sep: string) { this.sep = sep; }
  private resize(n: number): void { while (this.text.length < n) this.text.push(null); }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups);
    const v = args[0]!.plain(), d = v.data as string[], valid = allValid([v]), { text, sep } = this;
    let chars = 0;
    for (let i = 0; i < d.length; i++) {
      if (valid !== null && valid[i] === 0) continue;
      const g = groups[i]!, t = text[g]!;
      text[g] = t === null ? d[i]! : t + sep + d[i]!;
      chars += t === null ? d[i]!.length : sep.length + d[i]!.length;
    }
    this.chars += chars;
  }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void { this.update(state, groups, numGroups); }
  evaluate(numGroups: number): Vector { this.resize(numGroups); return Vector.from(D.LargeUtf8, this.text.slice(0, numGroups)); }
  state(numGroups: number): Vector[] { return [this.evaluate(numGroups)]; }
  byteSize(): number { return room(this.text.length) * 24 + this.chars; }
}
const TEXT = [D.LargeUtf8, D.Utf8], SEP = { LargeUtf8: [D.Utf8, D.LargeUtf8, D.Null, D.Utf8View], Utf8View: [D.Utf8View, D.LargeUtf8, D.Null, D.Utf8] };
export const stringAgg: AggregateFunction = {
  name: 'string_agg',
  signature: signature(sig.oneOf(...TEXT.flatMap((t) => SEP.LargeUtf8.map((s) => sig.exact(t, s))), ...SEP.Utf8View.map((s) => sig.exact(D.Utf8View, s)))),
  returnType: () => D.LargeUtf8,
  create(a) {
    const s = a.scalars[1];
    if (!s) throw notImpl('string_agg delimiter must be a string literal');
    if (!s.isNull && typeof s.value !== 'string') throw notImpl(`string_agg not supported for delimiter "${scalarText(s)}"`);
    return new StringAgg((s.value as string | null) ?? '');
  },
  stateTypes: () => [D.LargeUtf8],
  orderSensitive: true,
  doc: doc('General', 'Concatenates the values of string expressions and places separator values between them. If ordering is required, strings are concatenated in the specified order. This aggregation function can only mix DISTINCT and ORDER BY if the ordering expression is exactly the same as the first argument expression.',
    'string_agg([DISTINCT] expression, delimiter [ORDER BY expression])', ['expression', 'delimiter']),
};

class NthValue implements Accumulator {
  private readonly type: DataType;
  private readonly n: number;
  private readonly rows: Rows;
  private cnt = new Float64Array(0);
  private readonly bytes = new ObjectBytes();
  constructor(type: DataType, n: number) { this.type = type; this.n = n; this.rows = new Rows(type, false); }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    const v = args[0]!;
    this.bytes.note(groups.length, numGroups);
    if (this.n < 0) { this.rows.add(v, groups, numGroups); return; }
    // Counting from the start, later rows are not needed.
    const cnt = (this.cnt = fit(this.cnt, numGroups)), keep: number[] = [];
    for (let i = 0; i < v.length; i++) if (cnt[groups[i]!]!++ < this.n) keep.push(i);
    if (keep.length > 0) { const idx = Int32Array.from(keep); this.rows.add(v.take(idx), idx.map((i) => groups[i]!), numGroups); }
  }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void { this.bytes.note(groups.length, numGroups); this.rows.addLists(state[0]!, groups, numGroups); }
  evaluate(numGroups: number): Vector {
    const { values, offsets } = this.rows.layout(numGroups), at = new Int32Array(numGroups);
    for (let g = 0; g < numGroups; g++) {
      const i = this.n > 0 ? offsets[g]! + this.n - 1 : offsets[g + 1]! + this.n;
      at[g] = i >= offsets[g]! && i < offsets[g + 1]! ? i : -1;
    }
    return values.length === 0 ? Vector.nulls(this.type, numGroups) : values.take(at, true);
  }
  state(numGroups: number): Vector[] { const { values, offsets } = this.rows.layout(numGroups); return [Vector.list(D.List(this.type), offsets, values)]; }
  byteSize(): number { return this.bytes.of(112) + this.bytes.groups * room(this.rows.length / this.bytes.groups) * 64; }
}
export const nthValue: AggregateFunction = {
  name: 'nth_value',
  signature: signature(sig.any(2)),
  returnType: ([t]) => t!,
  create(a) {
    const n = a.scalars[1];
    if (!n || n.isNull || n.type.kind !== 'Int64') throw notImpl(`nth_value not supported for n: ${n ? scalarText(n) : (a.argFields[1]?.name ?? '')}`);
    if (Number(n.value) === 0) throw internalErr('Assertion failed: n != 0: Nth value indices are 1 based. 0 is invalid index');
    return new NthValue(a.returnField.type, Number(n.value));
  },
  stateTypes: (a) => [D.List(a.returnField.type)],
  orderSensitive: true,
  rowsNeeded: (a) => Number(a.scalars[1]!.value),
  rejectsDistinct: true,
  doc: doc('Statistical', 'Returns the nth value in a group of values.', 'nth_value(expression, n ORDER BY expression)'),
};

// -------------------------------------------------------------------------------------------------------- percentiles

/** The fraction argument of a percentile function: a literal, or a column that must be constant within each group. */
export class Fraction {
  private readonly fn: string;
  private readonly descending: boolean;
  private readonly fixed: number | null;
  /** Rows are looked at one by one instead of a batch at a time. This decides which values an error names. */
  private readonly byRow: boolean;
  private seen: Float64Array = new Float64Array(0);
  constructor(a: AggregateArgs, position: number, fn: string) {
    const s = a.scalars[position];
    this.fn = fn;
    this.descending = a.orderBy[0]?.descending === true;
    this.byRow = fn === 'PERCENTILE_CONT' && a.grouped === true && !a.distinct;
    this.fixed = s ? this.check(s) : null;
  }
  private check(s: Scalar): number {
    if (s.isNull) throw planErr(`Percentile value for '${this.fn}' must be Float32 or Float64 (got null)`);
    return this.range((cast(s, D.Float64) as Scalar).value as number);
  }
  private range(p: number): number {
    if (!(p >= 0 && p <= 1)) throw planErr(`Percentile value must be between 0.0 and 1.0 inclusive, ${rustFloat(p)} is invalid`);
    return p;
  }
  /** Reads the fractions of a batch of rows. */
  read(v: Vector | undefined, groups: Int32Array, numGroups: number): void {
    if (this.fixed !== null) return;
    const seen = (this.seen = fitWith(this.seen, numGroups, NaN)), p = v!.plain(), d = p.data as Float64Array, valid = p.validity;
    if (this.byRow) {
      for (let i = 0; i < d.length; i++) if (valid === null || valid[i] === 1) this.settle(groups[i]!, d[i]!, false);
      return;
    }
    const lo = new Float64Array(numGroups).fill(Infinity), hi = new Float64Array(numGroups).fill(-Infinity), odd = new Uint8Array(numGroups);
    for (let i = 0; i < d.length; i++) {
      if (valid !== null && valid[i] === 0) continue;
      const g = numGroups === 1 ? 0 : groups[i]!, x = d[i]!;
      if (x !== x) odd[g] = 1;
      if (x < lo[g]!) lo[g] = x;
      if (x > hi[g]!) hi[g] = x;
    }
    for (let g = 0; g < numGroups; g++) {
      if (odd[g] === 1) throw execErr('Percentile value must be between 0.0 and 1.0 inclusive, NaN is invalid');
      if (lo[g] === Infinity && hi[g] === -Infinity) continue;
      if (lo[g] !== hi[g]) throw this.differ(lo[g]!, hi[g]!);
      if (seen[g] !== lo[g]) this.settle(g, lo[g]!, true);
    }
  }
  private settle(g: number, p: number, newFirst: boolean): void {
    const was = this.seen[g]!;
    if (was === p) return;
    if (was === was) throw newFirst ? this.differ(p, was) : this.differ(was, p);
    try { this.seen[g] = this.range(p); } catch (e) { throw execErr((e as Error).message); }
  }
  private differ(a: number, b: number): Error { return execErr(`Percentile value for '${this.fn}' must be constant across the aggregation, found differing values ${rustFloat(a)} and ${rustFloat(b)}`); }
  get constant(): number | null { return this.fixed === null ? null : this.get(0); }
  get(g: number): number {
    const p = this.fixed ?? (g < this.seen.length ? this.seen[g]! : NaN);
    if (p !== p) throw execErr(`Percentile value for '${this.fn}' could not be determined: no non-null percentile value was seen`);
    return this.descending ? 1 - p : p;
  }
  /** The fractions as a column, without the effect of a descending order. */
  column(n: number): Vector {
    if (this.fixed !== null) return Vector.constant(D.Float64, this.fixed, n);
    this.seen = fitWith(this.seen, n, NaN);
    return Vector.from(D.Float64, Array.from(this.seen.subarray(0, n), (p) => (p === p ? p : null)));
  }
}

/** Moves the value of rank `k` among a[l..r] to position `k`, with nothing larger before it (Floyd and Rivest's SELECT). */
function select(a: Float64Array, l: number, r: number, k: number): void {
  while (r > l) {
    if (r - l > 600) {
      const n = r - l + 1, i = k - l + 1, z = Math.log(n), s = 0.5 * Math.exp((2 * z) / 3), sd = 0.5 * Math.sqrt((z * s * (n - s)) / n) * (i < n / 2 ? -1 : 1);
      select(a, Math.max(l, Math.floor(k - (i * s) / n + sd)), Math.min(r, Math.floor(k + ((n - i) * s) / n + sd)), k);
    }
    const t = a[k]!;
    let i = l, j = r;
    a[k] = a[l]!; a[l] = t;
    if (a[r]! > t) { a[l] = a[r]!; a[r] = t; }
    while (i < j) {
      const x = a[i]!; a[i] = a[j]!; a[j] = x;
      i++; j--;
      while (a[i]! < t) i++;
      while (a[j]! > t) j--;
    }
    if (a[l] === t) { a[l] = a[j]!; a[j] = t; } else { j++; a[r] = a[j]!; a[j] = t; }
    if (j <= k) l = j + 1;
    if (k <= j) r = j - 1;
  }
}

const SCALE = 1_000_000;
/** The value at a `part` of the way between two neighbours. */
export const interpolate = (low: number, high: number, part: number): number => low + (high - low) * (Math.trunc(part * SCALE) / SCALE);
/** The rank that median or percentile_cont asks for, as a fraction, if it is the same for all rows. */
export function constantFraction(f: AggregateFunction, a: AggregateArgs): number | null { return f === median ? 0.5 : new Fraction(a, 1, 'PERCENTILE_CONT').constant; }
const truncDiv = (x: number, d: number): number => Math.trunc(x / d);
/** `lower + (upper - lower) * weight / 10^6` in whole numbers, avoiding a difference that the type cannot hold. */
function between(lower: number | bigint, upper: number | bigint, weight: number, limit: bigint): number | bigint {
  if (typeof lower === 'number' && typeof upper === 'number' && Number.isSafeInteger(upper - lower)) {
    const d = upper - lower, q = truncDiv(d, SCALE);
    return lower + q * weight + truncDiv((d - q * SCALE) * weight, SCALE);
  }
  const l = BigInt(lower), u = BigInt(upper), w = BigInt(weight), s = 1_000_000n;
  return norm(u - l <= limit ? l + ((u - l) * w) / s : (l * (s - w)) / s + (u * w) / s);
}

class Percentile implements Accumulator {
  private readonly type: DataType;
  private readonly rows: Rows;
  private groups = 0;
  private readonly fraction: { get(g: number): number; read?: Fraction['read']; column?: Fraction['column'] };
  constructor(type: DataType, fraction: Percentile['fraction']) { this.type = type; this.rows = new Rows(type, true); this.fraction = fraction; }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.groups = numGroups;
    this.fraction.read?.(args[1], groups, numGroups);
    this.rows.add(args[0]!, groups, numGroups);
  }
  retract(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.rows.remove(args[0]!, groups, numGroups); }
  evaluate(numGroups: number): Vector {
    const { values: v, offsets } = this.rows.layout(numGroups), values = v.plain(), type = this.type;
    if (!isDecimal(type) || values.data instanceof Float64Array) {
      const a = Float64Array.from(values.data as Float64Array), out = new Float64Array(numGroups), limit = isDecimal(type) ? decimalLimit(type) : null;
      let valid: Uint8Array | null = null;
      for (let g = 0; g < numGroups; g++) {
        const lo = offsets[g]!, n = offsets[g + 1]! - lo;
        if (n === 0) { valid ??= new Uint8Array(numGroups).fill(1); valid[g] = 0; continue; }
        const at = this.fraction.get(g) * (n - 1), k = Math.floor(at);
        // NaN sorts last: keep it out of the selection.
        let m = lo + n;
        if (limit === null) for (let i = lo; i < m;) if (a[i] !== a[i]) { a[i] = a[--m]!; a[m] = NaN; } else i++;
        const low = nth(a, lo, m, lo + k);
        if (at === k) { out[g] = low; continue; }
        let high = Infinity;
        if (lo + k + 1 >= m) high = NaN; else for (let i = lo + k + 1; i < m; i++) if (a[i]! < high) high = a[i]!;
        out[g] = limit === null ? interpolate(low, high, at - k) : Number(between(low, high, Math.trunc((at - k) * SCALE), limit));
      }
      return fromDoubles(type, out, numGroups, valid);
    }
    const out: Raw[] = [], limit = decimalLimit(type), all = values.big();
    for (let g = 0; g < numGroups; g++) {
      const lo = offsets[g]!, n = offsets[g + 1]! - lo;
      if (n === 0) { out.push(null); continue; }
      const a = Array.from<bigint>(all.slice(lo, lo + n)).sort((x, y) => (x < y ? -1 : x > y ? 1 : 0));
      const at = this.fraction.get(g) * (n - 1), k = Math.floor(at);
      out.push(at === k ? norm(a[k]!) : between(a[k]!, a[k + 1]!, Math.trunc((at - k) * SCALE), limit));
    }
    return Vector.from(type, out);
  }
  state(numGroups: number): Vector[] {
    const { values, offsets } = this.rows.layout(numGroups);
    return [Vector.list(D.List(this.type), offsets, values), this.fraction.column?.(numGroups) ?? Vector.constant(D.Float64, this.fraction.get(0), numGroups)];
  }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.groups = numGroups;
    this.fraction.read?.(state[1], groups, numGroups);
    this.rows.addLists(state[0]!, groups, numGroups);
  }
  byteSize(): number { const { groups, rows } = this; return groups === 0 ? 0 : room(groups) * 24 + groups * room(rows.length / groups) * (widthOf(this.type) ?? 8); }
}
/** The value of rank `k` among a[lo..end), with -0.0 before 0.0. */
function nth(a: Float64Array, lo: number, end: number, k: number): number {
  if (k >= end) return NaN;
  select(a, lo, end - 1, k);
  if (a[k] !== 0) return a[k]!;
  let below = 0;
  for (let i = lo; i < end; i++) if (a[i]! < 0 || Object.is(a[i], -0)) below++;
  return k - lo < below ? -0 : 0;
}
function createPercentile(a: AggregateArgs, name: string, fraction: () => Percentile['fraction']): Accumulator {
  const t = a.argTypes[0]!, f = fraction();
  if (isNull(t)) return new NullResult(t);
  if (!isDecimal(t) && !t.kind.startsWith('Float')) throw internalErr(`Unsupported datatype for ${name} with ${typeToString(t)}`);
  return new Percentile(t, f);
}
const percentileState = (a: AggregateArgs): DataType[] => (isNull(a.returnField.type) ? [D.Null] : [D.List(a.returnField.type), D.Float64]);
const fractionArg = implicitly(native.Float64, ['Numeric'], native.Float64);
export const percentileCont: AggregateFunction = {
  name: 'percentile_cont',
  aliases: ['quantile_cont'],
  signature: signature(sig.oneOf(
    sig.coercible(exactly('Decimal'), fractionArg),
    sig.coercible(implicitly('Float', ['Numeric'], native.Float64), fractionArg),
  ), 'immutable', ['expr', 'percentile']),
  returnType: ([t]) => t!,
  create: (a) => createPercentile(a, 'percentile_cont', () => new Fraction(a, 1, 'PERCENTILE_CONT')),
  stateTypes: percentileState,
  withinGroup: true,
  /** The ends of the range are just MIN and MAX. */
  simplify(e, info) {
    const p = e.args[1];
    if (p?.kind !== 'literal' || p.value.type.kind !== 'Float64' || (p.value.value !== 0 && p.value.value !== 1) || info.typeOf(e.args[0]!).kind === 'Null') return null;
    const descending = e.orderBy.length > 0 && !e.orderBy[0]!.asc;
    return e.with({ func: (p.value.value === 0) !== descending ? min : max, args: [e.args[0]!], orderBy: [] });
  },
  doc: doc('General', 'Returns the exact percentile of input values, interpolating between values if needed.', 'percentile_cont(percentile) WITHIN GROUP (ORDER BY expression)', ['expression', 'percentile']),
};
export const median: AggregateFunction = {
  name: 'median',
  signature: signature(sig.oneOf(sig.coercible(exactly('Decimal')), sig.coercible(exactly('Float')), sig.coercible(implicitly(native.Float64, ['Integer'], native.Float64)))),
  returnType: ([t]) => t!,
  create: (a) => createPercentile(a, 'median', () => ({ get: () => 0.5 })),
  stateTypes: percentileState,
  doc: doc('General', 'Returns the median value in the specified column.', 'median(expression)'),
};

/** Keep typed rows so a final group can count values across partition boundaries. */
class Mode implements Accumulator {
  private readonly rows: Rows;
  private readonly type: DataType;
  constructor(type: DataType) { this.type = type; this.rows = new Rows(type, true); }
  update(args: readonly Vector[], groups: Int32Array, n: number): void { this.rows.add(args[0]!, groups, n); }
  merge(state: readonly Vector[], groups: Int32Array, n: number): void { this.rows.addLists(state[0]!, groups, n); }
  state(n: number): Vector[] {
    const { values, offsets } = this.rows.layout(n);
    return [Vector.list(D.List(this.type), offsets, values)];
  }
  evaluate(n: number): Vector {
    const { values, offsets } = this.rows.layout(n);
    const winners = new Int32Array(n).fill(-1);
    const compare = (a: number, b: number) => cmpRaw(this.type, values.get(a), values.get(b));
    for (let g = 0; g < n; g++) {
      const start = offsets[g]!, end = offsets[g + 1]!;
      if (start === end) continue;
      const indices = Int32Array.from({ length: end - start }, (_, i) => start + i).sort(compare);
      let best = 0;
      for (let i = 0; i < indices.length;) {
        const first = i++;
        while (i < indices.length && compare(indices[first]!, indices[i]!) === 0) i++;
        if (i - first > best) { best = i - first; winners[g] = indices[first]!; }
      }
    }
    return values.length === 0 ? Vector.nulls(this.type, n) : values.take(winners, true);
  }
  byteSize(): number { return this.rows.valueBytes() + this.rows.length * 12 + room(this.rows.batches) * 40; }
}

export const mode: AggregateFunction = {
  name: 'mode', signature: signature(sig.any(1)), returnType: ([type]) => type!,
  returnField: ([field]) => field!.withNullable(true).withName('mode'),
  create: (args) => new Mode(args.argTypes[0]!),
  stateTypes: (args) => [D.List(args.argTypes[0]!)],
  doc: doc('General', 'Returns the most frequent non-null value, choosing the smallest value on ties.', 'mode(expression)'),
};
