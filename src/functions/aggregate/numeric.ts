/* count, sum and avg. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, type DataType, type DecimalType, DECIMAL_MAX, Field, isDecimal, isFloat, isInteger, typeToString } from '../../arrow/datatype.ts';
import { Scalar, Vector, type Raw, type WideData } from '../../arrow/vector.ts';
import { decimalLimit } from '../../arrow/arith.ts';
import { AggregateExpr } from '../../logical/expr.ts';
import { exactly, implicitly, native, sig, signature } from '../signature.ts';
import type { Accumulator, AggregateArgs, AggregateFunction } from '../types.ts';
import { execErr, notImpl } from '../../util/errors.ts';
import { MAX_SAFE, norm, pow10 } from '../../util/num.ts';
import { cls, perKey } from '../../util/specialize.ts';
import { IntervalValue } from '../../util/time.ts';
import { allValid, counts, doc, doubles, fit, whereNonZero } from './state.ts';

const NONE = new Float64Array(0);

// -------------------------------------------------------------------------------------------------------------- count

function countRows(valid: Uint8Array | null, groups: Int32Array, n: number, one: boolean, by: number, c: Float64Array): void {
  if (one) {
    let k = n;
    if (valid !== null) { k = 0; for (let i = 0; i < n; i++) k += valid[i]!; }
    c[0]! += k * by;
  } else if (valid === null) for (let i = 0; i < n; i++) c[groups[i]!]! += by;
  else for (let i = 0; i < n; i++) c[groups[i]!]! += valid[i]! * by;
}
export function addDoubles(d: ArrayLike<number>, valid: Uint8Array | null, groups: Int32Array, n: number, into: Float64Array): void {
  for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) into[groups[i]!]! += d[i]!;
}

class Count implements Accumulator {
  private c = NONE;
  private readonly type: DataType;
  constructor(type: DataType) { this.type = type; }
  private add(args: readonly Vector[], groups: Int32Array, numGroups: number, by: number): void {
    this.c = fit(this.c, numGroups);
    countRows(allValid(args), groups, args.length === 0 ? groups.length : args[0]!.length, numGroups === 1, by, this.c);
  }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.add(args, groups, numGroups, 1); }
  retract(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.add(args, groups, numGroups, -1); }
  evaluate(numGroups: number): Vector { this.c = fit(this.c, numGroups); return counts(this.c, numGroups, this.type); }
  state(numGroups: number): Vector[] { return [this.evaluate(numGroups)]; }
  merge([c]: readonly Vector[], groups: Int32Array, numGroups: number): void { this.c = fit(this.c, numGroups); addDoubles(c!.plain().data as Float64Array, null, groups, c!.length, this.c); }
  byteSize(): number { return this.c.byteLength; }
}
export const count: AggregateFunction = {
  name: 'count',
  signature: signature(sig.oneOf(sig.variadicAny, sig.nullary)),
  returnType: () => D.Int64,
  returnField: () => new Field('count', D.Int64, false),
  emptyValue: () => Scalar.int64(0),
  create: () => new Count(D.Int64),
  stateTypes: () => [D.Int64],
  doc: doc('General', 'Returns the number of non-null values in the specified column. To include null values in the total count, use `count(*)`.', 'count(expression)'),
};

// ---------------------------------------------------------------------------------------------------------------- sum

const addF64 = perKey((d: ArrayLike<number>, valid: Uint8Array | null, groups: Int32Array, n: number, one: boolean, by: number, sum: Float64Array, cnt: Float64Array): void => {
  if (one) {
    let s = sum[0]!, c = 0;
    if (valid === null) { if (by === 1) for (let i = 0; i < n; i++) s += d[i]!; else for (let i = 0; i < n; i++) s -= d[i]!; c = n; }
    else for (let i = 0; i < n; i++) if (valid[i] === 1) { s += by * d[i]!; c++; }
    sum[0] = s;
    cnt[0]! += by * c;
  } else if (valid === null) for (let i = 0; i < n; i++) { const g = groups[i]!; sum[g]! += by * d[i]!; cnt[g]! += by; }
  else for (let i = 0; i < n; i++) if (valid[i] === 1) { const g = groups[i]!; sum[g]! += by * d[i]!; cnt[g]! += by; }
});
/** The sum of a batch added up in the order of Arrow's kernel: in four interleaved sums, or two if there are nulls. */
function batchSum(d: ArrayLike<number>, valid: Uint8Array | null, n: number): number {
  let a = 0, b = 0, c = 0, e = 0, i = 0;
  if (valid !== null) {
    for (; i < n; i++) if (valid[i] === 1) if ((i & 1) === 0) a += d[i]!; else b += d[i]!;
    return a + b;
  }
  for (const end = n - (n & 3); i < end; i += 4) { a += d[i]!; b += d[i + 1]!; c += d[i + 2]!; e += d[i + 3]!; }
  if (i < n) a += d[i]!;
  if (i + 1 < n) b += d[i + 1]!;
  if (i + 2 < n) c += d[i + 2]!;
  return a + c + (b + e);
}
/** Sums and counts of doubles. Without GROUP BY every batch is summed on its own first, which rounds differently. */
class Doubles {
  private readonly grouped: boolean;
  sum = NONE;
  cnt = NONE;
  constructor(grouped: boolean) { this.grouped = grouped; }
  resize(n: number): void { this.sum = fit(this.sum, n); this.cnt = fit(this.cnt, n); }
  /** Adds or, with `by` = -1, takes away values. Their number goes to `cnt`. */
  add(v: Vector, groups: Int32Array, numGroups: number, by: number, cnt: Float64Array | null = null): void {
    const p = v.plain(), d = p.data as Float64Array, valid = p.nullCount === 0 ? null : p.validity;
    this.resize(numGroups);
    cnt ??= this.cnt;
    if (this.grouped || numGroups !== 1) { addF64(cls(d))(d, valid, groups, p.length, numGroups === 1, by, this.sum, cnt); return; }
    this.sum[0]! += by * batchSum(d, valid, p.length);
    cnt[0]! += by * (p.length - p.nullCount);
  }
}
class SumFloat implements Accumulator {
  private readonly of: Doubles;
  constructor(grouped: boolean) { this.of = new Doubles(grouped); }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.of.add(args[0]!, groups, numGroups, 1); }
  retract(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.of.add(args[0]!, groups, numGroups, -1); }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void { this.of.add(state[0]!, groups, numGroups, 1); }
  evaluate(numGroups: number): Vector { const { of } = this; of.resize(numGroups); return doubles(of.sum, numGroups).withValidity(whereNonZero(of.cnt, numGroups)); }
  state(numGroups: number): Vector[] { return [this.evaluate(numGroups)]; }
  byteSize(): number { return this.of.sum.byteLength; }
}

/** Adds rows from `from` on until a sum would no longer be exact, and returns the row it stopped at. */
const addExact = perKey((d: ArrayLike<number>, valid: Uint8Array | null, groups: Int32Array, from: number, n: number, one: boolean, by: number, lo: Float64Array, cnt: Float64Array): number => {
  if (one) {
    let s = lo[0]!, c = 0, i = from;
    if (valid === null) {
      for (; i < n; i++) { const t = s + by * d[i]!; if (t > 9007199254740991 || t < -9007199254740991) break; s = t; }
      c = i - from;
    } else for (; i < n; i++) if (valid[i] === 1) { const t = s + by * d[i]!; if (t > 9007199254740991 || t < -9007199254740991) break; s = t; c++; }
    lo[0] = s;
    cnt[0]! += by * c;
    return i;
  }
  if (valid === null) {
    for (let i = from; i < n; i++) {
      const g = groups[i]!, t = lo[g]! + by * d[i]!;
      if (t > 9007199254740991 || t < -9007199254740991) return i;
      lo[g] = t; cnt[g]! += by;
    }
  } else {
    for (let i = from; i < n; i++) {
      if (valid[i] === 0) continue;
      const g = groups[i]!, t = lo[g]! + by * d[i]!;
      if (t > 9007199254740991 || t < -9007199254740991) return i;
      lo[g] = t; cnt[g]! += by;
    }
  }
  return n;
});
const addBig = perKey((d: ArrayLike<bigint>, valid: Uint8Array | null, groups: Int32Array, n: number, one: boolean, by: number, hi: { [i: number]: bigint }, cnt: Float64Array): void => {
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    const g = one ? 0 : groups[i]!;
    hi[g] = by === 1 ? hi[g]! + d[i]! : hi[g]! - d[i]!;
    cnt[g]! += by;
  }
});
/** Exact wrapping sums of integers: doubles as long as they are exact, with the excess carried over to bigints. */
class WideSum {
  private readonly bits: number;
  private readonly signed: boolean;
  private lo = NONE;
  private hi: BigInt64Array | bigint[] | null = null;
  /** `type` decides where sums wrap around. */
  constructor(type: DataType) {
    this.signed = type.kind !== 'UInt64';
    this.bits = type.kind === 'Decimal32' ? 32 : type.kind === 'Decimal128' ? 128 : type.kind === 'Decimal256' ? 256 : 64;
  }
  resize(n: number): void {
    this.lo = fit(this.lo, n);
    if (this.hi !== null) this.growHigh(n);
  }
  private growHigh(n: number): BigInt64Array | bigint[] {
    // Sums that wrap at 64 bits or less can use fixed-width storage: only the low bits matter in the end.
    if (this.bits <= 64) return (this.hi = fit((this.hi as BigInt64Array | null) ?? new BigInt64Array(0), n));
    const h = (this.hi ??= []) as bigint[];
    while (h.length < n) h.push(0n);
    return h;
  }
  add(v: Vector, groups: Int32Array, numGroups: number, by: number, cnt: Float64Array): void {
    const n = v.length, d = v.data as WideData, valid = v.nullCount === 0 ? null : v.validity, one = numGroups === 1;
    this.resize(numGroups);
    if (!(d instanceof Float64Array)) {
      const hi = this.growHigh(numGroups);
      addBig(cls(d) + cls(hi))(d, valid, groups, n, one, by, hi, cnt);
      return;
    }
    const lo = this.lo, run = addExact(cls(d));
    let i = run(d, valid, groups, 0, n, one, by, lo, cnt);
    while (i < n) {
      const hi = this.growHigh(numGroups), g = one ? 0 : groups[i]!;
      hi[g]! += BigInt(lo[g]!);
      lo[g] = 0;
      i = run(d, valid, groups, i, n, one, by, lo, cnt);
    }
  }
  get(i: number): number | bigint {
    const l = this.lo[i]!, h = this.hi === null ? 0n : this.hi[i]!;
    if (h === 0n && (this.bits !== 32 || Math.abs(l) < 2147483648) && (this.signed || l >= 0)) return l;
    const s = h + BigInt(l);
    return norm(this.signed ? BigInt.asIntN(this.bits, s) : BigInt.asUintN(this.bits, s));
  }
  column(type: DataType, n: number, valid: Uint8Array | null): Vector {
    if (this.hi === null && this.bits !== 32 && this.signed) return new Vector(type, n, this.lo.slice(0, n), valid);
    return collect(type, n, valid, (i) => this.get(i));
  }
  byteSize(): number { return (this.lo.length * this.bits) / 8; }
}
/** A column of `f(i)` where valid. */
function collect(type: DataType, n: number, valid: Uint8Array | null, f: (i: number) => Raw): Vector {
  const out = new Array<Raw>(n);
  for (let i = 0; i < n; i++) out[i] = valid !== null && valid[i] === 0 ? null : f(i);
  return Vector.from(type, out);
}

class SumWide implements Accumulator {
  private readonly type: DataType;
  private readonly sums: WideSum;
  private cnt = NONE;
  constructor(type: DataType) { this.type = type; this.sums = new WideSum(type); }
  private add(v: Vector, groups: Int32Array, numGroups: number, by: number): void {
    this.cnt = fit(this.cnt, numGroups);
    this.sums.add(v.plain(), groups, numGroups, by, this.cnt);
  }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.add(args[0]!, groups, numGroups, 1); }
  retract(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.add(args[0]!, groups, numGroups, -1); }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void { this.add(state[0]!, groups, numGroups, 1); }
  evaluate(numGroups: number): Vector {
    this.cnt = fit(this.cnt, numGroups); this.sums.resize(numGroups);
    return this.sums.column(this.type, numGroups, whereNonZero(this.cnt, numGroups));
  }
  state(numGroups: number): Vector[] { return [this.evaluate(numGroups)]; }
  byteSize(): number { return this.sums.byteSize(); }
}

/** Interval parts are summed separately, each wrapping around at its own width. */
class SumInterval implements Accumulator {
  private readonly type: DataType;
  private months = new Int32Array(0);
  private days = new Int32Array(0);
  private nanos = new BigInt64Array(0);
  private cnt = NONE;
  constructor(type: DataType) { this.type = type; }
  private resize(n: number): void { this.months = fit(this.months, n); this.days = fit(this.days, n); this.nanos = fit(this.nanos, n); this.cnt = fit(this.cnt, n); }
  private add(v: Vector, groups: Int32Array, numGroups: number, by: 1 | -1): void {
    this.resize(numGroups);
    for (let i = 0; i < v.length; i++) {
      const x = v.get(i) as IntervalValue | null, g = groups[i]!;
      if (x === null) continue;
      this.months[g]! += by * x.months; this.days[g]! += by * x.days; this.nanos[g]! += by === 1 ? x.nanos : -x.nanos; this.cnt[g]! += by;
    }
  }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.add(args[0]!, groups, numGroups, 1); }
  retract(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.add(args[0]!, groups, numGroups, -1); }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void { this.add(state[0]!, groups, numGroups, 1); }
  evaluate(numGroups: number): Vector {
    this.resize(numGroups);
    const ms = this.type.kind === 'Interval' && this.type.unit === 'DayTime';
    const wrap = (x: bigint): bigint => (ms ? BigInt.asIntN(32, x / 1_000_000n) * 1_000_000n : x);
    return collect(this.type, numGroups, whereNonZero(this.cnt, numGroups), (i) => new IntervalValue(this.months[i]!, this.days[i]!, wrap(this.nanos[i]!)));
  }
  state(numGroups: number): Vector[] { return [this.evaluate(numGroups)]; }
  byteSize(): number { return this.cnt.length * 16; }
}

export const sum: AggregateFunction = {
  name: 'sum',
  signature: signature(sig.oneOf(
    sig.coercible(exactly('Decimal')),
    sig.coercible(implicitly(native.UInt64, [native.UInt8, native.UInt16, native.UInt32], native.UInt64)),
    sig.coercible(implicitly(native.Int64, [native.Int8, native.Int16, native.Int32], native.Int64)),
    sig.coercible(implicitly(native.Float64, ['Float'], native.Float64)),
    sig.coercible(exactly('Duration')),
    sig.coercible(exactly('Interval')),
  )),
  returnType([t]) {
    if (isDecimal(t!)) return D[t.kind](Math.min(DECIMAL_MAX[t.kind], t.precision + 10), t.scale);
    if (['Int64', 'UInt64', 'Float64', 'Duration', 'Interval'].includes(t!.kind)) return t!;
    throw execErr(`[return_type] SUM not supported for ${typeToString(t!)}`);
  },
  create(a) {
    const t = a.returnField.type;
    if (t.kind === 'Float64') return new SumFloat(a.grouped === true);
    if (t.kind === 'Interval') return new SumInterval(t);
    if (isDecimal(t) || t.kind === 'Int64' || t.kind === 'UInt64' || t.kind === 'Duration') return new SumWide(t);
    throw notImpl(`Sum not supported for ${a.returnField.name}: ${typeToString(t)}`);
  },
  stateTypes: (a) => [a.returnField.type],
  /** `sum(x + 1)` is `sum(x) + 1 * count(x)`. */
  splitConstant(e, arg, op, constant) {
    const t = constant.value.type;
    return op !== '+' || !(isInteger(t) || isFloat(t)) ? null : e.with({ args: [arg] }).add(constant.mul(new AggregateExpr(count, [arg]).cast(t)));
  },
  doc: doc('General', 'Returns the sum of all values in the specified column.', 'sum(expression)'),
};

// ---------------------------------------------------------------------------------------------------------------- avg

class AvgFloat implements Accumulator {
  private readonly of: Doubles;
  private spare = NONE;
  constructor(grouped: boolean) { this.of = new Doubles(grouped); }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.of.add(args[0]!, groups, numGroups, 1); }
  retract(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.of.add(args[0]!, groups, numGroups, -1); }
  evaluate(numGroups: number): Vector {
    this.of.resize(numGroups);
    const out = new Float64Array(numGroups), { sum: s, cnt: c } = this.of;
    for (let i = 0; i < numGroups; i++) out[i] = c[i] === 0 ? 0 : s[i]! / c[i]!;
    return new Vector(D.Float64, numGroups, out, whereNonZero(c, numGroups));
  }
  state(numGroups: number): Vector[] {
    this.of.resize(numGroups);
    const { sum, cnt } = this.of, valid = whereNonZero(cnt, numGroups);
    return [counts(cnt, numGroups).withValidity(valid), doubles(sum, numGroups).withValidity(valid)];
  }
  merge([c, s]: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.of.add(s!, groups, numGroups, 1, (this.spare = fit(this.spare, numGroups)));
    addDoubles(c!.plain().data as Float64Array, c!.validBytes(), groups, c!.length, this.of.cnt);
  }
  byteSize(): number { return this.of.sum.byteLength * 2; }
}

/** Dialects may delegate only some types to a built-in. Keep any custom window methods intact. */
export function floatSumKind(acc: Accumulator): 'sum' | 'avg' | null {
  const proto = Object.getPrototypeOf(acc);
  if (proto !== SumFloat.prototype && proto !== AvgFloat.prototype) return null;
  if (acc.update !== proto.update || acc.retract !== proto.retract || acc.evaluate !== proto.evaluate) return null;
  return proto === SumFloat.prototype ? 'sum' : 'avg';
}

/** The type decimals are summed in: thirteen digits more than the input, for up to 10^13 rows. */
function avgSumType(t: DataType): DataType {
  if (!isDecimal(t)) return t;
  const need = Math.max(t.precision + 13, DECIMAL_MAX[t.kind]);
  return need <= 18 ? D.Decimal64(18, t.scale) : need <= 38 ? D.Decimal128(38, t.scale) : D.Decimal256(76, t.scale);
}
class AvgWide implements Accumulator {
  private readonly type: DataType;
  private readonly sumType: DataType;
  private readonly sums: WideSum;
  private cnt = NONE;
  private spare = NONE;
  constructor(input: DataType, type: DataType) { this.type = type; this.sumType = avgSumType(input); this.sums = new WideSum(this.sumType); }
  private resize(n: number): void { this.cnt = fit(this.cnt, n); this.sums.resize(n); }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.resize(numGroups); this.sums.add(args[0]!.plain(), groups, numGroups, 1, this.cnt); }
  retract(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.resize(numGroups); this.sums.add(args[0]!.plain(), groups, numGroups, -1, this.cnt); }
  evaluate(numGroups: number): Vector {
    this.resize(numGroups);
    const { type, sumType: st, sums, cnt } = this;
    const dec = isDecimal(type), power = dec ? type.scale - (st as DecimalType).scale : 0;
    const mul = 10 ** power, safe = MAX_SAFE / mul, bigMul = pow10(power);
    const limit = dec ? decimalLimit(st as DecimalType) : 0n, top = dec ? pow10(type.precision) : 0n, topN = Number(top);
    const overflow = (): Error => execErr('Arithmetic Overflow in AvgAccumulator');
    return collect(type, numGroups, whereNonZero(cnt, numGroups), (i) => {
      const s = sums.get(i), c = cnt[i]!;
      if (typeof s === 'number' && Math.abs(s) <= safe) {
        const r = Math.trunc((s * mul) / c) + 0;
        if (dec && Math.abs(r) >= topN) throw overflow();
        return r;
      }
      const x = BigInt(s) * bigMul;
      if (dec && (x > limit || x < -limit - 1n)) throw overflow();
      const r = x / BigInt(c);
      if (dec && (r >= top || r <= -top)) throw overflow();
      return norm(r);
    });
  }
  state(numGroups: number): Vector[] {
    this.resize(numGroups);
    const valid = whereNonZero(this.cnt, numGroups);
    return [counts(this.cnt, numGroups).withValidity(valid), this.sums.column(this.sumType, numGroups, valid)];
  }
  merge([c, s]: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups);
    addDoubles(c!.plain().data as Float64Array, c!.validBytes(), groups, c!.length, this.cnt);
    this.sums.add(s!.plain(), groups, numGroups, 1, (this.spare = fit(this.spare, numGroups)));
  }
  byteSize(): number { return this.cnt.byteLength + this.sums.byteSize(); }
}

export const avg: AggregateFunction = {
  name: 'avg',
  aliases: ['mean'],
  signature: signature(sig.oneOf(
    sig.coercible(exactly('Decimal')),
    sig.coercible(exactly('Duration')),
    sig.coercible(implicitly(native.Float64, ['Integer', 'Float'], native.Float64)),
  )),
  returnType([t]) {
    if (!isDecimal(t!)) return t!.kind === 'Duration' ? t! : D.Float64;
    const p = Math.min(76, t.precision + 4), s = Math.min(76, t.scale + 4), from = DECIMAL_MAX[t.kind];
    return p <= 9 && from <= 9 ? D.Decimal32(p, s) : p <= 18 && from <= 18 ? D.Decimal64(p, s) : p <= 38 && from <= 38 ? D.Decimal128(p, s) : D.Decimal256(p, s);
  },
  create(a) {
    const t = a.argTypes[0]!, r = a.returnField.type;
    if (t.kind === 'Null') { const types = `(${typeToString(t)} --> ${typeToString(r)})`; throw a.grouped === true && !a.distinct ? notImpl(`AvgGroupsAccumulator for ${types}`) : execErr(`AvgAccumulator for ${types}`); }
    if (a.distinct && t.kind === 'Duration') throw execErr(`AVG(DISTINCT) for (${typeToString(t)} --> ${typeToString(r)}) not supported`);
    return r.kind === 'Float64' ? new AvgFloat(a.grouped === true) : new AvgWide(t, r);
  },
  stateTypes: (a: AggregateArgs) => [D.UInt64, a.returnField.type.kind === 'Float64' ? D.Float64 : avgSumType(a.argTypes[0]!)],
  doc: doc('General', 'Returns the average of numeric values in the specified column.', 'avg(expression)'),
};
