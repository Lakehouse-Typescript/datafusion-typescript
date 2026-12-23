import { DataType as D, type DataType, type DecimalType, isDecimal, isFloat, isInteger, intWidth, typeToString, type TimeUnit, type TimestampType } from './datatype.ts';
import { Vector, Scalar, type Datum, type BigData, type WideData, type NumData, allocBig, allocNum, andValidity, storageOf, isBig, type Raw } from './vector.ts';
import { compile, cls } from '../util/specialize.ts';
import { MAX_SAFE, I64_MAX, I64_MIN, f16round, norm, pow10, pow10n } from '../util/num.ts';
import { arrowErr, internalErr, planErr } from '../util/errors.ts';
import { IntervalValue, MAX_DAY, MIN_DAY, addMonthsToDays, getZone, localToOffset, floorDivBig, NS_PER_SEC, NS_PER_DAY } from '../util/time.ts';
import { arithmeticType, type Operator } from './coercion.ts';

/** An operation on two numbers, or on dates, times and intervals. */
export type ArithOp = '+' | '-' | '*' | '/' | '%';
type NumKernel = (a: ArrayLike<number> | number, b: ArrayLike<number> | number, out: NumData, n: number, p: number, q: number) => number;

const kernels = new Map<string, NumKernel>();
/** Loops `expr` (in terms of a, b and the constants p, q) over vector or scalar operands; returns 1 if any result was not an exact integer. */
function kernel(expr: string, checked: boolean, a: ArrayLike<number> | number, b: ArrayLike<number> | number, out: NumData, fn: (a: number, b: number, p: number, q: number) => number): NumKernel {
  const ka = typeof a === 'number' ? 's' : cls(a), kb = typeof b === 'number' ? 's' : cls(b);
  const key = `${expr}|${checked}|${ka}|${kb}|${cls(out)}`;
  let k = kernels.get(key);
  if (!k) {
    const body = `${ka === 's' ? 'const a=A;' : ''}${kb === 's' ? 'const b=B;' : ''}let bad=0;for(let i=0;i<n;i++){${ka === 's' ? '' : 'const a=A[i];'}${kb === 's' ? '' : 'const b=B[i];'}const r=${expr};out[i]=r;${checked ? `if(!(r<=${MAX_SAFE}&&r>=-${MAX_SAFE}))bad=1;` : ''}}return bad;`;
    k = compile<NumKernel>(['A', 'B', 'out', 'n', 'p', 'q'], body, () => (A, B, o, n, p, q) => {
      let bad = 0;
      for (let i = 0; i < n; i++) {
        const r = fn(typeof A === 'number' ? A : A[i]!, typeof B === 'number' ? B : B[i]!, p, q);
        o[i] = r;
        if (checked && !(r <= MAX_SAFE && r >= -MAX_SAFE)) bad = 1;
      }
      return bad;
    });
    kernels.set(key, k);
  }
  return k;
}
const FN: Record<string, (a: number, b: number, p: number, q: number) => number> = {
  'a+b': (a, b) => a + b, 'a-b': (a, b) => a - b, 'a*b': (a, b) => a * b, 'a/b': (a, b) => a / b, 'a%b': (a, b) => a % b,
  'a*b+0': (a, b) => a * b + 0, 'a%b+0': (a, b) => a % b + 0, 'Math.trunc(a/b)+0': (a, b) => Math.trunc(a / b) + 0,
  'Math.imul(a,b)': (a, b) => Math.imul(a, b), 'Math.trunc(a/b)': (a, b) => Math.trunc(a / b),
  'a*p+b*q': (a, b, p, q) => a * p + b * q, 'a*p-b*q': (a, b, p, q) => a * p - b * q, 'Math.trunc(a*p/(b*q))+0': (a, b, p, q) => Math.trunc((a * p) / (b * q)) + 0,
};
const run = (expr: string, checked: boolean, a: ArrayLike<number> | number, b: ArrayLike<number> | number, out: NumData, n: number, p = 1, q = 1): number =>
  kernel(expr, checked, a, b, out, FN[expr]!)(a, b, out, n, p, q);

const isNum = (d: unknown): d is NumData => !Array.isArray(d) && !(d instanceof BigInt64Array) && !(d instanceof BigUint64Array);

/** Validity of a two-operand result. A null scalar makes everything null. */
function validityOf(l: Datum, r: Datum): Uint8Array | null {
  return andValidity(l instanceof Vector ? l.validity : null, r instanceof Vector ? r.validity : null);
}
function overflow(l: Raw | string, op: string, r: Raw | string): Error { return arrowErr(`Arithmetic overflow: Overflow happened on: ${String(l)} ${op} ${String(r)}`); }
export const divByZero = (): Error => arrowErr('Divide by zero error');

function hasZeroDivisor(r: Datum, valid: Uint8Array | null, n: number): boolean {
  if (r instanceof Scalar) {
    if (r.value != 0) return false;
    if (valid === null) return n > 0;
    return valid.includes(1);
  }
  const d = r.data as ArrayLike<number | bigint>;
  for (let i = 0; i < n; i++) if (d[i] == 0 && (valid === null || valid[i] === 1)) return true;
  return false;
}

/** Evaluates `l op r`. Both operands must already have types that `arithmeticType` accepts. */
export function arith(op: ArithOp, l: Datum, r: Datum, n: number, checked = false): Datum {
  if (l instanceof Scalar && r instanceof Scalar) {
    const v = arith(op, l.toVector(1), r, 1, checked);
    return v instanceof Scalar ? v : Scalar.fromVector(v, 0);
  }
  if (l instanceof Vector && l.codes !== null) {
    if (r instanceof Scalar && l.dict!.length < l.length && !r.isNull && op !== '/' && op !== '%') return overDict(l, (d) => arith(op, d, r, d.length, checked));
    l = l.plain();
  }
  if (r instanceof Vector && r.codes !== null) {
    if (l instanceof Scalar && r.dict!.length < r.length && !l.isNull && op !== '/' && op !== '%') return overDict(r, (d) => arith(op, l, d, d.length, checked));
    r = r.plain();
  }
  const lt = l.type, rt = r.type;
  const t = resultType(op, lt, rt);
  if ((l instanceof Scalar && l.isNull) || (r instanceof Scalar && r.isNull)) return Scalar.null(t);
  const valid = validityOf(l, r);
  if (isFloat(lt) && isFloat(rt)) {
    const out = allocNum(storageOf(t), n) as Float64Array;
    run(op === '+' ? 'a+b' : op === '-' ? 'a-b' : op === '*' ? 'a*b' : op === '/' ? 'a/b' : 'a%b', false, num(l), num(r), out, n);
    if (t.kind === 'Float16') for (let i = 0; i < n; i++) out[i] = f16round(out[i]!);
    return new Vector(t, n, out, valid);
  }
  if (isInteger(lt)) return intArith(op, l, r, n, t, valid, checked);
  if (isDecimal(lt) && isDecimal(rt)) return decimalArith(op, l, r, n, t as DecimalType, valid);
  return temporalArith(op, l, r, n, t, valid);
}
function resultType(op: ArithOp, lt: DataType, rt: DataType): DataType {
  if (op === '-' && (lt.kind === 'Date32' || lt.kind === 'Date64') && lt.kind === rt.kind) return D.Int64;
  if ((lt.kind === 'Time32' || lt.kind === 'Time64') && rt.kind === 'Interval') return lt;
  if (lt.kind === 'Interval' && (rt.kind === 'Time32' || rt.kind === 'Time64')) return rt;
  const t = arithmeticType(op as Operator, lt, rt);
  if (typeof t === 'string') throw internalErr(t);
  return t;
}
const num = (d: Datum): ArrayLike<number> | number => (d instanceof Scalar ? (d.value as number) : (d.data as Float64Array));
const bigAt = (d: Datum): ((i: number) => bigint) => {
  if (d instanceof Scalar) { const v = BigInt(d.value as number | bigint); return () => v; }
  const x = d.data as WideData | NumData;
  return isNum(x) ? (i) => BigInt(x[i]!) : (i) => (x as bigint[])[i]!;
};
/** Applies `f` to the dictionary of an encoded column and keeps the encoding. */
export function overDict(v: Vector, f: (dict: Vector) => Datum): Vector {
  const d = f(v.dict!);
  const dv = d instanceof Scalar ? d.toVector(v.dict!.length) : d;
  if (dv.codes !== null) { const inner = dv.codes, codes = new Int32Array(v.length); for (let i = 0; i < codes.length; i++) codes[i] = inner[v.codes![i]!]!; return Vector.encoded(dv.type, codes, dv.dict!, andValidity(v.validity, dv.validity === null ? null : dv.validity)); }
  return Vector.encoded(dv.type, v.codes!, dv, v.validity);
}

function intArith(op: ArithOp, l: Datum, r: Datum, n: number, t: DataType, valid: Uint8Array | null, checked: boolean): Vector {
  if ((op === '/' || op === '%') && hasZeroDivisor(r, valid, n)) throw divByZero();
  const bits = intWidth(t), unsigned = t.kind.startsWith('U');
  if (bits < 64) {
    const out = allocNum(storageOf(t), n);
    if (checked && op !== '%') {
      const w = new Float64Array(n);
      run(op === '+' ? 'a+b' : op === '-' ? 'a-b' : op === '*' ? 'a*b' : 'Math.trunc(a/b)', false, num(l), num(r), w, n);
      const hi = unsigned ? 2 ** bits - 1 : 2 ** (bits - 1) - 1, lo = unsigned ? 0 : -(2 ** (bits - 1));
      for (let i = 0; i < n; i++) if ((w[i]! > hi || w[i]! < lo) && (valid === null || valid[i] === 1)) throw overflow(at(l, i), op, at(r, i));
      out.set(w);
      return new Vector(t, n, out, valid);
    }
    run(op === '+' ? 'a+b' : op === '-' ? 'a-b' : op === '*' ? (bits === 32 ? 'Math.imul(a,b)' : 'a*b') : op === '/' ? 'Math.trunc(a/b)' : 'a%b', false, num(l), num(r), out, n);
    if (op === '/' && !unsigned) {
      const lo = -(2 ** (bits - 1));
      for (let i = 0; i < n; i++) if (out[i] === lo && at(r, i) === -1 && (valid === null || valid[i] === 1)) throw overflow(lo, op, -1);
    }
    return new Vector(t, n, out, valid);
  }
  const lb = l instanceof Scalar ? typeof l.value === 'bigint' : isBig(l.data), rb = r instanceof Scalar ? typeof r.value === 'bigint' : isBig(r.data);
  if (!lb && !rb) {
    const out = new Float64Array(n);
    const bad = run(op === '+' ? 'a+b' : op === '-' ? 'a-b' : op === '*' ? 'a*b+0' : op === '/' ? 'Math.trunc(a/b)+0' : 'a%b+0', op !== '/' && op !== '%', num(l), num(r), out, n);
    let neg = false;
    if (unsigned && op === '-') for (let i = 0; i < n; i++) if (out[i]! < 0) { neg = true; break; }
    if (op === '/' || op === '%') clearNulls(out, valid);
    if (!bad && !neg) return new Vector(t, n, out, valid);
  }
  const a = bigAt(l), b = bigAt(r), out = allocBig(t, n);
  const wrap = unsigned ? (x: bigint) => BigInt.asUintN(64, x) : (x: bigint) => BigInt.asIntN(64, x);
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    const x = a(i), y = b(i);
    const v = op === '+' ? x + y : op === '-' ? x - y : op === '*' ? x * y : op === '/' ? x / y : x % y;
    const w = wrap(v);
    if (w !== v && (checked || op === '/')) throw overflow(x.toString(), op, y.toString());
    out[i] = w;
  }
  return shrink(new Vector(t, n, out, valid));
}
/** Dividing by what is stored for a null can give Infinity or NaN, which no 64-bit integer can hold. */
function clearNulls(out: Float64Array, valid: Uint8Array | null): void {
  if (valid !== null) for (let i = 0; i < valid.length; i++) if (valid[i] === 0) out[i] = 0;
}
const at = (d: Datum, i: number): Raw => (d instanceof Scalar ? d.value : d.get(i));

/** Goes back to double storage when every value fits. */
export function shrink(v: Vector): Vector {
  const d = v.data as WideData;
  if (!isBig(d)) return v;
  const out = new Float64Array(v.length);
  for (let i = 0; i < out.length; i++) {
    const x = d[i]!;
    if (x > 9007199254740991n || x < -9007199254740991n) return v;
    out[i] = Number(x);
  }
  return new Vector(v.type, v.length, out, v.validity);
}

function decimalArith(op: ArithOp, l: Datum, r: Datum, n: number, t: DecimalType, valid: Uint8Array | null): Vector {
  const lt = l.type as DecimalType, rt = r.type as DecimalType;
  let p = 0, q = 0; // powers of ten applied to each side
  if (op === '+' || op === '-' || op === '%') { p = t.scale - lt.scale; q = t.scale - rt.scale; }
  else if (op === '/') { const m = t.scale - lt.scale + rt.scale; if (m >= 0) p = m; else q = -m; }
  const lb = l instanceof Scalar ? typeof l.value === 'bigint' : isBig(l.data), rb = r instanceof Scalar ? typeof r.value === 'bigint' : isBig(r.data);
  if (!lb && !rb && p <= 15 && q <= 15 && !((op === '/' || op === '%') && hasZeroDivisor(r, valid, n))) {
    const out = new Float64Array(n);
    const same = p === 0 && q === 0;
    let bad: number;
    if (op === '/') bad = run('Math.trunc(a*p/(b*q))+0', false, num(l), num(r), out, n, pow10n(p), pow10n(q)); // rounds the same as whole numbers do below 2^53
    else if (op === '*') bad = run('a*b+0', true, num(l), num(r), out, n);
    else if (op === '%') bad = same ? run('a%b+0', false, num(l), num(r), out, n) : 1;
    else bad = same ? run(op === '+' ? 'a+b' : 'a-b', true, num(l), num(r), out, n) : run(op === '+' ? 'a*p+b*q' : 'a*p-b*q', true, num(l), num(r), out, n, pow10n(p), pow10n(q));
    // The scaled operands and the result must fit the storage of the type, and doubles.
    const most = t.kind === 'Decimal32' ? 2147483647 : MAX_SAFE;
    if (!bad && !same && op !== '*' && (maxAbs(l) * pow10n(p) > (op === '/' ? MAX_SAFE : most) || maxAbs(r) * pow10n(q) > most)) bad = 1;
    if (op === '/' || op === '%') clearNulls(out, valid);
    const result = new Vector(t, n, out, valid);
    if (!bad && (t.kind !== 'Decimal32' || maxAbs(result) <= most)) return result;
  }
  const a = bigAt(l), b = bigAt(r), P = pow10(p), Q = pow10(q);
  const out = allocBig(t, n), lim = decimalLimit(t), over = (v: bigint): boolean => v > lim || v < -lim - 1n;
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    const x0 = a(i), y0 = b(i), x = p ? x0 * P : x0, y = q ? y0 * Q : y0;
    if (p && over(x)) { if (op === '/') { out[i] = longDivide(x0, y0, p, lim); continue; } throw overflow(x0.toString(), '*', P.toString()); }
    if (q && over(y)) throw overflow(y0.toString(), '*', Q.toString());
    if (y === 0n && (op === '/' || op === '%')) throw divByZero();
    const v = op === '+' ? x + y : op === '-' ? x - y : op === '*' ? x * y : op === '/' ? x / y : x % y;
    if (over(v)) throw overflow(x.toString(), op, y.toString());
    out[i] = v;
  }
  return shrink(new Vector(t, n, out, valid));
}
/** Divides `x * 10^p` by `y` digit by digit, for when the scaled `x` does not fit. The quotient still can, and tells where it does not. */
function longDivide(x: bigint, y: bigint, p: number, lim: bigint): bigint {
  const abs = (v: bigint): bigint => { if (v < -lim) throw arrowErr(`Arithmetic overflow: Overflow happened on: - ${v}`); return v < 0n ? -v : v; };
  const a = abs(x), b = abs(y);
  if (b === 0n) throw divByZero();
  let quotient = a / b, rest = a % b;
  for (let k = 0; k < p; k++) {
    rest *= 10n;
    const digit = rest / b, moved = quotient * 10n;
    if (moved > lim) throw overflow(quotient.toString(), '*', '10');
    if (moved + digit > lim) throw overflow(moved.toString(), '+', digit.toString());
    quotient = moved + digit;
    rest %= b;
  }
  return x < 0n !== y < 0n ? -quotient : quotient;
}
function maxAbs(d: Datum): number {
  if (d instanceof Scalar) return Math.abs(Number(d.value));
  const x = d.data as Float64Array;
  let m = 0;
  for (let i = 0; i < x.length; i++) { const v = x[i]!; if (v > m) m = v; else if (-v > m) m = -v; }
  return m;
}
/** Largest value the decimal's native integer holds. */
export function decimalLimit(t: DecimalType): bigint { return (1n << (t.kind === 'Decimal32' ? 31n : t.kind === 'Decimal64' ? 63n : t.kind === 'Decimal128' ? 127n : 255n)) - 1n; }

// ----------------------------------------------------------------------------------------------------------- temporal

const TICK_NS: Record<TimeUnit, bigint> = { Second: NS_PER_SEC, Millisecond: 1_000_000n, Microsecond: 1000n, Nanosecond: 1n };
const outOfRange = (): Error => arrowErr('Compute error: Timestamp out of range');

/** Adds an interval to a timestamp tick: first months, then days, both on the wall clock of the zone, then the rest. */
export function addInterval(tick: bigint, unit: TimeUnit, tz: string | null, iv: IntervalValue): bigint {
  const ns = TICK_NS[unit];
  let v = tick;
  const perDay = NS_PER_DAY / ns, perSec = NS_PER_SEC / ns, zone = tz === null || (iv.months === 0 && iv.days === 0) ? null : getZone(tz);
  /** Moves the date and keeps the wall-clock time, which must exist exactly once on the new day. */
  const move = (f: (day: number) => number): void => {
    const local = zone === null ? v : v + BigInt(zone.offsetAtUtc(Number(floorDivBig(v, perSec)))) * perSec;
    const day = floorDivBig(local, perDay), to = f(Number(day));
    if (to > MAX_DAY || to < MIN_DAY) throw outOfRange();
    v = local + (BigInt(to) - day) * perDay;
    if (zone === null) return;
    const o = localToOffset(zone, Number(floorDivBig(v, perSec)), 'none');
    if (o === null) throw outOfRange();
    v -= BigInt(o) * perSec;
  };
  if (iv.months !== 0) move((d) => addMonthsToDays(d, iv.months));
  if (iv.days !== 0) move((d) => d + iv.days);
  if (iv.nanos !== 0n) v += ns === 1n ? iv.nanos : floorDivBig(iv.nanos, ns);
  if (v > I64_MAX || v < I64_MIN) throw outOfRange();
  return v;
}

function mapWide(t: DataType, n: number, valid: Uint8Array | null, f: (i: number) => number | bigint): Vector {
  const out = new Float64Array(n);
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    let v = f(i);
    if (typeof v === 'bigint') v = norm(v);
    if (typeof v === 'bigint') {
      const b = allocBig(t, n) as bigint[];
      for (let j = 0; j < i; j++) b[j] = BigInt(out[j]!);
      b[i] = v;
      for (let j = i + 1; j < n; j++) if (valid === null || valid[j] === 1) b[j] = BigInt(f(j));
      return new Vector(t, n, b as BigData, valid);
    }
    out[i] = v;
  }
  return new Vector(t, n, out, valid);
}

const debugInterval = (iv: IntervalValue): string => `IntervalMonthDayNano { months: ${iv.months}, days: ${iv.days}, nanoseconds: ${iv.nanos} }`;
const I32 = (v: number, what: string): number => { if (v > 2147483647 || v < -2147483648) throw arrowErr(`Arithmetic overflow: Overflow happened on: ${what}`); return v + 0; };
const I64 = (v: bigint, what: string): bigint => { if (v > I64_MAX || v < I64_MIN) throw arrowErr(`Arithmetic overflow: Overflow happened on: ${what}`); return v; };

export function intervalAdd(a: IntervalValue, b: IntervalValue, sign: 1 | -1): IntervalValue {
  const o = sign === 1 ? '+' : '-';
  return new IntervalValue(I32(a.months + sign * b.months, `${a.months} ${o} ${b.months}`), I32(a.days + sign * b.days, `${a.days} ${o} ${b.days}`), I64(a.nanos + BigInt(sign) * b.nanos, `${a.nanos} ${o} ${b.nanos}`));
}
export function intervalMul(a: IntervalValue, f: number | bigint, dayTime = false): IntervalValue {
  if (typeof f === 'bigint' || Number.isInteger(f)) {
    const b = BigInt(f);
    const m = (x: number) => { const v = BigInt(x) * b; if (v > 2147483647n || v < -2147483648n) throw arrowErr(`Arithmetic overflow: Overflow happened on: ${x} * ${b}`); return Number(v) + 0; };
    const nanos = a.nanos * b;
    if (dayTime) { const ms = a.nanos / 1_000_000n; m(Number(ms)); }
    return new IntervalValue(m(a.months), m(a.days), I64(nanos, `${a.nanos} * ${b}`));
  }
  const over = (c: string): Error => arrowErr(`Arithmetic overflow: Overflow in interval ${c}`);
  const chk = (v: number, c: string): number => { if (!Number.isFinite(v) || v < -2147483648 || v > 2147483647) throw over(c); return v; };
  const tsRound = (v: number): number => roundEven(v * 1e9) / 1e9;
  const mp = chk(a.months * f, 'months'), months = Math.trunc(mp) + 0;
  const dp = chk(a.days * f, 'days');
  let days = Math.trunc(dp);
  const mr = tsRound((mp - Math.trunc(mp)) * 30);
  let sr = tsRound((dp - Math.trunc(dp) + (mr - Math.trunc(mr))) * 86400);
  if (Math.abs(sr) >= 86400) { const rd = Math.trunc(sr / 86400); days += rd; sr -= rd * 86400; }
  days += Math.trunc(mr);
  chk(days, 'days');
  const ns = roundEven(Number(a.nanos) * f + sr * 1e9);
  if (!Number.isFinite(ns) || Math.abs(ns) >= 9223372036854775807) throw arrowErr(`Arithmetic overflow: Overflow in interval nanoseconds: ${ns}`);
  return new IntervalValue(months, days + 0, BigInt(ns));
}
export function roundEven(v: number): number {
  const f = Math.floor(v), d = v - f;
  if (d < 0.5) return f;
  if (d > 0.5) return f + 1;
  return f % 2 === 0 ? f : f + 1;
}

function temporalArith(op: ArithOp, l: Datum, r: Datum, n: number, t: DataType, valid: Uint8Array | null): Vector {
  let lt = l.type, rt = r.type;
  const commute = (op === '+' && (lt.kind === 'Duration' || lt.kind === 'Interval') && (rt.kind === 'Date32' || rt.kind === 'Date64' || rt.kind === 'Timestamp' || rt.kind === 'Time32' || rt.kind === 'Time64'));
  if (commute) { [l, r] = [r, l]; [lt, rt] = [rt, lt]; }
  const sign = op === '-' ? -1 : 1;
  const iv = (i: number): IntervalValue => at(r, i) as IntervalValue;
  const sgn = (x: IntervalValue): IntervalValue => (sign === 1 ? x : x.neg());
  if (lt.kind === 'Date32' && rt.kind === 'Date32') return mapWide(t, n, valid, (i) => (at(l, i) as number) - (at(r, i) as number));
  if (lt.kind === 'Date64' && rt.kind === 'Date64') return mapWide(t, n, valid, (i) => (BigInt(at(l, i) as number) - BigInt(at(r, i) as number)) / 86_400_000n);
  if (rt.kind === 'Interval') {
    if (lt.kind === 'Date32' || lt.kind === 'Date64') {
      // Dates move by whole days: the time of day that a Date64 or an interval may have is dropped.
      const ms = lt.kind === 'Date64' ? 86_400_000 : 1, out = ms === 1 ? new Int32Array(n) : new Float64Array(n);
      const one = r instanceof Scalar ? sgn(r.value as IntervalValue) : null;
      for (let i = 0; i < n; i++) {
        if (valid !== null && valid[i] === 0) continue;
        const d = Math.trunc(Number(at(l, i)) / ms) + 0, x = one ?? sgn(iv(i));
        const v = (x.months === 0 ? d : addMonthsToDays(d, x.months)) + x.days + (x.nanos === 0n ? 0 : Number(x.nanos / NS_PER_DAY));
        if (d > MAX_DAY || d < MIN_DAY || v > MAX_DAY || v < MIN_DAY) {
          const y = op === '-' ? x.neg() : x;
          throw arrowErr(`Compute error: Date arithmetic overflow: ${String(at(l, i))} ${op} ${rt.unit === 'YearMonth' ? `${y.months} months` : debugInterval(y)}`);
        }
        out[i] = v * ms;
      }
      return new Vector(t, n, out, valid);
    }
    if (lt.kind === 'Timestamp') {
      const { unit, tz } = lt as TimestampType;
      if (r instanceof Scalar) {
        const x = sgn(r.value as IntervalValue);
        if (x.months === 0 && (x.days === 0 || tz === null)) {
          const add = BigInt(x.days) * (NS_PER_DAY / TICK_NS[unit]) + floorDivBig(x.nanos, TICK_NS[unit]);
          return mapWide(t, n, valid, (i) => { const v = at(l, i)!; const s = typeof v === 'number' && add < 4503599627370496n && add > -4503599627370496n && Math.abs(v) < 4503599627370496 ? v + Number(add) : BigInt(v as number) + add; if (typeof s === 'bigint' && (s > I64_MAX || s < I64_MIN)) throw outOfRange(); return s; });
        }
      }
      return mapWide(t, n, valid, (i) => addInterval(BigInt(at(l, i) as number), unit, tz, sgn(iv(i))));
    }
    if (lt.kind === 'Time32' || lt.kind === 'Time64') {
      const ns = TICK_NS[lt.unit];
      const f = (i: number): bigint => { const total = BigInt(at(l, i) as number) * ns + BigInt(sign) * (iv(i).nanos % NS_PER_DAY); return ((total % NS_PER_DAY) + NS_PER_DAY) % NS_PER_DAY / ns; };
      if (lt.kind === 'Time32') { const out = new Int32Array(n); for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) out[i] = Number(f(i)); return new Vector(t, n, out, valid); }
      return mapWide(t, n, valid, f);
    }
    if (lt.kind === 'Interval') return Vector.from(t, Array.from({ length: n }, (_, i) => (valid !== null && valid[i] === 0 ? null : intervalAdd(at(l, i) as IntervalValue, iv(i), sign))));
  }
  if (lt.kind === 'Interval' && rt.kind === 'Float64') {
    if (op !== '/') throw arrowErr(`Invalid argument error: Invalid interval arithmetic operation: ${typeToString(lt)} ${op} Float64`);
    return Vector.from(t, Array.from({ length: n }, (_, i) => {
      if (valid !== null && valid[i] === 0) return null;
      const f = at(r, i) as number;
      if (f === 0) throw divByZero();
      return intervalMul(at(l, i) as IntervalValue, 1 / f);
    }));
  }
  if ((lt.kind === 'Timestamp' && (rt.kind === 'Timestamp' || rt.kind === 'Duration')) || (lt.kind === 'Duration' && rt.kind === 'Duration')) {
    return mapWide(t, n, valid, (i) => {
      const a = at(l, i)!, b = at(r, i)!;
      if (typeof a === 'number' && typeof b === 'number') { const v = a + sign * b; if (v <= MAX_SAFE && v >= -MAX_SAFE) return v; }
      return I64(BigInt(a as number) + BigInt(sign) * BigInt(b as number), `${String(a)} ${op} ${String(b)}`);
    });
  }
  throw internalErr(`no arithmetic for ${typeToString(lt)} ${op} ${typeToString(rt)}`);
}

/** Arithmetic negation. The least integer has no opposite: it stays the same in a column, and is an error as a single value. */
export function negate(v: Datum): Datum {
  if (v instanceof Scalar) {
    if (v.isNull) return v;
    if (isInteger(v.type) && (v.value === I64_MIN || v.value === -(2 ** (intWidth(v.type) - 1)))) throw arrowErr(`Arithmetic overflow: Overflow happened on: - ${String(v.value)}`);
    return Scalar.fromVector(negate(v.toVector(1)) as Vector, 0);
  }
  if (v.codes !== null) return overDict(v, negate);
  const t = v.type, n = v.length;
  if (t.kind === 'Null') return v;
  if (t.kind === 'Interval') return new Vector(t, n, (v.data as IntervalValue[]).map((x) => x.neg()), v.validity);
  const s = storageOf(t);
  if (s === 'wide') {
    if (isBig(v.data)) {
      const d = v.data, out = allocBig(t, n);
      for (let i = 0; i < n; i++) { const x = d[i]!; out[i] = x === I64_MIN && !isDecimal(t) ? x : -x; }
      return new Vector(t, n, out, v.validity);
    }
    const d = v.data as Float64Array, out = new Float64Array(n);
    for (let i = 0; i < n; i++) out[i] = 0 - d[i]!;
    return new Vector(t, n, out, v.validity);
  }
  const d = v.data as NumData, out = allocNum(s, n);
  for (let i = 0; i < n; i++) out[i] = -d[i]!;
  return new Vector(t, n, out, v.validity);
}

const KERNELS = { '&': 'bitwise_and', '|': 'bitwise_or', '^': 'bitwise_xor', '>>': 'bitwise_shift_right', '<<': 'bitwise_shift_left' };
/** Bitwise operators on integers of one type. */
export function bitwise(op: '&' | '|' | '^' | '>>' | '<<', l: Datum, r: Datum, n: number): Datum {
  if (l.type.kind === 'Dictionary') throw planErr(`Data type ${typeToString(l.type)} not supported for binary operation '${KERNELS[op]}${l instanceof Vector && r instanceof Scalar ? '_scalar' : ''}' on dyn arrays`);
  if ((l instanceof Scalar && l.isNull) || (r instanceof Scalar && r.isNull)) return Scalar.null(l.type.kind === 'Null' ? r.type : l.type);
  if (l instanceof Scalar && r instanceof Scalar) return Scalar.fromVector(bitwise(op, l.toVector(1), r, 1) as Vector, 0);
  if (l instanceof Vector) l = l.plain();
  if (r instanceof Vector) r = r.plain();
  const t = l.type, valid = validityOf(l, r), bits = intWidth(t), unsigned = t.kind.startsWith('U');
  if (bits < 64) {
    const out = allocNum(storageOf(t), n);
    const m = bits - 1;
    for (let i = 0; i < n; i++) {
      const a = at(l, i) as number, b = at(r, i) as number;
      out[i] = op === '&' ? a & b : op === '|' ? a | b : op === '^' ? a ^ b : op === '<<' ? a << (b & m) : unsigned ? a >>> (b & m) : a >> (b & m);
    }
    return new Vector(t, n, out, valid);
  }
  return mapWide(t, n, valid, (i) => {
    const x = at(l, i)!, y = at(r, i)!;
    if (typeof x === 'number' && typeof y === 'number' && x >= 0 && y >= 0 && x <= 0x7fffffff && y <= 0x7fffffff && op !== '<<' && (op !== '>>' || y < 32)) return op === '&' ? x & y : op === '|' ? x | y : op === '^' ? x ^ y : x >> y;
    const a = BigInt(x as number), b = BigInt(y as number);
    const v = op === '&' ? a & b : op === '|' ? a | b : op === '^' ? a ^ b : op === '<<' ? a << (b & 63n) : a >> (b & 63n);
    return unsigned ? BigInt.asUintN(64, v) : BigInt.asIntN(64, v);
  });
}
export { mapWide, TICK_NS, validityOf };
