/* Which inputs of a cast satisfy a comparison of its result with a constant, so that the cast can go away. */
import { DataType as D, type DataType, type TimeUnit, type TimestampType, isDecimal, isInteger, isString, isTemporal, isUnsigned, intWidth, typeEquals } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import { cast, fitsInt } from '../arrow/cast.ts';
import type { Operator } from '../arrow/coercion.ts';
import { extremeOf } from '../arrow/scalar.ts';
import { DataFusionError } from '../util/errors.ts';
import { I64_MAX, I64_MIN, norm, pow10 } from '../util/num.ts';
import { floorDivBig } from '../util/time.ts';
import { Interval } from './interval.ts';

/** Either the one input that gives the constant, or the range `[lower, upper)` of inputs that do. */
export type CastPreimage = Scalar | Interval;

const EQUALITY: ReadonlySet<Operator> = new Set<Operator>(['=', '!=', 'IS DISTINCT FROM', 'IS NOT DISTINCT FROM']);
export const isEqualityOp = (op: Operator): boolean => EQUALITY.has(op);
const PER_SECOND: Record<TimeUnit, bigint> = { Second: 1n, Millisecond: 1000n, Microsecond: 1_000_000n, Nanosecond: 1_000_000_000n };
const DAY_MS = 86_400_000n, I128_MAX = (1n << 127n) - 1n;
const isDate = (t: DataType): boolean => t.kind === 'Date32' || t.kind === 'Date64';
/** Decimals of 256 bits are left out everywhere here. */
const isSmallDecimal = (t: DataType): t is DataType & { precision: number; scale: number } => isDecimal(t) && t.kind !== 'Decimal256';
const isNumber = (t: DataType): boolean => isInteger(t) || isDate(t) || isSmallDecimal(t) || t.kind === 'Timestamp';
const isSupported = (t: DataType): boolean => isNumber(t) || isString(t) || t.kind === 'Binary' || t.kind === 'FixedSizeBinary' || (t.kind === 'Dictionary' && isSupported(t.value));
const unwrap = (t: DataType): DataType => (t.kind === 'Dictionary' ? t.value : t);

/** The constant as a value of another type, if it has exactly that value there. */
export function tryCastLiteral(v: Scalar, t: DataType): Scalar | null {
  const f = v.type;
  if (!isSupported(f) || !isSupported(t)) return null;
  if (v.isNull) return Scalar.null(t);
  if (isNumber(f) && isNumber(t)) return castNumber(v, t);
  if (isString(f) && isString(t)) return v.withType(t);
  if (f.kind === 'Dictionary' && typeEquals(f.value, t)) return v.withType(t);
  if (t.kind === 'Dictionary') return typeEquals(t.value, f) ? v.withType(t) : null;
  return f.kind === 'Binary' && t.kind === 'FixedSizeBinary' && (v.value as Uint8Array).length === t.size ? v.withType(t) : null;
}
function castNumber(v: Scalar, t: DataType): Scalar | null {
  const f = v.type;
  if (!typeEquals(f, t) && !(isDate(f) && isDate(t)) && ((isDate(f) && isTemporal(t)) || (isDate(t) && isTemporal(f)))) return null;
  const scale = isDecimal(t) ? t.scale : 0;
  if (scale < 0) return null;
  let x: bigint = BigInt(v.value as number);
  if (isDecimal(f)) {
    if (f.scale < 0) return null;
    if (scale >= f.scale) x *= pow10(scale - f.scale);
    else { const d = pow10(f.scale - scale); if (x % d !== 0n) return null; x /= d; }
  } else if (f.kind === 'Date32' && t.kind === 'Date64') x *= DAY_MS;
  else if (f.kind === 'Date64' && t.kind === 'Date32') { if (x % DAY_MS !== 0n) return null; x /= DAY_MS; }
  else x *= pow10(scale);
  if (x > I128_MAX || x < -I128_MAX || !fits(t, x)) return null;
  if (f.kind === 'Timestamp' && t.kind === 'Timestamp') {
    const a = PER_SECOND[f.unit], b = PER_SECOND[t.unit];
    x = a <= b ? x * (b / a) : x / (a / b);
    if (x > I64_MAX || x < I64_MIN) return Scalar.null(t);
  }
  return new Scalar(t, norm(x));
}
function fits(t: DataType, x: bigint): boolean {
  if (isInteger(t)) return fitsInt(t, x);
  const max = BigInt(extremeOf(t, true) as number), min = BigInt(extremeOf(t, false) as number);
  return x >= min && x <= max;
}

/** Whether a cast keeps every value and the order of values. */
function isExact(from: DataType, to: DataType): boolean {
  const a = unwrap(from), b = unwrap(to);
  if (isSmallDecimal(b) && (isSmallDecimal(a) || isInteger(a))) { const s = isSmallDecimal(a) ? a.scale : 0; return s >= 0 && b.scale >= s; }
  if (typeEquals(a, b)) return true;
  if (isInteger(a) && isInteger(b)) return (isUnsigned(a) || !isUnsigned(b)) && intWidth(a) < intWidth(b);
  if (isString(a) && isString(b)) return true;
  switch (a.kind) {
    case 'Date32': return b.kind === 'Int32' || b.kind === 'Date64';
    case 'Int32': return b.kind === 'Date32';
    case 'Date64': return b.kind === 'Int64';
    case 'Int64': return b.kind === 'Date64';
    case 'FixedSizeBinary': return b.kind === 'Binary';
    default: return false;
  }
}

/** The inputs of type `from` that a cast to `to` turns into values for which `result op v` holds as it does for the constant itself. */
export function castPreimage(from: DataType, to: DataType, op: Operator, v: Scalar): CastPreimage | null {
  const a = unwrap(from), b = unwrap(to);
  if (a.kind === 'Timestamp' && b.kind === 'Timestamp') return timestampPreimage(from, a, b, op, v);
  if (isString(to) && isString(v.type) && !v.isNull && isInteger(from) && isEqualityOp(op)) {
    try {
      const n = cast(v, from) as Scalar;
      if ((cast(n, v.type) as Scalar).value === v.value) return n;
    } catch (e) { if (!(e instanceof DataFusionError)) throw e; }
  }
  return exactPreimage(from, to, v);
}
/** The one input that a cast turns into the constant. */
export function exactPreimage(from: DataType, to: DataType, v: Scalar): Scalar | null {
  const a = unwrap(from), b = unwrap(to);
  if (a.kind === 'Timestamp' && b.kind === 'Timestamp') { const p = timestampPreimage(from, a, b, '=', v); return p instanceof Scalar ? p : null; }
  return isExact(from, to) ? tryCastLiteral(v, from) : null;
}

/** Casts between timestamps cut off towards zero, or multiply; a time zone only changes how values are shown. */
function timestampPreimage(from: DataType, a: TimestampType, b: TimestampType, op: Operator, v: Scalar): CastPreimage | null {
  if ((a.tz === null && b.tz !== null) || !typeEquals(unwrap(v.type), b)) return null;
  const sa = PER_SECOND[a.unit], sb = PER_SECOND[b.unit];
  if (v.isNull) return sa <= sb ? Scalar.null(from) : null;
  const x = BigInt(v.value as number);
  let lower: bigint, upper: bigint;
  if (sa > sb) {
    const w = sa / sb;
    lower = x > 0n ? x * w : (x - 1n) * w + 1n;
    upper = x >= 0n ? (x + 1n) * w : x * w + 1n;
  } else {
    const w = sb / sa, floor = floorDivBig(x, w);
    lower = floor * w === x ? floor : floor + 1n;
    upper = floor + 1n;
  }
  if (lower === upper && (a.tz !== b.tz || !ORDERING.has(op))) return null;
  if (lower > I64_MAX || lower < I64_MIN) return null;
  const at = (n: bigint): Scalar => new Scalar(from, norm(n));
  if (upper === lower + 1n) return at(lower);
  return upper > I64_MAX || upper < I64_MIN ? null : new Interval(at(lower), at(upper));
}
const ORDERING: ReadonlySet<Operator> = new Set<Operator>(['<', '<=', '>', '>=']);
/** Whether a cast between timestamps drops digits. */
export const isTimestampNarrowing = (from: DataType, to: DataType): boolean => from.kind === 'Timestamp' && to.kind === 'Timestamp' && PER_SECOND[from.unit] > PER_SECOND[to.unit];
