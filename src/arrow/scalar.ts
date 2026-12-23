import { DataType as D, type DataType, type DecimalType, isDecimal, isFloat, isInteger, intWidth, typeEquals, typeToString, valueType } from './datatype.ts';
import { Scalar, UnionValue, type Raw } from './vector.ts';
import { cmpRaw, cmpTotal } from './compare.ts';
import { F32_MAX, nextDown, nextUp } from '../util/rounding.ts';
import { I64_MAX, I64_MIN, U64_MAX, norm, pow10 } from '../util/num.ts';
import { IntervalValue } from '../util/time.ts';
import { internalErr, notImpl } from '../util/errors.ts';

/** Whether two values of these types can be ordered: time zones and decimal precisions do not matter. */
function comparable(a: DataType, b: DataType): boolean {
  if (a.kind !== b.kind) return false;
  if ('unit' in a) return a.unit === (b as typeof a).unit;
  if (isDecimal(a)) return a.scale === (b as DecimalType).scale;
  if (a.kind === 'Dictionary') { const o = b as typeof a; return typeEquals(a.key, o.key) && comparable(a.value, o.value); }
  return true;
}
/** Orders two single values, a null before everything else; null when they have no order. */
export function cmpScalar(a: Scalar, b: Scalar): number | null {
  if (!comparable(a.type, b.type)) return null;
  if (a.value === null || b.value === null) return a.value === b.value ? 0 : a.value === null ? -1 : 1;
  return isFloat(valueType(a.type)) ? cmpTotal(a.value as number, b.value as number) : cmpRaw(a.type, a.value, b.value);
}
/** Whether two single values are the same; -0.0 and 0.0 are not. */
export function scalarEq(a: Scalar, b: Scalar): boolean {
  if (isDecimal(a.type) && isDecimal(b.type) && a.type.precision !== b.type.precision) return false;
  if (a.value instanceof UnionValue && !typeEquals(a.type, b.type)) return false;
  return cmpScalar(a, b) === 0;
}

const int = (t: DataType, v: bigint): Scalar => new Scalar(t, norm(v));
/** A decimal type must leave room for one digit before the point to hold a one. */
function decimalOne(t: DecimalType, sign: 1n | -1n, what: string): Scalar {
  if (t.scale < 0) throw internalErr('Negative scale is not supported');
  if (t.precision === t.scale) throw internalErr(`Can't represent ${what} at scale ${t.scale} with precision ${t.precision}`);
  return int(t, sign * pow10(t.scale));
}
export function zeroOf(t: DataType): Scalar {
  if (t.kind === 'Boolean') return Scalar.bool(false);
  if (t.kind === 'Interval') return new Scalar(t, new IntervalValue(0, 0, 0n));
  if (isInteger(t) || isFloat(t) || isDecimal(t) || 'unit' in t || t.kind === 'Date32' || t.kind === 'Date64') return new Scalar(t, 0);
  throw notImpl(`Can't create a zero scalar from data_type "${typeToString(t)}"`);
}
export function oneOf(t: DataType): Scalar {
  if (isInteger(t) || isFloat(t)) return new Scalar(t, 1);
  if (isDecimal(t)) return decimalOne(t, 1n, 'one');
  throw notImpl(`Can't create an one scalar from data_type "${typeToString(t)}"`);
}
export function minusOneOf(t: DataType): Scalar {
  if ((isInteger(t) && !t.kind.startsWith('U')) || isFloat(t)) return new Scalar(t, -1);
  if (isDecimal(t)) return decimalOne(t, -1n, t.kind === 'Decimal256' ? 'one' : 'negative one');
  throw notImpl(`Can't create a negative one scalar from data_type "${typeToString(t)}"`);
}

const I32_MAX = 2147483647, I32_MIN = -2147483648;
/** Smallest or largest value of a type, or null if it has none. */
export function extremeOf(t: DataType, max: boolean): Raw {
  if (isInteger(t)) {
    const bits = BigInt(intWidth(t)), u = t.kind.startsWith('U');
    return norm(u ? (max ? (1n << bits) - 1n : 0n) : max ? (1n << (bits - 1n)) - 1n : -(1n << (bits - 1n)));
  }
  if (isDecimal(t)) return norm((max ? 1n : -1n) * (pow10(t.precision) - 1n));
  const sign = max ? 1 : -1;
  switch (t.kind) {
    case 'Float16': return sign * 65504;
    case 'Float32': return sign * F32_MAX;
    case 'Float64': return sign * Number.MAX_VALUE;
    case 'Date32': return max ? I32_MAX : I32_MIN;
    case 'Date64': case 'Timestamp': case 'Duration': return max ? I64_MAX : I64_MIN;
    case 'Interval': {
      const m = max ? I32_MAX : I32_MIN;
      return t.unit === 'YearMonth' ? new IntervalValue(m, 0, 0n) : t.unit === 'DayTime' ? new IntervalValue(0, m, BigInt(m) * 1_000_000n) : new IntervalValue(m, m, max ? I64_MAX : I64_MIN);
    }
    default: return null;
  }
}

/** The value right after or before `s`; null when `s` is the last one. Dates, times and decimals stay as they are. */
export function neighbour(s: Scalar, up: boolean): Scalar {
  const { type: t, value: v } = s;
  if (v === null) return s;
  if (!(isInteger(t) || t.kind === 'Float32' || t.kind === 'Float64' || t.kind === 'Duration' || t.kind === 'Timestamp' || t.kind === 'Interval')) return s;
  if (scalarEq(s, new Scalar(t, extremeOf(t, up)))) return Scalar.null(t);
  if (isFloat(t)) return new Scalar(t, (up ? nextUp : nextDown)(v as number, t.kind === 'Float32'));
  if (t.kind === 'Interval') {
    const i = v as IntervalValue, d = up ? 1 : -1;
    return new Scalar(t, t.unit === 'YearMonth' ? new IntervalValue(i.months + d, 0, 0n) : new IntervalValue(i.months, i.days, i.nanos + BigInt(d) * (t.unit === 'DayTime' ? 1_000_000n : 1n)));
  }
  return int(t, BigInt(v as number) + (up ? 1n : -1n));
}

/** Distance between two values in steps of their type, rounded for floats; null when unknown or too large. */
export function distance(a: Scalar, b: Scalar): bigint | null {
  const t = a.type;
  if (a.value === null || b.value === null || !comparable(t, b.type)) return null;
  if (isFloat(t)) {
    const d = (t.kind === 'Float64' ? (x: number) => x : Math.fround)(Math.abs((a.value as number) - (b.value as number))), r = Math.floor(d) + (d - Math.floor(d) >= 0.5 ? 1 : 0);
    return Number.isFinite(r) && r < 2 ** 64 ? BigInt(r) : null;
  }
  if (!(isInteger(t) || isDecimal(t) || t.kind === 'Date32' || t.kind === 'Date64' || t.kind === 'Timestamp')) return null;
  const d = BigInt(a.value as number) - BigInt(b.value as number), m = d < 0n ? -d : d;
  return m <= U64_MAX ? m : null;
}
