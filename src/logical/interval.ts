import { DataType as D, type DataType, isDecimal, isFloat, isInteger, isNumeric, isUnsigned, typeEquals, typeToString } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import { arith, negate } from '../arrow/arith.ts';
import { cast } from '../arrow/cast.ts';
import { binarySignature, comparisonCoercion, type Operator } from '../arrow/coercion.ts';
import { cmpScalar, distance, extremeOf, minusOneOf, neighbour, oneOf, scalarEq, zeroOf } from '../arrow/scalar.ts';
import { DataFusionError, internalErr } from '../util/errors.ts';
import { F32_MAX, floatOrderKey, nextUp, roundTowards } from '../util/rounding.ts';
import { U64_MAX, f16FromBits, norm } from '../util/num.ts';
import { IntervalValue } from '../util/time.ts';
import { scalarDebug, scalarText } from './expr.ts';

type MathOp = '+' | '-' | '*' | '/';
const NOT_BOOLEAN = 'Cannot apply logical negation to a non-boolean interval';
const differ = (a: string, b: string, l: DataType, r: DataType, m: string): Error => internalErr(`Assertion failed: ${a} == ${b} (left: ${typeToString(l)}, right: ${typeToString(r)}): ${m}`);
const known = (a: Scalar, b: Scalar): boolean => !a.isNull && !b.isNull;
const le = (a: Scalar, b: Scalar): boolean => { const c = cmpScalar(a, b); return c !== null && c <= 0; };
const lt = (a: Scalar, b: Scalar): boolean => { const c = cmpScalar(a, b); return c !== null && c < 0; };
/** Not above zero, for an upper bound. */
const notPositive = (s: Scalar, zero: Scalar): boolean => !s.isNull && le(s, zero);

/**
 * The closed range of values an expression can take. A null bound means that side is open ended;
 * booleans, unsigned integers and floats have fixed forms for that, see `normalized`.
 */
export class Interval {
  static readonly TRUE = new Interval(Scalar.bool(true), Scalar.bool(true));
  static readonly FALSE = new Interval(Scalar.bool(false), Scalar.bool(false));
  static readonly TRUE_OR_FALSE = new Interval(Scalar.bool(false), Scalar.bool(true));

  readonly lower: Scalar;
  readonly upper: Scalar;
  /** Takes the bounds as they are; use `Interval.of` for bounds of unknown origin. */
  constructor(lower: Scalar, upper: Scalar) { this.lower = lower; this.upper = upper; }

  static of(lower: Scalar, upper: Scalar): Interval {
    if (!typeEquals(lower.type, upper.type)) throw differ('lower.data_type()', 'upper.data_type()', lower.type, upper.type, 'Endpoints of an Interval should have the same type');
    const i = normalized(lower, upper);
    if (known(i.lower, i.upper) && !le(i.lower, i.upper)) throw internalErr(`Assertion failed: interval.lower.is_null() || interval.upper.is_null() || interval.lower <=\ninterval.upper: Interval's lower bound ${scalarText(i.lower)} is greater than the upper bound ${scalarText(i.upper)}`);
    return i;
  }
  /** The interval that holds one value; a null gives an unbounded one. */
  static point(v: Scalar): Interval { return normalized(v, v); }
  static unbounded(t: DataType): Interval { return Interval.point(Scalar.null(t)); }
  static zero(t: DataType): Interval { return Interval.point(zeroOf(t)); }
  /** From -1 to 1. */
  static symmetricUnit(t: DataType): Interval { return Interval.of(minusOneOf(t), oneOf(t)); }
  /** From -π to π, widened to the next floats. */
  static symmetricPi(t: DataType): Interval { return around(t, Math.PI, 0x4249, '-PI_LOWER'); }
  /** From -π/2 to π/2, widened to the next floats. */
  static symmetricHalfPi(t: DataType): Interval { return around(t, Math.PI / 2, 0x3e49, '-PI/2_LOWER'); }
  static nonNegative(t: DataType): Interval { return Interval.of(zeroOf(t), Scalar.null(t)); }

  get type(): DataType { return this.lower.type; }
  get isUnbounded(): boolean { return this.lower.isNull || this.upper.isNull; }
  equals(o: Interval): boolean { return this === o || (scalarEq(this.lower, o.lower) && scalarEq(this.upper, o.upper)); }
  toString(): string { return `[${scalarText(this.lower)}, ${scalarText(this.upper)}]`; }

  /** Converts both bounds. Numbers that do not fit the new type become open ends, other values only if `safe`. */
  cast(t: DataType, safe = true): Interval {
    const opts = { safe: safe || (isNumeric(this.type) && isNumeric(t)) };
    return Interval.of(cast(this.lower, t, opts) as Scalar, cast(this.upper, t, opts) as Scalar);
  }

  gt(o: Interval): Interval {
    sameType(this, o);
    if (known(this.upper, o.lower) && le(this.upper, o.lower)) return Interval.FALSE;
    return known(this.lower, o.upper) && lt(o.upper, this.lower) ? Interval.TRUE : Interval.TRUE_OR_FALSE;
  }
  gtEq(o: Interval): Interval {
    sameType(this, o);
    if (known(this.lower, o.upper) && le(o.upper, this.lower)) return Interval.TRUE;
    return known(this.upper, o.lower) && lt(this.upper, o.lower) ? Interval.FALSE : Interval.TRUE_OR_FALSE;
  }
  lt(o: Interval): Interval { return o.gt(this); }
  ltEq(o: Interval): Interval { return o.gtEq(this); }
  equal(o: Interval): Interval {
    try { binarySignature(this.type, '=', o.type); } catch { throw internalErr(`Assertion failed: types_compatible: Interval data types must be compatible for equality checks, lhs:${typeToString(this.type)}, rhs:${typeToString(o.type)}`); }
    if (!this.lower.isNull && scalarEq(this.lower, this.upper) && scalarEq(o.lower, o.upper) && scalarEq(this.lower, o.lower)) return Interval.TRUE;
    return this.intersect(o) === null ? Interval.FALSE : Interval.TRUE_OR_FALSE;
  }

  and(o: Interval): Interval { return logical(this, o, (a, b) => a && b); }
  or(o: Interval): Interval { return logical(this, o, (a, b) => a || b); }
  not(): Interval {
    if (this.type.kind !== 'Boolean') throw differ('self.data_type()', 'DataType::Boolean', this.type, D.Boolean, NOT_BOOLEAN);
    return this.equals(Interval.TRUE) ? Interval.FALSE : this.equals(Interval.FALSE) ? Interval.TRUE : Interval.TRUE_OR_FALSE;
  }

  /** The values both intervals hold, or null if there are none. */
  intersect(other: Interval): Interval | null {
    const [l, r] = comparable(this, other);
    if ((known(l.lower, r.upper) && lt(r.upper, l.lower)) || (known(l.upper, r.lower) && lt(l.upper, r.lower))) return null;
    return new Interval(l.lower.isNull || (!r.lower.isNull && lt(l.lower, r.lower)) ? r.lower : l.lower, l.upper.isNull || (!r.upper.isNull && lt(r.upper, l.upper)) ? r.upper : l.upper);
  }
  /** The smallest interval that covers both. */
  union(other: Interval): Interval {
    const [l, r] = comparable(this, other);
    return new Interval(smaller(l.lower, r.lower), larger(l.upper, r.upper));
  }
  containsValue(v: Scalar): boolean {
    let { lower, upper } = this;
    if (!typeEquals(this.type, v.type)) {
      const t = comparisonCoercion(this.type, v.type);
      if (t === null) throw internalErr(`Assertion failed: maybe_common_type.is_some(): Data types must be compatible for containment checks, lhs:${typeToString(this.type)}, rhs:${typeToString(v.type)}`);
      [lower, upper, v] = [cast(lower, t) as Scalar, cast(upper, t) as Scalar, cast(v, t) as Scalar];
    }
    return le(lower, v) && (upper.isNull || le(v, upper));
  }
  /** Whether every value of `other` is in this interval: certainly, certainly not (they share none), or maybe. */
  contains(other: Interval): Interval {
    const [l, r] = comparable(this, other), common = l.intersect(r);
    return common === null ? Interval.FALSE : common.equals(r) ? Interval.TRUE : Interval.TRUE_OR_FALSE;
  }
  isSuperset(o: Interval, strict: boolean): boolean { return !(strict && this.equals(o)) && this.contains(o).equals(Interval.TRUE); }

  add(o: Interval): Interval {
    const t = binarySignature(this.type, '+', o.type).ret;
    return normalized(bound('+', t, this.lower, o.lower, false), bound('+', t, this.upper, o.upper, true));
  }
  sub(o: Interval): Interval {
    const t = binarySignature(this.type, '-', o.type).ret;
    return normalized(bound('-', t, this.lower, o.upper, false), bound('-', t, this.upper, o.lower, true));
  }
  mul(o: Interval): Interval {
    const [l, r, t] = operands(this, o, '*'), zero = zeroOf(t);
    const low = (a: Scalar, b: Scalar): Scalar => bound('*', t, a, b, false), high = (a: Scalar, b: Scalar): Scalar => bound('*', t, a, b, true);
    const lz = l.containsValue(zero), rz = r.containsValue(zero);
    if (isUnsigned(t) || (!lz && !rz)) {
      const ln = notPositive(l.upper, zero), rn = notPositive(r.upper, zero);
      return ln && rn ? normalized(low(l.upper, r.upper), high(l.lower, r.lower))
        : ln ? normalized(low(l.lower, r.upper), high(l.upper, r.lower))
          : rn ? normalized(low(r.lower, l.upper), high(r.upper, l.lower))
            : normalized(low(l.lower, r.lower), high(l.upper, r.upper));
    }
    if (lz && rz) {
      if (l.isUnbounded || r.isUnbounded) return Interval.unbounded(t);
      return normalized(smaller(low(l.lower, r.upper), low(r.lower, l.upper)), larger(high(l.upper, r.upper), high(l.lower, r.lower)));
    }
    const [z, n] = lz ? [l, r] : [r, l]; // the one with zero inside, the other one
    return notPositive(n.upper, zero) ? normalized(low(z.upper, n.lower), high(z.lower, n.lower)) : normalized(low(z.lower, n.upper), high(z.upper, n.upper));
  }
  div(o: Interval): Interval {
    const [l, r, t] = operands(this, o, '/'), zero = zeroOf(t);
    const low = (a: Scalar, b: Scalar): Scalar => quotient(t, a, b, false), high = (a: Scalar, b: Scalar): Scalar => quotient(t, a, b, true);
    // Zero counts as inside only if the values next to it are inside too.
    const around0 = isFloat(t) ? normalized(zero, zero) : normalized(neighbour(zero, false), neighbour(zero, true));
    const holdsZero = (i: Interval): boolean => i.contains(around0).equals(Interval.TRUE) && !isUnsigned(t);
    if (holdsZero(r)) return Interval.unbounded(t);
    const rn = notPositive(r.upper, zero);
    if (holdsZero(l)) return rn ? normalized(low(l.upper, r.upper), high(l.lower, r.upper)) : normalized(low(l.lower, r.lower), high(l.upper, r.lower));
    const ln = notPositive(l.upper, zero);
    return ln && rn ? normalized(low(l.upper, r.lower), high(l.lower, r.upper))
      : ln ? normalized(low(l.lower, r.lower), high(l.upper, r.upper))
        : rn ? normalized(low(l.upper, r.upper), high(l.lower, r.lower))
          : normalized(low(l.lower, r.upper), high(l.upper, r.lower));
  }

  /** Upper minus lower bound; null if unbounded. */
  width(): Scalar { return bound('-', binarySignature(this.type, '-', this.type).ret, this.upper, this.lower, true); }
  /** How many different values the interval holds; null if that is unknown or more than 2^64 - 1. */
  cardinality(): bigint | null {
    const { type: t, lower, upper } = this;
    if (t.kind === 'Float16') return null;
    if (isFloat(t)) {
      if (this.isUnbounded) return null;
      const f32 = t.kind === 'Float32', n = floatOrderKey(upper.value as number, f32) - floatOrderKey(lower.value as number, f32);
      return n < U64_MAX ? n + 1n : null;
    }
    const n = distance(upper, lower);
    return n === null || n === U64_MAX ? null : n + 1n;
  }
}

/** Open ends become the end of the range for booleans and unsigned integers; infinite and NaN bounds become open or the largest finite value. */
function normalized(lower: Scalar, upper: Scalar): Interval {
  const t = lower.type, lo = lower.value, hi = upper.value;
  if (t.kind === 'Boolean') return new Interval(lo === null ? Scalar.bool(false) : lower, hi === null ? Scalar.bool(true) : upper);
  if (isUnsigned(t)) return lo === null ? new Interval(new Scalar(t, 0), upper) : new Interval(lower, upper);
  if (t.kind !== 'Float32' && t.kind !== 'Float64') return new Interval(lower, upper);
  const max = t.kind === 'Float32' ? F32_MAX : Number.MAX_VALUE;
  return new Interval(
    lo === -Infinity || lo !== lo ? Scalar.null(t) : lo === Infinity ? new Scalar(t, max) : lower,
    hi === Infinity || hi !== hi ? Scalar.null(t) : hi === -Infinity ? new Scalar(t, -max) : upper,
  );
}
/** From `-v` to `v`, one float further out on both sides. */
function around(t: DataType, v: number, f16Bits: number, what: string): Interval {
  if (!isFloat(t)) throw internalErr(`${what} is not supported for data type: ${typeToString(t)}`);
  const x = t.kind === 'Float16' ? f16FromBits(f16Bits) : t.kind === 'Float32' ? nextUp(Math.fround(v), true) : nextUp(v);
  return Interval.of(new Scalar(t, -x), new Scalar(t, x));
}
function sameType(l: Interval, r: Interval): void {
  if (typeEquals(l.type, r.type)) return;
  throw differ('lhs_type', 'rhs_type', l.type, r.type, `Only intervals with the same data type are comparable, lhs:${typeToString(l.type)}, rhs:${typeToString(r.type)}`);
}
function logical(l: Interval, r: Interval, f: (a: boolean, b: boolean) => boolean): Interval {
  if (l.type.kind !== 'Boolean' || r.type.kind !== 'Boolean' || l.isUnbounded || r.isUnbounded) return Interval.TRUE_OR_FALSE;
  return new Interval(Scalar.bool(f(l.lower.value as boolean, r.lower.value as boolean)), Scalar.bool(f(l.upper.value as boolean, r.upper.value as boolean)));
}
const smaller = (a: Scalar, b: Scalar): Scalar => (a.isNull || (!b.isNull && le(a, b)) ? a : b);
const larger = (a: Scalar, b: Scalar): Scalar => (a.isNull || (!b.isNull && le(b, a)) ? a : b);
const castTo = (i: Interval, t: DataType): Interval => (typeEquals(i.type, t) ? i : i.cast(t));

function comparable(l: Interval, r: Interval): [Interval, Interval] {
  if (typeEquals(l.type, r.type)) return [l, r];
  const t = comparisonCoercion(l.type, r.type);
  if (t === null) throw internalErr(`Assertion failed: maybe_common.is_some(): Data types must be compatible for interval comparison, lhs:${typeToString(l.type)}, rhs:${typeToString(r.type)}`);
  return [castTo(l, t), castTo(r, t)];
}
function operands(l: Interval, r: Interval, op: Operator): [Interval, Interval, DataType] {
  if (typeEquals(l.type, r.type)) return [l, r, l.type];
  const t = binarySignature(l.type, op, r.type).ret;
  return [castTo(l, t), castTo(r, t), t];
}

/** One bound of a result, of type `t`. Floats round outwards; overflow gives an open end or the last value of the type. */
function bound(op: MathOp, t: DataType, l: Scalar, r: Scalar, up: boolean): Scalar {
  if (!known(l, r)) return Scalar.null(t);
  if (t.kind === 'Float32' || t.kind === 'Float64') {
    if (l.type.kind === t.kind && r.type.kind === t.kind) return new Scalar(t, roundTowards(op, l.value as number, r.value as number, up, t.kind === 'Float32'));
    return overflowed(op, t, l, r, up);
  }
  if ((isInteger(l.type) || isInteger(r.type)) && !typeEquals(l.type, r.type)) return overflowed(op, t, l, r, up);
  try { return arith(op, l, r, 1, true) as Scalar; } catch (e) {
    if (!(e instanceof DataFusionError)) throw e;
    return overflowed(op, t, l, r, up);
  }
}
function quotient(t: DataType, l: Scalar, r: Scalar, up: boolean): Scalar {
  const zero = zeroOf(t);
  if (l.isNull || scalarEq(r, zero) || (isUnsigned(t) && r.isNull)) return Scalar.null(t);
  return r.isNull ? zero : bound('/', t, l, r, up);
}
function overflowed(op: MathOp, t: DataType, l: Scalar, r: Scalar, up: boolean): Scalar {
  const lz = zeroOf(l.type), rz = zeroOf(r.type);
  const positive = op === '+' ? le(lz, l) : op === '-' ? le(r, l) : (lt(l, lz) && lt(r, rz)) || (lt(lz, l) && lt(rz, r));
  if (up === positive) return Scalar.null(t);
  return new Scalar(t.kind === 'Timestamp' ? D.Timestamp(t.unit) : t, extremeOf(t, positive));
}

/** What `l op r` can give when its operands stay within these intervals. */
export function applyOperator(op: Operator, l: Interval, r: Interval): Interval {
  switch (op) {
    case '=': return l.equal(r);
    case '!=': return l.equal(r).not();
    case '>': return l.gt(r);
    case '>=': return l.gtEq(r);
    case '<': return l.lt(r);
    case '<=': return l.ltEq(r);
    case 'AND': return l.and(r);
    case 'OR': return l.or(r);
    case '+': return l.add(r);
    case '-': return l.sub(r);
    case '*': return l.mul(r);
    case '/': return l.div(r);
    default: throw unsupported(op);
  }
}
const unsupported = (op: Operator): Error => internalErr(`Interval arithmetic does not support the operator ${op}`);

const negated = (s: Scalar): Scalar => {
  const t = s.type;
  if (!((isInteger(t) && !isUnsigned(t)) || isFloat(t) || isDecimal(t) || t.kind === 'Interval' || t.kind === 'Timestamp')) throw internalErr(`Can not run arithmetic negative on scalar value ${scalarDebug(s)}`);
  return negate(s) as Scalar;
};
/** Whether negating a value of the interval can overflow. */
export const negationWraps = ({ type: t, lower }: Interval): boolean => t.kind === 'Null' || (isInteger(t) && !isUnsigned(t) && (lower.isNull || lower.value === extremeOf(t, false)));
/** The interval of `-x`. */
export const negateBounds = (i: Interval): Interval => (i.type.kind === 'Null' ? i : negationWraps(i) ? Interval.unbounded(i.type) : new Interval(negated(i.upper), negated(i.lower)));

/** Shrinks both sides to the values for which `left > right` (or `>=`) can hold; null if it never does. */
export function satisfyGreater(left: Interval, right: Interval, strict: boolean): [Interval, Interval] | null {
  if (!typeEquals(left.type, right.type)) {
    throw differ('lhs_type.clone()', 'rhs_type.clone()', left.type, right.type, `Intervals must have the same data type, lhs:${typeToString(left.type)}, rhs:${typeToString(right.type)}`);
  }
  if (!left.upper.isNull && le(left.upper, right.lower)) {
    const p = Interval.point(left.upper);
    return !strict && scalarEq(left.upper, right.lower) ? [p, p] : null;
  }
  const lower = left.lower.isNull || le(left.lower, right.lower) ? (strict ? neighbour(right.lower, true) : right.lower) : left.lower;
  const upper = right.upper.isNull || (!left.upper.isNull && le(left.upper, right.upper)) ? (strict ? neighbour(left.upper, false) : left.upper) : right.upper;
  return [normalized(lower, left.upper), normalized(right.lower, upper)];
}
/** Shrinks both sides to the values for which `left = right` can hold; null if it never does. */
export function equalizeIntervals(left: Interval, right: Interval): [Interval, Interval] | null {
  const both = left.intersect(right);
  return both && [both, both];
}

const INVERSE: Partial<Record<Operator, MathOp>> = { '+': '-', '-': '+', '*': '/', '/': '*' };
/** Shrinks the operands of `left op right` to what can give a result within `parent`; null if nothing can. */
export function propagateArithmetic(op: Operator, parent: Interval, left: Interval, right: Interval): [Interval, Interval] | null {
  const inverse = INVERSE[op];
  if (inverse === undefined) throw unsupported(op);
  /** Shrinks the right operand once the left one is known. */
  const shrinkRight = (l: Interval, r: Interval): Interval | null => (op === '-' || op === '/' ? applyOperator(op, l, parent) : applyOperator(inverse, parent, l)).intersect(r);
  if (left.type.kind === 'Timestamp' && right.type.kind === 'Interval') {
    const d = intervalToDuration(right);
    if (d === null) { const l = applyOperator(inverse, parent, right).intersect(left); return l && [l, right]; }
    const l = applyOperator(inverse, parent, d).intersect(left);
    const r = l && shrinkRight(left, d), back = r && durationToInterval(r);
    return l && back && [l, back];
  }
  if (left.type.kind === 'Interval' && right.type.kind === 'Timestamp') {
    const d = intervalToDuration(left);
    if (d === null) { const r = shrinkRight(left, right); return r && [left, r]; }
    const l = applyOperator(inverse, parent, right).intersect(d);
    const back = l && durationToInterval(l), r = l && shrinkRight(l, right);
    return back && r && [back, r];
  }
  const l = applyOperator(inverse, parent, right).intersect(left);
  const r = l && shrinkRight(l, right);
  return l && r && [l, r];
}

/** Equality that does not tell -0.0 from 0.0. */
const sameValue = (a: Scalar, b: Scalar): boolean => scalarEq(a.value === 0 ? new Scalar(a.type, 0) : a, b.value === 0 ? new Scalar(b.type, 0) : b);
const flip = (p: [Interval, Interval] | null): [Interval, Interval] | null => p && [p[1], p[0]];
/**
 * Shrinks the operands of a comparison to what can give the result `parent`; null if nothing can.
 * For `<`, `<=`, `>` and `>=` being false the pair has the right operand first, as DataFusion returns it.
 */
export function propagateComparison(op: Operator, parent: Interval, left: Interval, right: Interval): [Interval, Interval] | null {
  const yes = parent.equals(Interval.TRUE);
  if (!yes && !parent.equals(Interval.FALSE)) return [left, right];
  switch (op) {
    case '=':
      if (yes) return equalizeIntervals(left, right);
      return !left.isUnbounded && !right.isUnbounded && sameValue(left.lower, left.upper) && sameValue(right.lower, right.upper) && sameValue(left.lower, right.lower) ? null : [left, right];
    case '>': return yes ? satisfyGreater(left, right, true) : satisfyGreater(right, left, false);
    case '>=': return yes ? satisfyGreater(left, right, false) : satisfyGreater(right, left, true);
    case '<': return flip(yes ? satisfyGreater(right, left, true) : satisfyGreater(left, right, false));
    case '<=': return flip(yes ? satisfyGreater(right, left, false) : satisfyGreater(left, right, true));
    default: throw internalErr('The operator must be a comparison operator to propagate intervals');
  }
}

/** The duration interval of a time interval whose bounds have no months or days. */
function intervalToDuration(i: Interval): Interval | null {
  const one = ({ type: t, value }: Scalar): Scalar | null => {
    if (!(value instanceof IntervalValue) || value.months !== 0 || value.days !== 0 || t.kind !== 'Interval' || t.unit === 'YearMonth') return null;
    return t.unit === 'MonthDayNano' ? new Scalar(D.Duration('Nanosecond'), norm(value.nanos)) : new Scalar(D.Duration('Millisecond'), norm(value.nanos / 1_000_000n));
  };
  return converted(i, one);
}
function durationToInterval(i: Interval): Interval | null {
  const one = ({ type: t, value }: Scalar): Scalar | null => {
    if (value === null || t.kind !== 'Duration') return null;
    const v = BigInt(value as number), i32 = (x: bigint): bigint => BigInt.asIntN(32, x);
    if (t.unit === 'Nanosecond' || t.unit === 'Microsecond') return new Scalar(D.Interval('MonthDayNano'), new IntervalValue(0, 0, t.unit === 'Nanosecond' ? v : BigInt.asIntN(64, v * 1000n)));
    return new Scalar(D.Interval('DayTime'), new IntervalValue(0, 0, (t.unit === 'Millisecond' ? i32(v) : i32(i32(v) * 1000n)) * 1_000_000n));
  };
  return converted(i, one);
}
function converted(i: Interval, one: (s: Scalar) => Scalar | null): Interval | null {
  const lower = one(i.lower), upper = one(i.upper);
  return lower && upper && le(lower, upper) ? new Interval(lower, upper) : null;
}

/** Share of the values of `initial` that `final` still has; 1 when it is not known. */
export function cardinalityRatio(initial: Interval, final: Interval): number {
  const a = final.cardinality(), b = initial.cardinality();
  return a === null || b === null ? 1 : Number(a) / Number(b);
}
