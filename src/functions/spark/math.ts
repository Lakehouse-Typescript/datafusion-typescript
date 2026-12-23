// Ported from the datafusion-spark crate of Apache DataFusion (Apache-2.0).
import { DataType as D, DECIMAL_MAX, intWidth, isDecimal, isFloat, isInteger, isUnsigned, typeEquals, typeToString, type DataType } from '../../arrow/datatype.ts';
import { Scalar, Vector, allocNum, andValidity, isBig, storageOf, toVector, type Datum, type NumData } from '../../arrow/vector.ts';
import { decimalLimit, divByZero, mapWide } from '../../arrow/arith.ts';
import { castVector, fitsInt } from '../../arrow/cast.ts';
import { decimalCoercion } from '../../arrow/coercion.ts';
import { arrowErr, computeErr, execErr, internalErr, notImpl } from '../../util/errors.ts';
import * as libm from '../../util/libm.ts';
import { I64_MAX, I64_MIN, MAX_SAFE, f16round, norm, pow10, pow10n, powi } from '../../util/num.ts';
import { cls, perKey } from '../../util/specialize.ts';
import { IntervalValue, NS_PER_DAY } from '../../util/time.ts';
import { allScalar, mapStrict } from '../kernels.ts';
import { each, each2, mathFunctions as standard, roundAway } from '../math.ts';
import { increasing } from '../ordering.ts';
import { exactly, implicitly, native, sig, signature } from '../signature.ts';
import type { ReturnArgs, ScalarFunction } from '../types.ts';
import { ansiMode, docs, nullableLike, onPlain } from './support.ts';

const doc = docs('Math Functions');
type Int = number | bigint;
const builtin = (name: string): ScalarFunction => standard.find((f) => f.name === name)!;
const F32 = Math.fround;

// ------------------------------------------------------------------------------------------------ whole-number limits

const bits = (t: DataType): number => (isInteger(t) ? intWidth(t) : t.kind === 'Decimal32' ? 32 : t.kind === 'Decimal64' ? 64 : 128);
/** The lowest value of a signed type, which has no positive counterpart. */
const lowest = (t: DataType): Int => (isDecimal(t) ? norm(-decimalLimit(t) - 1n) : bits(t) === 64 ? I64_MIN : -(2 ** (bits(t) - 1)));
/** Keeps the low bits of a 64-bit integer that type `t` has room for. */
const wrap = (t: DataType, v: Int): Int => (fitsInt(t, v) ? v : norm((isUnsigned(t) ? BigInt.asUintN : BigInt.asIntN)(bits(t), BigInt(v))));
/** What Rust makes of a double as a 64-bit integer: 0 for NaN, and the nearest limit when it does not fit. */
export const toInt64 = (v: number): Int => (v !== v ? 0 : Math.abs(v) <= MAX_SAFE ? v + 0 : v >= 2 ** 63 ? I64_MAX : v <= -(2 ** 63) ? I64_MIN : BigInt(v));

/** Changes the sign of values. The lowest value stays as it is, or is an error in ANSI mode. */
function flip(v: Vector, key: string, small: (x: number) => number, big: (x: bigint) => bigint, fail: ((x: Int) => Error) | null): Vector {
  const t = v.type, d = v.data as Float64Array, n = v.length, low = lowest(t) as number;
  if (fail !== null) for (let i = 0; i < n; i++) if (d[i] === low && v.isValid(i)) throw fail(low);
  if (storageOf(t) !== 'wide' || !isBig(v.data)) return each(key, v, t, small) as Vector;
  return mapWide(t, n, v.validity, (i) => (d[i] === low ? low : big(d[i] as unknown as bigint)));
}
const absolute = (x: number): number => Math.abs(x), absoluteBig = (x: bigint): bigint => (x < 0n ? -x : x);
const minus = (x: number): number => -x, minusWhole = (x: number): number => 0 - x;

const overflows = (): Error => computeErr('[ARITHMETIC_OVERFLOW] overflow. If necessary set "spark.sql.ansi.enabled" to "false" to bypass this error. SQLSTATE: 22003');
const abs: ScalarFunction = {
  name: 'abs', strict: true, signature: signature(sig.numeric(1)), returnType: (a) => a.types[0]!, returnField: (a) => nullableLike('abs', a.types[0]!, a),
  doc: doc('Returns the absolute value of a number.', 'abs(expr)', 'SELECT abs(-5);'),
  invoke([x], ctx) {
    const t = x!.type;
    if (isUnsigned(t) || t.kind === 'Null') return x!;
    if (t.kind === 'Float32' || t.kind === 'Float64') return each('abs', x!, t, Math.abs);
    if (!isInteger(t) && t.kind !== 'Decimal128' && t.kind !== 'Decimal256') throw internalErr(`Not supported datatype for Spark ABS: ${typeToString(t)}`);
    return x instanceof Scalar && x.value === null ? x : onPlain(x!, (v) => flip(v, 'spark abs', absolute, absoluteBig, ansiMode(ctx.session) ? overflows : null));
  },
};

const I32_MIN = -(2 ** 31), DAY_TIME_MIN = BigInt(I32_MIN) * 1_000_000n;
/** Negates each part of an interval on its own. `fail` is told the first part that has no positive counterpart. */
function minusInterval(x: IntervalValue, dayTime: boolean, fail: ((part: string) => Error) | null): IntervalValue {
  const low = dayTime ? DAY_TIME_MIN : I64_MIN;
  if (fail !== null) {
    if (x.months === I32_MIN) throw fail(`months: ${x.months}`);
    if (x.days === I32_MIN) throw fail(`days: ${x.days}`);
    if (x.nanos === low) throw fail(dayTime ? `milliseconds: ${I32_MIN}` : `nanoseconds: ${x.nanos}`);
  }
  const whole = (v: number): number => (v === I32_MIN ? v : 0 - v);
  return new IntervalValue(whole(x.months), whole(x.days), x.nanos === low ? low : -x.nanos);
}
const negative: ScalarFunction = {
  name: 'negative', strict: true, returnType: (a) => a.types[0]!,
  signature: signature(sig.oneOf(sig.numeric(1), sig.uniform(1, D.Interval('YearMonth'), D.Interval('DayTime'), D.Interval('MonthDayNano')))),
  doc: doc('Returns the negated value of a number or interval.', 'negative(expr)', 'SELECT negative(1);'),
  invoke([x], ctx) {
    const t = x!.type, ansi = ansiMode(ctx.session);
    if (t.kind === 'Null' || (x instanceof Scalar && x.value === null)) return x!;
    if (isFloat(t)) return each('negative', x!, t, minus);
    if (t.kind === 'Interval') {
      const failed = (what: string): Error => (x instanceof Scalar ? execErr(what) : arrowErr(`External error: Execution error: ${what}`));
      const fail = !ansi ? null : t.unit === 'YearMonth' ? (): Error => execErr(`IntervalYearMonth overflow on negative(${I32_MIN})`) : (part: string): Error => failed(`Interval${t.unit} overflow on negative (${part})`);
      return mapStrict([x!], ctx, (v: IntervalValue) => minusInterval(v, t.unit === 'DayTime', fail), t);
    }
    if (isUnsigned(t) || (!isInteger(t) && !isDecimal(t))) throw notImpl(`Not supported datatype for Spark negative(): ${typeToString(t)}`);
    return onPlain(x!, (v) => flip(v, 'negative', minusWhole, (b) => -b, ansi ? (b) => execErr(`${t.kind} overflow on negative(${b})`) : null));
  },
};

// ------------------------------------------------------------------------------------------- ceil, floor, rint, round

/** Turns floats into 64-bit integers with `f`, which gives whole numbers. */
function toWhole(d: Datum, key: string, f: (x: number) => number): Datum {
  return onPlain(d, (v) => {
    const out = each(key, v, D.Int64, f) as Vector, src = v.data as NumData, y = out.data as Float64Array;
    let safe = true;
    for (let i = 0; i < y.length; i++) if (!(y[i]! <= MAX_SAFE && y[i]! >= -MAX_SAFE)) safe = false;
    return safe ? out : mapWide(D.Int64, v.length, v.validity, (i) => toInt64(f(src[i]!)));
  });
}
function wholeType(t: DataType, unknown: (t: DataType) => Error, integers: (t: DataType) => boolean): DataType {
  if (t.kind === 'Decimal128') return t.scale > 0 ? D.Decimal128(Math.min(Math.max(t.precision - t.scale + 1, 1), DECIMAL_MAX.Decimal128), 0) : t;
  if (t.kind === 'Float32' || t.kind === 'Float64' || integers(t)) return D.Int64;
  throw unknown(t);
}
function toInteger(name: 'ceil' | 'floor', type: (a: ReturnArgs) => DataType, f: (x: number) => number, more: Partial<ScalarFunction>): ScalarFunction {
  return {
    name, strict: true, signature: signature(sig.numeric(1)), returnType: type, ...more,
    invoke([x], ctx) {
      const t = x!.type;
      if (isDecimal(t)) return builtin(name).invoke([x!], ctx);
      return isFloat(t) ? toWhole(x!, `spark ${name}`, f) : onPlain(x!, (v) => castVector(v, D.Int64, { safe: x instanceof Vector }));
    },
  };
}
const ceil = toInteger('ceil', ({ types: [t] }) => wholeType(t!, (u) => execErr(`Unsupported data type ${typeToString(u)} for function ceil`), isInteger), (x) => Math.ceil(x) + 0, {
  aliases: ['ceiling'], doc: doc('Returns the smallest whole number that is not less than `expr`.', 'ceil(expr)', 'SELECT ceil(-0.1);'),
});
const floorType = ({ types: [t] }: ReturnArgs): DataType => wholeType(t!, (u) => execErr(`found unsupported return type ${typeToString(u)}`), (u) => isInteger(u) && !isUnsigned(u));
const floor = toInteger('floor', floorType, (x) => Math.floor(x) + 0, {
  returnField: (a) => nullableLike('floor', floorType(a), a), doc: doc('Returns the largest whole number that is not greater than `expr`.', 'floor(expr)', 'SELECT floor(-0.1);'),
});

/** Rounds to a whole number, halves to the even one. */
export const tiesToEven = (x: number): number => { const t = Math.trunc(x), d = Math.abs(x - t); return d > 0.5 || (d === 0.5 && t % 2 !== 0) ? (x < 0 ? t - 1 : t + 1) : t; };
const rint: ScalarFunction = {
  name: 'rint', ordering: increasing, strict: true, signature: signature(sig.numeric(1)), returnType: () => D.Float64,
  doc: doc('Returns the double value that is closest to the argument and a whole number. Halves go to the even neighbor.', 'rint(expr)', 'SELECT rint(12.3456);'),
  invoke([x]) {
    const t = x!.type;
    if (isInteger(t)) return onPlain(x!, (v) => castVector(v, D.Float64));
    if (t.kind !== 'Float32' && t.kind !== 'Float64') throw execErr(`rint expects a numeric argument, got ${typeToString(t)}`);
    return each('rint', x!, D.Float64, tiesToEven);
  },
};

/** Rounds floats to `places` digits. The factor becomes infinite long before the digits of a value end. */
function roundFloat(d: Datum, places: number): Datum {
  const t = d.type, fit = t.kind === 'Float32' ? F32 : (x: number): number => x, factor = fit(powi(10, Math.abs(places)));
  if (places < 0) return each('round tens', d, t, factor === Infinity ? () => 0 : (x) => fit(roundAway(fit(x / factor))) * factor);
  return factor === Infinity ? d : each('round places', d, t, (x) => fit(roundAway(fit(x * factor))) / factor);
}
/** Rounds a 64-bit integer to a multiple of 10^k, halves away from zero. The result can be out of range. */
function roundTens(v: Int, k: number): Int {
  if (k > 18) return 0;
  if (typeof v === 'number' && k <= 15) {
    const m = pow10n(k), r = v % m, out = v - r + (r >= m / 2 ? m : r <= -m / 2 ? -m : 0);
    if (Math.abs(out) <= MAX_SAFE) return out + 0;
  }
  const b = BigInt(v), m = pow10(k), r = b % m;
  return norm(b - r + (r >= m / 2n ? m : r <= -m / 2n ? -m : 0n));
}
/** Rounds in 64 bits and then converts to type `t`, wrapping around unless ANSI mode asks for errors. */
function roundInt(v: Int, places: number, t: DataType, ansi: boolean, name: string): Int {
  const signed = v > I64_MAX ? norm(BigInt.asIntN(64, BigInt(v))) : v, out = roundTens(signed, -places);
  if (ansi && !fitsInt(D.Int64, out)) throw execErr(`Int64 overflow on round(${signed}, ${places})`);
  if (ansi && !fitsInt(t, out)) throw execErr(`${name} overflow on round(${v}, ${places})`);
  return wrap(t, out);
}
/** Rounds an unscaled decimal to a multiple of 10^k, halves away from zero. The precision is not checked. */
function roundDecimal(v: Vector, k: number): Vector {
  const t = v.type, src = v.data as Float64Array;
  if (!isDecimal(t)) return v;
  const limit = decimalLimit(t), m = pow10(k);
  if (m > limit) return each('zero', v.withType(t), t, () => 0) as Vector;
  if (!isBig(v.data) && k <= 15 && t.precision <= 15) {
    const step = pow10n(k), half = step / 2;
    return each('round decimal', v, t, (x) => { const r = x % step; return x - r + (r >= half ? step : r <= -half ? -step : 0) + 0; }) as Vector;
  }
  return mapWide(t, v.length, v.validity, (i) => {
    const b = BigInt(src[i]!), r = b % m, out = b - r + (r >= m / 2n ? m : r <= -m / 2n ? -m : 0n);
    if (out > limit || out < -limit - 1n) throw execErr('Overflow while rounding decimal');
    return out;
  });
}
const places = implicitly(native.Int32, ['Integer'], native.Int32), asDouble = implicitly(native.Float64, ['Numeric'], native.Float64);
const round: ScalarFunction = {
  name: 'round', strict: true, returnType: (a) => a.types[0]!,
  signature: signature(sig.oneOf(
    sig.coercible(exactly('Decimal'), places), sig.coercible(exactly('Decimal')), sig.coercible(exactly('Integer'), places), sig.coercible(exactly('Integer')),
    sig.coercible(exactly(native.Float32), places), sig.coercible(exactly(native.Float32)), sig.coercible(asDouble, places), sig.coercible(asDouble))),
  doc: doc('Rounds a number to `scale` decimal places, halves away from zero. The result has the type of `expr`.', 'round(expr[, scale])', 'SELECT round(2.5, 0);'),
  invoke([x, scale], ctx) {
    const t = x!.type, ansi = ansiMode(ctx.session);
    if (scale instanceof Vector) throw execErr(`Unsupported type for round scale: ${typeToString(scale.type)}`);
    if (scale !== undefined && scale.value === null) return Scalar.null(t);
    const to = scale === undefined ? 0 : (scale.value as number);
    if (t.kind === 'Null' || (x instanceof Scalar && x.value === null)) return x!;
    if (isFloat(t)) return roundFloat(x!, to);
    if (isDecimal(t)) return to >= t.scale ? x! : onPlain(x!, (v) => roundDecimal(v, t.scale - to));
    if (!isInteger(t)) throw notImpl(`Unsupported data type for Spark round(): ${typeToString(t)}`);
    if (to >= 0) return x!;
    if (x instanceof Scalar) {
      if ((x.value as Int) > I64_MAX) throw execErr(`round: UInt64 value ${x.value as bigint} exceeds i64::MAX and cannot be rounded`);
      return new Scalar(t, roundInt(x.value as Int, to, t, ansi, t.kind));
    }
    const v = x!.plain(), src = v.data as Float64Array, valid = v.validity, f = (i: number): Int => roundInt(norm64(src[i]!), to, t, ansi, `${t.kind}Type`);
    if (storageOf(t) === 'wide') return mapWide(t, v.length, valid, f);
    const out = allocNum(storageOf(t), v.length);
    for (let i = 0; i < out.length; i++) if (valid === null || valid[i] === 1) out[i] = f(i) as number;
    return new Vector(t, v.length, out, valid);
  },
};
const norm64 = (v: Int): Int => (typeof v === 'bigint' ? norm(v) : v);

// --------------------------------------------------------------------------------------------------------- mod, pmod

const combine = perKey((x: NumData, y: NumData, valid: Uint8Array | null, out: NumData, f: (a: number, b: number) => number): void => {
  for (let i = 0; i < out.length; i++) if (valid === null || valid[i] === 1) out[i] = f(x[i]!, y[i]!);
});
/** Which rows have a result: those where neither side is null and the divisor is not zero. A zero divisor is an error in ANSI mode. */
function divisible(l: Vector, r: Vector, ansi: boolean): Uint8Array | null {
  const valid = andValidity(l.validity, r.validity), d = r.data as Float64Array;
  let out: Uint8Array | null = null;
  for (let i = 0; i < d.length; i++) {
    if (d[i] != 0 || (valid !== null && valid[i] === 0)) continue;
    if (ansi) throw divByZero();
    out ??= valid?.slice() ?? new Uint8Array(d.length).fill(1);
    out[i] = 0;
  }
  return out ?? valid;
}
type Remainder = <T extends Int>(a: T, b: T) => T;
/** Computes a remainder for each row. */
function divide(key: string, x: Vector, y: Vector, ansi: boolean, f: Remainder): Vector {
  const t = x.type, n = x.length, valid = divisible(x, y, ansi);
  if (storageOf(t) !== 'wide') {
    const out = allocNum(storageOf(t), n);
    combine(key + t.kind)(x.data as NumData, y.data as NumData, valid, out, f);
    return new Vector(t, n, out, valid);
  }
  const a = x.data as Float64Array, b = y.data as Float64Array;
  return mapWide(t, n, valid, (i) => { const p = a[i] as Int, q = b[i] as Int; return typeof p === 'number' && typeof q === 'number' ? f(p, q) + 0 : f(BigInt(p), BigInt(q)); });
}
const rem: Remainder = <T extends Int>(a: T, b: T): T => ((a as number) % (b as number)) as T;
/** The remainder, moved by one divisor when it is negative. Negative zero counts as negative. */
function positiveRem(t: DataType): Remainder {
  const low = isFloat(t) || isUnsigned(t) ? -Infinity : lowest(t), fit = t.kind === 'Float32' ? F32 : t.kind === 'Float16' ? f16round : null;
  return <T extends Int>(a: T, b: T): T => {
    const r = (a as number) % (b as number);
    if (r > 0 || Object.is(r, 0)) return r as T;
    const s = fit === null ? (b as number) + r : fit((b as number) + r);
    if (s < low) throw arrowErr(`Arithmetic overflow: Overflow happened on: ${b} + ${r}`);
    return (s % (b as number)) as T;
  };
}
const mod: ScalarFunction = {
  name: 'mod', signature: signature(sig.numeric(2)), returnType: (a) => a.types[0]!, strict: true,
  doc: doc('Returns the remainder of `dividend / divisor`, and NULL for a divisor of zero.', 'mod(dividend, divisor)', 'SELECT mod(2, 1.8);'),
  invoke: ([x, y], ctx) => divide('mod', toVector(x!, ctx.n).plain(), toVector(y!, ctx.n).plain(), ansiMode(ctx.session), rem),
};
const pmod: ScalarFunction = {
  name: 'pmod', signature: signature(sig.oneOf(sig.coercible(exactly('Decimal'), exactly('Decimal')), sig.numeric(2))), strict: true,
  doc: doc('Returns the positive remainder of `dividend / divisor`, and NULL for a divisor of zero.', 'pmod(dividend, divisor)', 'SELECT pmod(-10, 3);'),
  returnType({ types: [a, b] }) {
    if (a!.kind === 'Decimal128' && b!.kind === 'Decimal128') {
      const scale = Math.max(a.scale, b.scale), whole = Math.min(a.precision - a.scale, b.precision - b.scale);
      return D.Decimal128(Math.min(Math.max(whole + scale, 1), DECIMAL_MAX.Decimal128), scale);
    }
    return a!.kind !== 'Null' ? a! : b!.kind !== 'Null' ? b! : D.Float64;
  },
  invoke([x, y], ctx) {
    const a = x!.type, b = y!.type, ansi = ansiMode(ctx.session);
    if (a.kind === 'Null' || b.kind === 'Null') return Scalar.null(ctx.returnType);
    const t = typeEquals(a, b) ? a : decimalCoercion(a, b);
    if (t === null) throw execErr(`pmod does not support (${typeToString(a)}, ${typeToString(b)})`);
    const [l, r] = [x!, y!].map((d) => castVector(toVector(d, ctx.n).plain(), t)) as [Vector, Vector];
    return castVector(divide('pmod', l, r, ansi, positiveRem(t)), ctx.returnType, { safe: !ansi });
  },
};

// ------------------------------------------------------------------------------------------------ functions of floats

function float1(name: string, description: string, f: (x: number) => number): ScalarFunction {
  return { name, strict: true, signature: signature(sig.exact(D.Float64)), returnType: () => D.Float64, doc: doc(description, `${name}(expr)`), invoke: ([x]) => each(`spark ${name}`, x!, D.Float64, f) };
}
function float2(name: string, a: string, b: string, description: string, f: (x: number, y: number) => number): ScalarFunction {
  return {
    name, strict: true, signature: signature(sig.exact(D.Float64, D.Float64)), returnType: () => D.Float64, doc: doc(description, `${name}(${a}, ${b})`),
    invoke: ([x, y], ctx) => each2(`spark ${name}`, x!, y!, ctx.n, D.Float64, f),
  };
}
const pow: ScalarFunction = {
  name: 'pow', aliases: ['power'], strict: true, signature: builtin('power').signature, returnType: () => D.Float64,
  doc: doc('Returns a base expression raised to the power of an exponent. Zero to a negative power is infinity.', 'pow(base, exponent)'),
  invoke: ([x, y], ctx) => each2('spark pow', x!, y!, ctx.n, D.Float64, (a, b) => (a === 0 && b < 0 ? Infinity : libm.pow(a, b))),
};

// ----------------------------------------------------------------------------------------------- numbers as text

const asInt64 = implicitly(native.Int64, ['Numeric'], native.Int64);
/** Digits of a 64-bit integer in two's complement. */
const digits = (v: Int, base: number): string => (v >= 0 ? v : BigInt.asUintN(64, BigInt(v))).toString(base);
const bin: ScalarFunction = {
  name: 'bin', strict: true, signature: signature(sig.oneOf(sig.coercible(asInt64))), returnType: () => D.Utf8, returnField: (a) => nullableLike('bin', D.Utf8, a),
  doc: doc('Returns the binary digits of a 64-bit integer.', 'bin(expr)', 'SELECT bin(13);'),
  invoke: (args, ctx) => mapStrict(args, ctx, (v: Int) => digits(v, 2), D.Utf8),
};
/** Hexadecimal digits of bytes, or of the UTF-8 form of text. */
export const hexBytes = (v: string | Uint8Array): string => (typeof v === 'string' ? Buffer.from(v, 'utf8') : Buffer.from(v.buffer, v.byteOffset, v.length)).toString('hex');
const hex: ScalarFunction = {
  name: 'hex', strict: true, signature: signature(sig.oneOf(sig.coercible(asInt64), sig.coercible(exactly(native.String)), sig.coercible(exactly('Binary', true)))),
  returnType: ({ types: [t] }) => (t!.kind === 'Dictionary' ? D.Dictionary(t!.key, D.Utf8) : D.Utf8),
  doc: doc('Returns the hexadecimal digits of a 64-bit integer, a string or bytes.', 'hex(expr)', "SELECT hex('Spark SQL');"),
  invoke(args, ctx) {
    const t = args[0]!.type;
    if (t.kind === 'Dictionary' && t.key.kind !== 'Int32') throw execErr(`hex only supports Int32 dictionary keys, get: ${typeToString(t.key)}`);
    return mapStrict(args, ctx, (v: Int | string | Uint8Array) => (typeof v === 'string' || v instanceof Uint8Array ? hexBytes(v) : digits(v, 16)).toUpperCase());
  },
};
const nibble = (c: number): number => (c >= 48 && c <= 57 ? c - 48 : (c | 32) >= 97 && (c | 32) <= 102 ? (c | 32) - 87 : -1);
/** Reads hexadecimal digits. An odd number of them starts with a digit of its own. Null if the text has anything else. */
export function unhexText(s: string): Uint8Array | null {
  const odd = s.length & 1, out = new Uint8Array((s.length + odd) >> 1);
  for (let i = 0; i < s.length; i++) {
    const v = nibble(s.charCodeAt(i)), at = (i + odd) >> 1;
    if (v < 0) return null;
    out[at] = (out[at]! << 4) | v;
  }
  return out;
}
const unhex: ScalarFunction = {
  name: 'unhex', signature: signature(sig.coercible(exactly(native.String))), returnType: () => D.Binary, strict: true,
  doc: doc('Turns hexadecimal digits into bytes. Returns NULL for text with other characters.', 'unhex(expr)', "SELECT unhex('537061726B2053514C');"),
  invoke: (args, ctx) => mapStrict(args, ctx, unhexText, D.Binary),
};

// ------------------------------------------------------------------------------------------- factorial, width_bucket

const FACTORIALS: Int[] = [1];
for (let i = 1; i <= 20; i++) FACTORIALS.push(norm(BigInt(FACTORIALS[i - 1]!) * BigInt(i)));
const factorial: ScalarFunction = {
  name: 'factorial', signature: signature(sig.coercible(places)), returnType: () => D.Int64, strict: true,
  doc: doc('Returns the factorial of `expr`, and NULL when that is below 0 or above 20.', 'factorial(expr)', 'SELECT factorial(5);'),
  invoke: (args, ctx) => mapStrict(args, ctx, (v: number) => FACTORIALS[v] ?? null, D.Int64),
};

/** The bucket of `x` among `n` of equal width from `l` to `h`, which are different. `up` tells their order. */
function bucketOf(x: number, l: number, h: number, n: Int, up: boolean): Int | null {
  if (n <= 0) return null;
  if (up ? x < l : x > l) return 0;
  const next = typeof n === 'number' && n < MAX_SAFE ? n + 1 : norm(BigInt.asIntN(64, BigInt(n) + 1n));
  if (up ? x >= h : x <= h) return next;
  const width = (h - l) / Number(n);
  if (width === 0 || !Number.isFinite(width)) return null;
  const at = toInt64(Math.floor((x - l) / width)), bucket = typeof at === 'number' && at < MAX_SAFE ? at + 1 : norm(BigInt.asIntN(64, BigInt(at) + 1n));
  return bucket > next ? next : bucket < 1 ? 1 : bucket;
}
const bucketOfNumber = (x: Int, l: Int, h: Int, n: Int): Int | null => { const a = Number(l), b = Number(h); return a === b ? null : bucketOf(Number(x), a, b, n, a < b); };
const bucketOfFloat = (x: number, l: number, h: number, n: Int): Int | null => (Number.isFinite(x) && Number.isFinite(l) && Number.isFinite(h) && l !== h ? bucketOf(x, l, h, n, l < h) : null);
/** Intervals have a length only when their months agree, or when nothing but their months differs. */
function bucketOfInterval(x: IntervalValue, l: IntervalValue, h: IntervalValue, n: Int): Int | null {
  if (l.equals(h)) return null;
  if (l.days === h.days && l.nanos === h.nanos) return bucketOf(x.months, l.months, h.months, n, l.months < h.months);
  if (l.months !== h.months) return null;
  const length = (v: IntervalValue): number => Number(BigInt(v.days - l.days) * NS_PER_DAY + v.nanos - l.nanos);
  return bucketOf(length(x), 0, length(h), n, l.days < h.days || (l.days === h.days && l.nanos < h.nanos));
}
/** Buckets of a column of floats, or null when a number needs more than 53 bits. */
function bucketsOfFloats(args: readonly Datum[], rows: number): Vector | null {
  const [x, l, h, n] = args.map((a) => toVector(a, rows).plain()) as [Vector, Vector, Vector, Vector];
  if (isBig(n.data)) return null;
  const valid = [l, h, n].reduce((v, a) => andValidity(v, a.validity), x.validity)?.slice() ?? new Uint8Array(rows).fill(1), out = new Float64Array(rows);
  const xs = x.data as Float64Array, ls = l.data as Float64Array, hs = h.data as Float64Array, ns = n.data as Float64Array;
  for (let i = 0; i < rows; i++) {
    if (valid[i] === 0) continue;
    const b = bucketOfFloat(xs[i]!, ls[i]!, hs[i]!, ns[i]!);
    if (typeof b === 'bigint') return null;
    if (b === null) valid[i] = 0; else out[i] = b;
  }
  return new Vector(D.Int64, rows, out, valid);
}
const micros = implicitly(native.Duration('Microsecond'), ['Duration'], native.Duration('Microsecond')), wide = implicitly(native.Int64, ['Integer'], native.Int64);
const months = exactly(native.Interval('YearMonth')), exact = exactly(native.Interval('MonthDayNano'));
const width_bucket: ScalarFunction = {
  name: 'width_bucket', returnType: () => D.Int64, strict: true,
  signature: signature(sig.oneOf(...[asDouble, micros, months, exact].map((c) => sig.coercible(c, c, c, wide))), 'immutable', ['expr', 'min', 'max', 'num_buckets']),
  doc: doc('Returns the number of the bucket that `expr` falls into, among `num_buckets` of equal width between `min` and `max`.', 'width_bucket(expr, min, max, num_buckets)', 'SELECT width_bucket(5.3, 0.2, 10.6, 5);'),
  invoke(args, ctx) {
    const t = args[0]!.type;
    if (t.kind === 'Interval' && t.unit === 'YearMonth') return mapStrict(args, ctx, (x: IntervalValue, l: IntervalValue, h: IntervalValue, n: Int) => bucketOfNumber(x.months, l.months, h.months, n));
    if (t.kind === 'Interval') return mapStrict(args, ctx, bucketOfInterval);
    if (t.kind === 'Duration') return mapStrict(args, ctx, bucketOfNumber);
    return (allScalar(args) ? null : bucketsOfFloats(args, ctx.n)) ?? mapStrict(args, ctx, bucketOfFloat);
  },
};

export const mathFunctions: readonly ScalarFunction[] = [
  abs,
  float2('atan2', 'exprY', 'exprX', 'Returns the angle in radians between the positive x-axis and the point (`exprX`, `exprY`).', libm.atan2),
  bin,
  ceil,
  float1('csc', 'Returns the cosecant of an angle in radians.', (x) => 1 / libm.sin(x)),
  float1('expm1', 'Returns the exponential of `expr`, less one.', libm.expm1),
  factorial,
  floor,
  hex,
  float2('hypot', 'expr1', 'expr2', 'Returns the length of the hypotenuse of a right triangle with the given legs.', libm.hypot),
  mod,
  negative,
  pmod,
  pow,
  rint,
  round,
  float1('sec', 'Returns the secant of an angle in radians.', (x) => 1 / libm.cos(x)),
  unhex,
  width_bucket,
];
