// Ported from Apache DataFusion (Apache-2.0).
import {
  DataType as D, DECIMAL_MAX, Field, isDecimal, isFloat, isInteger, isNull, isUnsigned, typeEquals, typeToString, type DataType, type DecimalType,
} from '../arrow/datatype.ts';
import { Scalar, Vector, allocNum, andValidity, isBig, storageOf, toVector, type Datum, type NumData, type Raw } from '../arrow/vector.ts';
import { decimalLimit, mapWide, overDict } from '../arrow/arith.ts';
import { fitsInt, precisionError } from '../arrow/cast.ts';
import { decimalCoercion } from '../arrow/coercion.ts';
import { CastExpr, LiteralExpr, type Expr } from '../logical/expr.ts';
import { I64_MAX, f16round, norm, pow10, pow10n } from '../util/num.ts';
import { computeErr, execErr, notImpl, planErr } from '../util/errors.ts';
import { cls, perKey } from '../util/specialize.ts';
import { awayFromZero, constant, curveOrder, increasing, increasingInFirst, logOrder, stepOrder } from './ordering.ts';
import { exactly, implicitly, native, sig, signature, type Signature } from './signature.ts';
import type { CallContext, FunctionDoc, Preimage, ReturnArgs, ScalarFunction, SimplifyInfo } from './types.ts';

const doc = (description: string, syntax: string, example?: string): FunctionDoc => ({ description, syntax, section: 'Math Functions', ...(example ? { example } : {}) });

// ------------------------------------------------------------------------------------------------------------ loops

const loop1 = perKey((x: NumData, out: NumData, f: (v: number) => number): void => { for (let i = 0; i < out.length; i++) out[i] = f(x[i]!); });
const loop2 = perKey((x: NumData, y: NumData, out: NumData, f: (a: number, b: number) => number): void => { for (let i = 0; i < out.length; i++) out[i] = f(x[i]!, y[i]!); });

/** Rounds a double to what a column of type `t` can hold. */
const fit = (t: DataType, v: number): number => (t.kind === 'Float32' ? Math.fround(v) : t.kind === 'Float16' ? f16round(v) : v);
/** Applies `f` to each slot of a column of plain numbers. Every `key` gets a compiled loop of its own. */
export function each(key: string, d: Datum, t: DataType, f: (x: number) => number): Datum {
  if (d instanceof Scalar) return new Scalar(t, d.value === null ? null : fit(t, f(d.value as number)));
  if (d.codes !== null) return d.dict!.length < d.length ? overDict(d, (x) => each(key, x, t, f)) : each(key, d.plain(), t, f);
  if (d.type.kind === 'Null') return Vector.nulls(t, d.length);
  const x = d.data as NumData, out = allocNum(storageOf(t), d.length);
  loop1(key + cls(x))(x, out, f);
  if (t.kind === 'Float16') for (let i = 0; i < out.length; i++) out[i] = f16round(out[i]!);
  return new Vector(t, d.length, out, d.validity);
}
const plain = (d: Datum, n: number): Vector => toVector(d, n).plain();
/** Combines two float columns. */
export function each2(key: string, a: Datum, b: Datum, n: number, t: DataType, f: (x: number, y: number) => number): Datum {
  if (a instanceof Scalar && b instanceof Scalar) return new Scalar(t, a.value === null || b.value === null ? null : fit(t, f(a.value as number, b.value as number)));
  if ((a instanceof Scalar && a.value === null) || (b instanceof Scalar && b.value === null)) return Vector.nulls(t, n);
  if (b instanceof Scalar) { const y = b.value as number; return each(key + '|s', a, t, (x) => f(x, y)); }
  if (a instanceof Scalar) { const x = a.value as number; return each('s|' + key, b, t, (y) => f(x, y)); }
  const x = a.plain(), y = b.plain(), out = allocNum(storageOf(t), n);
  loop2(key + cls(x.data as NumData))(x.data as NumData, y.data as NumData, out, f);
  if (t.kind === 'Float16') for (let i = 0; i < n; i++) out[i] = f16round(out[i]!);
  return new Vector(t, n, out, andValidity(x.validity, y.validity));
}
/** Combines two columns of 64-bit integers or decimals. Null in either gives null, and `f` never sees one. */
function wide2(args: readonly Datum[], ctx: CallContext, t: DataType, f: (a: number | bigint, b: number | bigint) => number | bigint): Datum {
  const [a, b] = args as [Datum, Datum];
  if (a instanceof Scalar && b instanceof Scalar) {
    if (a.value === null || b.value === null) return Scalar.null(t);
    const v = f(a.value as number, b.value as number);
    return new Scalar(t, typeof v === 'bigint' ? norm(v) : v);
  }
  const x = plain(a, ctx.n), y = plain(b, ctx.n);
  const valid = andValidity(x.validBytes(), y.validBytes()), xd = x.data as Float64Array, yd = y.data as Float64Array;
  return mapWide(t, ctx.n, valid, (i) => f(xd[i]!, yd[i]!));
}

/** Rust's `powi`: repeated squaring, so results differ from `**` in the last digits. */
export function powi(base: number, n: number, f32 = false): number {
  const r = f32 ? Math.fround : (v: number): number => v;
  let e = Math.abs(n), b = base, out = 1;
  for (;;) {
    if (e % 2 === 1) out = r(out * b);
    e = Math.floor(e / 2);
    if (e === 0) break;
    b = r(b * b);
  }
  return n < 0 ? r(1 / out) : out;
}
/** Rounds half away from zero. */
export const roundAway = (v: number): number => { const t = Math.trunc(v), d = v - t; return d >= 0.5 ? t + 1 : d <= -0.5 ? t - 1 : t; };

// ----------------------------------------------------------------------------------------- functions of one float

const floatSig = signature(sig.uniform(1, D.Float64, D.Float32));
const floatType = (a: ReturnArgs): DataType => (a.types[0]!.kind === 'Float32' ? D.Float32 : D.Float64);
function unary(name: string, description: string, f: (x: number) => number, single: (x: number) => number = f): ScalarFunction {
  const ordering = curveOrder(name);
  return {
    name, ...(ordering && { ordering }), strict: true, signature: floatSig, returnType: floatType, doc: doc(description, `${name}(numeric_expression)`),
    invoke: ([x], ctx) => (ctx.returnType.kind === 'Float32' ? each(name, x!, ctx.returnType, single) : each(name, x!, ctx.returnType, f)),
  };
}
const F32 = Math.fround, PI32 = Math.fround(Math.PI);
const DEG = 180 / Math.PI, RAD = Math.PI / 180, DEG32 = Math.fround(57.29577951308232), RAD32 = Math.fround(PI32 / 180);
// Rust computes this one from a logarithm instead of calling the C library.
const atanh = (x: number): number => 0.5 * Math.log1p((2 * x) / (1 - x));

const sqrt: ScalarFunction = {
  name: 'sqrt', ordering: curveOrder('sqrt')!, strict: true, signature: floatSig, returnType: floatType, doc: doc('Returns the square root of a number.', 'sqrt(numeric_expression)'),
  invoke([x], ctx) {
    const d = x instanceof Vector ? x.plain() : x!;
    const fail = (): Error => execErr('cannot take square root of a negative number');
    if (d instanceof Scalar) { if (d.value !== null && (d.value as number) < 0) throw fail(); }
    else { const v = d.data as NumData, ok = d.validity; for (let i = 0; i < v.length; i++) if (v[i]! < 0 && (ok === null || ok[i] === 1)) throw fail(); }
    return each('sqrt', d, ctx.returnType, Math.sqrt);
  },
};
const atan2: ScalarFunction = {
  name: 'atan2', strict: true, signature: signature(sig.uniform(2, D.Float64, D.Float32)), returnType: floatType,
  doc: doc('Returns the arc tangent or inverse tangent of `expression_y / expression_x`.', 'atan2(expression_y, expression_x)'),
  invoke: ([y, x], ctx) => each2('atan2', y!, x!, ctx.n, ctx.returnType, Math.atan2),
};

// ----------------------------------------------------------------------------------------------- abs, ceil, floor

const abs: ScalarFunction = {
  name: 'abs', ordering: awayFromZero, strict: true, signature: signature(sig.numeric(1)), returnType: (a) => a.types[0]!,
  doc: doc('Returns the absolute value of a number.', 'abs(numeric_expression)', '> SELECT abs(-5);\n5'),
  invoke([x], ctx) {
    const t = ctx.returnType, d = x!;
    if (isUnsigned(t) || t.kind === 'Null') return d;
    if (isFloat(t)) return each('abs', d, t, Math.abs);
    if (!isInteger(t) && !isDecimal(t)) throw notImpl(`Unsupported data type ${typeToString(t)} for function abs`);
    if (d instanceof Scalar) return d.value === null ? d : Scalar.fromVector(this.invoke([d.toVector(1)], { ...ctx, n: 1 }) as Vector, 0);
    const v = d.plain(), n = v.length;
    if (storageOf(t) !== 'wide' || !isBig(v.data)) {
      if (storageOf(t) !== 'wide') {
        const src = v.data as NumData, min = t.kind === 'Int8' ? -128 : t.kind === 'Int16' ? -32768 : -2147483648;
        for (let i = 0; i < n; i++) if (src[i] === min && v.isValid(i)) throw computeErr(`${t.kind}Array overflow on abs(${min})`);
      }
      return each('abs', v, t, Math.abs);
    }
    const src = v.data as bigint[];
    return mapWide(t, n, v.validity, (i) => {
      const b = src[i]!;
      if (t.kind === 'Int64' && -b > I64_MAX) throw computeErr(`Int64Array overflow on abs(${b})`);
      return b < 0n ? -b : b;
    });
  },
};

const floorCeilSig = signature(sig.oneOf(sig.coercible(exactly('Decimal')), sig.uniform(1, D.Float64, D.Float32)));
function floorCeilType({ types: [t] }: Pick<ReturnArgs, 'types'>): DataType {
  if (isNull(t!)) return D.Float64;
  return isDecimal(t!) && t.scale > 0 ? { kind: t.kind, precision: Math.min(Math.max(t.precision - t.scale + 1, 1), DECIMAL_MAX[t.kind]), scale: 0 } : t!;
}
/** `floor(x) = 3` holds for `3 <= x < 4`. */
function floorPreimage([x]: readonly Expr[], constant: Expr, info: SimplifyInfo): Preimage | null {
  if (constant.kind !== 'literal' || constant.value.isNull) return null;
  const { type: t, value } = constant.value;
  const range = (type: DataType, lower: Raw, upper: Raw): Preimage => ({ arg: x!, lower: new Scalar(type, lower), upper: new Scalar(type, upper) });
  if (t.kind === 'Float32' || t.kind === 'Float64') {
    const n = value as number, next = t.kind === 'Float32' ? Math.fround(n + 1) : n + 1;
    return Number.isInteger(n) && next > n ? range(t, n, next) : null;
  }
  if (!isDecimal(t)) return null;
  const to = info.typeOf(x!);
  if (to.kind !== t.kind || !isDecimal(to) || to.scale < 0) return null;
  const n = BigInt(value as number), unit = pow10(Math.abs(t.scale)), one = pow10(to.scale), max = pow10(to.precision) - 1n;
  if (t.scale > 0 && n % unit !== 0n) return null;
  const lower = (t.scale > 0 ? n / unit : n * unit) * one, upper = lower + one;
  return one > max || lower > max || lower < -max || (to.kind === 'Decimal128' && upper >= 1n << 127n) ? null : range(to, norm(lower), norm(upper));
}
function floorCeil(name: 'floor' | 'ceil', description: string): ScalarFunction {
  const up = name === 'ceil', f = up ? Math.ceil : Math.floor;
  return {
    name, ordering: stepOrder((t) => floorCeilType({ types: [t] })), strict: true, signature: floorCeilSig, returnType: floorCeilType, doc: doc(description, `${name}(numeric_expression)`),
    invoke([x], ctx) {
      const d = x!, t = d.type, out = ctx.returnType;
      if (!isDecimal(t)) return each(name, d, out, f);
      if (t.scale <= 0) return d;
      if (d instanceof Scalar) return d.value === null ? Scalar.null(out) : Scalar.fromVector(this.invoke([d.toVector(1)], { ...ctx, n: 1 }) as Vector, 0);
      const v = d.plain();
      if (!isBig(v.data) && t.scale <= 15) {
        const m = pow10n(t.scale);
        // Dividing may round up to the next whole number; the product is exact, so it tells.
        return each(name + '10', v, out, up ? (a) => { const q = Math.ceil(a / m); return (q * m < a ? q + 1 : q) + 0; } : (a) => { const q = Math.floor(a / m); return q * m > a ? q - 1 : q; });
      }
      const m = pow10(t.scale), src = v.big();
      return mapWide(out, v.length, v.validity, (i) => { const a = src[i]!, q = a / m, r = a % m; return up ? (r > 0n ? q + 1n : q) : r < 0n ? q - 1n : q; });
    },
    ...(up ? {} : { preimage: floorPreimage }),
  };
}

// ------------------------------------------------------------------------------------------------- integer functions

const FACTORIALS: (number | bigint)[] = [1];
for (let i = 1; i <= 20; i++) FACTORIALS.push(norm(BigInt(FACTORIALS[i - 1]!) * BigInt(i)));
const factorial: ScalarFunction = {
  name: 'factorial', ordering: increasing, strict: true, signature: signature(sig.uniform(1, D.Int64)), returnType: () => D.Int64,
  doc: doc('Factorial of a non-negative integer. Errors if the argument is negative or the result overflows.', 'factorial(numeric_expression)'),
  invoke([x], ctx) {
    const f = (n: number | bigint): number | bigint => {
      if (n < 0) throw execErr('factorial of a negative number is undefined');
      if (n > 20) throw execErr(`Overflow happened on FACTORIAL(${n})`);
      return FACTORIALS[Number(n)]!;
    };
    if (x instanceof Scalar) return new Scalar(D.Int64, x.value === null ? null : f(x.value as number));
    const v = x!.plain(), src = v.data as Float64Array;
    return mapWide(D.Int64, ctx.n, v.validBytes(), (i) => f(src[i]!));
  },
};

function gcd2(a: number, b: number): number { while (b !== 0) { const r = a % b; a = b; b = r; } return a; }
function gcdBig(a: bigint, b: bigint): bigint { while (b !== 0n) { const r = a % b; a = b; b = r; } return a; }
const absBig = (v: number | bigint): bigint => { const b = BigInt(v); return b < 0n ? -b : b; };
const nativeMax = (t: DataType): bigint => (isDecimal(t) ? decimalLimit(t) : I64_MAX);
function divisorFn(name: 'gcd' | 'lcm', description: string, f: (a: number | bigint, b: number | bigint, max: bigint, decimal: boolean) => number | bigint): ScalarFunction {
  return {
    name, strict: true, signature: signature(sig.userDefined), returnType: (a) => a.types[0]!, doc: doc(description, `${name}(expression_x, expression_y)`),
    coerceTypes(types) {
      if (types.length !== 2) throw execErr(`${name} function requires 2 arguments, got ${types.length}`);
      const [l, r] = types as [DataType, DataType];
      const t = isNull(l) || isNull(r) || (isInteger(l) && isInteger(r)) ? D.Int64 : isDecimal(l) || isDecimal(r) ? decimalCoercion(l, r) : null;
      if (t === null) throw planErr(`Unsupported argument types ${typeToString(l)} and ${typeToString(r)} for function ${name}`);
      return [t, t];
    },
    invoke(args, ctx) { const t = ctx.returnType, max = nativeMax(t), dec = isDecimal(t); return wide2(args, ctx, t, (a, b) => f(a, b, max, dec)); },
  };
}
const gcd = divisorFn('gcd', 'Returns the greatest common divisor of `expression_x` and `expression_y`. Returns 0 if both inputs are zero.', (a, b, max, decimal) => {
  if (typeof a === 'number' && typeof b === 'number') return gcd2(Math.abs(a), Math.abs(b));
  const x = absBig(a), y = absBig(b);
  if (decimal && (x > max || y > max)) throw computeErr('Signed integer overflow');
  const g = gcdBig(x, y);
  if (g > max) throw computeErr(`Signed integer overflow in GCD(${a}, ${b})`);
  return g;
});
const lcm = divisorFn('lcm', 'Returns the least common multiple of `expression_x` and `expression_y`. Returns 0 if either input is zero.', (a, b, max, decimal) => {
  if (a == 0 || b == 0) return 0;
  if (typeof a === 'number' && typeof b === 'number') { const x = Math.abs(a), y = Math.abs(b), v = (x / gcd2(x, y)) * y; if (v <= Number.MAX_SAFE_INTEGER && v <= max) return v; }
  const x = absBig(a), y = absBig(b);
  if (decimal && (x > max || y > max)) throw computeErr('Signed integer overflow');
  const v = (x / gcdBig(x, y)) * y;
  if (v > max) throw computeErr(`Signed integer overflow in LCM(${a}, ${b})`);
  return v;
});

// ------------------------------------------------------------------------------------------------------- predicates

const numericSig = signature(sig.coercible(exactly('Numeric')));
function predicate(name: string, description: string, onFloat: (x: number) => boolean, onOther: ((x: number | bigint) => boolean) | null): ScalarFunction {
  return {
    name, strict: true, signature: numericSig, returnType: () => D.Boolean, doc: doc(description, `${name}(numeric_expression)`),
    invoke([x], ctx) {
      const f = isFloat(x!.type) ? onFloat : (onOther ?? (() => false));
      if (x instanceof Scalar) return Scalar.bool(x.value === null ? null : f(x.value as number));
      const v = x!.plain(), n = ctx.n;
      if (v.type.kind === 'Null') return Vector.nulls(D.Boolean, n);
      const out = new Uint8Array(n), src = v.data as Float64Array;
      if (isFloat(v.type) || onOther !== null) for (let i = 0; i < n; i++) if ((f as (x: number) => boolean)(src[i]!)) out[i] = 1;
      return new Vector(D.Boolean, n, out, v.validity);
    },
  };
}
const f64OfExact = implicitly(native.Float64, ['Integer', 'Decimal'], native.Float64), f64OfAny = implicitly(native.Float64, ['Numeric'], native.Float64);
const nanvl: ScalarFunction = {
  name: 'nanvl',
  signature: signature(sig.oneOf(sig.coercible(f64OfExact, f64OfAny), sig.coercible(f64OfAny, f64OfExact), sig.exact(D.Float16, D.Float16), sig.exact(D.Float32, D.Float32), sig.exact(D.Float64, D.Float64))),
  returnType: ({ types: [a, b] }) => (a!.kind === b!.kind && (a!.kind === 'Float16' || a!.kind === 'Float32') ? a! : D.Float64),
  doc: doc(`Returns the first argument if it's not _NaN_.
Returns the second argument otherwise.`, 'nanvl(expression_x, expression_y)'),
  invoke([x, y], ctx) {
    if (x instanceof Scalar) return Number.isNaN(x.value) ? y! : x;
    const a = x!.plain(), src = a.data as NumData, n = ctx.n;
    let any = false;
    for (let i = 0; i < n && !any; i++) any = src[i] !== src[i];
    if (!any) return a;
    const b = plain(y!, n), alt = b.data as NumData, out = allocNum(storageOf(a.type), n);
    let valid = a.validity;
    if (b.validity !== null) { valid = valid === null ? new Uint8Array(n).fill(1) : valid.slice(); for (let i = 0; i < n; i++) if (src[i] !== src[i]) valid[i] = valid[i]! & b.validity[i]!; }
    for (let i = 0; i < n; i++) { const v = src[i]!; out[i] = v !== v ? alt[i]! : v; }
    return new Vector(ctx.returnType, n, out, valid);
  },
};

// ----------------------------------------------------------------------------------------------------- log and power

const nullLiteral = (t: DataType): Expr => new LiteralExpr(Scalar.null(t));
const asFloat = implicitly('Float', ['Numeric'], native.Float64);
const f16 = exactly(native.Float16), f32 = implicitly(native.Float32, [native.Float16], native.Float32);
const logType = (types: readonly DataType[]): DataType => { const t = types.at(-1)!; return t.kind === 'Float16' || t.kind === 'Float32' ? t : D.Float64; };
/** Logarithm of an unscaled decimal: exact when it is a power of a whole base. */
function logDecimal(v: number | bigint, scale: number, base: number, unsignedMax: bigint): number {
  if (scale === 0 && Number.isInteger(base) && base >= 2 && base <= 4294967295 && v > 0 && v <= unsignedMax) {
    const x = BigInt(v), b = BigInt(base);
    let p = 1n, k = 0;
    while (p < x) { p *= b; k++; }
    if (p === x) return k;
  }
  return Math.log(Number(v) / powi(10, scale)) / Math.log(base);
}
const log: ScalarFunction = {
  name: 'log', ordering: logOrder, strict: true,
  signature: signature(sig.oneOf(
    sig.coercible(exactly('Decimal')), sig.coercible(asFloat), sig.coercible(asFloat, exactly('Decimal')),
    sig.coercible(f16, f16), sig.coercible(f32, f32), sig.coercible(f64OfAny, f64OfAny))),
  returnType: (a) => logType(a.types),
  doc: { ...doc('Returns the base-x logarithm of a number. Can either provide a specified base, or if omitted then takes the base-10 of a number.', 'log(base, numeric_expression)\nlog(numeric_expression)'), args: ['base', 'numeric_expression'] },
  invoke(args, ctx) {
    const t = ctx.returnType;
    if (args.some((a) => a.type.kind === 'Null')) return Scalar.null(t);
    const value = args.at(-1)!, base: Datum = args.length === 2 ? args[0]! : new Scalar(t, 10), vt = value.type;
    if (isDecimal(vt)) {
      const max = vt.kind === 'Decimal32' ? (1n << 32n) - 1n : vt.kind === 'Decimal64' ? (1n << 64n) - 1n : (1n << 128n) - 1n;
      const f = (v: Raw, b: Raw): number | null => (v === null || b === null ? null : logDecimal(v as number, vt.scale, b as number, max));
      if (value instanceof Scalar && base instanceof Scalar) return new Scalar(t, f(value.value, base.value));
      const v = toVector(value, ctx.n), b = toVector(base, ctx.n);
      return Vector.from(t, Array.from({ length: ctx.n }, (_, i) => f(v.get(i), b.get(i))));
    }
    if (t.kind === 'Float64') return each2('log', value, base, ctx.n, t, (v, b) => Math.log(v) / Math.log(b));
    // Half precision is computed in single precision, then rounded.
    return each2('log32', value, base, ctx.n, t, (v, b) => F32(F32(Math.log(v)) / F32(Math.log(b))));
  },
  simplify(args, info) {
    const types = args.map((a) => info.typeOf(a));
    return types.some(isNull) || args.some((a) => a.kind === 'literal' && a.value.isNull) ? nullLiteral(logType(types)) : null;
  },
};

/** Rust's `powf`, which unlike `**` gives 1 for `1^NaN` and `(-1)^±inf`. */
export const powf = (a: number, b: number): number => (a === 1 || (a === -1 && (b === Infinity || b === -Infinity)) ? 1 : a ** b);
const isWhole = (s: Scalar, k: 0 | 1): boolean => {
  if (s.value === null) return false;
  if (isDecimal(s.type)) return s.value === (k === 0 ? 0 : s.type.scale < 0 ? NaN : norm(pow10(s.type.scale)));
  return Object.is(s.value, k);
};
const power: ScalarFunction = {
  name: 'power', aliases: ['pow'], strict: true, signature: signature(sig.coercible(f64OfAny, f64OfAny)), returnType: () => D.Float64,
  doc: doc('Returns a base expression raised to the power of an exponent.', 'power(base, exponent)'),
  invoke([b, e], ctx) {
    if (b instanceof Scalar && e instanceof Scalar) {
      if (b.value === null || e.value === null) return Scalar.null(D.Float64);
      if (b.value === 0 && (e.value as number) < 0) throw zeroPower();
    } else if ((!(b instanceof Scalar) || b.value === 0) && (!(e instanceof Scalar) || (e.value !== null && (e.value as number) < 0))) {
      const x = plain(b!, ctx.n), y = plain(e!, ctx.n), xd = x.data as NumData, yd = y.data as NumData, valid = andValidity(x.validity, y.validity);
      for (let i = 0; i < ctx.n; i++) if (xd[i] === 0 && yd[i]! < 0 && (valid === null || valid[i] === 1)) throw zeroPower();
    }
    return each2('power', b!, e!, ctx.n, D.Float64, powf);
  },
  simplify([base, exponent], info) {
    const bt = info.typeOf(base!), et = info.typeOf(exponent!);
    if (isNull(bt) || isNull(et)) return nullLiteral(D.Float64);
    if (exponent!.kind !== 'literal') return null;
    if (isWhole(exponent!.value, 0) && !info.nullable(base!)) return new LiteralExpr(Scalar.float64(1));
    if (isWhole(exponent!.value, 1)) return typeEquals(bt, D.Float64) ? base! : new CastExpr(base!, new Field('', D.Float64, true), false);
    return null;
  },
};
const zeroPower = (): Error => computeErr('zero raised to a negative power is undefined');

// ------------------------------------------------------------------------------------------------- round and trunc

const places = implicitly(native.Int32, ['Integer'], native.Int32);
/** Type of a rounded decimal. `dp` is null when the number of places differs by row. */
function roundedDecimal(t: DecimalType, dp: number | null): DecimalType {
  const { kind, precision: p, scale: s } = t, more = Math.min(p + 1, DECIMAL_MAX[kind]);
  if (dp === null) return { kind, precision: more, scale: s };
  return { kind, precision: s === 0 && dp < 0 && -dp <= p ? more : p, scale: s < 0 ? Math.max(Math.min(s, dp), -p) : Math.min(s, Math.max(dp, 0)) };
}
/** Rounds an integer to a multiple of 10^k, halves away from zero. */
function roundTens(v: number | bigint, k: number, t: DataType): number | bigint {
  if (v == 0) return 0;
  if (typeof v === 'number' && k <= 15) {
    const m = pow10n(k);
    if (!fitsInt(t, m)) return 0;
    const r = v % m, q = v - r, out = r >= m / 2 ? q + m : r <= -m / 2 ? q - m : q;
    if (out <= Number.MAX_SAFE_INTEGER && out >= -Number.MAX_SAFE_INTEGER) { if (!fitsInt(t, out)) throw computeErr(`Overflow while rounding ${t.kind}`); return out + 0; }
  }
  const m = k > 20 ? null : pow10(k), b = BigInt(v);
  if (m === null || !fitsInt(t, m)) return 0;
  const r = b % m, q = b - r, out = r >= m / 2n ? q + m : r <= -m / 2n ? q - m : q;
  if (!fitsInt(t, out)) throw computeErr(`Overflow while rounding ${t.kind}`);
  return norm(out);
}
/** Rounds an unscaled decimal of type `t` to `dp` places and rescales it to `out`. */
function roundDecimal(v: number | bigint, t: DecimalType, out: DecimalType, dp: number, check: boolean): number | bigint {
  if (dp < 0 && -dp > t.precision - t.scale) return 0;
  const k = t.scale - dp;
  if (k <= 0) return v;
  const b = BigInt(v), m = pow10(k), r = b % m, h = m / 2n;
  let q = b / m;
  if (r >= h) q += 1n; else if (r <= -h) q -= 1n;
  const w = q * pow10(out.scale - dp);
  if (w > decimalLimit(t) || w < -decimalLimit(t) - 1n) throw computeErr('Overflow while rounding decimal');
  if (check && absBig(w) >= pow10(out.precision)) throw computeErr(`Decimal overflow: rounded value exceeds precision ${out.precision}: ${precisionError(out, w).message.replace('Arrow error: ', '')}`);
  return norm(w);
}
const round: ScalarFunction = {
  name: 'round', ordering: increasingInFirst, strict: true,
  signature: signature(sig.oneOf(
    sig.coercible(exactly('Decimal'), places), sig.coercible(exactly('Decimal')), sig.coercible(exactly('Integer'), places), sig.coercible(exactly('Integer')),
    sig.coercible(exactly(native.Float32), places), sig.coercible(exactly(native.Float32)), sig.coercible(f64OfAny, places), sig.coercible(f64OfAny))),
  doc: doc('Rounds a number to the nearest integer.', 'round(numeric_expression[, decimal_places])'),
  returnType(a) { return this.returnField!(a).type; },
  returnField(a) {
    const t = a.types[0]!, s = a.scalars[1];
    let dp: number | null = 0;
    if (a.types.length > 1) {
      if (!s) dp = null;
      else if (s.value !== null) { if (!fitsInt(D.Int32, s.value as number)) throw execErr(`round decimal_places ${s.value as number} is out of supported i32 range`); dp = Number(s.value); }
    }
    const out = isInteger(t) || t.kind === 'Float32' ? t : isDecimal(t) ? roundedDecimal(t, dp) : D.Float64;
    return new Field('round', out, a.fields.some((f) => f.nullable));
  },
  invoke(args, ctx) {
    const x = args[0]!, places = args[1] ?? new Scalar(D.Int32, 0), t = x.type, out = ctx.returnType;
    if (args.some((a) => a.type.kind === 'Null' || (a instanceof Scalar && a.value === null))) return Scalar.null(out);
    if (places instanceof Scalar) {
      const dp = places.value as number;
      if (isFloat(t)) {
        if (t.kind === 'Float32') { const m = F32(powi(10, dp)); return each('round32', x, out, (v) => F32(roundAway(F32(v * m)) / m)); }
        const m = powi(10, dp);
        return m === 1 ? each('round', x, out, roundAway) : each('round10', x, out, (v) => { const y = v * m, q = Math.trunc(y), d = y - q; return (d >= 0.5 ? q + 1 : d <= -0.5 ? q - 1 : q) / m; });
      }
      if (isInteger(t) && dp >= 0) return x;
      if (isDecimal(t) && dp >= t.scale) return x instanceof Scalar ? x.withType(out) : x.withType(out);
      if (isDecimal(t) && x instanceof Vector && t.precision <= 15 && dp >= 0) {
        // Every value and step fits a double exactly.
        const m = pow10n(t.scale - dp);
        return each('roundDecimal', x, out, (v) => { const r = v % m, q = (v - r) / m; return (r >= m / 2 ? q + 1 : r <= -m / 2 ? q - 1 : q) + 0; });
      }
    }
    const byRow = places instanceof Vector;
    const f = (v: number | bigint, dp: number): number | bigint | number => {
      if (isInteger(t)) return dp >= 0 ? v : roundTens(v, -dp, t);
      const o = out as DecimalType;
      return roundDecimal(v, t as DecimalType, o, dp, o.precision === DECIMAL_MAX[o.kind] && (byRow || ((t as DecimalType).scale === 0 && dp < 0)));
    };
    if (isFloat(t)) {
      const single = t.kind === 'Float32';
      return each2('roundBy', x, places, ctx.n, out, single ? (v, dp) => { const m = F32(powi(10, dp)); return F32(roundAway(F32(v * m)) / m); } : (v, dp) => { const m = powi(10, dp); return roundAway(v * m) / m; });
    }
    return overRows(x, places, ctx, out, f as (v: number | bigint, y: number) => number | bigint);
  },
};
/** Runs `f` on rows where neither side is null, for integers of any width and decimals. */
function overRows(x: Datum, y: Datum, ctx: CallContext, t: DataType, f: (v: number | bigint, y: number) => number | bigint): Datum {
  if (storageOf(t) === 'wide') return wide2([x, y], ctx, t, f as (a: number | bigint, b: number | bigint) => number | bigint);
  if (x instanceof Scalar && y instanceof Scalar) return new Scalar(t, f(x.value as number, y.value as number));
  return Vector.from(t, Array.from({ length: ctx.n }, (_, i) => { const a = x instanceof Scalar ? x.value : x.get(i), b = y instanceof Scalar ? y.value : y.get(i); return a === null || b === null ? null : f(a as number, b as number); }));
}

const digits = implicitly(native.Int64, ['Integer'], native.Int64);
/** Keeps the low 32 bits, as Rust's `as i32` does. */
const toI32 = (v: number | bigint): number => (typeof v === 'number' && v === (v | 0) ? v : Number(BigInt.asIntN(32, BigInt(v))));
const trunc: ScalarFunction = {
  name: 'trunc', ordering: increasingInFirst, strict: true,
  signature: signature(sig.oneOf(
    sig.coercible(exactly('Decimal'), digits), sig.coercible(exactly('Decimal')), sig.coercible(exactly(native.Float32), digits), sig.coercible(exactly(native.Float32)),
    sig.coercible(f64OfAny, digits), sig.coercible(f64OfAny))),
  returnType({ types: [t] }) {
    if (t!.kind === 'Float32' || t!.kind === 'Float64' || isDecimal(t!)) return t!;
    if (isNull(t!)) return D.Float64;
    throw planErr(`Unsupported data type ${typeToString(t!)} for function trunc`);
  },
  doc: doc('Truncates a number to a whole number or truncated to the specified decimal places.', 'trunc(numeric_expression[, decimal_places])'),
  invoke(args, ctx) {
    const x = args[0]!, t = ctx.returnType, p = args[1] ?? null;
    if (x.type.kind === 'Null' || (x instanceof Scalar && x.value === null) || (p instanceof Scalar && p.value === null)) return Scalar.null(t);
    if (isDecimal(t)) {
      const max = DECIMAL_MAX[t.kind];
      const cut = (v: number | bigint, y: number | bigint): number | bigint => {
        const k = t.scale - Number(y);
        if (k <= 0) return v;
        if (k >= max) return 0;
        if (typeof v === 'number') return k > 15 ? 0 : v - (v % pow10n(k)) + 0;
        const m = pow10(k);
        return v - (v % m);
      };
      return wide2([x, p ?? new Scalar(D.Int64, 0)], ctx, t, cut);
    }
    const single = t.kind === 'Float32';
    if (p === null || (x instanceof Scalar && p instanceof Scalar && p.value === 0)) return each('trunc', x, t, Math.trunc);
    if (p instanceof Scalar) {
      const m = powi(10, toI32(p.value as number), single);
      return single ? each('trunc32', x, t, (v) => F32(Math.trunc(F32(v * m)) / m)) : each('trunc10', x, t, (v) => Math.trunc(v * m) / m);
    }
    const f = (v: number, y: number): number => { const m = powi(10, toI32(y), single); return single ? F32(Math.trunc(F32(v * m)) / m) : Math.trunc(v * m) / m; };
    const v = plain(x, ctx.n), y = p.plain();
    if (v.type.kind === 'Null' || y.type.kind === 'Null') return Vector.nulls(t, ctx.n);
    const out = allocNum(storageOf(t), ctx.n), a = v.data as NumData, b = y.data as NumData;
    for (let i = 0; i < ctx.n; i++) out[i] = f(a[i]!, b[i]!);
    return new Vector(t, ctx.n, out, andValidity(v.validity, y.validity));
  },
};

// ------------------------------------------------------------------------------------------------------- no arguments

const nullary = (volatility: Signature['volatility']): Signature => signature(sig.nullary, volatility);
const pi: ScalarFunction = { name: 'pi', ordering: constant, signature: nullary('immutable'), returnType: () => D.Float64, invoke: () => Scalar.float64(Math.PI), doc: doc('Returns an approximate value of π.', 'pi()') };
const random: ScalarFunction = {
  name: 'random', aliases: ['rand'], signature: nullary('volatile'), returnType: () => D.Float64,
  doc: doc(`Returns a random float value in the range [0, 1).
The random seed is unique to each row.`, 'random()'),
  invoke(_, { n }) { const out = new Float64Array(n); for (let i = 0; i < n; i++) out[i] = Math.random(); return new Vector(D.Float64, n, out); },
};

export const mathFunctions: readonly ScalarFunction[] = [
  abs,
  unary('acos', 'Returns the arc cosine or inverse cosine of a number.', Math.acos),
  unary('acosh', 'Returns the area hyperbolic cosine or inverse hyperbolic cosine of a number.', Math.acosh),
  unary('asin', 'Returns the arc sine or inverse sine of a number.', Math.asin),
  unary('asinh', 'Returns the area hyperbolic sine or inverse hyperbolic sine of a number.', Math.asinh),
  unary('atan', 'Returns the arc tangent or inverse tangent of a number.', Math.atan),
  atan2,
  unary('atanh', 'Returns the area hyperbolic tangent or inverse hyperbolic tangent of a number.', atanh),
  unary('cbrt', 'Returns the cube root of a number.', Math.cbrt),
  floorCeil('ceil', 'Returns the nearest integer greater than or equal to a number.'),
  unary('cos', 'Returns the cosine of a number.', Math.cos),
  unary('cosh', 'Returns the hyperbolic cosine of a number.', Math.cosh),
  unary('cot', 'Returns the cotangent of a number.', (x) => 1 / Math.tan(x), (x) => 1 / F32(Math.tan(x))),
  unary('degrees', 'Converts radians to degrees.', (x) => x * DEG, (x) => x * DEG32),
  unary('exp', 'Returns the base-e exponential of a number.', Math.exp),
  factorial,
  floorCeil('floor', 'Returns the nearest integer less than or equal to a number.'),
  gcd,
  predicate('isnan', 'Returns true if a given number is +NaN or -NaN otherwise returns false.', Number.isNaN, null),
  predicate('iszero', 'Returns true if a given number is +0.0 or -0.0 otherwise returns false.', (x) => x === 0, (x) => x == 0),
  lcm,
  unary('ln', 'Returns the natural logarithm of a number.', Math.log),
  log,
  unary('log2', 'Returns the base-2 logarithm of a number.', Math.log2),
  unary('log10', 'Returns the base-10 logarithm of a number.', Math.log10),
  nanvl,
  pi,
  power,
  unary('radians', 'Converts degrees to radians.', (x) => x * RAD, (x) => x * RAD32),
  random,
  round,
  unary('signum', `Returns the sign of a number.
Negative numbers return \`-1\`.
Zero returns \`0\`.
Positive numbers return \`1\`.`, (x) => (x > 0 ? 1 : x < 0 ? -1 : x === 0 ? 0 : x)),
  unary('sin', 'Returns the sine of a number.', Math.sin),
  unary('sinh', 'Returns the hyperbolic sine of a number.', Math.sinh),
  sqrt,
  unary('tan', 'Returns the tangent of a number.', Math.tan),
  unary('tanh', 'Returns the hyperbolic tangent of a number.', Math.tanh),
  trunc,
];
