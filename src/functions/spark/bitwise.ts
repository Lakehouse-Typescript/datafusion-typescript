/* Functions on bits that behave as in Apache Spark: the groups `bitwise` and `bitmap`. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, Field, intWidth, typeToString, type DataType } from '../../arrow/datatype.ts';
import { mapWide } from '../../arrow/arith.ts';
import { Vector, allocNum, storageOf, toVector, type Datum, type NumData } from '../../arrow/vector.ts';
import { computeErr, internalErr } from '../../util/errors.ts';
import { bothValid, kernel } from '../array-math.ts';
import { exactly, implicitly, native, sig, signature, type TypeSignature } from '../signature.ts';
import { mapBound, mapValues, type Int } from '../string.ts';
import type { CallContext, ScalarFunction } from '../types.ts';
import { always, plainFunction } from './support.ts';

const INTS = [D.Int8, D.Int16, D.Int32, D.Int64], UINTS = [D.UInt8, D.UInt16, D.UInt32, D.UInt64];
const oneOfTypes = (...types: readonly DataType[]): TypeSignature => sig.oneOf(...types.map((t) => sig.exact(t)));
const ANY_INT = implicitly(native.Int32, ['Integer'], native.Int32);
/** The result has the name of the argument's field, and is null where the argument is. */
const unary = (name: string, types: TypeSignature, returns: (t: DataType) => DataType, invoke: (x: Datum, ctx: CallContext) => Datum): ScalarFunction => ({
  name, signature: signature(types), returnType: ({ types: [t] }) => returns(t!), returnField: ({ fields: [f] }) => new Field(f!.name, returns(f!.type), f!.nullable), invoke: ([x], ctx) => invoke(x!, ctx),
});

/** Number of ones in 32 bits. */
function ones(x: number): number {
  x -= (x >>> 1) & 0x55555555;
  x = (x & 0x33333333) + ((x >>> 2) & 0x33333333);
  return Math.imul((x + (x >>> 4)) & 0x0f0f0f0f, 0x01010101) >>> 24;
}
/** Number of ones in 64 bits. Negative numbers of any width have all upper bits set. */
function bitCount(x: Int | boolean): number {
  if (typeof x !== 'bigint') { const v = Number(x); return ones(v | 0) + ones(Math.floor(v / 4294967296) | 0); }
  return ones(Number(BigInt.asIntN(32, x))) + ones(Number(BigInt.asIntN(32, x >> 32n)));
}

/** What a shift does to numbers of up to 32 bits, and to those of 64 bits, for amounts from 0 below the width. */
type Shift = readonly [short: (x: number, by: number, signed: boolean) => number, long: (x: Int, by: number, signed: boolean) => Int];
const wrap = (x: bigint, signed: boolean): bigint => (signed ? BigInt.asIntN(64, x) : BigInt.asUintN(64, x));
const RIGHT = (x: Int, by: number): Int => (typeof x === 'number' ? Math.floor(x / 2 ** by) : x >> BigInt(by));
const SHIFTS: Readonly<Record<string, Shift>> = {
  shiftleft: [(x, by) => x << by, (x, by, signed) => {
    const quick = typeof x === 'number' ? x * 2 ** by : NaN;
    return Number.isSafeInteger(quick) ? quick : wrap(BigInt(x) << BigInt(by), signed);
  }],
  shiftright: [(x, by, signed) => (signed ? x >> by : x >>> by), RIGHT],
  shiftrightunsigned: [(x, by) => x >>> by, (x, by, signed) => (x < 0 ? wrap(BigInt.asUintN(64, BigInt(x)) >> BigInt(by), signed) : RIGHT(x, by))],
};
/** Amounts outside the width of the type wrap around, as in Java. */
function shift(name: string): ScalarFunction {
  const [short, long] = SHIFTS[name]!;
  const values = [implicitly(native.Int32, [native.Int8, native.Int16], native.Int32), implicitly(native.UInt32, [native.UInt8, native.UInt16], native.UInt32), exactly(native.Int64), exactly(native.UInt64)];
  return plainFunction(name, sig.oneOf(...values.map((v) => sig.coercible(v, ANY_INT))), ([t]) => t!, kernel(([value, amount], n, { returnType: t }) => {
    const v = toVector(value!, n).plain(), by = toVector(amount!, n).plain(), valid = bothValid(v.validity, by.validity), signed = !t.kind.startsWith('U'), x = v.data as NumData, s = by.data as NumData;
    if (intWidth(t) === 64) return mapWide(t, n, valid, (i) => long(x[i]!, Number(s[i]) & 63, signed));
    const out = allocNum(storageOf(t), n);
    for (let i = 0; i < n; i++) out[i] = short(x[i] as number, (s[i] as number) & 31, signed);
    return new Vector(t, n, out, valid);
  }));
}

const invert = kernel(([x], n, { returnType: t }) => {
  const v = toVector(x!, n).plain(), d = v.data as NumData;
  return mapWide(t, n, v.validity, (i) => { const y = d[i]!; return typeof y === 'number' && y < Number.MAX_SAFE_INTEGER ? -1 - y : -1n - BigInt(y); });
});

function countBytes(b: Uint8Array): number {
  let sum = 0, i = 0;
  for (; i + 4 <= b.length; i += 4) sum += ones(b[i]! | (b[i + 1]! << 8) | (b[i + 2]! << 16) | (b[i + 3]! << 24));
  for (; i < b.length; i++) sum += ones(b[i]!);
  return sum;
}
function countBitmap(x: Datum): Datum {
  const t = x.type;
  if (t.kind === 'Dictionary' && (t.value.kind !== 'Binary' || !INTS.some((k) => k.kind === t.key.kind))) throw internalErr(`bitmap_count does not support ${typeToString(t)}`);
  return mapValues(x, D.Int64, countBytes);
}
/** Bits in each of the bitmaps that hold a set of numbers. The first bitmap starts with number 1. */
const BITS = 32768;
const position = (x: Int): number => {
  if (typeof x === 'bigint') return Number(x > 0n ? (x - 1n) % 32768n : BigInt.asIntN(64, -x) % 32768n) + 0;
  return x > 0 ? (x - 1) % BITS : -x % BITS + 0;
};
const bucket = (x: Int): number => (typeof x === 'bigint' ? Number(x > 0n ? 1n + (x - 1n) / 32768n : x / 32768n) : x > 0 ? 1 + Math.floor((x - 1) / BITS) : Math.trunc(x / BITS) + 0);

export const bitwiseFunctions: readonly ScalarFunction[] = [
  plainFunction('bit_get', sig.coercible(exactly('Integer'), ANY_INT), always(D.Int8), (args, ctx) => {
    const bits = intWidth(args[0]!.type);
    return mapBound(args, ctx, (at: number) => {
      const unit = 2 ** at, big = BigInt(Math.max(at, 0));
      return (x: Int) => {
        if (at < 0 || at >= bits) throw computeErr(`bit_get: position ${at} is out of bounds. Expected pos < ${bits} and pos >= 0`);
        return typeof x === 'number' ? Math.abs(Math.floor(x / unit) % 2) : Number((x >> big) & 1n);
      };
    });
  }, { aliases: ['getbit'] }),
  unary('bit_count', oneOfTypes(D.Boolean, ...INTS, ...UINTS), always(D.Int32), (x) => mapValues(x, D.Int32, bitCount)),
  unary('bitwise_not', oneOfTypes(...INTS), (t) => t, (x, ctx) => (intWidth(x.type) === 64 ? invert([x], ctx) : mapValues(x, ctx.returnType, (v: number) => ~v))),
  ...Object.keys(SHIFTS).map(shift),
  unary('bitmap_count', sig.coercible(exactly('Binary', true)), always(D.Int64), countBitmap),
  unary('bitmap_bit_position', oneOfTypes(...INTS), always(D.Int64), (x) => mapValues(x, D.Int64, position)),
  unary('bitmap_bucket_number', oneOfTypes(...INTS), always(D.Int64), (x) => mapValues(x, D.Int64, bucket)),
];
