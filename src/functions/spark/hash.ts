/* Hash functions that behave as in Apache Spark. Ported from Apache DataFusion (Apache-2.0). */
import { hash } from 'node:crypto';
import { crc32 } from 'node:zlib';
import { DataType as D, Field, typeToString } from '../../arrow/datatype.ts';
import { Scalar, Vector, type NumData } from '../../arrow/vector.ts';
import { internalErr } from '../../util/errors.ts';
import { xxhash64, xxhash64Int, xxhash64Long } from '../../util/xxhash.ts';
import { lists } from '../array-math.ts';
import { mapStrict } from '../kernels.ts';
import { implicitly, native, sig, signature } from '../signature.ts';
import type { ScalarFunction } from '../types.ts';
import { always, strict } from './support.ts';

/** Replaces the hash at `at` in the state by that of row `i` with the old hash as its seed. */
type Mix = (state: Int32Array, at: number, i: number) => void;
const NOTHING: Mix = () => {};

const halves = new DataView(new ArrayBuffer(16)), bytes16 = new Uint8Array(halves.buffer);
/** The 8 bytes of a stored integer. */
function long(state: Int32Array, at: number, x: number | bigint): void {
  if (typeof x === 'number') return xxhash64Long(state, at, x | 0, Math.floor(x / 4294967296) | 0);
  halves.setBigInt64(0, BigInt.asIntN(64, x));
  xxhash64Long(state, at, halves.getInt32(4), halves.getInt32(0));
}
const double = new Float64Array(1), doubleHalves = new Int32Array(double.buffer), single = new Float32Array(1), singleBits = new Int32Array(single.buffer);

const encoder = new TextEncoder();
let buffer = new Uint8Array(1024);
function text(state: Int32Array, at: number, s: string): void {
  const n = s.length;
  if (n * 3 > buffer.length) buffer = new Uint8Array(n * 6);
  for (let i = 0; i < n; i++) {
    const c = s.charCodeAt(i);
    if (c > 127) return xxhash64(state, at, buffer, encoder.encodeInto(s, buffer).written);
    buffer[i] = c;
  }
  xxhash64(state, at, buffer, n);
}

/** Null values, at any depth, leave the hash as it is. */
function mixer(v: Vector): Mix {
  if (v.length === 0) return NOTHING;
  const run = values(v);
  if (v.nullCount === 0 || run === NOTHING) return run;
  const valid = v.validBytes()!;
  return (state, at, i) => { if (valid[i] === 1) run(state, at, i); };
}
function values(v: Vector): Mix {
  const { type: t } = v;
  if (v.codes !== null && t.kind !== 'Dictionary' && t.kind !== 'RunEndEncoded') return values(v.plain());
  if (t.kind === 'Dictionary') {
    const codes = v.codes!, run = mixer(v.dict!);
    return (state, at, i) => run(state, at, codes[i]!);
  }
  switch (t.kind) {
    case 'Null': return NOTHING;
    case 'Boolean': case 'Int8': case 'Int16': case 'Int32': case 'Date32': { const d = v.data as NumData; return (state, at, i) => xxhash64Int(state, at, Number(d[i])); }
    case 'Int64': case 'Date64': case 'Timestamp': { const d = v.data as NumData; return (state, at, i) => long(state, at, d[i]!); }
    // Adding zero turns -0.0 into 0.0.
    case 'Float32': { const d = v.data as Float32Array; return (state, at, i) => { single[0] = d[i]! + 0; xxhash64Int(state, at, singleBits[0]!); }; }
    case 'Float64': { const d = v.data as Float64Array; return (state, at, i) => { double[0] = d[i]! + 0; xxhash64Long(state, at, doubleHalves[0]!, doubleHalves[1]!); }; }
    case 'Decimal128': {
      const d = v.data as NumData;
      if (t.precision <= 18) return (state, at, i) => long(state, at, d[i]!);
      return (state, at, i) => {
        const x = BigInt(d[i]!);
        halves.setBigInt64(0, BigInt.asIntN(64, x), true);
        halves.setBigInt64(8, x >> 64n, true);
        xxhash64(state, at, bytes16, 16);
      };
    }
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': { const d = v.data as readonly string[]; return (state, at, i) => text(state, at, d[i]!); }
    case 'Binary': case 'LargeBinary': case 'BinaryView': case 'FixedSizeBinary': { const d = v.data as readonly Uint8Array[]; return (state, at, i) => xxhash64(state, at, d[i]!, d[i]!.length); }
    case 'List': case 'LargeList': case 'FixedSizeList': case 'Map': {
      const { child, start, end } = lists(v, v.length), run = mixer(child);
      return (state, at, i) => { for (let k = start[i]!; k < end[i]!; k++) run(state, at, k); };
    }
    case 'Struct': { const parts = v.children.map(mixer); return (state, at, i) => { for (const part of parts) part(state, at, i); }; }
    default: throw internalErr(`Unsupported data type in hasher: ${typeToString(t)}`);
  }
}
const xxhash: ScalarFunction = {
  name: 'xxhash64', signature: signature(sig.variadicAny), returnType: always(D.Int64), returnField: () => new Field('xxhash64', D.Int64, false),
  invoke(args, { n }) {
    const state = new Int32Array(2 * n);
    for (let i = 0; i < n; i++) state[2 * i] = 42; // Spark's seed
    for (const a of args) {
      const step = a instanceof Scalar ? 0 : 1, v = a instanceof Scalar ? a.toVector(1) : a, run = values(v), valid = v.nullCount === 0 ? null : v.validBytes();
      if (run !== NOTHING) for (let i = 0; i < n; i++) if (valid === null || valid[i * step] === 1) run(state, 2 * i, i * step);
    }
    const out = new Vector(D.Int64, n, new BigInt64Array(state.buffer));
    return n === 1 ? Scalar.fromVector(out, 0) : out;
  },
};

type Input = string | Uint8Array;
const BINARY = implicitly(native.Binary, [native.String], native.Binary), ANY_BINARY = implicitly('Binary', [native.String], native.Binary);
const SHA2: ReadonlyMap<number, string> = new Map([[0, 'sha256'], [224, 'sha224'], [256, 'sha256'], [384, 'sha384'], [512, 'sha512']]);
export const hashFunctions: readonly ScalarFunction[] = [
  strict('crc32', sig.coercible(ANY_BINARY), always(D.Int64), () => (x: Input) => crc32(x)),
  { ...strict('sha1', sig.coercible(ANY_BINARY), always(D.Utf8), () => (x: Input) => hash('sha1', x, 'hex')), aliases: ['sha'] },
  {
    name: 'sha2', signature: signature(sig.coercible(BINARY, implicitly(native.Int32, ['Integer'], native.Int32))), returnType: always(D.Utf8),
    invoke: (args, ctx) => mapStrict(args, ctx, (x: Input, bits: number) => { const name = SHA2.get(bits); return name === undefined ? null : hash(name, x, 'hex'); }),
  },
  xxhash,
];
