/* Ported from Apache Arrow parquet-rs (Apache-2.0). Turns encoded Parquet values into column data as the engine stores it. */
import { isAscii, isUtf8 } from 'node:buffer';
import { valueType, type DataType as DT, type TimeUnit } from '../../arrow/datatype.ts';
import { storageOf, ZERO_INTERVAL, EMPTY_BYTES, type Data, type NumData, type Raw } from '../../arrow/vector.ts';
import { f16FromBits, f16ToBits } from '../../util/num.ts';
import { cls, perKey } from '../../util/specialize.ts';
import { IntervalValue } from '../../util/time.ts';
import {
  alpFloats, decodeHybrid, deltaInts, deltaLengthSlices, deltaLongs, deltaSlices, fixedSlices, ownBytes, plainSlices, readLongs, u32, unpackBits, unsplitBytes, type Longs, type Slices,
} from './decode.ts';
import { eofErr, nyiErr, parquetErr, type Encoding, type LeafColumn } from './format.ts';

const ENC_ERR = (e: Encoding, l: LeafColumn): never => { throw nyiErr(`Encoding ${e} is not supported for type ${l.physical}`); };

/**
 * Decodes the non-null values of a page: `n` of them, from `src` at `p` to its end. `max` is the number of slots of the
 * page. With `shared`, `src` also holds other data, so values must not keep it alive.
 */
export function decodeValues(leaf: LeafColumn, type: DT, enc: Encoding, src: Uint8Array, p: number, n: number, max: number, shared: boolean): Data {
  const end = src.length, room = (bytes: number): void => { if (bytes > end - p) throw eofErr('Not enough bytes to decode'); };
  const got = <T extends { readonly length: number }>(v: T): T => { if (v.length < n) throw eofErr(`Expected to read ${n} values but found ${v.length}`); return v; };
  if (type.kind === 'Null') return EMPTY_BYTES;
  switch (leaf.physical) {
    case 'BOOLEAN': {
      const out = new Uint8Array(n);
      if (enc === 'PLAIN') { room(Math.ceil(n / 8)); unpackBits(src, p, end, 1, out, 0, n, 'level'); }
      else if (enc === 'RLE') { room(4); const stop = p + 4 + u32(src, p); if (stop > end) throw eofErr('Not enough bytes to decode'); decodeHybrid(src, p + 4, stop, 1, out, n, 'level'); }
      else ENC_ERR(enc, leaf);
      return out;
    }
    case 'INT32': {
      let v: Int32Array;
      if (enc === 'PLAIN') { room(n * 4); v = new Int32Array(ownBytes(src, p, n * 4)); }
      else if (enc === 'DELTA_BINARY_PACKED') v = got(deltaInts(src, p, end, max)[0]);
      else if (enc === 'BYTE_STREAM_SPLIT') v = new Int32Array(unsplitBytes(src, p, n, 4).buffer);
      else return ENC_ERR(enc, leaf);
      return fromInts(v, type, leaf);
    }
    case 'INT64': {
      let v: Longs;
      if (enc === 'PLAIN') { room(n * 8); v = readLongs(src, p, n); }
      else if (enc === 'DELTA_BINARY_PACKED') v = got(deltaLongs(src, p, end, max)[0]);
      else if (enc === 'BYTE_STREAM_SPLIT') v = readLongs(unsplitBytes(src, p, n, 8), 0, n);
      else return ENC_ERR(enc, leaf);
      return fromLongs(v, type);
    }
    case 'INT96':
      if (enc !== 'PLAIN') return ENC_ERR(enc, leaf);
      room(n * 12);
      return fromInt96(new Int32Array(ownBytes(src, p, n * 12)), n, type.kind === 'Timestamp' ? type.unit : 'Nanosecond');
    case 'FLOAT':
      if (enc === 'PLAIN') { room(n * 4); return new Float32Array(ownBytes(src, p, n * 4)); }
      return enc === 'BYTE_STREAM_SPLIT' ? new Float32Array(unsplitBytes(src, p, n, 4).buffer) : enc === 'ALP' ? got(alpFloats(src, p, max, false)) : ENC_ERR(enc, leaf);
    case 'DOUBLE':
      if (enc === 'PLAIN') { room(n * 8); return new Float64Array(ownBytes(src, p, n * 8)); }
      return enc === 'BYTE_STREAM_SPLIT' ? new Float64Array(unsplitBytes(src, p, n, 8).buffer) : enc === 'ALP' ? got(alpFloats(src, p, max, true)) : ENC_ERR(enc, leaf);
    case 'BYTE_ARRAY': case 'FIXED_LEN_BYTE_ARRAY': {
      const s = byteSlices(leaf, enc, src, p, n, max);
      return fromSlices(s, type, shared && s.buf === src, isText(leaf));
    }
  }
}
/** Finds the byte arrays of a page: `n` of them, or more if the page has more. */
export function byteSlices(leaf: LeafColumn, enc: Encoding, src: Uint8Array, p: number, n: number, max: number): Slices {
  const width = leaf.node.typeLength, fixed = leaf.physical === 'FIXED_LEN_BYTE_ARRAY';
  let s: Slices;
  switch (enc) {
    case 'PLAIN': s = fixed ? fixedSlices(src, p, n, width) : plainSlices(src, p, n); break;
    case 'BYTE_STREAM_SPLIT': if (!fixed) return ENC_ERR(enc, leaf); s = fixedSlices(unsplitBytes(src, p, n, width), 0, n, width); break;
    case 'DELTA_LENGTH_BYTE_ARRAY': if (fixed) return ENC_ERR(enc, leaf); s = deltaLengthSlices(src, p, max); break;
    case 'DELTA_BYTE_ARRAY': s = deltaSlices(src, p, max); break;
    default: return ENC_ERR(enc, leaf);
  }
  if (s.n < n) throw eofErr(`Expected to read ${n} values but found ${s.n}`);
  if (fixed && enc === 'DELTA_BYTE_ARRAY') for (let i = 0; i < s.n; i++) if (s.ends[i]! - s.starts[i]! !== width) throw parquetErr(`Expected values of ${width} bytes but found one of ${s.ends[i]! - s.starts[i]!}`);
  return s;
}

function fromInts(v: Int32Array, type: DT, leaf: LeafColumn): Data {
  switch (storageOf(type)) {
    case 'i32': return v;
    case 'i8': return new Int8Array(v);
    case 'i16': return new Int16Array(v);
    case 'u8': return new Uint8Array(v);
    case 'u16': return new Uint16Array(v);
    case 'u32': return new Uint32Array(v.buffer, v.byteOffset, v.length);
    case 'wide': {
      const out = new Float64Array(v);
      // Dates are stored in days but read as milliseconds when the writer says so.
      if (type.kind === 'Date64' && leaf.node.converted === 'DATE') for (let i = 0; i < out.length; i++) out[i]! *= 86400000;
      return out;
    }
    default: throw nyiErr(`Cannot read INT32 as ${type.kind}`);
  }
}
function fromLongs(v: Longs, type: DT): Data {
  if (storageOf(type) !== 'wide') throw nyiErr(`Cannot read INT64 as ${type.kind}`);
  if (type.kind === 'UInt64') {
    let neg = v instanceof BigInt64Array;
    if (!neg) for (let i = 0; i < v.length; i++) if (v[i]! < 0) { neg = true; break; }
    return neg ? BigUint64Array.from(v as BigInt64Array, (x: number | bigint) => BigInt.asUintN(64, BigInt(x))) : (v as Float64Array);
  }
  return v instanceof BigInt64Array && (type.kind === 'Decimal128' || type.kind === 'Decimal256') ? Array.from(v) : v;
}

const PER_DAY: Record<TimeUnit, number> = { Second: 86400, Millisecond: 86400e3, Microsecond: 86400e6, Nanosecond: 86400e9 };
const NANOS: Record<TimeUnit, number> = { Second: 1e9, Millisecond: 1e6, Microsecond: 1e3, Nanosecond: 1 };
/** INT96 timestamps: nanoseconds in the day (8 bytes), then the Julian day (4 bytes). */
function fromInt96(w: Int32Array, n: number, unit: TimeUnit): Data {
  const perDay = PER_DAY[unit], nanos = NANOS[unit];
  if (unit !== 'Nanosecond') {
    const out = new Float64Array(n);
    let i = 0;
    for (; i < n; i++) {
      // Writers may encode pre-epoch values with a signed remainder or the previous day.
      const hi = w[3 * i + 1]!, day = w[3 * i + 2]! - 2440588;
      const inDay = hi * 4294967296 + (w[3 * i]! >>> 0);
      if (!Number.isSafeInteger(inDay)) break;
      const ticks = day * perDay + Math.floor(inDay / nanos);
      if (!Number.isSafeInteger(ticks)) break;
      out[i] = ticks;
    }
    if (i === n) return out;
  }
  // One day of nanoseconds is DAY_HI * 2^32 + DAY_LO, which keeps every step exact in doubles.
  const DAY_HI = 20116, DAY_LO = 86400e9 - DAY_HI * 4294967296;
  const out = new BigInt64Array(n), half = new Int32Array(out.buffer);
  for (let i = 0; i < n; i++) {
    const day = w[3 * i + 2]! - 2440588;
    if (unit === 'Nanosecond' && day < 1e6 && day > -1e6) {
      const low = day * DAY_LO + (w[3 * i]! >>> 0);
      half[2 * i] = low % 4294967296;
      half[2 * i + 1] = day * DAY_HI + (w[3 * i + 1]! >>> 0) + Math.floor(low / 4294967296);
    } else {
      const inDay = BigInt.asIntN(64, (BigInt(w[3 * i + 1]! >>> 0) << 32n) | BigInt(w[3 * i]! >>> 0));
      const divisor = BigInt(nanos);
      out[i] = BigInt(day) * BigInt(perDay) + inDay / divisor - (inDay % divisor < 0n ? 1n : 0n);
    }
  }
  return out;
}

/** Whether a column says that its bytes are text, which is only checked then. */
export const isText = (leaf: LeafColumn): boolean => leaf.node.converted === 'UTF8';
/** Values of a type from their bytes. Without `checked`, bytes that are not UTF-8 are replaced in texts. */
export function fromSlices(s: Slices, type: DT, shared: boolean, checked: boolean): Data {
  switch (storageOf(type)) {
    case 'str': return strings(s, checked);
    case 'bin': return binaries(s, shared);
    case 'wide': return decimals(s, type.kind === 'Decimal32' || type.kind === 'Decimal64');
    case 'f16': { const out = new Float32Array(s.n); for (let i = 0; i < s.n; i++) { const p = s.starts[i]!; out[i] = f16FromBits(s.buf[p]! | (s.buf[p + 1]! << 8)); } return out; }
    case 'interval': {
      const { buf, starts } = s, out = new Array<IntervalValue>(s.n), unit = type.kind === 'Interval' ? type.unit : '';
      if (unit === 'MonthDayNano') throw nyiErr('unsupported interval unit MonthDayNano');
      for (let i = 0; i < s.n; i++) {
        const p = starts[i]!;
        out[i] = unit === 'YearMonth' ? new IntervalValue(u32(buf, p) | 0, 0, 0n) : new IntervalValue(0, u32(buf, p + 4) | 0, BigInt(u32(buf, p + 8) | 0) * 1000000n);
      }
      return out;
    }
    default: throw nyiErr(`Cannot read byte arrays as ${type.kind}`);
  }
}

const WINDOW = 1024;
/** Methods every Buffer has but its type declarations leave out. */
interface Slicer { latin1Slice(start?: number, end?: number): string; utf8Slice(start?: number, end?: number): string }
/** Reads UTF-8 strings. */
export function strings(s: Slices, checked = true): string[] {
  const { starts, ends, n } = s, out = new Array<string>(n);
  if (n === 0) return out;
  const from = starts[0]!, to = ends[n - 1]!, b = s.buf, buf = Buffer.from(b.buffer, b.byteOffset, b.byteLength) as unknown as Slicer, ascii = isAscii(b.subarray(from, to));
  // Short strings are cut from larger ones, which avoids a call into native code for each. V8 copies up to 12 characters,
  // so the larger string is not kept alive; longer ones would hold on to it.
  if (ascii && to - from < n * 17) {
    for (let i = 0; i < n; ) {
      const at = starts[i]!, limit = at + WINDOW;
      let j = i + 1;
      while (j < n && ends[j]! <= limit) j++;
      const w = buf.latin1Slice(at, ends[j - 1]);
      for (; i < j; i++) out[i] = w.substring(starts[i]! - at, ends[i]! - at);
    }
    return out;
  }
  for (let i = 0; i < n; i++) out[i] = buf.utf8Slice(starts[i], ends[i]);
  // Invalid bytes were replaced by U+FFFD, but a file may also hold that character.
  if (!ascii && checked) for (let i = 0; i < n; i++) if (out[i]!.includes('\ufffd') && !isUtf8(b.subarray(starts[i], ends[i]))) throw parquetErr('encountered non UTF-8 data');
  return out;
}
function binaries(s: Slices, shared: boolean): Uint8Array[] {
  const { starts, ends, n } = s, out = new Array<Uint8Array>(n);
  if (n === 0) return out;
  let base = s.buf.byteOffset, buf = s.buf.buffer;
  if (shared) { const from = starts[0]!; buf = ownBytes(s.buf, from, ends[n - 1]! - from); base = -from; }
  for (let i = 0; i < n; i++) { const a = starts[i]!, len = ends[i]! - a; out[i] = len === 0 ? EMPTY_BYTES : new Uint8Array(buf, base + a, len); }
  return out;
}

/** Big-endian two's complement integers of any length. */
function decimals(s: Slices, narrow: boolean): Data {
  const { buf, starts, ends, n } = s, out = new Float64Array(n);
  let top = 0;
  for (let i = 0; i < n; i++) {
    let a = starts[i]!;
    const e = ends[i]!;
    if (a === e) continue;
    let v = (buf[a]! << 24) >> 24;
    while (++a < e) v = v * 256 + buf[a]!;
    // The magnitude only grows, so a result in the exact range was exact all along.
    const m = v < 0 ? -v : v;
    if (m > top) top = m;
    out[i] = v;
  }
  if (top <= 9007199254740991) return out;
  const big = narrow ? new BigInt64Array(n) : new Array<bigint>(n);
  for (let i = 0; i < n; i++) big[i] = bigEndian(buf, starts[i]!, ends[i]!);
  return big as Data;
}
export function bigEndian(b: Uint8Array, a: number, e: number): bigint {
  if (a === e) return 0n;
  let v = BigInt((b[a]! << 24) >> 24);
  a++;
  while (a < e) {
    const stop = Math.min(e, a + 6), bits = BigInt((stop - a) * 8);
    let part = 0;
    while (a < stop) part = part * 256 + b[a++]!;
    v = (v << bits) | BigInt(part);
  }
  return v;
}

// ---- nulls and dictionaries ----

const spreadLoop = perKey((src: NumData, valid: Uint8Array, out: NumData): void => {
  // Null slots read the spare zero at the end, so there is no branch to mispredict.
  const n = src.length - 1;
  for (let i = 0, k = 0; i < valid.length; i++) { const v = valid[i]!; out[i] = src[n + Math.imul(k - n, v)]!; k += v; }
});
const spreadArray = perKey((src: string[], valid: Uint8Array, out: string[], blank: string): void => { for (let i = 0, k = 0; i < valid.length; i++) out[i] = valid[i] === 1 ? src[k++]! : blank; });
let scratch = new ArrayBuffer(0);
/** Puts dense values in the valid slots. The others get zero or an empty value. */
export function spread(d: Data, valid: Uint8Array, type: DT): Data {
  if (Array.isArray(d)) {
    const out = new Array<string>(valid.length), s = storageOf(type);
    spreadArray(s)(d as string[], valid, out, (s === 'str' ? '' : s === 'bin' ? EMPTY_BYTES : s === 'interval' ? ZERO_INTERVAL : 0n) as string);
    return out;
  }
  const make = d.constructor as new (n: number | ArrayBuffer, at?: number, length?: number) => Float64Array, out = new make(valid.length), n = d.length;
  if (scratch.byteLength < (n + 1) * 8) scratch = new ArrayBuffer((n + 1) * 16);
  const src = new make(scratch, 0, n + 1);
  src.set(d as Float64Array);
  if (d instanceof BigInt64Array || d instanceof BigUint64Array) (src as unknown as BigInt64Array)[n] = 0n; else src[n] = 0;
  spreadLoop(cls(d))(src, valid, out);
  return out;
}
const gatherLoop = perKey((dict: NumData, codes: Int32Array, out: NumData): void => { for (let i = 0; i < codes.length; i++) out[i] = dict[codes[i]!]!; });
/** Looks codes up in a dictionary. */
export function gather(dict: Data, codes: Int32Array): Data {
  const n = codes.length, out = Array.isArray(dict) ? (new Array(n) as string[]) : new (dict.constructor as new (n: number) => Float64Array)(n);
  gatherLoop(cls(dict))(dict as NumData, codes, out as NumData);
  return out;
}
const gatherFromLoop = perKey((dict: NumData, codes: Int32Array, from: number, out: NumData, at: number, n: number): void => { for (let i = 0; i < n; i++) out[at + i] = dict[codes[from + i]!]!; });
/** Looks `n` codes up in a dictionary. */
export function gatherFrom(dict: NumData, codes: Int32Array, from: number, out: NumData, at: number, n: number): void { gatherFromLoop(cls(dict))(dict, codes, from, out, at, n); }
/** Copies `n` numbers between arrays of the same kind. */
export function copyFrom(src: NumData, from: number, out: NumData, at: number, n: number): void { (out as Float64Array).set((src as Float64Array).subarray(from, from + n), at); }
export const badCode = (k: number): Error => parquetErr(`Invalid dictionary index, the dictionary has ${k} values`);
/** Fails when a code points outside a dictionary of `k` values. */
export function checkCodes(codes: Int32Array, n: number, k: number): void {
  let bad = 0;
  const top = k - 1;
  for (let i = 0; i < n; i++) { const c = codes[i]!; bad |= c | (top - c); }
  if (bad < 0 || (k === 0 && n > 0)) throw badCode(k);
}

// ---- engine values to Parquet bytes ----

/** Big-endian two's complement in `width` bytes. */
export function putBigEndian(out: Uint8Array, at: number, width: number, v: number | bigint): void {
  if (typeof v === 'number') { for (let i = at + width - 1; i >= at; i--) { const q = Math.floor(v / 256); out[i] = v - q * 256; v = q; } return; }
  for (let i = at + width - 1; i >= at; ) {
    let part = Number(BigInt.asUintN(48, v));
    v >>= 48n;
    for (let k = 0; k < 6 && i >= at; k++, i--) { const q = Math.floor(part / 256); out[i] = part - q * 256; part = q; }
  }
}
export function putInterval(out: Uint8Array, at: number, v: IntervalValue, unit: string): void {
  const w = new DataView(out.buffer, out.byteOffset + at, 12);
  if (unit === 'YearMonth') w.setInt32(0, v.months, true);
  else { w.setInt32(4, v.days, true); w.setInt32(8, Number(v.nanos / 1000000n), true); }
}
/** The PLAIN form of one value of a column, without a length in front. Null when the value cannot be in the column. */
export function plainBytes(leaf: LeafColumn, arrow: DT, v: Raw): Uint8Array | null {
  const out = (n: number, f: (d: DataView) => void): Uint8Array => { const b = new Uint8Array(n); f(new DataView(b.buffer)); return b; };
  if (v === null) return null;
  switch (leaf.physical) {
    case 'BOOLEAN': return typeof v === 'boolean' ? new Uint8Array([v ? 1 : 0]) : null;
    case 'INT32': {
      if (typeof v !== 'number') return null;
      const x = arrow.kind === 'Date64' && leaf.node.converted === 'DATE' ? Math.floor(v / 86400000) : v;
      return out(4, (d) => d.setInt32(0, x, true));
    }
    case 'INT64': return typeof v === 'number' || typeof v === 'bigint' ? out(8, (d) => d.setBigInt64(0, BigInt.asIntN(64, BigInt(v)), true)) : null;
    case 'FLOAT': return typeof v === 'number' ? out(4, (d) => d.setFloat32(0, v, true)) : null;
    case 'DOUBLE': return typeof v === 'number' ? out(8, (d) => d.setFloat64(0, v, true)) : null;
    case 'INT96': return null;
    case 'BYTE_ARRAY': case 'FIXED_LEN_BYTE_ARRAY': {
      const width = leaf.node.typeLength;
      if (typeof v === 'string') return Buffer.from(v, 'utf8');
      if (v instanceof Uint8Array) return v;
      if (typeof v === 'number' && storageOf(valueType(arrow)) === 'f16') return out(2, (d) => d.setUint16(0, f16ToBits(v), true));
      // Decimals of varying length may be padded, so their bytes are not known.
      if ((typeof v === 'number' || typeof v === 'bigint') && width > 0) { const b = new Uint8Array(width); putBigEndian(b, 0, width, v); return b; }
      return null;
    }
  }
}
