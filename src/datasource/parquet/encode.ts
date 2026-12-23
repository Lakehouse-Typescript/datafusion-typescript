/* Ported from Apache Arrow parquet-rs (Apache-2.0). Encoders for Parquet's value encodings. */
import type { DataType as DT } from '../../arrow/datatype.ts';
import { isBig, storageOf, type BigData, type Data, type NumData, type Raw, type Vector } from '../../arrow/vector.ts';
import { f16ToBits } from '../../util/num.ts';
import { compile, cls, perKey } from '../../util/specialize.ts';
import type { IntervalValue } from '../../util/time.ts';
import { bitsFor } from './decode.ts';
import { nyiErr, type Encoding, type LeafColumn, type PhysicalType } from './format.ts';
import { putBigEndian, putInterval } from './values.ts';

/** A growing byte buffer. */
export class ByteBuf {
  buf: Buffer;
  len = 0;
  constructor(size = 1024) { this.buf = Buffer.allocUnsafeSlow(size); }
  room(n: number): void {
    if (this.len + n <= this.buf.length) return;
    const b = Buffer.allocUnsafeSlow(Math.max(this.buf.length * 2, this.len + n));
    b.set(this.buf.subarray(0, this.len));
    this.buf = b;
  }
  byte(v: number): void { this.room(1); this.buf[this.len++] = v; }
  bytes(b: Uint8Array): void {
    const n = b.length;
    this.room(n);
    if (n <= 32) { const { buf, len } = this; for (let i = 0; i < n; i++) buf[len + i] = b[i]!; } else this.buf.set(b, this.len);
    this.len += n;
  }
  u32At(at: number, v: number): void { const b = this.buf; b[at] = v; b[at + 1] = v >>> 8; b[at + 2] = v >>> 16; b[at + 3] = v >>> 24; }
  /** Appends a string as UTF-8 and returns its length in bytes. */
  text(s: string): number {
    const n = s.length;
    this.room(n * 3);
    const { buf, len } = this;
    if (n <= 40) {
      let i = 0;
      for (; i < n; i++) { const c = s.charCodeAt(i); if (c > 127) break; buf[len + i] = c; }
      if (i === n) { this.len += n; return n; }
    }
    const k = buf.write(s, len, 'utf8');
    this.len += k;
    return k;
  }
  varint(v: number): void { this.room(10); while (v >= 128) { this.buf[this.len++] = (v % 128) | 128; v = Math.floor(v / 128); } this.buf[this.len++] = v; }
  zigzag(v: number | bigint): void {
    if (typeof v === 'number' && v < 2 ** 51 && v > -(2 ** 51)) { this.varint(v >= 0 ? v * 2 : -v * 2 - 1); return; }
    const b = BigInt(v);
    let u = BigInt.asUintN(64, (b << 1n) ^ (b >> 63n));
    while (u >= 128n) { this.byte(Number(u & 127n) | 128); u >>= 7n; }
    this.byte(Number(u));
  }
  /** Takes the bytes out and starts over. */
  take(): Uint8Array {
    const out = this.buf.subarray(0, this.len);
    this.buf = Buffer.allocUnsafeSlow(Math.max(1024, Math.min(this.len * 2, 1 << 20)));
    this.len = 0;
    return out;
  }
}

// ---- bit packing ----

type Pack = (src: Int32Array | Uint8Array, at: number, out: Uint8Array, p: number, groups: number) => void;
function packSource(width: number): string {
  let body = `for (let g = 0; g < groups; g++, at += 8, p += ${width}) {`;
  for (let k = 0; k < 8; k++) body += `const v${k} = src[at + ${k}];`;
  for (let byte = 0; byte < width; byte++) {
    const terms: string[] = [], first = byte * 8;
    for (let k = Math.floor(first / width); k * width < first + 8; k++) { const shift = k * width - first; terms.push(shift === 0 ? `v${k}` : shift > 0 ? `(v${k} << ${shift})` : `(v${k} >>> ${-shift})`); }
    body += `out[p + ${byte}] = ${terms.join(' | ')};`;
  }
  return body + '}';
}
/** Slow way, for any width: `hi` holds the bits above the lowest 32. */
function packWide(lo: ArrayLike<number>, hi: ArrayLike<number> | null, at: number, n: number, width: number, out: Uint8Array, p: number): void {
  out.fill(0, p, p + Math.ceil((n * width) / 8));
  for (let i = 0, bit = 0; i < n; i++) {
    for (let k = 0; k < width; ) {
      const s = bit & 7, take = Math.min(8 - s, width - k, k < 32 ? 32 - k : 64), v = k < 32 ? lo[at + i]! >>> k : hi![at + i]! >>> (k - 32);
      out[p + (bit >> 3)]! |= (v & ((1 << take) - 1)) << s;
      k += take;
      bit += take;
    }
  }
}
const packers: (Pack | undefined)[] = [];
const packer = (width: number): Pack => (packers[width] ??= compile<Pack>(['src', 'at', 'out', 'p', 'groups'], packSource(width), () => (src, at, out, p, groups) => packWide(src, null, at, groups * 8, width, out, p)));

/** Largest size `encodeHybrid` can need, which also is the writer's estimate of a page of codes. */
export function hybridSize(width: number, n: number): number { const runs = Math.ceil(n / 8); return Math.max(runs + runs * width, runs * (1 + Math.ceil(width / 8))); }
/** Writes the RLE / bit-packing hybrid: runs of at least 8 equal values, bit-packed groups in between. Cuts runs where parquet-rs does. */
export function encodeHybrid(src: Int32Array | Uint8Array, n: number, width: number, out: ByteBuf): void {
  if (n === 0) return;
  out.room(hybridSize(width, n) + 64);
  const pack = packer(width), bytes = (width + 7) >> 3;
  let lit = 0, i = 0;
  const literal = (end: number): void => {
    // A run of literals has a one-byte header, so at most 63 groups.
    while (lit < end) {
      const groups = Math.min(63, Math.ceil((end - lit) / 8)), have = Math.min(groups * 8, end - lit);
      out.buf[out.len++] = (groups << 1) | 1;
      const full = have >> 3;
      pack(src, lit, out.buf, out.len, full);
      if (full < groups) { const last = new Int32Array(8); for (let k = full * 8; k < have; k++) last[k - full * 8] = src[lit + k]!; pack(last, 0, out.buf, out.len + full * width, 1); }
      out.len += groups * width;
      lit += have;
    }
  };
  while (i < n) {
    const v = src[i]!;
    let j = i + 1;
    while (j < n && src[j] === v) j++;
    if (j - i >= 8 || (j === n && (i - lit) % 504 === 0)) {
      literal(i);
      out.room(16);
      out.varint((j - i) * 2);
      for (let k = 0; k < bytes; k++) out.buf[out.len++] = v >>> (8 * k);
      lit = i = j;
      out.room(hybridSize(width, n - i) + 64);
    } else i += 8;
  }
  literal(n);
}

/** Bit-packs booleans, starting at any bit. */
class BitBuf {
  private readonly out = new ByteBuf(256);
  private n = 0;
  put(v: Uint8Array, from: number, to: number): void {
    const { out } = this;
    out.room(((to - from) >> 3) + 2);
    const { buf } = out;
    let n = this.n, b = n & 7 ? buf[n >> 3]! : 0;
    for (let i = from; i < to; i++) { b |= v[i]! << (n & 7); if ((++n & 7) === 0) { buf[(n >> 3) - 1] = b; b = 0; } }
    if (n & 7) buf[n >> 3] = b;
    this.n = n;
    out.len = (n + 7) >> 3;
  }
  get size(): number { return this.out.len; }
  take(): Uint8Array { this.n = 0; return this.out.take(); }
}

// ---- values ready to encode ----

/** Non-null values of a column in the form its encoders take. `vals` are the same values as the engine compares them. */
export type Dense =
  /** Fixed-width numbers as 32-bit words, one or two per value. */
  | { readonly kind: 'words'; readonly w: 1 | 2; readonly words: Int32Array; readonly vals: NumData | BigData; readonly n: number }
  | { readonly kind: 'bool'; readonly vals: Uint8Array; readonly n: number }
  /** Byte arrays of one width, end to end. `vals` is null when they have no order. */
  | { readonly kind: 'fixed'; readonly width: number; readonly bytes: Uint8Array; readonly vals: NumData | BigData | Uint8Array[] | null; readonly n: number }
  | { readonly kind: 'str'; readonly vals: string[]; readonly n: number }
  | { readonly kind: 'bin'; readonly vals: Uint8Array[]; readonly n: number }
  | { readonly kind: 'codes'; readonly codes: Int32Array; readonly dict: Dense; readonly key: Vector; readonly n: number };

export function rawAt(d: Dense, i: number): Raw {
  if (d.kind === 'codes') return rawAt(d.dict, d.codes[i]!);
  return d.kind === 'bool' ? d.vals[i] === 1 : ((d.vals as readonly Raw[] | null)?.[i] ?? null);
}

function wordsOf(d: Data, n: number): Int32Array {
  if (d instanceof BigInt64Array || d instanceof BigUint64Array) return new Int32Array(d.buffer, d.byteOffset, n * 2);
  if (Array.isArray(d)) return new Int32Array(BigInt64Array.from(d as bigint[]).buffer);
  const out = new Int32Array(n * 2), v = d as Float64Array;
  for (let i = 0; i < n; i++) { const x = v[i]!, hi = Math.floor(x / 4294967296); out[2 * i] = x - hi * 4294967296; out[2 * i + 1] = hi; }
  return out;
}
const aliased = (d: Int32Array | Uint32Array | Float32Array | Float64Array): Int32Array => new Int32Array(d.buffer, d.byteOffset, d.byteLength / 4);

/** Prepares a vector without nulls and without dictionary for the physical type of its column. */
export function toDense(leaf: LeafColumn, type: DT, v: Vector): Dense {
  const n = v.length, d = v.data, s = storageOf(type);
  const width = leaf.node.typeLength;
  const fixed = (vals: NumData | BigData | Uint8Array[] | null, put: (out: Uint8Array, at: number, i: number) => void): Dense => {
    const bytes = new Uint8Array(n * width);
    for (let i = 0; i < n; i++) put(bytes, i * width, i);
    return { kind: 'fixed', width, bytes, vals, n };
  };
  switch (leaf.physical) {
    case 'BOOLEAN': return { kind: 'bool', vals: d as Uint8Array, n };
    case 'INT32': {
      if (type.kind === 'Null') return { kind: 'words', w: 1, words: new Int32Array(0), vals: new Int32Array(0), n: 0 };
      const vals = d as NumData;
      return { kind: 'words', w: 1, words: vals instanceof Int32Array || vals instanceof Uint32Array ? aliased(vals) : isBig(d) && s === 'wide' ? Int32Array.from(d as bigint[], Number) : new Int32Array(vals), vals, n };
    }
    case 'INT64': return { kind: 'words', w: 2, words: wordsOf(d, n), vals: d as Float64Array | BigData, n };
    case 'FLOAT': return { kind: 'words', w: 1, words: aliased(d as Float32Array), vals: d as Float32Array, n };
    case 'DOUBLE': return { kind: 'words', w: 2, words: aliased(d as Float64Array), vals: d as Float64Array, n };
    case 'BYTE_ARRAY': return s === 'str' ? { kind: 'str', vals: d as string[], n } : { kind: 'bin', vals: d as Uint8Array[], n };
    case 'FIXED_LEN_BYTE_ARRAY':
      if (s === 'interval') {
        if (type.kind === 'Interval' && type.unit === 'MonthDayNano') throw nyiErr('Attempting to write an Arrow interval type MonthDayNano to parquet that is not yet implemented');
        const unit = type.kind === 'Interval' ? type.unit : '';
        return fixed(null, (o, at, i) => putInterval(o, at, (d as IntervalValue[])[i]!, unit));
      }
      if (s === 'f16') return fixed(d as Float32Array, (o, at, i) => { const b = f16ToBits((d as Float32Array)[i]!); o[at] = b; o[at + 1] = b >> 8; });
      if (s === 'wide') return fixed(d as Float64Array | BigData, (o, at, i) => putBigEndian(o, at, width, (d as (number | bigint)[])[i]!));
      return fixed(d as Uint8Array[], (o, at, i) => { const b = (d as Uint8Array[])[i]!; if (b.length !== width) throw nyiErr(`Expected binaries of ${width} bytes but found one of ${b.length}`); o.set(b, at); });
    case 'INT96': throw nyiErr('Writing INT96 is not supported');
  }
}
const gatherWords = perKey((src: Int32Array, codes: Int32Array, w: number, from: number, to: number, out: Int32Array): void => {
  if (w === 1) for (let i = from; i < to; i++) out[i - from] = src[codes[i]!]!;
  else for (let i = from, o = 0; i < to; i++, o += 2) { const c = codes[i]! * 2; out[o] = src[c]!; out[o + 1] = src[c + 1]!; }
});
/** Replaces codes by their values, for `[from, to)`. */
export function expand(d: Extract<Dense, { kind: 'codes' }>, from: number, to: number): Dense {
  const { dict, codes } = d, n = to - from;
  const pick = <T extends Data>(src: T): T => {
    const out = (Array.isArray(src) ? new Array(n) : new (src.constructor as new (n: number) => Float64Array)(n)) as unknown as number[], s = src as unknown as number[];
    for (let i = 0; i < n; i++) out[i] = s[codes[from + i]!]!;
    return out as unknown as T;
  };
  switch (dict.kind) {
    case 'words': { const words = new Int32Array(n * dict.w); gatherWords('w' + dict.w)(dict.words, codes, dict.w, from, to, words); return { kind: 'words', w: dict.w, words, vals: pick(dict.vals), n }; }
    case 'fixed': {
      const { width } = dict, bytes = new Uint8Array(n * width);
      for (let i = 0; i < n; i++) { const c = codes[from + i]! * width; bytes.set(dict.bytes.subarray(c, c + width), i * width); }
      return { kind: 'fixed', width, bytes, vals: dict.vals === null ? null : pick(dict.vals), n };
    }
    case 'str': return { kind: 'str', vals: pick(dict.vals), n };
    case 'bin': return { kind: 'bin', vals: pick(dict.vals), n };
    case 'bool': return { kind: 'bool', vals: pick(dict.vals), n };
    case 'codes': throw nyiErr('Nested dictionaries are not supported');
  }
}

// ---- encoders ----

/** Encodes the values of one data page at a time. */
export interface Encoder {
  readonly encoding: Encoding;
  /** Bytes of all values if stored without encoding, for byte arrays. */
  valueBytes: number;
  /** Adds values `[from, to)`, which are not codes. */
  put(d: Dense, from: number, to: number): void;
  /** Estimated size of the page so far, as parquet-rs estimates it. */
  size(): number;
  finish(): Uint8Array;
}
const viewBytes = (w: Int32Array, from: number, to: number): Uint8Array => new Uint8Array(w.buffer, w.byteOffset + from * 4, (to - from) * 4);

class PlainEncoder implements Encoder {
  readonly encoding: Encoding = 'PLAIN';
  valueBytes = 0;
  readonly out = new ByteBuf();
  private readonly bits = new BitBuf();
  put(d: Dense, from: number, to: number): void {
    const { out } = this;
    switch (d.kind) {
      case 'words': out.bytes(viewBytes(d.words, from * d.w, to * d.w)); break;
      case 'bool': this.bits.put(d.vals, from, to); break;
      case 'fixed': out.bytes(d.bytes.subarray(from * d.width, to * d.width)); break;
      case 'str': for (let i = from; i < to; i++) { out.room(4); const at = out.len; out.len += 4; const n = out.text(d.vals[i]!); out.u32At(at, n); this.valueBytes += n; } break;
      case 'bin': for (let i = from; i < to; i++) { const b = d.vals[i]!; out.room(4); out.u32At(out.len, b.length); out.len += 4; out.bytes(b); this.valueBytes += b.length; } break;
      case 'codes': break;
    }
  }
  size(): number { return this.out.len + this.bits.size; }
  finish(): Uint8Array { this.valueBytes = 0; return this.bits.size > 0 ? this.bits.take() : this.out.take(); }
}

class SplitEncoder extends PlainEncoder {
  override readonly encoding = 'BYTE_STREAM_SPLIT';
  private readonly width: number;
  constructor(width: number) { super(); this.width = width; }
  override finish(): Uint8Array {
    const src = super.finish(), w = this.width, n = src.length / w, out = new Uint8Array(src.length);
    for (let k = 0; k < w; k++) for (let i = 0, s = k, o = k * n; i < n; i++, s += w) out[o++] = src[s]!;
    return out;
  }
}

class RleBools implements Encoder {
  readonly encoding = 'RLE';
  valueBytes = 0;
  private vals = new Uint8Array(1024);
  private n = 0;
  put(d: Dense, from: number, to: number): void {
    if (d.kind !== 'bool') return;
    if (this.n + to - from > this.vals.length) { const v = new Uint8Array(Math.max(this.vals.length * 2, this.n + to - from)); v.set(this.vals); this.vals = v; }
    this.vals.set(d.vals.subarray(from, to), this.n);
    this.n += to - from;
  }
  size(): number { return hybridSize(1, this.n); }
  finish(): Uint8Array {
    const out = new ByteBuf();
    out.len = 4;
    encodeHybrid(this.vals, this.n, 1, out);
    out.u32At(0, out.len - 4);
    this.n = 0;
    return out.take();
  }
}

/** DELTA_BINARY_PACKED. Deltas are kept as two 32-bit halves, so BigInts are only needed for values beyond 2^51. */
class DeltaInts {
  private readonly block: number;
  private readonly wide: boolean;
  private readonly body = new ByteBuf();
  private deltas: (number | bigint)[] | Float64Array;
  private readonly lo: Int32Array;
  private readonly hi: Int32Array;
  private k = 0;
  private total = 0;
  private first: number | bigint = 0;
  private last: number | bigint = 0;
  constructor(wide: boolean) {
    this.wide = wide;
    this.block = wide ? 256 : 128;
    this.deltas = new Float64Array(this.block);
    this.lo = new Int32Array(this.block);
    this.hi = new Int32Array(this.block);
  }
  put(vals: ArrayLike<number | bigint>, from: number, to: number): void {
    if (from === to) return;
    if (this.total === 0) this.first = this.last = this.int(vals[from++]!);
    this.total += to - from + (this.total === 0 ? 1 : 0);
    if (vals instanceof Float64Array || vals instanceof Int32Array) this.putNumbers(vals, from, to);
    else for (let i = from; i < to; i++) { const v = this.int(vals[i]!); this.add(v, this.last); this.last = v; }
  }
  /** The value as the signed integer its bits stand for. */
  private int(v: number | bigint): number | bigint {
    if (!this.wide) return typeof v === 'number' ? v | 0 : Number(BigInt.asIntN(32, v));
    return typeof v === 'number' ? v : BigInt.asIntN(64, v);
  }
  private putNumbers(vals: Float64Array | Int32Array, from: number, to: number): void {
    const LIMIT = 2 ** 51;
    for (let i = from; i < to; i++) {
      const v = vals[i]!, last = this.last;
      if (typeof last === 'number' && this.deltas instanceof Float64Array && v < LIMIT && v > -LIMIT && last < LIMIT && last > -LIMIT) {
        this.deltas[this.k++] = this.wide ? v - last : (v - last) | 0;
        if (this.k === this.block) this.flush();
      } else this.add(v, last);
      this.last = v;
    }
  }
  private add(v: number | bigint, last: number | bigint): void {
    const d = BigInt(v) - BigInt(last);
    if (this.deltas instanceof Float64Array) this.deltas = Array.from(this.deltas, BigInt);
    (this.deltas as (number | bigint)[])[this.k++] = BigInt.asIntN(this.wide ? 64 : 32, d);
    if (this.k === this.block) this.flush();
  }
  private flush(): void {
    const { k, deltas, lo, hi, body } = this, mini = this.block / 4;
    if (k === 0) return;
    if (deltas instanceof Float64Array) {
      let min = deltas[0]!;
      for (let i = 1; i < k; i++) if (deltas[i]! < min) min = deltas[i]!;
      for (let i = 0; i < k; i++) { const x = deltas[i]! - min, h = Math.floor(x / 4294967296); lo[i] = x - h * 4294967296; hi[i] = h; }
      body.zigzag(min);
    } else {
      let min = BigInt(deltas[0]!);
      for (let i = 1; i < k; i++) if ((deltas[i] as bigint) < min) min = BigInt(deltas[i]!);
      for (let i = 0; i < k; i++) { const x = BigInt.asUintN(this.wide ? 64 : 32, BigInt(deltas[i]!) - min); lo[i] = Number(x & 0xffffffffn); hi[i] = Number(x >> 32n); }
      body.zigzag(min);
      this.deltas = new Float64Array(this.block);
    }
    lo.fill(0, k);
    hi.fill(0, k);
    const widths = body.len;
    body.room(4 + this.block * 8);
    body.len += 4;
    for (let m = 0; m < 4; m++) {
      const at = m * mini;
      let l = 0, h = 0;
      if (at < k) for (let i = at; i < at + mini; i++) { l |= lo[i]!; h |= hi[i]!; }
      const width = h !== 0 ? 64 - Math.clz32(h) : 32 - Math.clz32(l);
      body.buf[widths + m] = width;
      if (width === 0) continue;
      if (width <= 32) packer(width)(lo, at, body.buf, body.len, mini / 8); else packWide(lo, hi, at, mini, width, body.buf, body.len);
      body.len += (mini / 8) * width;
    }
    this.k = 0;
  }
  size(): number { return this.body.len; }
  finish(out: ByteBuf): void {
    this.flush();
    out.varint(this.block);
    out.varint(4);
    out.varint(this.total);
    out.zigzag(this.first);
    out.bytes(this.body.take());
    this.total = 0;
    this.first = this.last = 0;
  }
}
class DeltaEncoder implements Encoder {
  readonly encoding = 'DELTA_BINARY_PACKED';
  valueBytes = 0;
  private readonly ints: DeltaInts;
  constructor(wide: boolean) { this.ints = new DeltaInts(wide); }
  put(d: Dense, from: number, to: number): void { if (d.kind === 'words') this.ints.put(d.w === 1 ? d.words : (d.vals as Float64Array | BigInt64Array), from, to); }
  size(): number { return this.ints.size(); }
  finish(): Uint8Array { const out = new ByteBuf(); this.ints.finish(out); return out.take(); }
}
class DeltaLengthEncoder implements Encoder {
  readonly encoding: Encoding = 'DELTA_LENGTH_BYTE_ARRAY';
  valueBytes = 0;
  protected readonly lengths = new DeltaInts(false);
  protected readonly data = new ByteBuf();
  private readonly one = new Int32Array(1);
  protected length(l: DeltaInts, n: number): void { this.one[0] = n; l.put(this.one, 0, 1); }
  put(d: Dense, from: number, to: number): void {
    for (let i = from; i < to; i++) {
      const at = this.data.len;
      if (d.kind === 'str') this.data.text(d.vals[i]!); else if (d.kind === 'bin') this.data.bytes(d.vals[i]!); else if (d.kind === 'fixed') this.data.bytes(d.bytes.subarray(i * d.width, (i + 1) * d.width));
      this.length(this.lengths, this.data.len - at);
      this.valueBytes += this.data.len - at;
    }
  }
  size(): number { return this.data.len + this.lengths.size(); }
  finish(): Uint8Array { const out = new ByteBuf(this.data.len + 1024); this.lengths.finish(out); out.bytes(this.data.take()); this.valueBytes = 0; return out.take(); }
}
class DeltaBytesEncoder extends DeltaLengthEncoder {
  override readonly encoding = 'DELTA_BYTE_ARRAY';
  private readonly prefixes = new DeltaInts(false);
  private prev = new ByteBuf();
  private cur = new ByteBuf();
  override put(d: Dense, from: number, to: number): void {
    for (let i = from; i < to; i++) {
      const { prev, cur } = this;
      cur.len = 0;
      if (d.kind === 'str') cur.text(d.vals[i]!); else if (d.kind === 'bin') cur.bytes(d.vals[i]!); else if (d.kind === 'fixed') cur.bytes(d.bytes.subarray(i * d.width, (i + 1) * d.width));
      let p = 0;
      for (const max = Math.min(prev.len, cur.len), a = prev.buf, b = cur.buf; p < max && a[p] === b[p]; ) p++;
      this.length(this.prefixes, p);
      this.length(this.lengths, cur.len - p);
      this.data.bytes(cur.buf.subarray(p, cur.len));
      this.valueBytes += cur.len;
      this.prev = cur;
      this.cur = prev;
    }
  }
  override size(): number { return super.size() + this.prefixes.size(); }
  override finish(): Uint8Array {
    const out = new ByteBuf(this.data.len + 1024);
    this.prefixes.finish(out);
    this.lengths.finish(out);
    out.bytes(this.data.take());
    this.valueBytes = 0;
    this.prev.len = 0;
    return out.take();
  }
}

const POW10 = Array.from({ length: 19 }, (_, i) => Number(`1e${i}`)), NEG_POW10 = Array.from({ length: 19 }, (_, i) => Number(`1e-${i}`));
const ALP_VECTOR = 1024, ALP_LIMIT = 2 ** 51;
type Scale = readonly [exponent: number, factor: number];
/**
 * ALP: floats that are short decimals become integers `v * 10^exponent / 10^factor`, bit-packed per vector of 1024. Values
 * that would not come back exactly are exceptions and kept as they are.
 */
class AlpEncoder implements Encoder {
  readonly encoding = 'ALP';
  valueBytes = 0;
  private readonly double: boolean;
  private readonly width: number;
  private vals: Float64Array;
  private n = 0;
  /** The best scales of the first page, among which each vector chooses. */
  private scales: readonly Scale[] | null = null;
  private readonly ints = new Float64Array(ALP_VECTOR);
  constructor(double: boolean) { this.double = double; this.width = double ? 8 : 4; this.vals = new Float64Array(ALP_VECTOR); }
  put(d: Dense, from: number, to: number): void {
    if (d.kind !== 'words') return;
    const n = this.n + to - from;
    if (n > this.vals.length) { const v = new Float64Array(Math.max(n, this.vals.length * 2)); v.set(this.vals.subarray(0, this.n)); this.vals = v; }
    this.vals.set((d.vals as Float64Array).subarray(from, to), this.n);
    this.n = n;
  }
  size(): number { return 7 + Math.ceil(this.n / ALP_VECTOR) * (9 + this.width) + this.n * (2 * this.width + 2); }

  /** Converts `vals[from, to)` to integers, taking every `step`-th, and returns the number of exceptions, whose integer is NaN. */
  private convert([e, f]: Scale, from: number, to: number, step: number): number {
    const { vals, ints, double } = this, up = POW10[e]!, down = NEG_POW10[f]!, back = POW10[f]!, last = NEG_POW10[e]!;
    let bad = 0, k = 0;
    for (let i = from; i < to; i += step) {
      const v = vals[i]!, x = Math.round(v * up * down);
      const y = double ? x * back * last : Math.fround(Math.fround(Math.fround(x) * Math.fround(back)) * Math.fround(last));
      if (y === v && (double ? x < ALP_LIMIT && x > -ALP_LIMIT : x === (x | 0)) && (v !== 0 || 1 / v > 0)) ints[k++] = x; else { ints[k++] = NaN; bad++; }
    }
    return bad;
  }
  /** Estimated bits for a sample of a vector. */
  private cost(s: Scale, from: number, to: number, strict: boolean): number {
    const step = Math.max(1, Math.ceil((to - from) / 32)), n = Math.ceil((to - from) / step), bad = this.convert(s, from, to, step);
    if (strict && n - bad < 2) return Infinity;
    let min = Infinity, max = -Infinity;
    for (let i = 0; i < n; i++) { const x = this.ints[i]!; if (x < min) min = x; if (x > max) max = x; }
    return (bad === n ? 0 : n * Math.ceil(Math.log2(max - min + 1))) + bad * (this.width * 8 + 16);
  }
  private choose(): readonly Scale[] {
    const vectors = Math.ceil(this.n / ALP_VECTOR), stride = Math.max(1, Math.ceil(vectors / 8)), top = this.double ? 18 : 10, tally = new Map<string, { s: Scale; n: number }>();
    for (let k = 0; k < vectors; k += stride) {
      const from = k * ALP_VECTOR, to = Math.min(this.n, from + ALP_VECTOR);
      let best: Scale = [top, top], least = Infinity;
      for (let e = 0; e <= top; e++) for (let f = 0; f <= e; f++) { const c = this.cost([e, f], from, to, true); if (c <= least && c < Infinity) { least = c; best = [e, f]; } }
      const t = tally.get(String(best));
      if (t === undefined) tally.set(String(best), { s: best, n: 1 }); else t.n++;
    }
    return [...tally.values()].sort((a, b) => b.n - a.n).slice(0, 5).map((t) => t.s);
  }
  finish(): Uint8Array {
    const { n, width, double, ints, vals } = this, vectors = Math.ceil(n / ALP_VECTOR), out = new ByteBuf(7 + vectors * 4 + n * 2);
    if (this.scales === null && n > 0) this.scales = this.choose();
    out.bytes(Uint8Array.of(0, 0, 10, n, n >>> 8, n >>> 16, n >>> 24));
    out.room(vectors * 4);
    out.len += vectors * 4;
    const lo = new Int32Array(ALP_VECTOR), hi = new Int32Array(ALP_VECTOR), raw = new DataView(new ArrayBuffer(8));
    for (let k = 0; k < vectors; k++) {
      const from = k * ALP_VECTOR, m = Math.min(ALP_VECTOR, n - from), { scales } = this;
      out.u32At(7 + 4 * k, out.len - 7);
      let scale = scales![0]!, least = Infinity;
      if (scales!.length > 1) for (const s of scales!) { const c = this.cost(s, from, from + m, false); if (c < least) { least = c; scale = s; } }
      const bad = this.convert(scale, from, from + m, 1);
      let min = Infinity, max = -Infinity;
      for (let i = 0; i < m; i++) { const x = ints[i]!; if (x < min) min = x; if (x > max) max = x; }
      if (min > max) min = max = 0;
      const top = max - min, bits = top >= 4294967296 ? 64 - Math.clz32(top / 4294967296) : 32 - Math.clz32(top);
      out.room(5 + width + Math.ceil(m / 8) * bits + bad * (2 + width));
      out.bytes(Uint8Array.of(scale[0], scale[1], bad, bad >>> 8));
      raw.setBigInt64(0, BigInt(min), true);
      for (let i = 0; i < width; i++) out.byte(raw.getUint8(i));
      out.byte(bits);
      for (let i = 0; i < m; i++) { const x = ints[i]!, d = x === x ? x - min : 0, h = Math.floor(d / 4294967296); lo[i] = d - h * 4294967296; hi[i] = h; }
      if (bits > 0) { packWide(lo, hi, 0, m, bits, out.buf, out.len); out.len += Math.ceil((bits * m) / 8); }
      for (let i = 0; i < m && bad > 0; i++) if (ints[i] !== ints[i]) { out.byte(i); out.byte(i >>> 8); }
      for (let i = 0; i < m && bad > 0; i++) {
        if (ints[i] === ints[i]) continue;
        if (double) raw.setFloat64(0, vals[from + i]!, true); else raw.setFloat32(0, vals[from + i]!, true);
        for (let b = 0; b < width; b++) out.byte(raw.getUint8(b));
      }
    }
    this.n = 0;
    return out.take();
  }
}

/** The encoder for an encoding, or an error when it does not fit the type. */
export function makeEncoder(e: Encoding, leaf: LeafColumn): Encoder {
  const p: PhysicalType = leaf.physical, bytes = p === 'BYTE_ARRAY' || p === 'FIXED_LEN_BYTE_ARRAY';
  switch (e) {
    case 'PLAIN': return new PlainEncoder();
    case 'RLE': if (p === 'BOOLEAN') return new RleBools(); break;
    case 'DELTA_BINARY_PACKED': if (p === 'INT32' || p === 'INT64') return new DeltaEncoder(p === 'INT64'); break;
    case 'DELTA_LENGTH_BYTE_ARRAY': if (p === 'BYTE_ARRAY') return new DeltaLengthEncoder(); break;
    case 'DELTA_BYTE_ARRAY': if (bytes) return new DeltaBytesEncoder(); break;
    case 'BYTE_STREAM_SPLIT': if (p !== 'BOOLEAN' && p !== 'BYTE_ARRAY') return new SplitEncoder(p === 'FIXED_LEN_BYTE_ARRAY' ? leaf.node.typeLength : p === 'INT32' || p === 'FLOAT' ? 4 : 8); break;
    case 'ALP': if (p === 'FLOAT' || p === 'DOUBLE') return new AlpEncoder(p === 'DOUBLE'); break;
    default: throw nyiErr(`Encoding ${e} is not supported`);
  }
  throw nyiErr(`Encoding ${e} is not supported for type ${p}`);
}

// ---- dictionary ----

/** Numbers distinct values in order of first appearance and collects them in PLAIN form. */
export class DictionaryBuilder {
  readonly page = new ByteBuf();
  count = 0;
  /** Of byte arrays, by code: the value as the engine compares it, and its size. */
  readonly raws: Raw[] = [];
  readonly sizes: number[] = [];
  /** Bytes per number, 0 for byte arrays. */
  width = 0;
  private table = new Int32Array(1024).fill(-1);
  private keys = new Int32Array(1024);
  private readonly map = new Map<string, number>();
  private readonly remaps = new Map<Vector, Int32Array>();

  /** Appends the codes of values `[from, to)` to `out` at `at`. */
  add(d: Dense, from: number, to: number, out: Int32Array, at: number): void {
    switch (d.kind) {
      case 'words': if (d.w === 1) this.addWords1(d.words, from, to, out, at); else this.addWords2(d.words, from, to, out, at); break;
      case 'str': { const { map } = this; for (let i = from; i < to; i++) { const s = d.vals[i]!; let c = map.get(s); if (c === undefined) c = this.addText(s); out[at++] = c; } break; }
      case 'bin': for (let i = from; i < to; i++) out[at++] = this.addBytes(d.vals[i]!, true, d.vals[i]!); break;
      case 'fixed': for (let i = from; i < to; i++) out[at++] = this.addBytes(d.bytes.subarray(i * d.width, (i + 1) * d.width), false, (d.vals as readonly Raw[] | null)?.[i] ?? null); break;
      case 'codes': {
        // Values of a vector's own dictionary are looked up once each.
        let m = this.remaps.get(d.key);
        if (m === undefined) { m = new Int32Array(d.dict.n).fill(-1); if (this.remaps.size > 64) this.remaps.clear(); this.remaps.set(d.key, m); }
        const { codes, dict } = d, one = new Int32Array(1);
        for (let i = from; i < to; i++) { const c = codes[i]!; let x = m[c]!; if (x < 0) { this.add(dict, c, c + 1, one, 0); x = m[c] = one[0]!; } out[at++] = x; }
        break;
      }
      case 'bool': break;
    }
  }
  private addText(s: string): number {
    const { page } = this;
    page.room(4);
    const at = page.len;
    page.len += 4;
    const n = page.text(s);
    page.u32At(at, n);
    this.sizes.push(n);
    this.map.set(s, this.count);
    this.raws.push(s);
    return this.count++;
  }
  private addBytes(b: Uint8Array, sized: boolean, raw: Raw): number {
    const key = Buffer.from(b.buffer, b.byteOffset, b.length).toString('latin1');
    let c = this.map.get(key);
    if (c === undefined) {
      c = this.count++;
      this.map.set(key, c);
      if (sized) { this.page.room(4); this.page.u32At(this.page.len, b.length); this.page.len += 4; }
      this.page.bytes(b);
      this.raws.push(raw);
      this.sizes.push(b.length);
    }
    return c;
  }
  /** Makes room for one more key of `w` words, keeping the table at most half full. */
  private grow(w: 1 | 2): void {
    if ((this.count + 1) * w > this.keys.length) { const k = new Int32Array(this.keys.length * 2); k.set(this.keys); this.keys = k; }
    if (this.count * 2 < this.table.length) return;
    const size = this.table.length * 4, t = new Int32Array(size).fill(-1), { keys } = this;
    for (let c = 0; c < this.count; c++) {
      let h = w === 1 ? hash1(keys[c]!) : hash2(keys[2 * c]!, keys[2 * c + 1]!);
      while (t[(h &= size - 1)] !== -1) h++;
      t[h] = c;
    }
    this.table = t;
  }
  private addWords1(words: Int32Array, from: number, to: number, out: Int32Array, at: number): void {
    let { table, keys } = this, mask = table.length - 1;
    for (let i = from; i < to; i++) {
      const v = words[i]!;
      let h = hash1(v) & mask, c = table[h]!;
      while (c !== -1 && keys[c] !== v) { h = (h + 1) & mask; c = table[h]!; }
      if (c === -1) { c = this.count++; keys[c] = v; table[h] = c; this.grow(1); ({ table, keys } = this); mask = table.length - 1; }
      out[at++] = c;
    }
    this.width = 4;
  }
  private addWords2(words: Int32Array, from: number, to: number, out: Int32Array, at: number): void {
    let { table, keys } = this, mask = table.length - 1;
    for (let i = from; i < to; i++) {
      const a = words[2 * i]!, b = words[2 * i + 1]!;
      let h = hash2(a, b) & mask, c = table[h]!;
      while (c !== -1 && (keys[2 * c] !== a || keys[2 * c + 1] !== b)) { h = (h + 1) & mask; c = table[h]!; }
      if (c === -1) { c = this.count++; keys[2 * c] = a; keys[2 * c + 1] = b; table[h] = c; this.grow(2); ({ table, keys } = this); mask = table.length - 1; }
      out[at++] = c;
    }
    this.width = 8;
  }
  size(): number { return this.width > 0 ? this.count * this.width : this.page.len; }
  finish(): Uint8Array { return this.width > 0 ? viewBytes(this.keys, 0, (this.count * this.width) / 4) : this.page.take(); }
  get bitWidth(): number { return bitsFor(Math.max(0, this.count - 1)); }
}
const hash1 = (a: number): number => { a = Math.imul(a ^ (a >>> 16), 0x45d9f3b); return a ^ (a >>> 15); };
const hash2 = (a: number, b: number): number => { a = Math.imul(a ^ (a >>> 15), 0x2c1b3c6d) ^ Math.imul(b ^ (b >>> 13), 0x297a2d39); return a ^ (a >>> 16); };

// ---- min and max ----

const rangeOf = perKey((v: NumData, from: number, to: number): [number, number, number] => {
  let min = Infinity, max = -Infinity, nans = 0;
  for (let i = from; i < to; i++) {
    const x = v[i]!;
    if (x < min) min = x;
    if (x > max) max = x;
    if (x !== x) nans++;
  }
  // The order puts -0 before +0, which `<` does not see.
  if (min === 0 || max === 0) {
    let neg = false, pos = false;
    for (let i = from; i < to; i++) if (v[i] === 0) { if (1 / v[i]! < 0) neg = true; else pos = true; }
    if (min === 0) min = neg ? -0 : 0;
    if (max === 0) max = pos ? 0 : -0;
  }
  return [min, max, nans];
});
export interface Range { min: Raw; max: Raw; nans: number }
/** Smallest and largest of `[from, to)`, leaving out NaN, or nulls when there is none. */
export function numberRange(vals: NumData | BigData, from: number, to: number): Range {
  if (isBigData(vals)) {
    let min: bigint = vals[from]!, max = min;
    for (let i = from + 1; i < to; i++) { const x = vals[i]!; if (x < min) min = x; else if (x > max) max = x; }
    return { min, max, nans: 0 };
  }
  const [min, max, nans] = rangeOf(cls(vals))(vals, from, to);
  return min > max ? { min: null, max: null, nans } : { min, max, nans };
}
const isBigData = (v: NumData | BigData): v is BigData => Array.isArray(v) || v instanceof BigInt64Array || v instanceof BigUint64Array;
