/* Ported from Apache Arrow parquet-rs (Apache-2.0). Decoders for Parquet's value encodings, working on whole pages. */
import { align, kernels, SPARE } from '../../util/kernels.ts';
import { MAX_SAFE } from '../../util/num.ts';
import { compile } from '../../util/specialize.ts';
import { eofErr, parquetErr, type Encoding } from './format.ts';

type IntOut = Uint8Array | Int32Array;
/** Unpacks `groups` groups of 8 values, each `width` bits and least significant bit first. */
type Unpack = (src: Uint8Array, at: number, out: IntOut, o: number, groups: number) => void;

function unpackSource(width: number): string {
  let body = 'for (let g = 0; g < groups; g++, p += ' + width + ', o += 8) {\n';
  for (let i = 0; i < width; i++) body += `const b${i} = src[p + ${i}];`;
  for (let k = 0; k < 8; k++) {
    const terms: string[] = [];
    const first = k * width, last = first + width;
    for (let byte = first >> 3; byte * 8 < last; byte++) {
      const shift = byte * 8 - first;
      terms.push(shift === 0 ? `b${byte}` : shift > 0 ? `(b${byte} << ${shift})` : `(b${byte} >> ${-shift})`);
    }
    // The last byte may carry bits of the next value.
    const exact = last % 8 === 0;
    body += `out[o + ${k}] = ${exact || width === 32 ? terms.join(' | ') : `(${terms.join(' | ')}) & ${2 ** width - 1}`};`;
  }
  return body + '\n}';
}
const slowUnpack = (width: number): Unpack => (src, p, out, o, groups) => {
  for (let k = 0, bit = 0; k < groups * 8; k++, bit += width) {
    let v = 0;
    for (let i = 0; i < width; ) {
      const at = bit + i, room = 8 - (at & 7), take = Math.min(room, width - i);
      v |= ((src[p + (at >> 3)]! >> (at & 7)) & ((1 << take) - 1)) << i;
      i += take;
    }
    out[o + k] = v;
  }
};
const unpackers: Record<'level' | 'code', (Unpack | undefined)[]> = { level: [], code: [] };
/** The unpacker for a bit width up to 32. Levels and codes get their own copies, so each sees one array type. */
export function unpacker(width: number, kind: 'level' | 'code'): Unpack {
  return (unpackers[kind][width] ??= compile<Unpack>(['src', 'p', 'out', 'o', 'groups'], unpackSource(width), () => slowUnpack(width)));
}

/** Unpacks `n` values, which need not be a multiple of 8. */
export function unpackBits(src: Uint8Array, p: number, end: number, width: number, out: IntOut, o: number, n: number, kind: 'level' | 'code'): void {
  if (width === 0) { out.fill(0, o, o + n); return; }
  if (Math.ceil((n * width) / 8) > end - p) throw eofErr('Not enough data to read bit-packed values');
  const f = unpacker(width, kind);
  // Whole groups whose bytes are all there; the rest goes through padded copies.
  const groups = Math.min(n >> 3, Math.floor((end - p) / width));
  f(src, p, out, o, groups);
  for (let done = groups * 8; done < n; done += 8) {
    const at = p + (done >> 3) * width, tail = new Uint8Array(width), t = kind === 'level' ? new Uint8Array(8) : new Int32Array(8);
    tail.set(src.subarray(at, Math.min(at + width, end)));
    f(tail, 0, t, 0, 1);
    for (let i = 0; i < 8 && done + i < n; i++) out[o + done + i] = t[i]!;
  }
}

/** Decodes `n` values of the RLE / bit-packing hybrid. Returns the position after the last run used. */
export function decodeHybrid(src: Uint8Array, p: number, end: number, width: number, out: IntOut, n: number, kind: 'level' | 'code'): number {
  if (width === 0) { out.fill(0, 0, n); return p; }
  if (width > 32) throw parquetErr(`Invalid bit width: ${width}`);
  const f = unpacker(width, kind), bytes = (width + 7) >> 3;
  let o = 0;
  while (o < n) {
    let h = 0, shift = 1, b = 128;
    while (b >= 128) {
      if (p >= end || shift > 2 ** 35) throw eofErr('Not enough data to read levels or dictionary indices');
      b = src[p++]!;
      h += (b & 127) * shift;
      shift *= 128;
    }
    const m = Math.floor(h / 2);
    if (h & 1) {
      const want = Math.min(m, (n - o) >> 3);
      if (want * width <= end - p) f(src, p, out, o, want);
      else throw eofErr('Not enough data to read levels or dictionary indices');
      o += want * 8;
      if (want < m && o < n) { unpackBits(src, p + want * width, end, width, out, o, n - o, kind); o = n; }
      p = Math.min(end, p + m * width);
    } else {
      if (p + bytes > end) throw eofErr('Not enough data to read levels or dictionary indices');
      let v = 0;
      for (let i = 0; i < bytes; i++) v |= src[p + i]! << (8 * i);
      p += bytes;
      const e = Math.min(n, o + m);
      if (e - o < 16) while (o < e) out[o++] = v; else { out.fill(v, o, e); o = e; }
    }
  }
  return p;
}

export const bitsFor = (max: number): number => 32 - Math.clz32(max);

/** Levels of a page: one per value, or a single number when all are equal. */
export type Levels = Uint8Array | number;
/**
 * Reads `n` levels in `[p, end)`. `sized` levels start with their length in 4 bytes (version 1 data pages).
 * Returns the levels and the position after them. With `onlyRun` the levels are null unless they are all equal.
 */
export function readLevels(src: Uint8Array, p: number, end: number, max: number, n: number, encoding: Encoding, sized: boolean, onlyRun = false): [Levels | null, number] {
  if (max === 0) return [0, p];
  const width = bitsFor(max);
  if (encoding === 'BIT_PACKED') {
    if (onlyRun) return [null, p];
    const next = p + Math.ceil((n * width) / 8), out = new Uint8Array(n);
    if (next > end) throw eofErr('Not enough data to read levels');
    // The deprecated encoding packs from the most significant bit down.
    for (let i = 0, bit = p * 8; i < n; i++) { let v = 0; for (let k = 0; k < width; k++, bit++) v = (v << 1) | ((src[bit >> 3]! >> (7 - (bit & 7))) & 1); out[i] = v; }
    return [checkLevels(out, max), next];
  }
  if (encoding !== 'RLE') throw parquetErr(`Unsupported level encoding: ${encoding}`);
  let next = end;
  if (sized) {
    if (p + 4 > end) throw eofErr('Not enough data to read levels');
    next = p + 4 + u32(src, p);
    p += 4;
    if (next > end) throw eofErr('Not enough data to read levels');
  }
  if (n === 0) return [max, next];
  // Most columns have no nulls, which writers store as one long run.
  let h = 0, q = p, b = 128;
  for (let shift = 0; b >= 128 && shift < 28 && q < next; shift += 7) { b = src[q++]!; h |= (b & 127) << shift; }
  if (b < 128 && (h & 1) === 0 && h >> 1 >= n && q < next) { const v = src[q]!; if (v > max) throw parquetErr(`Invalid level ${v}, expected at most ${max}`); return [v, next]; }
  if (onlyRun) return [null, next];
  const out = new Uint8Array(n);
  decodeHybrid(src, p, next, width, out, n, 'level');
  return [checkLevels(out, max), next];
}
function checkLevels(v: Uint8Array, max: number): Uint8Array {
  if (((max + 1) & max) === 0) return v;
  let top = 0;
  for (let i = 0; i < v.length; i++) if (v[i]! > top) top = v[i]!;
  if (top > max) throw parquetErr(`Invalid level ${top}, expected at most ${max}`);
  return v;
}

export const u32 = (b: Uint8Array, p: number): number => (b[p]! | (b[p + 1]! << 8) | (b[p + 2]! << 16) | (b[p + 3]! << 24)) >>> 0;

/** Copies bytes to a buffer of their own, so typed arrays of any width can be laid over them. */
export function ownBytes(src: Uint8Array, p: number, length: number): ArrayBuffer {
  const out = Buffer.allocUnsafeSlow(length);
  out.set(length === src.length && p === 0 ? src : src.subarray(p, p + length));
  return out.buffer as ArrayBuffer;
}

/** 64-bit integers: exact numbers while all are below 2^53, BigInts otherwise. */
export type Longs = Float64Array | BigInt64Array;
/** Reads little-endian 64-bit integers without creating BigInts, unless one needs it. */
export function readLongs(src: Uint8Array, p: number, n: number): Longs {
  if (kernels !== null) {
    const { u8 } = kernels.heap, there = src.buffer === u8.buffer, from = there ? src.byteOffset + p : 0, out = there ? align(src.byteOffset + src.length + SPARE) : 0, end = out + n * 8 + SPARE;
    if (there ? end <= u8.length : kernels.room(end)) {
      if (!there) kernels.heap.u8.set(src.subarray(p, p + n * 8), 0);
      return kernels.run.longs(from, out, n) ? kernels.heap.f64.slice(out >> 3, (out >> 3) + n) : new BigInt64Array(ownBytes(src, p, n * 8));
    }
  }
  const buf = ownBytes(src, p, n * 8);
  return joinHalves(new Uint32Array(buf), new Int32Array(buf), new Float64Array(buf), n) ? new Float64Array(buf) : new BigInt64Array(ownBytes(src, p, n * 8));
}
/** Turns 64-bit integers into doubles in place: all three arrays share one buffer. False, leaving garbage, when one is not exact as a double. */
function joinHalves(lo: Uint32Array, hi: Int32Array, out: Float64Array, n: number): boolean {
  let bad = 0;
  for (let i = 0; i < n; i++) {
    const h = hi[2 * i + 1]!;
    bad |= ((h + 0x200000) >>> 22) | ((h + 0x1fffff) >>> 22);
    out[i] = h * 4294967296 + lo[2 * i]!;
  }
  return bad === 0;
}

// ---- delta encodings ----

interface DeltaHeader { readonly mini: number; readonly miniBlocks: number; readonly first: bigint; readonly n: number; readonly at: number }
function varint(src: Uint8Array, p: number, end: number): [number, number] {
  let v = 0, m = 1, b = 128;
  while (b >= 128) {
    if (p >= end || m > 2 ** 35) throw eofErr('Not enough data to read a varint');
    b = src[p++]!;
    v += (b & 127) * m;
    m *= 128;
  }
  return [v, p];
}
function zigzag64(src: Uint8Array, p: number, end: number): [bigint, number] {
  let lo = 0, hi = 0, k = 0, b = 128;
  // Seven bits at a time: the first 28 bits go to one number, the rest to another.
  while (b >= 128) {
    if (p >= end || k > 9) throw eofErr('Not enough data to read a varint');
    b = src[p++]!;
    if (k < 4) lo += (b & 127) * 128 ** k; else hi += (b & 127) * 128 ** (k - 4);
    k++;
  }
  const v = BigInt.asUintN(64, (BigInt(hi) << 28n) | BigInt(lo));
  return [(v >> 1n) ^ -(v & 1n), p];
}
function deltaHeader(src: Uint8Array, p: number, end: number, max: number): DeltaHeader {
  let block = 0, miniBlocks = 0, n = 0, first = 0n;
  [block, p] = varint(src, p, end);
  [miniBlocks, p] = varint(src, p, end);
  [n, p] = varint(src, p, end);
  [first, p] = zigzag64(src, p, end);
  if (block === 0 || block % 128 !== 0) throw parquetErr(`'block_size' must be a multiple of 128, got ${block}`);
  if (miniBlocks === 0 || block % miniBlocks !== 0) throw parquetErr(`'block_size' must be a multiple of 'mini_blocks_per_block' got ${block} and ${miniBlocks}`);
  const mini = block / miniBlocks;
  if (mini % 32 !== 0) throw parquetErr(`'values_per_mini_block' must be a multiple of 32 got ${mini}`);
  if (n > max) throw parquetErr(`Delta page holds ${n} values but ${max} were expected`);
  return { mini, miniBlocks, first, n, at: p };
}
/** Calls `f` for each miniblock: its first value index, count, bit width, position and the block's smallest delta. Returns the end. */
function eachMiniBlock(src: Uint8Array, h: DeltaHeader, end: number, bits: number, f: (o: number, n: number, width: number, at: number, min: bigint) => void): number {
  let o = 1, p = h.at;
  while (o < h.n) {
    let min = 0n;
    [min, p] = zigzag64(src, p, end);
    const widths = p;
    p += h.miniBlocks;
    if (p > end) throw eofErr('Not enough data to read bit widths');
    for (let k = 0; k < h.miniBlocks && o < h.n; k++) {
      const width = src[widths + k]!, n = Math.min(h.mini, h.n - o);
      if (width > bits) throw parquetErr(`Invalid delta bit width ${width} which is larger than expected ${bits}`);
      // Some writers drop the padding of the last miniblock.
      if (p + Math.ceil((n * width) / 8) > end) throw eofErr('Not enough data to read delta values');
      f(o, n, width, p, min);
      o += n;
      p = Math.min(end, p + (h.mini / 8) * width);
    }
  }
  return p;
}
/** DELTA_BINARY_PACKED for INT32. Returns the values and the position after them. */
export function deltaInts(src: Uint8Array, p: number, end: number, max: number): [Int32Array, number] {
  const h = deltaHeader(src, p, end, max), out = new Int32Array(h.n);
  let last = Number(BigInt.asIntN(32, h.first));
  if (h.n > 0) out[0] = last;
  const next = eachMiniBlock(src, h, end, 32, (o, n, width, at, min) => {
    const d = Number(BigInt.asIntN(32, min));
    if (width !== 0) unpackBits(src, at, end, width, out, o, n, 'code');
    last = width === 0 ? steps(out, o, n, last, d) : sums(out, o, n, last, d);
  });
  return [out, next];
}
function steps(out: Int32Array, o: number, n: number, v: number, d: number): number { for (let i = o; i < o + n; i++) { v = (v + d) | 0; out[i] = v; } return v; }
function sums(out: Int32Array, o: number, n: number, v: number, d: number): number { for (let i = o; i < o + n; i++) { v = (v + d + out[i]!) | 0; out[i] = v; } return v; }

/** DELTA_BINARY_PACKED for INT64. */
export function deltaLongs(src: Uint8Array, p: number, end: number, max: number): [Longs, number] {
  const h = deltaHeader(src, p, end, max);
  const out = new Float64Array(h.n), bits = new Uint32Array(Math.min(h.mini, h.n)), ints = new Int32Array(bits.buffer);
  let last = Number(h.first), safe = Math.abs(last) <= MAX_SAFE;
  if (h.n > 0) out[0] = last;
  const next = eachMiniBlock(src, h, end, 64, (o, n, width, at, min) => {
    if (!safe) return;
    const d = Number(min);
    if (width > 52 || Math.abs(d) > MAX_SAFE) { safe = false; return; }
    if (width <= 32) { unpackBits(src, at, end, width, ints, 0, n, 'code'); last = sumLongs(out, o, n, last, d, bits); }
    else last = sumWide(src, at, width, out, o, n, last, d);
    // A sum that ever left the exact range stays NaN.
    if (Number.isNaN(last)) safe = false;
  });
  return safe ? [out, next] : [deltaBig(src, h, end), next];
}
function sumLongs(out: Float64Array, o: number, n: number, v: number, d: number, bits: Uint32Array): number {
  let hi = v, lo = v;
  for (let i = 0; i < n; i++) { v += d + bits[i]!; if (v > hi) hi = v; if (v < lo) lo = v; out[o + i] = v; }
  return hi > 9007199254740991 || lo < -9007199254740991 ? NaN : v;
}
function sumWide(src: Uint8Array, at: number, width: number, out: Float64Array, o: number, n: number, v: number, d: number): number {
  let hi = v, lo = v, bit = at * 8;
  for (let i = 0; i < n; i++) {
    let x = 0, m = 1;
    for (let k = 0; k < width; ) { const s = bit & 7, take = Math.min(8 - s, width - k); x += ((src[bit >> 3]! >> s) & ((1 << take) - 1)) * m; m *= 1 << take; k += take; bit += take; }
    v += d + x;
    if (v > hi) hi = v;
    if (v < lo) lo = v;
    out[o + i] = v;
  }
  return hi > 9007199254740991 || lo < -9007199254740991 ? NaN : v;
}
function deltaBig(src: Uint8Array, h: DeltaHeader, end: number): BigInt64Array {
  const out = new BigInt64Array(h.n);
  let v = h.first;
  if (h.n > 0) out[0] = v;
  eachMiniBlock(src, h, end, 64, (o, n, width, at, min) => {
    let bit = at * 8;
    for (let i = 0; i < n; i++, bit += width) { v = BigInt.asIntN(64, v + min + bitsAt(src, bit, width)); out[o + i] = v; }
  });
  return out;
}
/** `width` bits (up to 64) from bit position `bit`, least significant first. */
export function bitsAt(src: Uint8Array, bit: number, width: number): bigint {
  let lo = 0, hi = 0;
  for (let k = 0; k < width; ) {
    const s = bit & 7, take = Math.min(8 - s, width - k, k < 32 ? 32 - k : 64), x = (src[bit >> 3]! >> s) & ((1 << take) - 1);
    if (k < 32) lo += x * 2 ** k; else hi += x * 2 ** (k - 32);
    k += take;
    bit += take;
  }
  return hi === 0 ? BigInt(lo) : (BigInt(hi) << 32n) | BigInt(lo);
}

/** Byte arrays as ranges of a buffer. */
export interface Slices { readonly buf: Uint8Array; readonly starts: Int32Array; readonly ends: Int32Array; readonly n: number }

export function plainSlices(src: Uint8Array, p: number, n: number): Slices {
  // Each value takes at least the 4 bytes of its length.
  if (n * 4 > src.length - p) throw eofErr('Not enough bytes to decode');
  const starts = new Int32Array(n), ends = new Int32Array(n), end = src.length;
  for (let i = 0; i < n; i++) {
    if (p + 4 > end) throw eofErr('Not enough bytes to decode');
    const len = src[p]! | (src[p + 1]! << 8) | (src[p + 2]! << 16) | (src[p + 3]! << 24);
    p += 4;
    if (len < 0 || len > end - p) throw eofErr('Not enough bytes to decode');
    starts[i] = p;
    p += len;
    ends[i] = p;
  }
  return { buf: src, starts, ends, n };
}
export function fixedSlices(src: Uint8Array, p: number, n: number, width: number): Slices {
  if (n * width > src.length - p) throw eofErr('Not enough bytes to decode');
  const starts = new Int32Array(n), ends = new Int32Array(n);
  for (let i = 0; i < n; i++) { starts[i] = p; p += width; ends[i] = p; }
  return { buf: src, starts, ends, n };
}
/** DELTA_LENGTH_BYTE_ARRAY: all lengths, then all bytes. */
export function deltaLengthSlices(src: Uint8Array, p: number, max: number): Slices {
  const [ends, next] = deltaInts(src, p, src.length, max), n = ends.length, starts = new Int32Array(n);
  let at = next;
  for (let i = 0; i < n; i++) {
    const len = ends[i]!;
    if (len < 0 || len > src.length - at) throw eofErr('Not enough bytes to decode');
    starts[i] = at;
    at += len;
    ends[i] = at;
  }
  return { buf: src, starts, ends, n };
}
/** DELTA_BYTE_ARRAY: each value shares a prefix with the one before it. */
export function deltaSlices(src: Uint8Array, p: number, max: number): Slices {
  const [prefix, next] = deltaInts(src, p, src.length, max), s = deltaLengthSlices(src, next, max), n = s.n;
  if (prefix.length !== n) throw parquetErr(`Expected ${n} prefix lengths but found ${prefix.length}`);
  let total = 0, prev = 0;
  for (let i = 0; i < n; i++) {
    const pre = prefix[i]!;
    if (pre < 0 || pre > prev) throw parquetErr(`Invalid prefix length ${pre}, the previous value has ${prev} bytes`);
    prev = pre + s.ends[i]! - s.starts[i]!;
    total += prev;
  }
  if (total > 0x7fffffff) throw parquetErr(`A page of ${total} bytes of strings is not supported`);
  const buf = Buffer.allocUnsafeSlow(total), starts = new Int32Array(n), ends = new Int32Array(n);
  let o = 0, last = 0;
  for (let i = 0; i < n; i++) {
    const start = o, pre = prefix[i]!;
    if (pre > 64) { buf.copyWithin(o, last, last + pre); o += pre; } else for (let k = 0; k < pre; k++) buf[o++] = buf[last + k]!;
    const a = s.starts[i]!, e = s.ends[i]!;
    if (e - a > 64) { buf.set(src.subarray(a, e), o); o += e - a; } else for (let k = a; k < e; k++) buf[o++] = src[k]!;
    starts[i] = last = start;
    ends[i] = o;
  }
  return { buf, starts, ends, n };
}

/** BYTE_STREAM_SPLIT: byte `k` of every value is stored together. Returns the values in PLAIN form. */
export function unsplitBytes(src: Uint8Array, p: number, n: number, width: number): Uint8Array {
  const len = src.length - p;
  if (len !== n * width) throw len < n * width ? eofErr('Not enough bytes to decode') : parquetErr(`Expected ${n * width} bytes of BYTE_STREAM_SPLIT data but found ${len}`);
  const out = new Uint8Array(n * width);
  if (width === 4) {
    const w = new Int32Array(out.buffer), a = p, b = a + n, c = b + n, d = c + n;
    for (let i = 0; i < n; i++) w[i] = src[a + i]! | (src[b + i]! << 8) | (src[c + i]! << 16) | (src[d + i]! << 24);
  } else if (width === 8) {
    const w = new Int32Array(out.buffer);
    for (let half = 0; half < 2; half++) {
      const a = p + half * 4 * n, b = a + n, c = b + n, d = c + n;
      for (let i = 0; i < n; i++) w[2 * i + half] = src[a + i]! | (src[b + i]! << 8) | (src[c + i]! << 16) | (src[d + i]! << 24);
    }
  } else for (let k = 0; k < width; k++) for (let i = 0, o = k, s = p + k * n; i < n; i++, o += width) out[o] = src[s + i]!;
  return out;
}

/** ALP: decimals stored as scaled integers, bit-packed per vector, with exceptions kept as they are. */
export function alpFloats(src: Uint8Array, p: number, max: number, double: boolean): Float32Array | Float64Array {
  const bad = (m: string): never => { throw parquetErr(`Invalid ALP page: ${m}`); };
  if (src.length - p < 7) bad(`expected at least 7 bytes for header, got ${src.length - p}`);
  if (src[p] !== 0) bad(`unsupported compression mode ${src[p]}`);
  if (src[p + 1] !== 0) bad(`unsupported integer encoding ${src[p + 1]}`);
  const log = src[p + 2]!, n = u32(src, p + 3), size = 1 << log, width = double ? 8 : 4;
  if (log < 3 || log > 15) bad(`log_vector_size ${log} is not between 3 and 15`);
  if (n > max) bad(`header num_elements ${n} exceeds page num_values ${max}`);
  const body = src.subarray(p + 7), vectors = Math.ceil(n / size), v = new DataView(body.buffer, body.byteOffset, body.length);
  if (body.length < vectors * 4) bad(`expected at least ${vectors * 4} bytes for ${vectors} offsets, got ${body.length}`);
  const out = double ? new Float64Array(n) : new Float32Array(n);
  let at = vectors * 4;
  for (let k = 0; k < vectors; k++) {
    const o = k * size, m = Math.min(size, n - o);
    if (v.getUint32(k * 4, true) !== at) bad(`vector offset ${v.getUint32(k * 4, true)} at index ${k} does not match expected ${at}`);
    if (at + 5 + width > body.length) bad('vector metadata too short');
    const exponent = body[at]!, factor = body[at + 1]!, exceptions = v.getUint16(at + 2, true), bits = body[at + 4 + width]!;
    if (exponent > (double ? 18 : 10)) bad(`exponent ${exponent} exceeds max ${double ? 18 : 10}`);
    if (factor > exponent) bad(`factor ${factor} exceeds exponent ${exponent}`);
    if (exceptions > m) bad(`num_exceptions ${exceptions} exceeds vector num_elements ${m}`);
    if (bits > width * 8) bad(`bit width ${bits} exceeds ${width * 8}`);
    const packed = at + 5 + width, positions = packed + Math.ceil((bits * m) / 8), values = positions + exceptions * 2, end = values + exceptions * width;
    if (end > body.length) bad('vector data too short');
    if (double) {
      const base = v.getBigInt64(at + 4, true), up = 10 ** factor, down = NEG_POW10[exponent]!;
      for (let i = 0; i < m; i++) out[o + i] = Number(BigInt.asIntN(64, base + (bits === 0 ? 0n : bitsAt(body, packed * 8 + i * bits, bits)))) * up * down;
    } else {
      const base = v.getInt32(at + 4, true), up = Math.fround(10 ** factor), down = Math.fround(NEG_POW10[exponent]!), ints = new Int32Array(m);
      if (bits > 0) unpackBits(body, packed, positions, bits, ints, 0, m, 'code');
      for (let i = 0; i < m; i++) out[o + i] = Math.fround(Math.fround((ints[i]! + base) | 0) * up) * down;
    }
    for (let e = 0; e < exceptions; e++) {
      const pos = v.getUint16(positions + e * 2, true);
      if (pos >= m) bad(`exception position ${pos} out of bounds for vector length ${m}`);
      out[o + pos] = double ? v.getFloat64(values + e * 8, true) : v.getFloat32(values + e * 4, true);
    }
    at = end;
  }
  if (n > 0 && at !== body.length) bad('vector data too long');
  return out;
}
const NEG_POW10 = Array.from({ length: 19 }, (_, i) => Number(`1e-${i}`));
