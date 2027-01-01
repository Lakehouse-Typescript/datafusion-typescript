/* Ported from Apache Arrow parquet-rs (Apache-2.0). Split-block bloom filters with XXH64 hashes. */
import type { DataType as DT } from '../../arrow/datatype.ts';
import type { Raw } from '../../arrow/vector.ts';
import { ThriftReader, ThriftWriter } from '../../util/thrift.ts';
import type { ByteSource } from '../source.ts';
import { PART, SEAL, sealedLength, type ColumnCipher } from './crypto.ts';
import { eofErr, nyiErr, parquetErr, type LeafColumn } from './format.ts';
import { plainBytes } from './values.ts';

// ---- XXH64 with seed 0, on pairs of 32-bit integers: no BigInt is created per value ----

/** High and low half of the last product or hash. */
const R = new Int32Array(2);
function mul(ah: number, al: number, bh: number, bl: number): void {
  const a0 = al & 0xffff, a1 = al >>> 16, b0 = bl & 0xffff, b1 = bl >>> 16;
  const low = Math.imul(a0, b0) >>> 0, x = Math.imul(a0, b1) >>> 0, y = Math.imul(a1, b0) >>> 0;
  const mid = (low >>> 16) + (x & 0xffff) + (y & 0xffff);
  R[1] = (low & 0xffff) | (mid << 16);
  R[0] = Math.imul(a1, b1) + (x >>> 16) + (y >>> 16) + (mid >>> 16) + Math.imul(al, bh) + Math.imul(ah, bl);
}
const P1H = 0x9e3779b1, P1L = 0x85ebca87, P2H = 0xc2b2ae3d, P2L = 0x27d4eb4f, P3H = 0x165667b1, P3L = 0x9e3779f9, P4H = 0x85ebca77, P4L = 0xc2b2ae63, P5H = 0x27d4eb2f, P5L = 0x165667c5;
const carry = (a: number, b: number): number => ((a >>> 0) + (b >>> 0) > 0xffffffff ? 1 : 0);
const word = (b: Uint8Array, p: number): number => b[p]! | (b[p + 1]! << 8) | (b[p + 2]! << 16) | (b[p + 3]! << 24);
/** `acc = rotl(acc + lane * P2, 31) * P1`, left in R. */
function round(h: number, l: number, lh: number, ll: number): void {
  mul(lh, ll, P2H, P2L);
  const xl = (l + R[1]!) | 0, xh = (h + R[0]! + carry(l, R[1]!)) | 0;
  mul((xh << 31) | (xl >>> 1), (xl << 31) | (xh >>> 1), P1H, P1L);
}
/** Hashes `b[p, end)` and leaves the result in R. */
function xxh64(b: Uint8Array, p: number, end: number): void {
  const len = end - p;
  let h: number, l: number;
  if (len >= 32) {
    // Four lanes: P1 + P2, P2, 0 and -P1.
    const s = new Int32Array([P1H + P2H + carry(P1L, P2L), P1L + P2L, P2H, P2L, 0, 0, ~P1H, -P1L]);
    for (; p + 32 <= end; p += 32) for (let k = 0; k < 4; k++) { round(s[2 * k]!, s[2 * k + 1]!, word(b, p + 8 * k + 4), word(b, p + 8 * k)); s[2 * k] = R[0]!; s[2 * k + 1] = R[1]!; }
    h = 0; l = 0;
    for (const [k, r] of [[0, 1], [1, 7], [2, 12], [3, 18]] as const) {
      const xh = s[2 * k]!, xl = s[2 * k + 1]!, yl = (xl << r) | (xh >>> (32 - r));
      h = (h + ((xh << r) | (xl >>> (32 - r))) + carry(l, yl)) | 0;
      l = (l + yl) | 0;
    }
    for (let k = 0; k < 4; k++) {
      round(0, 0, s[2 * k]!, s[2 * k + 1]!);
      mul(h ^ R[0]!, l ^ R[1]!, P1H, P1L);
      h = (R[0]! + P4H + carry(R[1]!, P4L)) | 0;
      l = (R[1]! + P4L) | 0;
    }
  } else { h = P5H; l = P5L; }
  h = (h + carry(l, len)) | 0;
  l = (l + len) | 0;
  for (; p + 8 <= end; p += 8) {
    round(0, 0, word(b, p + 4), word(b, p));
    const xh = h ^ R[0]!, xl = l ^ R[1]!;
    mul((xh << 27) | (xl >>> 5), (xl << 27) | (xh >>> 5), P1H, P1L);
    h = (R[0]! + P4H + carry(R[1]!, P4L)) | 0;
    l = (R[1]! + P4L) | 0;
  }
  if (p + 4 <= end) {
    mul(0, word(b, p), P1H, P1L);
    const xh = h ^ R[0]!, xl = l ^ R[1]!;
    mul((xh << 23) | (xl >>> 9), (xl << 23) | (xh >>> 9), P2H, P2L);
    h = (R[0]! + P3H + carry(R[1]!, P3L)) | 0;
    l = (R[1]! + P3L) | 0;
    p += 4;
  }
  for (; p < end; p++) {
    mul(0, b[p]!, P5H, P5L);
    const xh = h ^ R[0]!, xl = l ^ R[1]!;
    mul((xh << 11) | (xl >>> 21), (xl << 11) | (xh >>> 21), P1H, P1L);
    h = R[0]!;
    l = R[1]!;
  }
  mul(h, l ^ (h >>> 1), P2H, P2L);
  h = R[0]!; l = R[1]!;
  mul(h ^ (h >>> 29), l ^ ((l >>> 29) | (h << 3)), P3H, P3L);
  R[1] = R[1]! ^ R[0]!;
}
export function hash64(b: Uint8Array): bigint { xxh64(b, 0, b.length); return BigInt.asUintN(64, (BigInt(R[0]!) << 32n) | BigInt(R[1]! >>> 0)); }

// ---- filters ----

const SALT = new Int32Array([0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31]);
const MIN = 32, MAX = 128 << 20;

function countBits(words: Int32Array): number {
  let bits = 0;
  for (const x of words) { let v = x - ((x >>> 1) & 0x55555555); v = (v & 0x33333333) + ((v >>> 2) & 0x33333333); bits += Math.imul((v + (v >>> 4)) & 0xf0f0f0f, 0x1010101) >>> 24; }
  return bits;
}

/** A split block Bloom filter that identifies column chunks worth checking and conclusively rules out the rest. */
export class BloomFilter {
  /** Blocks of 8 words. */
  private words: Int32Array;
  /** Small partitions often touch only a few blocks of a filter sized for a million values. */
  private sparse: { bytes: number; blocks: Map<number, Int32Array> } | null = null;
  constructor(words: Int32Array) { this.words = words; }
  /** An empty filter sized for `ndv` distinct values at false positive rate `fpp`. */
  static sized(ndv: number, fpp: number): BloomFilter {
    const bytes = Math.max(MIN, Math.min(MAX, (-8 * ndv) / Math.log(1 - fpp ** (1 / 8)) / 8));
    const size = 2 ** Math.ceil(Math.log2(Math.trunc(bytes)));
    if (size < 65536) return new BloomFilter(new Int32Array(size / 4));
    const filter = new BloomFilter(new Int32Array(0));
    filter.sparse = { bytes: size, blocks: new Map() };
    return filter;
  }
  get byteLength(): number { return this.sparse?.bytes ?? this.words.byteLength; }
  private block(): number { return Math.floor(((R[0]! >>> 0) * (this.byteLength / 32)) / 4294967296) * 8; }
  /** Adjacent blocks merge by OR, so sparse filters can go straight to their folded size. */
  private materialize(step: number): void {
    if (this.sparse === null) return;
    const out = new Int32Array(this.sparse.bytes / 4 / step);
    for (const [at, block] of this.sparse.blocks) {
      const to = Math.floor(at / 8 / step) * 8;
      for (let i = 0; i < 8; i++) out[to + i]! |= block[i]!;
    }
    this.words = out;
    this.sparse = null;
  }
  /** Adds the PLAIN form of a value, without a length in front. */
  insert(b: Uint8Array, p = 0, end = b.length): void {
    xxh64(b, p, end);
    const low = R[1]!, { sparse } = this;
    let at = this.block(), w = this.words;
    if (sparse !== null) {
      let block = sparse.blocks.get(at);
      if (block === undefined) sparse.blocks.set(at, (block = new Int32Array(8)));
      w = block;
      at = 0;
    }
    for (let i = 0; i < 8; i++) w[at + i]! |= 1 << (Math.imul(low, SALT[i]!) >>> 27);
    if (sparse !== null && sparse.blocks.size >= 128) this.materialize(1);
  }
  check(b: Uint8Array): boolean {
    xxh64(b, 0, b.length);
    const low = R[1]!, offset = this.block(), w = this.sparse === null ? this.words : this.sparse.blocks.get(offset);
    if (w === undefined) return false;
    const at = this.sparse === null ? offset : 0;
    for (let i = 0; i < 8; i++) if ((w[at + i]! & (1 << (Math.imul(low, SALT[i]!) >>> 27))) === 0) return false;
    return true;
  }
  mightContain(leaf: LeafColumn, type: DT, value: Raw): boolean {
    const b = plainBytes(leaf, type, value);
    return b === null || this.check(b);
  }
  /** Halves the filter while its estimated false positive rate stays within `fpp`. */
  fold(fpp: number): void {
    let bits = 0;
    if (this.sparse === null) bits = countBits(this.words);
    else for (const block of this.sparse.blocks.values()) bits += countBits(block);
    const blocks = this.byteLength / 32;
    let empty = 1 - bits / (blocks * 256), k = 0;
    for (const max = Math.log2(blocks); k < max; k++) { empty *= empty; if ((1 - empty) ** 8 > fpp) break; }
    if (this.sparse !== null) { this.materialize(2 ** k); return; }
    if (k === 0) return;
    // The block of a hash is its top bits, so neighbours merge.
    const step = 2 ** k, out = new Int32Array(this.words.length / step);
    for (let i = 0; i < this.words.length; i++) out[Math.floor(i / 8 / step) * 8 + (i & 7)]! |= this.words[i]!;
    this.words = out;
  }
  /** The filter as stored in a file: header and bits. */
  serialize(cipher: ColumnCipher | null = null): Uint8Array {
    this.materialize(1);
    const w = new ThriftWriter(), none = (): void => {};
    w.element(() => { w.i32(1, this.byteLength); w.struct(2, () => w.struct(1, none)); w.struct(3, () => w.struct(1, none)); w.struct(4, () => w.struct(1, none)); });
    const h = w.finish(), bits = new Uint8Array(this.words.buffer, this.words.byteOffset, this.byteLength);
    return cipher === null ? Buffer.concat([h, bits]) : Buffer.concat([cipher.seal(PART.bloomHeader, h), cipher.seal(PART.bloomBits, bits)]);
  }
}

/** Some writers leave the filters of encrypted columns readable. The length in front of a sealed header is small, and a filter's size in a readable one is not. */
const openHeader = (head: Uint8Array, cipher: ColumnCipher | null): ThriftReader => new ThriftReader(cipher !== null && head[1] === 0 ? cipher.open(PART.bloomHeader, head) : head);
export async function readBloomFilter(src: ByteSource, offset: number, length: number | null, cipher: ColumnCipher | null = null): Promise<BloomFilter> {
  if (offset < 0 || offset >= src.size) throw eofErr('Bloom filter is outside of the file');
  const head = await src.read(offset, Math.min(src.size - offset, length !== null && length > 0 ? length : 128)), r = openHeader(head, cipher);
  let size = -1, id = 0;
  while ((id = r.field(id)) >= 0) {
    if (id === 1) { size = r.int(); continue; }
    if (id >= 2 && id <= 4) { const f = r.field(0); if (f !== 1) throw nyiErr('Unsupported bloom filter algorithm, hash or compression'); r.skip(); while (r.field(0) >= 0) r.skip(); continue; }
    r.skip();
  }
  const sealed = r.buf !== head, at = sealed ? sealedLength(head) : r.pos;
  if (size < MIN || size % 32 !== 0 || size > src.size - offset - at) throw parquetErr(`Invalid bloom filter size: ${size}`);
  const stored = size + (sealed ? SEAL : 0), bits = at + stored <= head.length ? head.subarray(at, at + stored) : await src.read(offset + at, Math.min(stored, src.size - offset - at)), words = new Int32Array(size / 4);
  new Uint8Array(words.buffer).set(sealed ? cipher!.open(PART.bloomBits, bits) : bits);
  return new BloomFilter(words);
}
