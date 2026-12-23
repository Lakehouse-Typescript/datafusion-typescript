/*
 * The hash behind approx_distinct: foldhash 0.2 ("quality", fixed seed 0) applied to columns the way DataFusion does, so
 * that estimates agree. 64-bit words are pairs of 32-bit halves, which is much faster than bigints.
 * Ported from foldhash (Zlib license, Copyright (c) 2024 Orson Peters) and Apache DataFusion (Apache-2.0).
 */
import type { UnionType } from '../../arrow/datatype.ts';
import { Vector, storageOf, type NumData } from '../../arrow/vector.ts';
import { f16ToBits } from '../../util/num.ts';
import type { IntervalValue } from '../../util/time.ts';

/** The low and high half of the last result. */
let L = 0, H = 0;

/**
 * Multiplies two 64-bit words and folds the 128-bit product onto itself. `x`, `y`, `z` and `w` are the four products of
 * 32-bit halves, each computed in 16-bit steps; written out because calls would make it half as fast.
 */
function fold(al: number, ah: number, bl: number, bh: number): void {
  const a0 = al & 0xffff, a1 = al >>> 16, a2 = ah & 0xffff, a3 = ah >>> 16, b0 = bl & 0xffff, b1 = bl >>> 16, b2 = bh & 0xffff, b3 = bh >>> 16;
  let t = Math.imul(a0, b0), u = (Math.imul(a1, b0) + (t >>> 16)) | 0, v = (Math.imul(a0, b1) + (u & 0xffff)) | 0;
  const xl = (v << 16) | (t & 0xffff), xh = (Math.imul(a1, b1) + (u >>> 16) + (v >>> 16)) | 0;
  t = Math.imul(a0, b2); u = (Math.imul(a1, b2) + (t >>> 16)) | 0; v = (Math.imul(a0, b3) + (u & 0xffff)) | 0;
  const yl = (v << 16) | (t & 0xffff), yh = (Math.imul(a1, b3) + (u >>> 16) + (v >>> 16)) | 0;
  t = Math.imul(a2, b0); u = (Math.imul(a3, b0) + (t >>> 16)) | 0; v = (Math.imul(a2, b1) + (u & 0xffff)) | 0;
  const zl = (v << 16) | (t & 0xffff), zh = (Math.imul(a3, b1) + (u >>> 16) + (v >>> 16)) | 0;
  t = Math.imul(a2, b2); u = (Math.imul(a3, b2) + (t >>> 16)) | 0; v = (Math.imul(a2, b3) + (u & 0xffff)) | 0;
  const wl = (v << 16) | (t & 0xffff), wh = (Math.imul(a3, b3) + (u >>> 16) + (v >>> 16)) | 0;
  const s1 = (xh & 0xffff) + (yl & 0xffff) + (zl & 0xffff), s2 = (xh >>> 16) + (yl >>> 16) + (zl >>> 16) + (s1 >>> 16);
  const s3 = (yh & 0xffff) + (zh & 0xffff) + (wl & 0xffff) + (s2 >>> 16), s4 = (yh >>> 16) + (zh >>> 16) + (wl >>> 16) + (s3 >>> 16);
  L = xl ^ ((s4 << 16) | (s3 & 0xffff));
  H = ((s2 << 16) | (s1 & 0xffff)) ^ ((wh + (s4 >>> 16)) | 0);
}
/** The digits of pi foldhash uses as constants. */
const A: readonly (readonly [lo: number, hi: number])[] = [
  '243f6a8885a308d3', '13198a2e03707344', 'a4093822299f31d0', '082efa98ec4e6c89', '452821e638d01377', 'be5466cf34e90c6c',
  'c0ac29b7c97c50dd', '3f84d5b5b5470917', '9216d5d98979fb1b', 'd1310ba698dfb5ac', '2ffd72dbd01adfb7', 'b8e1afed6a267e96',
].map((h) => [Number(`0x${h.slice(8)}`) | 0, Number(`0x${h.slice(0, 8)}`) | 0] as const);
const [A0L, A0H] = A[0]!, [A3L, A3H] = A[3]!, [A6L, A6H] = A[6]!, [A7L, A7H] = A[7]!, [A4L, A4H] = A[4]!;

/** Mixes 128 bits into the hasher state (L, H). */
function mix(l0: number, h0: number, l1: number, h1: number): void { fold(L ^ l0, H ^ h0, A6L ^ l1, A6H ^ h1); }
const finish = (): void => fold(L, H, A0L, A0H);
/** The initial state for the fixed seed, or for the hash of the previous column. */
function start(rehash: boolean, lo: number, hi: number): void {
  if (rehash) { fold(lo, hi, A4L, A4H); L ^= A3L; H ^= A3H; } else { L = A3L; H = A3H; }
}

let bytes = new Uint8Array(1024);
const encoder = new TextEncoder();
/** Puts the UTF-8 form of a string in `bytes` and returns its length. */
function encode(s: string): number {
  const n = s.length;
  if (n * 3 > bytes.length) bytes = new Uint8Array(n * 6);
  for (let i = 0; i < n; i++) {
    const c = s.charCodeAt(i);
    if (c > 127) return encoder.encodeInto(s, bytes).written;
    bytes[i] = c;
  }
  return n;
}
const u32 = (b: Uint8Array, i: number): number => b[i]! | (b[i + 1]! << 8) | (b[i + 2]! << 16) | (b[i + 3]! << 24);
/** Mixes a run of bytes into the state. */
function mixBytes(b: Uint8Array, n: number): void {
  // Rotate by the length first.
  let r = n & 63, sl = L, sh = H;
  if (r >= 32) { const t = sl; sl = sh; sh = t; r -= 32; }
  if (r > 0) { const t = sl; sl = (sl >>> r) | (sh << (32 - r)); sh = (sh >>> r) | (t << (32 - r)); }
  if (n <= 16) {
    let l0 = sl, h0 = sh, l1 = A7L, h1 = A7H;
    if (n >= 8) { l0 ^= u32(b, 0); h0 ^= u32(b, 4); l1 ^= u32(b, n - 8); h1 ^= u32(b, n - 4); }
    else if (n >= 4) { l0 ^= u32(b, 0); l1 ^= u32(b, n - 4); }
    else if (n > 0) { l0 ^= b[0]!; l1 ^= (b[n - 1]! << 8) | b[n >> 1]!; }
    fold(l0, h0, l1, h1);
    return;
  }
  long(b, n, sl, sh);
}
/** The state of up to six parallel lanes. */
const LL = new Int32Array(6), LH = new Int32Array(6);
function lane(b: Uint8Array, k: number, i: number, j: number): void {
  fold(u32(b, i) ^ LL[k]!, u32(b, i + 4) ^ LH[k]!, u32(b, j) ^ A6L, u32(b, j + 4) ^ A6H);
  LL[k] = L; LH[k] = H;
}
/** Blocks of 96 or 64 bytes over parallel lanes, then what is left from both ends. */
function long(b: Uint8Array, n: number, sl: number, sh: number): void {
  let at = 0;
  LL[0] = sl; LH[0] = sh;
  for (let k = 1; k < (n > 256 ? 6 : n > 128 ? 4 : 2); k++) { const [l, h] = A[6 + k]!, x = (sl >>> 0) + (l >>> 0); LL[k] = x; LH[k] = sh + h + (x >= 4294967296 ? 1 : 0); }
  if (n > 128) {
    if (n > 256) {
      for (; n - at > 256; at += 96) for (let k = 0; k < 6; k++) lane(b, k, at + k * 8, at + k * 8 + 48);
      for (let k = 0; k < 2; k++) { LL[k]! ^= LL[k + 4]!; LH[k]! ^= LH[k + 4]!; }
    }
    for (; n - at > 128; at += 64) for (let k = 0; k < 4; k++) lane(b, k, at + k * 8, at + k * 8 + 32);
    for (let k = 0; k < 2; k++) { LL[k]! ^= LL[k + 2]!; LH[k]! ^= LH[k + 2]!; }
  }
  for (let i = 0; i < 64 && (i === 0 || n - at >= 2 * i); i += 16) { lane(b, 0, at + i, n - 16 - i); lane(b, 1, at + i + 8, n - 8 - i); }
  L = LL[0]! ^ LL[1]!; H = LH[0]! ^ LH[1]!;
}

const f64 = new Float64Array(1), f64words = new Int32Array(f64.buffer), f32 = new Float32Array(1), f32word = new Int32Array(f32.buffer);
/** Writes a 64-bit integer as two halves. */
function words(x: number | bigint, out: Int32Array, at: number): void {
  if (typeof x === 'number') { out[at] = x; out[at + 1] = Math.floor(x / 4294967296); }
  else { out[at] = Number(BigInt.asIntN(32, x)); out[at + 1] = Number(BigInt.asIntN(32, x >> 32n)); }
}

/** Hashes every non-null value of a column into `lo` and `hi`. With `rehash` those hold the hash of the columns before it. */
export function hashColumn(v: Vector, lo: Int32Array, hi: Int32Array, rehash = false): void {
  if (v.codes !== null) {
    if (rehash || v.dict!.length > v.length) { hashColumn(v.plain(), lo, hi, rehash); return; }
    const dl = new Int32Array(v.dict!.length), dh = new Int32Array(dl.length), codes = v.codes;
    hashColumn(v.dict!, dl, dh);
    for (let i = 0; i < codes.length; i++) if (v.validity === null || v.validity[i] === 1) { lo[i] = dl[codes[i]!]!; hi[i] = dh[codes[i]!]!; }
    return;
  }
  const n = v.length, valid = v.nullCount === 0 ? null : v.validity, t = v.type;
  /** Hashes rows whose state is prepared by `f`. */
  const each = (f: (i: number) => void, seeded = true): void => {
    for (let i = 0; i < n; i++) {
      if (valid !== null && valid[i] === 0) continue;
      start(rehash && seeded, lo[i]!, hi[i]!);
      f(i);
      finish();
      if (rehash && !seeded) combine(L, H, lo[i]!, hi[i]!);
      lo[i] = L; hi[i] = H;
    }
  };
  switch (storageOf(t)) {
    case 'null': for (let i = 0; i < n; i++) { start(false, 0, 0); mix(1, 0, 0, 0); finish(); if (rehash) combine(L, H, lo[i]!, hi[i]!); lo[i] = L; hi[i] = H; } return;
    case 'bool': { const d = v.data as Uint8Array; each((i) => mix(d[i]!, 0, 0, 0), false); return; }
    case 'i8': case 'i16': case 'i32': case 'u8': case 'u16': case 'u32': {
      const d = v.data as NumData, mask = d.BYTES_PER_ELEMENT === 1 ? 0xff : d.BYTES_PER_ELEMENT === 2 ? 0xffff : -1;
      each((i) => mix(d[i]! & mask, 0, 0, 0));
      return;
    }
    case 'f16': case 'f32': case 'f64': {
      const kind = t.kind, d = v.data as Float64Array;
      each((i) => {
        const x = d[i]! + 0;
        let l = 0, h = 0, size = 8;
        if (kind === 'Float64') { f64[0] = x; l = f64words[0]!; h = f64words[1]!; } else if (kind === 'Float32') { f32[0] = x; l = f32word[0]!; size = 4; } else { l = f16ToBits(x); size = 2; }
        if (!rehash) { mix(l, h, 0, 0); return; }
        for (let k = 0; k < size; k++) bytes[k] = (k < 4 ? l >>> (8 * k) : h >>> (8 * (k - 4))) & 255;
        mixBytes(bytes, size);
      });
      return;
    }
    case 'wide': {
      const w = new Int32Array(8), d = v.data as ArrayLike<number | bigint>, kind = t.kind;
      each((i) => {
        const x = d[i]!;
        words(x, w, 0);
        if (kind === 'Decimal32') { mix(w[0]!, 0, 0, 0); return; }
        if (kind !== 'Decimal128' && kind !== 'Decimal256') { mix(w[0]!, w[1]!, 0, 0); return; }
        if (typeof x === 'bigint') for (let k = 1; k < 4; k++) words(x >> BigInt(64 * k), w, 2 * k); else w.fill(x < 0 ? -1 : 0, 2);
        mix(w[0]!, w[1]!, w[2]!, w[3]!);
        if (kind === 'Decimal256') mix(w[4]!, w[5]!, w[6]!, w[7]!);
      });
      return;
    }
    case 'interval': {
      const d = v.data as IntervalValue[], w = new Int32Array(2), unit = (t as { unit: string }).unit;
      each((i) => {
        const x = d[i]!;
        words(unit === 'DayTime' ? x.nanos / 1_000_000n : x.nanos, w, 0);
        if (unit === 'YearMonth') mix(x.months, 0, 0, 0); else if (unit === 'DayTime') mix(x.days, w[0]!, 0, 0); else mix(x.months, x.days, w[0]!, w[1]!);
      });
      return;
    }
    case 'str': {
      const d = v.data as string[], view = t.kind === 'Utf8View';
      each((i) => { const m = encode(d[i]!); if (view) mixView(bytes, m); else { mixBytes(bytes, m); mix(0xff, 0, 0, 0); } }, view);
      return;
    }
    case 'bin': {
      const d = v.data as Uint8Array[], view = t.kind === 'BinaryView';
      each((i) => { const b = d[i]!; if (view) mixView(b, b.length); else { mixBytes(b, b.length); mix(b.length, 0, 0, 0); } }, view);
      return;
    }
    case 'struct': {
      const cl = new Int32Array(n), ch = new Int32Array(n);
      v.children.forEach((c, k) => hashColumn(c, cl, ch, k > 0));
      for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) { combine(rehash ? lo[i]! : 0, rehash ? hi[i]! : 0, cl[i]!, ch[i]!); lo[i] = L; hi[i] = H; }
      return;
    }
    case 'union': {
      // Only the slot in use counts, not which member it belongs to.
      const ids = v.data as Int8Array, members = (t as UnionType).fields.map(([id], k) => {
        const m = v.children[k]!.length, cl = new Int32Array(m), ch = new Int32Array(m);
        hashColumn(v.children[k]!, cl, ch);
        return { id, cl, ch };
      });
      for (const { id, cl, ch } of members) for (let i = 0; i < n; i++) {
        if (ids[i] !== id) continue;
        const at = v.offsets === null ? i : v.offsets[i]!;
        combine(rehash ? lo[i]! : 0, rehash ? hi[i]! : 0, cl[at]!, ch[at]!);
        lo[i] = L; hi[i] = H;
      }
      return;
    }
    case 'list': {
      const o = v.offsets!, from = o[0]!, m = o[n]! - from, item = v.children[0]!.slice(from, m), cl = new Int32Array(m), ch = new Int32Array(m);
      // A map hashes like a list of rows made of its key and its value.
      if (t.kind === 'Map') item.children.forEach((c, k) => hashColumn(c, cl, ch, k > 0)); else hashColumn(item, cl, ch);
      for (let i = 0; i < n; i++) {
        if (valid !== null && valid[i] === 0) continue;
        L = rehash ? lo[i]! : 0; H = rehash ? hi[i]! : 0;
        for (let j = o[i]! - from; j < o[i + 1]! - from; j++) combine(L, H, cl[j]!, ch[j]!);
        lo[i] = L; hi[i] = H;
      }
      return;
    }
    default: throw new Error(`unsupported type in hasher: ${t.kind}`);
  }
}
/** View columns hash short values together with their length, as they are stored: length, then bytes padded to twelve. */
function mixView(b: Uint8Array, n: number): void {
  if (n > 12) { mixBytes(b, n); mix(n, 0, 0, 0); return; }
  const w = [0, 0, 0];
  for (let i = 0; i < n; i++) w[i >> 2]! |= b[i]! << (8 * (i & 3));
  mix(n, w[0]!, w[1]!, w[2]!);
}
/** (629 + a) * 37 + b */
function combine(al: number, ah: number, bl: number, bh: number): void {
  const x = ((al >>> 0) + 629) * 37 + (bl >>> 0), y = (ah >>> 0) * 37 + (bh >>> 0) + Math.floor(x / 4294967296);
  L = x | 0; H = y | 0;
}
