/* xxHash32, the checksum of LZ4 frames, and xxHash64. */
const P1 = 0x9e3779b1, P2 = 0x85ebca77, P3 = 0xc2b2ae3d, P4 = 0x27d4eb2f, P5 = 0x165667b1;
const rotl = (x: number, r: number): number => (x << r) | (x >>> (32 - r));
const le32 = (b: Uint8Array, p: number): number => b[p]! | (b[p + 1]! << 8) | (b[p + 2]! << 16) | (b[p + 3]! << 24);
const round = (a: number, x: number): number => Math.imul(rotl((a + Math.imul(x, P2)) | 0, 13), P1);

export class XxHash32 {
  private readonly seed: number;
  private a: number;
  private b: number;
  private c: number;
  private d: number;
  private readonly tail = new Uint8Array(16);
  private n = 0;
  private total = 0;
  constructor(seed = 0) { this.seed = seed; this.a = (seed + P1 + P2) | 0; this.b = (seed + P2) | 0; this.c = seed | 0; this.d = (seed - P1) | 0; }
  update(src: Uint8Array): this {
    this.total += src.length;
    let p = 0;
    if (this.n > 0) {
      const k = Math.min(16 - this.n, src.length);
      this.tail.set(src.subarray(0, k), this.n);
      this.n += k;
      p = k;
      if (this.n < 16) return this;
      this.blocks(this.tail, 0, 16);
      this.n = 0;
    }
    const end = p + ((src.length - p) & ~15);
    this.blocks(src, p, end);
    this.tail.set(src.subarray(end), 0);
    this.n = src.length - end;
    return this;
  }
  private blocks(s: Uint8Array, p: number, end: number): void {
    let { a, b, c, d } = this;
    for (; p < end; p += 16) { a = round(a, le32(s, p)); b = round(b, le32(s, p + 4)); c = round(c, le32(s, p + 8)); d = round(d, le32(s, p + 12)); }
    this.a = a;
    this.b = b;
    this.c = c;
    this.d = d;
  }
  digest(): number {
    let h = this.total >= 16 ? rotl(this.a, 1) + rotl(this.b, 7) + rotl(this.c, 12) + rotl(this.d, 18) : this.seed + P5;
    h = (h + this.total) | 0;
    let p = 0;
    for (; p + 4 <= this.n; p += 4) h = Math.imul(rotl((h + Math.imul(le32(this.tail, p), P3)) | 0, 17), P4);
    for (; p < this.n; p++) h = Math.imul(rotl((h + Math.imul(this.tail[p]!, P5)) | 0, 11), P1);
    h = Math.imul(h ^ (h >>> 15), P2);
    h = Math.imul(h ^ (h >>> 13), P3);
    return (h ^ (h >>> 16)) >>> 0;
  }
}
export const xxhash32 = (b: Uint8Array, seed = 0): number => new XxHash32(seed).update(b).digest();

// ------------------------------------------------------------------------------------------------------------- xxHash64

// 64-bit words are pairs of 32-bit halves, which is much faster than bigints. Q1 to Q5 are the primes.
const Q1L = 0x85ebca87 | 0, Q1H = 0x9e3779b1 | 0, Q2L = 0x27d4eb4f, Q2H = 0xc2b2ae3d | 0, Q3L = 0x9e3779f9 | 0, Q3H = 0x165667b1, Q4L = 0xc2b2ae63 | 0, Q4H = 0x85ebca77 | 0, Q5L = 0x165667c5, Q5H = 0x27d4eb2f;
/** The upper half of the product of two unsigned 32-bit numbers. */
function mulHigh(a: number, b: number): number {
  const a0 = a & 0xffff, a1 = a >>> 16, b0 = b & 0xffff, b1 = b >>> 16;
  const u = (Math.imul(a1, b0) + (Math.imul(a0, b0) >>> 16)) | 0, v = (Math.imul(a0, b1) + (u & 0xffff)) | 0;
  return (Math.imul(a1, b1) + (u >>> 16) + (v >>> 16)) | 0;
}
/** The upper half of the product of two 64-bit words. */
const mul = (al: number, ah: number, bl: number, bh: number): number => (mulHigh(al, bl) + Math.imul(ah, bl) + Math.imul(al, bh)) | 0;
/** 1 when `sum` is less than `x` as an unsigned number: the sum of `x` and something else then went over 32 bits. */
const carry = (sum: number, x: number): number => ((sum >>> 0) < (x >>> 0) ? 1 : 0);

/** Mixes the last bits and stores the hash. */
function finish(state: Int32Array, at: number, l: number, h: number): void {
  l ^= h >>> 1;
  h = mul(l, h, Q2L, Q2H); l = Math.imul(l, Q2L);
  l ^= (l >>> 29) | (h << 3); h ^= h >>> 29;
  h = mul(l, h, Q3L, Q3H); l = Math.imul(l, Q3L);
  state[at] = l ^ h;
  state[at + 1] = h;
}
/** One step of 8 bytes: spreads them and adds them to the lane at `at`. */
function spread(lanes: Int32Array, at: number, xl: number, xh: number): void {
  const pl = Math.imul(xl, Q2L), l = (lanes[at]! + pl) | 0, h = (lanes[at + 1]! + mul(xl, xh, Q2L, Q2H) + carry(l, pl)) | 0;
  const rl = (l << 31) | (h >>> 1), rh = (h << 31) | (l >>> 1);
  lanes[at] = Math.imul(rl, Q1L);
  lanes[at + 1] = mul(rl, rh, Q1L, Q1H);
}
const lanes = new Int32Array(8), word = new Int32Array(2);

/*
 * Each function below replaces the hash at `state[at]` (low half) and `state[at + 1]` (high half) by the hash of the
 * value with the old one as its seed.
 */

/** Hashes the 4 bytes of an integer. */
export function xxhash64Int(state: Int32Array, at: number, x: number): void {
  let l = (state[at]! + Q5L) | 0, h = (state[at + 1]! + Q5H + carry(l, Q5L)) | 0;
  const l4 = (l + 4) | 0;
  h = (h + carry(l4, 4)) | 0;
  l = l4 ^ Math.imul(x, Q1L); h ^= mul(x, 0, Q1L, Q1H);
  const rl = (l << 23) | (h >>> 9), rh = (h << 23) | (l >>> 9);
  l = (Math.imul(rl, Q2L) + Q3L) | 0;
  finish(state, at, l, (mul(rl, rh, Q2L, Q2H) + Q3H + carry(l, Q3L)) | 0);
}
/** Hashes the 8 bytes of an integer given as two halves. */
export function xxhash64Long(state: Int32Array, at: number, xl: number, xh: number): void {
  let l = (state[at]! + Q5L) | 0, h = (state[at + 1]! + Q5H + carry(l, Q5L)) | 0;
  const l8 = (l + 8) | 0;
  h = (h + carry(l8, 8)) | 0;
  let kl = Math.imul(xl, Q2L), kh = mul(xl, xh, Q2L, Q2H);
  const sl = (kl << 31) | (kh >>> 1), sh = (kh << 31) | (kl >>> 1);
  kl = Math.imul(sl, Q1L); kh = mul(sl, sh, Q1L, Q1H);
  l = l8 ^ kl; h ^= kh;
  const rl = (l << 27) | (h >>> 5), rh = (h << 27) | (l >>> 5);
  l = (Math.imul(rl, Q1L) + Q4L) | 0;
  finish(state, at, l, (mul(rl, rh, Q1L, Q1H) + Q4H + carry(l, Q4L)) | 0);
}
/** Hashes the first `n` bytes of `b`. The parts are functions of their own because the engine inlines only so much into one. */
export function xxhash64(state: Int32Array, at: number, b: Uint8Array, n: number): void {
  let l: number, h: number, p = 0;
  if (n >= 32) {
    p = stripes(state[at]!, state[at + 1]!, b, n);
    merge();
    l = word[0]!; h = word[1]!;
  } else { l = (state[at]! + Q5L) | 0; h = (state[at + 1]! + Q5H + carry(l, Q5L)) | 0; }
  l = (l + n) | 0; h = (h + carry(l, n)) | 0;
  if (p + 8 <= n) {
    p = longs(l, h, b, p, n);
    l = word[0]!; h = word[1]!;
  }
  if (p < n) {
    rest(l, h, b, p, n);
    l = word[0]!; h = word[1]!;
  }
  finish(state, at, l, h);
}
/** Runs whole blocks of 32 bytes through four lanes. Gives the position after them. */
function stripes(l: number, h: number, b: Uint8Array, n: number): number {
  // The lanes start with seed + Q1 + Q2, seed + Q2, seed and seed - Q1.
  const l2 = (l + Q2L) | 0, h2 = (h + Q2H + carry(l2, Q2L)) | 0, l1 = (l2 + Q1L) | 0;
  let p = 0;
  lanes[0] = l1; lanes[1] = h2 + Q1H + carry(l1, Q1L); lanes[2] = l2; lanes[3] = h2; lanes[4] = l; lanes[5] = h; lanes[6] = l - Q1L; lanes[7] = h - Q1H - carry(l, Q1L);
  for (; p + 32 <= n; p += 32) for (let k = 0; k < 8; k += 2) spread(lanes, k, le32(b, p + 4 * k), le32(b, p + 4 * k + 4));
  return p;
}
/** Joins the lanes to one word. */
function merge(): void {
  let l = 0, h = 0;
  for (let k = 0; k < 4; k++) {
    const r = k === 0 ? 1 : k === 1 ? 7 : k === 2 ? 12 : 18, xl = lanes[2 * k]!, xh = lanes[2 * k + 1]!, yl = (xl << r) | (xh >>> (32 - r));
    l = (l + yl) | 0;
    h = (h + ((xh << r) | (xl >>> (32 - r))) + carry(l, yl)) | 0;
  }
  for (let k = 0; k < 8; k += 2) {
    word[0] = 0; word[1] = 0;
    spread(word, 0, lanes[k]!, lanes[k + 1]!);
    l ^= word[0]!; h ^= word[1]!;
    const m = (Math.imul(l, Q1L) + Q4L) | 0;
    h = (mul(l, h, Q1L, Q1H) + Q4H + carry(m, Q4L)) | 0; l = m;
  }
  word[0] = l; word[1] = h;
}
/** Mixes whole words of 8 bytes in. Gives the position after them. */
function longs(l: number, h: number, b: Uint8Array, p: number, n: number): number {
  for (; p + 8 <= n; p += 8) {
    word[0] = 0; word[1] = 0;
    spread(word, 0, le32(b, p), le32(b, p + 4));
    l ^= word[0]!; h ^= word[1]!;
    const rl = (l << 27) | (h >>> 5), rh = (h << 27) | (l >>> 5);
    l = (Math.imul(rl, Q1L) + Q4L) | 0; h = (mul(rl, rh, Q1L, Q1H) + Q4H + carry(l, Q4L)) | 0;
  }
  word[0] = l; word[1] = h;
  return p;
}
/** Mixes the last bytes in, of which there are fewer than 8. */
function rest(l: number, h: number, b: Uint8Array, p: number, n: number): void {
  if (p + 4 <= n) {
    const x = le32(b, p);
    l ^= Math.imul(x, Q1L); h ^= mul(x, 0, Q1L, Q1H);
    const rl = (l << 23) | (h >>> 9), rh = (h << 23) | (l >>> 9);
    l = (Math.imul(rl, Q2L) + Q3L) | 0; h = (mul(rl, rh, Q2L, Q2H) + Q3H + carry(l, Q3L)) | 0;
    p += 4;
  }
  for (; p < n; p++) {
    const x = b[p]!;
    l ^= Math.imul(x, Q5L); h ^= mul(x, 0, Q5L, Q5H);
    const rl = (l << 11) | (h >>> 21), rh = (h << 11) | (l >>> 21);
    l = Math.imul(rl, Q1L); h = mul(rl, rh, Q1L, Q1H);
  }
  word[0] = l; word[1] = h;
}
