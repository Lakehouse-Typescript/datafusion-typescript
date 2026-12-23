/* The .xz container (https://tukaani.org/xz/xz-file-format.txt) with LZMA2, the only filter in common use. */
import { createHash } from 'node:crypto';
import { crc32 } from 'node:zlib';
import { DataFusionError, notImpl } from './errors.ts';
import { ByteQueue, joinBytes, type Chunks } from './bytequeue.ts';

const bad = (m: string): DataFusionError => new DataFusionError('IO', `xz: ${m}`);
const MAGIC = [0xfd, 0x37, 0x7a, 0x58, 0x5a, 0];
const CHECK_SIZE = [0, 4, 4, 4, 8, 8, 8, 16, 16, 16, 32, 32, 32, 64, 64, 64];
const le32 = (b: Uint8Array, p: number): number => (b[p]! | (b[p + 1]! << 8) | (b[p + 2]! << 16) | (b[p + 3]! << 24)) >>> 0;

const C64_LO = new Int32Array(256), C64_HI = new Int32Array(256);
for (let i = 0; i < 256; i++) {
  let lo = i, hi = 0;
  for (let k = 0; k < 8; k++) { const c = lo & 1; lo = (lo >>> 1) | (hi << 31); hi >>>= 1; if (c) { lo ^= 0xd7870f42; hi ^= 0xc96c5795; } }
  C64_LO[i] = lo;
  C64_HI[i] = hi;
}
class Crc64 {
  private lo = -1;
  private hi = -1;
  update(b: Uint8Array): void {
    let { lo, hi } = this;
    for (let i = 0; i < b.length; i++) { const x = (lo ^ b[i]!) & 255; lo = ((lo >>> 8) | (hi << 24)) ^ C64_LO[x]!; hi = (hi >>> 8) ^ C64_HI[x]!; }
    this.lo = lo;
    this.hi = hi;
  }
  digest(): Uint8Array { const o = new Uint8Array(8), v = new DataView(o.buffer); v.setInt32(0, ~this.lo, true); v.setInt32(4, ~this.hi, true); return o; }
}
interface Check { update(b: Uint8Array): void; digest(): Uint8Array | null }
function checker(kind: number): Check {
  if (kind === 1) { let c = 0; return { update: (b) => { c = crc32(b, c); }, digest: () => { const o = new Uint8Array(4); new DataView(o.buffer).setUint32(0, c, true); return o; } }; }
  if (kind === 4) return new Crc64();
  if (kind === 10) { const h = createHash('sha256'); return { update: (b) => { h.update(b); }, digest: () => h.digest() }; }
  return { update: () => undefined, digest: () => null };
}

// Layout of the probability model, shared by both directions.
const IS_MATCH = 0, IS_REP = 192, IS_REP0 = 204, IS_REP1 = 216, IS_REP2 = 228, IS_REP0_LONG = 240, SLOT = 432, DIST = 688, ALIGN = 804, LEN = 820, REP_LEN = LEN + 514, LIT = REP_LEN + 514;
const TOP = 0x1000000;

class LzmaDecoder {
  probs = new Uint16Array(LIT);
  win: Uint8Array = new Uint8Array(0);
  /** Decoded bytes in `win`. */
  at = 0;
  dict: number;
  /** Bytes since the last dictionary reset, which a match may refer to. */
  seen = 0;
  private lc = 0;
  private lp = 0;
  private pb = 0;
  private state = 0;
  private r0 = 0;
  private r1 = 0;
  private r2 = 0;
  private r3 = 0;
  private b: Uint8Array = new Uint8Array(0);
  private p = 0;
  private range = 0;
  private code = 0;
  constructor(dict: number) { this.dict = dict; }
  props(x: number): void {
    if (x > 224) throw bad('bad properties');
    this.lc = x % 9;
    x = Math.floor(x / 9);
    this.lp = x % 5;
    this.pb = Math.floor(x / 5);
    if (this.lc + this.lp > 4) throw bad('bad properties');
    this.probs = new Uint16Array(LIT + (0x300 << (this.lc + this.lp)));
  }
  reset(): void { this.probs.fill(1024); this.state = this.r0 = this.r1 = this.r2 = this.r3 = 0; }
  /** Makes room for `n` more bytes, dropping what is older than the dictionary. */
  room(n: number): void {
    if (this.at + n <= this.win.length) return;
    const keep = Math.min(this.at, this.dict), size = keep + n;
    const win = size * 2 <= this.win.length ? this.win : new Uint8Array(size * 2);
    if (win === this.win) win.copyWithin(0, this.at - keep, this.at); else win.set(this.win.subarray(this.at - keep, this.at));
    this.win = win;
    this.at = keep;
  }
  private bit(i: number): number {
    const p = this.probs[i]!, bound = (this.range >>> 11) * p;
    let r = 0;
    if (this.code < bound) { this.range = bound; this.probs[i] = p + ((2048 - p) >> 5); }
    else { this.range -= bound; this.code -= bound; this.probs[i] = p - (p >> 5); r = 1; }
    if (this.range < TOP) { this.range = (this.range << 8) >>> 0; this.code = ((this.code << 8) | this.b[this.p++]!) >>> 0; }
    return r;
  }
  private tree(base: number, bits: number): number {
    let m = 1;
    for (let i = 0; i < bits; i++) m = (m << 1) | this.bit(base + m);
    return m - (1 << bits);
  }
  private reverse(base: number, bits: number): number {
    let m = 1, r = 0;
    for (let i = 0; i < bits; i++) { const b = this.bit(base + m); m = (m << 1) | b; r |= b << i; }
    return r;
  }
  private len(base: number, ps: number): number {
    if (this.bit(base) === 0) return 2 + this.tree(base + 2 + (ps << 3), 3);
    if (this.bit(base + 1) === 0) return 10 + this.tree(base + 130 + (ps << 3), 3);
    return 18 + this.tree(base + 258, 8);
  }
  decode(src: Uint8Array, n: number): void {
    this.b = src;
    if (src.length < 5 || src[0] !== 0) throw bad('corrupt data');
    this.range = 0xffffffff;
    this.code = ((src[1]! << 24) | (src[2]! << 16) | (src[3]! << 8) | src[4]!) >>> 0;
    this.p = 5;
    const { win, lc, lp, probs } = this, pmask = (1 << this.pb) - 1, lmask = (1 << lp) - 1;
    const base = this.at - this.seen, end = this.at + n;
    let { at, state } = this;
    while (at < end) {
      // Reading past the end gives undefined, which becomes 0; the final check on `p` catches it.
      if (this.p > src.length) throw bad('unexpected end of a chunk');
      const pos = at - base, ps = pos & pmask;
      if (this.bit(IS_MATCH + (state << 4) + ps) === 0) {
        const prev = pos === 0 ? 0 : win[at - 1]!, lit = LIT + 0x300 * (((pos & lmask) << lc) + (prev >> (8 - lc)));
        let m = 1;
        if (state >= 7) {
          let mb = win[at - this.r0 - 1]!, off = 0x100;
          do { mb <<= 1; const x = mb & off, b = this.bit(lit + off + x + m); m = (m << 1) | b; off &= b === 1 ? x : ~x; } while (m < 0x100);
        } else {
          let { range, code, p } = this;
          do {
            const i = lit + m, q = probs[i]!, bound = (range >>> 11) * q;
            if (code < bound) { range = bound; probs[i] = q + ((2048 - q) >> 5); m <<= 1; }
            else { range -= bound; code -= bound; probs[i] = q - (q >> 5); m = (m << 1) | 1; }
            if (range < TOP) { range = (range << 8) >>> 0; code = ((code << 8) | src[p++]!) >>> 0; }
          } while (m < 0x100);
          this.range = range;
          this.code = code;
          this.p = p;
        }
        win[at++] = m;
        state = state < 4 ? 0 : state < 10 ? state - 3 : state - 6;
        continue;
      }
      let len = 0;
      if (this.bit(IS_REP + state) === 0) {
        this.r3 = this.r2;
        this.r2 = this.r1;
        this.r1 = this.r0;
        len = this.len(LEN, ps);
        const slot = this.tree(SLOT + (Math.min(len - 2, 3) << 6), 6);
        let d = slot;
        if (slot >= 4) {
          const k = (slot >> 1) - 1;
          d = (2 | (slot & 1)) << k;
          if (slot < 14) d += this.reverse(DIST + d - slot, k);
          else {
            let x = 0;
            for (let i = k - 4; i > 0; i--) {
              this.range >>>= 1;
              x <<= 1;
              if (this.code >= this.range) { this.code -= this.range; x |= 1; }
              if (this.range < TOP) { this.range = (this.range << 8) >>> 0; this.code = ((this.code << 8) | src[this.p++]!) >>> 0; }
            }
            d = (d >>> 0) + x * 16 + this.reverse(ALIGN, 4);
          }
        }
        this.r0 = d;
        state = state < 7 ? 7 : 10;
      } else {
        if (this.bit(IS_REP0 + state) === 0) {
          if (this.bit(IS_REP0_LONG + (state << 4) + ps) === 0) len = 1;
        } else {
          let d = this.r1;
          if (this.bit(IS_REP1 + state) === 1) { if (this.bit(IS_REP2 + state) === 0) d = this.r2; else { d = this.r3; this.r3 = this.r2; } this.r2 = this.r1; }
          this.r1 = this.r0;
          this.r0 = d;
        }
        if (len === 1) state = state < 7 ? 9 : 11;
        else { len = this.len(REP_LEN, ps); state = state < 7 ? 8 : 11; }
      }
      const d = this.r0 + 1;
      if (d > pos || d > this.dict || at + len > end) throw bad('match is out of bounds');
      for (let i = at - d, e = i + len; i < e; i++) win[at++] = win[i]!;
    }
    if (this.p !== src.length || this.code !== 0) throw bad('corrupt data');
    this.state = state;
    this.at = at;
    this.seen += n;
  }
  copy(src: Uint8Array): void { this.win.set(src, this.at); this.at += src.length; this.seen += src.length; }
}

function vli(b: Uint8Array, at: { p: number }): number {
  let v = 0, m = 1;
  for (let i = 0; i < 9; i++) {
    const x = b[at.p++];
    if (x === undefined) throw bad('corrupt header');
    v += (x & 127) * m;
    if (x < 128) return v;
    m *= 128;
  }
  throw bad('corrupt header');
}

/** Decompresses one or more concatenated streams. */
export async function* unxz(chunks: Chunks): AsyncGenerator<Uint8Array> {
  const q = new ByteQueue(chunks);
  const get = async (n: number): Promise<Uint8Array> => { if (!(await q.need(n))) throw bad('unexpected end of input'); return q.take(n); };
  let first = true;
  while (await q.need(1)) {
    if (!first && q.buf[q.pos] === 0) { if ((await get(4)).some((x) => x !== 0)) throw bad('garbage after the stream'); continue; }
    const head = await get(12);
    if (MAGIC.some((x, i) => head[i] !== x)) throw bad(first ? 'not an xz stream' : 'garbage after the stream');
    if (head[6] !== 0 || head[7]! > 15 || crc32(head.subarray(6, 8)) !== le32(head, 8)) throw bad('corrupt header');
    first = false;
    const kind = head[7]!;
    let blocks = 0;
    for (;;) {
      const size = (await get(1))[0]!;
      if (size === 0) break;
      const h = new Uint8Array((size + 1) * 4);
      h[0] = size;
      h.set(await get(h.length - 1), 1);
      if (crc32(h.subarray(0, h.length - 4)) !== le32(h, h.length - 4)) throw bad('corrupt block header');
      const at = { p: 2 }, flags = h[1]!;
      if (flags & 0x40) vli(h, at);
      if (flags & 0x80) vli(h, at);
      if ((flags & 3) !== 0 || vli(h, at) !== 0x21) throw notImpl('xz filters other than LZMA2');
      if (vli(h, at) !== 1 || h[at.p]! > 40) throw bad('corrupt block header');
      const d = h[at.p]!, dict = d === 40 ? 0xffffffff : (2 | (d & 1)) * 2 ** ((d >> 1) + 11);
      const dec = new LzmaDecoder(dict), sum = checker(kind);
      let used = 0, needDict = true, needProps = true, needState = true;
      for (;;) {
        const c = (await get(1))[0]!;
        used++;
        if (c === 0) break;
        if (c === 1 || c >= 0xe0) { needDict = false; dec.seen = 0; } else if (needDict) throw bad('missing dictionary reset');
        if (c < 0x80) {
          if (c > 2) throw bad('bad chunk');
          const s = await get(2), n = ((s[0]! << 8) | s[1]!) + 1, body = await get(n);
          used += 2 + n;
          dec.room(n);
          dec.copy(body);
          sum.update(body);
          yield body;
          continue;
        }
        const s = await get(c >= 0xc0 ? 5 : 4), n = (((c & 31) << 16) | (s[0]! << 8) | s[1]!) + 1, m = ((s[2]! << 8) | s[3]!) + 1;
        if (c >= 0xc0) { dec.props(s[4]!); needProps = false; } else if (needProps) throw bad('missing properties');
        if (c >= 0xa0) { dec.reset(); needState = false; } else if (needState) throw bad('missing state reset');
        const body = await get(m);
        used += s.length + m;
        dec.room(n);
        dec.decode(body, n);
        const out = dec.win.slice(dec.at - n, dec.at);
        sum.update(out);
        yield out;
      }
      await get(-used & 3);
      const want = await get(CHECK_SIZE[kind]!), got = sum.digest();
      if (got !== null && got.some((x, i) => x !== want[i])) throw bad('checksum does not match');
      blocks++;
    }
    // The index lists the sizes of the blocks. Only its shape matters here.
    let n = 1;
    const next = async (): Promise<number> => { let v = 0, m = 1; for (let i = 0; i < 9; i++) { const x = (await get(1))[0]!; n++; v += (x & 127) * m; if (x < 128) return v; m *= 128; } throw bad('corrupt index'); };
    if ((await next()) !== blocks) throw bad('corrupt index');
    for (let i = 0; i < blocks * 2; i++) await next();
    await get((-n & 3) + 4);
    const foot = await get(12);
    if (foot[10] !== 0x59 || foot[11] !== 0x5a || crc32(foot.subarray(4, 10)) !== le32(foot, 0)) throw bad('corrupt footer');
  }
  if (first) throw bad('unexpected end of input');
}

/** A greedy LZMA encoder: fast and simple, not the best ratio. */
class LzmaEncoder {
  private readonly probs = new Uint16Array(LIT + (0x300 << 3)).fill(1024);
  private readonly out = new Uint8Array(1 << 17);
  private o = 0;
  private low = 0;
  private range = 0xffffffff;
  private cache = 0;
  private cacheSize = 1;
  private state = 0;
  private readonly reps = [0, 0, 0, 0];
  private readonly src: Uint8Array;
  private readonly head = new Int32Array(1 << 16).fill(-1);
  private readonly chain: Int32Array;
  private hashed = 0;
  at = 0;
  constructor(src: Uint8Array) { this.src = src; this.chain = new Int32Array(src.length); }
  reset(): void { this.probs.fill(1024); this.state = 0; this.reps.fill(0); }
  private shift(): void {
    if (this.low < 0xff000000 || this.low > 0xffffffff) {
      const carry = this.low > 0xffffffff ? 1 : 0;
      let c = this.cache;
      do { this.out[this.o++] = c + carry; c = 0xff; } while (--this.cacheSize > 0);
      this.cache = (this.low >>> 24) & 0xff;
    }
    this.cacheSize++;
    this.low = (this.low & 0x00ffffff) * 256;
  }
  private bit(i: number, b: number): void {
    const p = this.probs[i]!, bound = (this.range >>> 11) * p;
    if (b === 0) { this.range = bound; this.probs[i] = p + ((2048 - p) >> 5); } else { this.low += bound; this.range -= bound; this.probs[i] = p - (p >> 5); }
    if (this.range < TOP) { this.range = (this.range << 8) >>> 0; this.shift(); }
  }
  private tree(base: number, bits: number, v: number): void { let m = 1; for (let i = bits - 1; i >= 0; i--) { const b = (v >> i) & 1; this.bit(base + m, b); m = (m << 1) | b; } }
  private reverse(base: number, bits: number, v: number): void { let m = 1; for (let i = 0; i < bits; i++) { const b = (v >> i) & 1; this.bit(base + m, b); m = (m << 1) | b; } }
  private len(base: number, ps: number, len: number): void {
    if (len < 10) { this.bit(base, 0); this.tree(base + 2 + (ps << 3), 3, len - 2); }
    else if (len < 18) { this.bit(base, 1); this.bit(base + 1, 0); this.tree(base + 130 + (ps << 3), 3, len - 10); }
    else { this.bit(base, 1); this.bit(base + 1, 1); this.tree(base + 258, 8, len - 18); }
  }
  private insert(i: number): void {
    const { src } = this;
    // A chunk that did not compress is passed over twice.
    if (i < this.hashed || i + 4 > src.length) return;
    this.hashed = i + 1;
    const h = Math.imul(src[i]! | (src[i + 1]! << 8) | (src[i + 2]! << 16) | (src[i + 3]! << 24), 0x9e3779b1) >>> 16;
    this.chain[i] = this.head[h]!;
    this.head[h] = i;
  }
  private match(i: number, c: number): number {
    const { src } = this, end = Math.min(src.length, i + 273) - i;
    let n = 0;
    while (n < end && src[c + n] === src[i + n]) n++;
    return n;
  }
  /** Encodes one LZMA2 chunk from `at`. Null when the data does not compress; then nothing is consumed. */
  chunk(): Uint8Array | null {
    const { src, probs, reps } = this, from = this.at, stop = Math.min(src.length, from + (1 << 21) - 273);
    this.o = 0;
    this.low = 0;
    this.range = 0xffffffff;
    this.cache = 0;
    this.cacheSize = 1;
    let at = from;
    while (at < stop && this.o + this.cacheSize < 65000) {
      if (at - from >= 65536 && this.o > (at - from) * 0.99) break;
      const ps = at & 3, st = this.state;
      let best = 0, dist = -1, rep = -1;
      if (at > 0) for (let k = 0; k < 4; k++) if (reps[k]! < at) { const n = this.match(at, at - reps[k]! - 1); if (n >= 2 && n > best) { best = n; rep = k; } }
      this.insert(at);
      if (best < 64 && at + 4 <= src.length) {
        for (let c = this.chain[at]!, k = 0; c >= 0 && k < 24; c = this.chain[c]!, k++) {
          if (src[c + best] !== src[at + best]) continue;
          const n = this.match(at, c);
          if (n >= 4 && n > best + (rep >= 0 ? 1 : 0)) { best = n; dist = at - c - 1; rep = -1; if (n >= 128) break; }
        }
      }
      if (best < 2) {
        this.bit(IS_MATCH + (st << 4) + ps, 0);
        const c = src[at]!, lit = LIT + 0x300 * ((at === 0 ? 0 : src[at - 1]!) >> 5);
        let m = 1;
        if (st >= 7) {
          let mb = src[at - reps[0]! - 1]!, off = 0x100;
          for (let i = 7; i >= 0; i--) { mb <<= 1; const x = mb & off, b = (c >> i) & 1; this.bit(lit + off + x + m, b); m = (m << 1) | b; off &= b === 1 ? x : ~x; }
        } else for (let i = 7; i >= 0; i--) { const b = (c >> i) & 1; this.bit(lit + m, b); m = (m << 1) | b; }
        this.state = st < 4 ? 0 : st < 10 ? st - 3 : st - 6;
        at++;
        continue;
      }
      this.bit(IS_MATCH + (st << 4) + ps, 1);
      if (rep < 0) {
        this.bit(IS_REP + st, 0);
        this.len(LEN, ps, best);
        const top = dist < 4 ? 0 : 31 - Math.clz32(dist), slot = dist < 4 ? dist : (top << 1) | ((dist >>> (top - 1)) & 1);
        this.tree(SLOT + (Math.min(best - 2, 3) << 6), 6, slot);
        if (slot >= 4) {
          const k = top - 1, base = (2 | (slot & 1)) << k, x = dist - base;
          if (slot < 14) this.reverse(DIST + base - slot, k, x);
          else {
            for (let i = k - 1; i >= 4; i--) { this.range >>>= 1; if ((x >>> i) & 1) this.low += this.range; if (this.range < TOP) { this.range = (this.range << 8) >>> 0; this.shift(); } }
            this.reverse(ALIGN, 4, x & 15);
          }
        }
        reps.pop();
        reps.unshift(dist);
        this.state = st < 7 ? 7 : 10;
      } else {
        this.bit(IS_REP + st, 1);
        if (rep === 0) { this.bit(IS_REP0 + st, 0); this.bit(IS_REP0_LONG + (st << 4) + ps, 1); }
        else {
          this.bit(IS_REP0 + st, 1);
          this.bit(IS_REP1 + st, rep === 1 ? 0 : 1);
          if (rep > 1) this.bit(IS_REP2 + st, rep - 2);
          reps.unshift(...reps.splice(rep, 1));
        }
        this.len(REP_LEN, ps, best);
        this.state = st < 7 ? 8 : 11;
      }
      for (let i = at + 1; i < at + best; i++) this.insert(i);
      at += best;
    }
    for (let i = 0; i < 5; i++) this.shift();
    if (this.o >= at - from || this.o > 65536) {
      for (let i = at; i < Math.min(src.length, from + 65536); i++) this.insert(i);
      probs.fill(1024);
      return null;
    }
    this.at = at;
    return this.out.slice(0, this.o);
  }
}

const BLOCK_SIZE = 1 << 22;

export class XzEncoder {
  private readonly pending: Uint8Array[] = [];
  private size = 0;
  private started = false;
  private readonly index: number[] = [];
  write(src: Uint8Array): Uint8Array {
    this.pending.push(src);
    this.size += src.length;
    if (this.size < BLOCK_SIZE) return new Uint8Array(0);
    const all = joinBytes(this.pending, this.size), out: Uint8Array[] = [this.header()];
    let at = 0;
    for (; all.length - at >= BLOCK_SIZE; at += BLOCK_SIZE) out.push(this.block(all.subarray(at, at + BLOCK_SIZE)));
    this.pending.splice(0, this.pending.length, all.slice(at));
    this.size -= at;
    return joinBytes(out);
  }
  private header(): Uint8Array {
    if (this.started) return new Uint8Array(0);
    this.started = true;
    const h = new Uint8Array(12);
    h.set(MAGIC);
    h[7] = 4;
    new DataView(h.buffer).setUint32(8, crc32(h.subarray(6, 8)), true);
    return h;
  }
  private block(src: Uint8Array): Uint8Array {
    const head = new Uint8Array(12);
    head.set([2, 0, 0x21, 1, 20]); // a dictionary of 4 MiB
    new DataView(head.buffer).setUint32(8, crc32(head.subarray(0, 8)), true);
    const enc = new LzmaEncoder(src), out: Uint8Array[] = [head];
    let fresh = true, props = false, reset = true;
    while (enc.at < src.length) {
      const from = enc.at;
      if (reset) enc.reset();
      const body = enc.chunk();
      if (body !== null) {
        const n = enc.at - from - 1, m = body.length - 1, h = [(fresh ? 0xe0 : !props ? 0xc0 : reset ? 0xa0 : 0x80) | (n >> 16), (n >> 8) & 255, n & 255, m >> 8, m & 255];
        if (fresh || !props) h.push(93); // lc = 3, lp = 0, pb = 2
        out.push(Uint8Array.from(h), body);
        props = true;
        reset = false;
      } else {
        const n = Math.min(65536, src.length - from);
        out.push(Uint8Array.of(fresh ? 1 : 2, (n - 1) >> 8, (n - 1) & 255), src.subarray(from, from + n));
        enc.at = from + n;
        reset = true;
      }
      fresh = false;
    }
    out.push(new Uint8Array(1));
    const size = out.reduce((a, b) => a + b.length, 0), sum = new Crc64();
    sum.update(src);
    out.push(new Uint8Array(-size & 3), sum.digest());
    this.index.push(size + 8, src.length);
    return joinBytes(out);
  }
  finish(): Uint8Array {
    const out: Uint8Array[] = [this.header()];
    if (this.size > 0) out.push(this.block(joinBytes(this.pending, this.size)));
    const idx: number[] = [0];
    for (let v of [this.index.length / 2, ...this.index]) { while (v >= 128) { idx.push((v % 128) | 128); v = Math.floor(v / 128); } idx.push(v); }
    while (idx.length & 3) idx.push(0);
    const tail = new Uint8Array(idx.length + 16), v = new DataView(tail.buffer), n = idx.length;
    tail.set(idx);
    v.setUint32(n, crc32(tail.subarray(0, n)), true);
    v.setUint32(n + 8, n / 4, true);
    tail[n + 13] = 4;
    v.setUint32(n + 4, crc32(tail.subarray(n + 8, n + 14)), true);
    tail.set([0x59, 0x5a], n + 14);
    out.push(tail);
    return joinBytes(out);
  }
}
export function xz(src: Uint8Array): Uint8Array {
  const e = new XzEncoder();
  return joinBytes([e.write(src), e.finish()]);
}
