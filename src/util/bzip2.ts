/* bzip2 (de)compression. */
import { DataFusionError } from './errors.ts';
import { ByteQueue, joinBytes, type Chunks } from './bytequeue.ts';

const bad = (m: string): DataFusionError => new DataFusionError('IO', `bzip2: ${m}`);
const CRC = new Int32Array(256);
for (let i = 0; i < 256; i++) { let c = i << 24; for (let k = 0; k < 8; k++) c = c < 0 ? (c << 1) ^ 0x04c11db7 : c << 1; CRC[i] = c; }

/** Thrown when a block needs more input than there is. */
const SHORT = Symbol('short');
const BLOCK = 0x314159265359, FINAL = 0x177245385090;

class BitReader {
  readonly b: Uint8Array;
  p: number;
  readonly end: number;
  acc = 0;
  n = 0;
  constructor(b: Uint8Array, p: number, end: number, skip: number) { this.b = b; this.p = p; this.end = end; if (skip > 0) this.bits(skip); }
  bits(k: number): number {
    if (k > 24) return this.bits(k - 24) * 0x1000000 + this.bits(24);
    while (this.n < k) { if (this.p >= this.end) throw SHORT; this.acc = (this.acc << 8) | this.b[this.p++]!; this.n += 8; }
    this.n -= k;
    const v = (this.acc >>> this.n) & ((1 << k) - 1);
    this.acc &= (1 << this.n) - 1;
    return v;
  }
}

/** Decodes the block after its magic number. */
function decodeBlock(r: BitReader, max: number, tt: Uint32Array): { out: Uint8Array; crc: number } {
  const wantCrc = r.bits(32) | 0;
  if (r.bits(1) === 1) throw bad('randomised blocks are not supported');
  const origin = r.bits(24);
  const used = r.bits(16), symbols: number[] = [];
  for (let i = 0; i < 16; i++) if (used & (0x8000 >> i)) { const m = r.bits(16); for (let j = 0; j < 16; j++) if (m & (0x8000 >> j)) symbols.push(i * 16 + j); }
  if (symbols.length === 0) throw bad('block has no symbols');
  const alpha = symbols.length + 2, groups = r.bits(3), nsel = r.bits(15);
  if (groups < 2 || groups > 6 || nsel === 0) throw bad('bad table count');
  const mtf = [0, 1, 2, 3, 4, 5], selectors = new Uint8Array(nsel);
  for (let i = 0; i < nsel; i++) {
    let j = 0;
    while (r.bits(1) === 1) if (++j >= groups) throw bad('bad selector');
    const g = mtf[j]!;
    mtf.splice(j, 1);
    mtf.unshift(g);
    selectors[i] = g;
  }
  // Canonical Huffman decoding: codes of length l are smaller than limit[l].
  const tables: { limit: Int32Array; base: Int32Array; perm: Uint16Array }[] = [];
  for (let g = 0; g < groups; g++) {
    const lens = new Uint8Array(alpha);
    let l = r.bits(5);
    for (let i = 0; i < alpha; i++) {
      for (;;) { if (l < 1 || l > 20) throw bad('bad code length'); if (r.bits(1) === 0) break; l += r.bits(1) === 0 ? 1 : -1; }
      lens[i] = l;
    }
    const limit = new Int32Array(22), base = new Int32Array(22), perm = new Uint16Array(alpha);
    let code = 0, at = 0;
    for (let len = 1; len <= 20; len++) {
      base[len] = at - code;
      for (let i = 0; i < alpha; i++) if (lens[i] === len) { perm[at++] = i; code++; }
      limit[len] = code;
      code <<= 1;
    }
    tables.push({ limit, base, perm });
  }
  const list = Uint8Array.from(symbols), eob = alpha - 1, counts = new Int32Array(257);
  let n = 0, run = 0, runBit = 1, sel = 0;
  const { b, end } = r;
  let { p, acc, n: have } = r;
  decode: for (;;) {
    if (sel >= nsel) throw bad('too many symbols');
    const { limit, base, perm } = tables[selectors[sel++]!]!;
    for (let k = 0; k < 50; k++) {
      let len = 0, code = 0, sym = 0;
      for (;;) {
        if (have === 0) { if (p >= end) throw SHORT; acc = b[p++]!; have = 8; }
        code = (code << 1) | ((acc >> --have) & 1);
        if (++len > 20) throw bad('bad code');
        if (code < limit[len]!) { sym = perm[base[len]! + code]!; break; }
      }
      if (sym <= 1) {
        run += runBit << sym;
        runBit <<= 1;
        if (run > max) throw bad('block is too long');
        continue;
      }
      if (run > 0) {
        if (n + run > max) throw bad('block is too long');
        const c = list[0]!;
        counts[c + 1]! += run;
        tt.fill(c, n, n + run);
        n += run;
        run = 0;
        runBit = 1;
      }
      if (sym === eob) break decode;
      if (n >= max) throw bad('block is too long');
      const i = sym - 1, c = list[i]!;
      if (i < 16) for (let q = i; q > 0; q--) list[q] = list[q - 1]!; else list.copyWithin(1, 0, i);
      list[0] = c;
      counts[c + 1]!++;
      tt[n++] = c;
    }
  }
  r.p = p;
  r.acc = have === 0 ? 0 : acc & ((1 << have) - 1);
  r.n = have;
  if (origin >= n) throw bad('bad origin');
  for (let i = 0; i < 256; i++) counts[i + 1]! += counts[i]!;
  for (let i = 0; i < n; i++) { const c = tt[i]! & 255; tt[counts[c]!++]! |= i << 8; }
  // The first run length encoding: four equal bytes are followed by a repeat count.
  let out = new Uint8Array(n + (n >> 3) + 260), o = 0, crc = -1, prev = -1, same = 0, t = tt[origin]! >>> 8;
  for (let i = 0; i < n; i++) {
    const e = tt[t]!, c = e & 255;
    t = e >>> 8;
    if (o + 256 > out.length) { const x = new Uint8Array(out.length * 2); x.set(out); out = x; }
    if (same === 4) {
      for (let k = 0; k < c; k++) { out[o++] = prev; crc = (crc << 8) ^ CRC[(crc >>> 24) ^ prev]!; }
      same = 0;
      prev = -1;
      continue;
    }
    same = c === prev ? same + 1 : 1;
    prev = c;
    out[o++] = c;
    crc = (crc << 8) ^ CRC[(crc >>> 24) ^ c]!;
  }
  if (~crc !== wantCrc) throw bad('checksum does not match');
  return { out: out.subarray(0, o), crc: wantCrc };
}

/** Decompresses one or more concatenated streams. */
export async function* bunzip2(chunks: Chunks): AsyncGenerator<Uint8Array> {
  const q = new ByteQueue(chunks);
  let first = true, want = 1 << 20;
  let tt = new Uint32Array(0);
  while (await q.need(1)) {
    if (!(await q.need(4)) || q.buf[q.pos] !== 0x42 || q.buf[q.pos + 1] !== 0x5a || q.buf[q.pos + 2] !== 0x68) throw bad(first ? 'not a bzip2 stream' : 'garbage after the stream');
    const level = q.buf[q.pos + 3]! - 48;
    if (level < 1 || level > 9) throw bad('bad block size');
    first = false;
    q.pos += 4;
    const max = level * 100000;
    if (tt.length < max) tt = new Uint32Array(max);
    let crc = 0, skip = 0;
    for (;;) {
      // Blocks are not aligned to bytes and have no length, so decode once enough input for a whole block is there.
      await q.need(want);
      const r = new BitReader(q.buf, q.pos, q.end, skip);
      let block: { out: Uint8Array; crc: number } | null = null;
      try {
        const magic = r.bits(48);
        if (magic === FINAL) { if ((r.bits(32) | 0) !== crc) throw bad('checksum does not match'); }
        else if (magic === BLOCK) block = decodeBlock(r, max, tt);
        else throw bad('bad block header');
      } catch (e) {
        if (e !== SHORT) throw e;
        if (q.done) throw bad('unexpected end of input');
        want *= 2;
        continue;
      }
      skip = r.n === 0 ? 0 : 8 - r.n;
      q.pos = r.n === 0 ? r.p : r.p - 1;
      if (block === null) { if (skip > 0) q.pos++; break; }
      crc = ((crc << 1) | (crc >>> 31)) ^ block.crc;
      if (block.out.length > 0) yield block.out;
    }
  }
  if (first) throw bad('unexpected end of input');
}

class BitWriter {
  out = new Uint8Array(1 << 16);
  o = 0;
  acc = 0;
  n = 0;
  put(v: number, k: number): void {
    if (k > 16) { this.put(Math.floor(v / 65536) & (2 ** (k - 16) - 1), k - 16); k = 16; v = (v % 65536 + 65536) % 65536; }
    this.acc = (this.acc << k) | v;
    this.n += k;
    if (this.o + 4 > this.out.length) { const x = new Uint8Array(this.out.length * 2); x.set(this.out); this.out = x; }
    while (this.n >= 8) { this.n -= 8; this.out[this.o++] = this.acc >>> this.n; }
    this.acc &= (1 << this.n) - 1;
  }
  flush(): Uint8Array { const r = this.out.slice(0, this.o); this.o = 0; return r; }
}

/** Order of the rotations of `s`, by prefix doubling. */
function sortRotations(s: Uint8Array): Int32Array {
  const n = s.length, sa = new Int32Array(n), rank = new Int32Array(n), next = new Int32Array(n);
  const start = new Int32Array(65537);
  const key = (i: number): number => (s[i]! << 8) | s[i + 1 === n ? 0 : i + 1]!;
  for (let i = 0; i < n; i++) start[key(i) + 1]!++;
  for (let i = 0; i < 65536; i++) start[i + 1]! += start[i]!;
  const at = start.slice();
  for (let i = 0; i < n; i++) sa[at[key(i)]!++] = i;
  // A rank is the position of the first rotation of its group.
  for (let i = 0; i < n; i++) rank[i] = start[key(i)]!;
  const keys = new Float64Array(n);
  // Groups still to sort, as pairs of start and end.
  let todo: number[] = [];
  for (let k = 0; k < 65536; k++) if (start[k + 1]! - start[k]! > 1) todo.push(start[k]!, start[k + 1]!);
  const M = 1 << 20;
  for (let h = 2; todo.length > 0 && h < n * 2; h *= 2) {
    const again: number[] = [], changed: number[] = [];
    for (let g = 0; g < todo.length; g += 2) {
      const lo = todo[g]!, hi = todo[g + 1]!;
      for (let i = lo; i < hi; i++) { const x = sa[i]!; keys[i] = rank[(x + h) % n]! * M + x; }
      if (hi - lo > 24) keys.subarray(lo, hi).sort();
      else for (let i = lo + 1; i < hi; i++) { const x = keys[i]!; let j = i - 1; while (j >= lo && keys[j]! > x) { keys[j + 1] = keys[j]!; j--; } keys[j + 1] = x; }
      let from = lo, prev = -1;
      for (let i = lo; i < hi; i++) {
        const r = Math.floor(keys[i]! / M), x = keys[i]! % M;
        if (r !== prev) { if (i - from > 1) again.push(from, i); from = i; prev = r; }
        sa[i] = x;
        next[i] = from;
      }
      if (hi - from > 1) again.push(from, hi);
      changed.push(lo, hi);
    }
    for (let g = 0; g < changed.length; g += 2) for (let i = changed[g]!; i < changed[g + 1]!; i++) rank[sa[i]!] = next[i]!;
    todo = again;
  }
  return sa;
}

/** Code lengths of at most 17 bits. */
function codeLengths(freq: Int32Array): Uint8Array {
  const n = freq.length, lens = new Uint8Array(n);
  for (let scale = 0; ; scale++) {
    const w: number[] = [], parent: number[] = [];
    for (let i = 0; i < n; i++) { w.push(Math.max(1, freq[i]! >> scale)); parent.push(-1); }
    const leaves = w.map((_, i) => i).sort((a, b) => w[a]! - w[b]!), inner: number[] = [];
    let a = 0, b = 0;
    const pop = (): number => (b >= inner.length || (a < n && w[leaves[a]!]! <= w[inner[b]!]!) ? leaves[a++]! : inner[b++]!);
    for (let k = 1; k < n; k++) { const x = pop(), y = pop(), z = w.length; w.push(w[x]! + w[y]!); parent.push(-1); parent[x] = parent[y] = z; inner.push(z); }
    let max = 0;
    const depth = new Uint8Array(w.length);
    for (let i = w.length - 2; i >= 0; i--) { depth[i] = depth[parent[i]!]! + 1; if (i < n) { lens[i] = depth[i]!; max = Math.max(max, depth[i]!); } }
    if (max <= 17) return lens;
  }
}

function encodeBlock(w: BitWriter, s: Uint8Array, crc: number): void {
  const n = s.length, sa = sortRotations(s), used = new Uint8Array(256);
  for (let i = 0; i < n; i++) used[s[i]!] = 1;
  const list: number[] = [];
  for (let i = 0; i < 256; i++) if (used[i] === 1) list.push(i);
  const alpha = list.length + 2, eob = alpha - 1, syms = new Uint16Array(n + 2);
  let m = 0, run = 0, origin = 0;
  const flushRun = (): void => { while (run > 0) { syms[m++] = run & 1 ? 0 : 1; run = (run - 1) >> 1; } };
  for (let i = 0; i < n; i++) {
    const x = sa[i]!;
    if (x === 0) origin = i;
    const c = s[x === 0 ? n - 1 : x - 1]!;
    if (list[0] === c) { run++; continue; }
    flushRun();
    let j = 1;
    while (list[j] !== c) j++;
    for (let q = j; q > 0; q--) list[q] = list[q - 1]!;
    list[0] = c;
    syms[m++] = j + 1;
  }
  flushRun();
  syms[m++] = eob;
  // Tables start out favouring one part of the alphabet each and improve in a few passes.
  const groups = m < 200 ? 2 : m < 600 ? 3 : m < 1200 ? 4 : m < 2400 ? 5 : 6, nsel = Math.ceil(m / 50), sel = new Uint8Array(nsel);
  let lens: Uint8Array[] = [];
  const total = new Int32Array(alpha);
  for (let i = 0; i < m; i++) total[syms[i]!]!++;
  for (let g = 0, s0 = 0, left = m; g < groups; g++) {
    let e = s0, got = 0;
    const goal = left / (groups - g);
    while (e < alpha && (got < goal || e === s0)) got += total[e++]!;
    lens.push(Uint8Array.from({ length: alpha }, (_, i) => (i >= s0 && i < e ? 0 : 15)));
    left -= got;
    s0 = Math.min(e, alpha - 1);
  }
  for (let pass = 0; pass < 4; pass++) {
    const freq = lens.map(() => new Int32Array(alpha));
    for (let k = 0; k < nsel; k++) {
      const lo = k * 50, hi = Math.min(m, lo + 50);
      let best = 0, cost = Infinity;
      for (let g = 0; g < groups; g++) { let c = 0; const l = lens[g]!; for (let i = lo; i < hi; i++) c += l[syms[i]!]!; if (c < cost) { cost = c; best = g; } }
      sel[k] = best;
      const f = freq[best]!;
      for (let i = lo; i < hi; i++) f[syms[i]!]!++;
    }
    lens = freq.map(codeLengths);
  }
  w.put(BLOCK, 48);
  w.put(crc >>> 0, 32);
  w.put(0, 1);
  w.put(origin, 24);
  let rows = 0;
  for (let i = 0; i < 256; i++) if (used[i] === 1) rows |= 0x8000 >> (i >> 4);
  w.put(rows, 16);
  for (let i = 0; i < 16; i++) if (rows & (0x8000 >> i)) { let x = 0; for (let j = 0; j < 16; j++) if (used[i * 16 + j] === 1) x |= 0x8000 >> j; w.put(x, 16); }
  w.put(groups, 3);
  w.put(nsel, 15);
  const mtf = [0, 1, 2, 3, 4, 5];
  for (const g of sel) { const j = mtf.indexOf(g); mtf.splice(j, 1); mtf.unshift(g); for (let k = 0; k < j; k++) w.put(1, 1); w.put(0, 1); }
  const codes = lens.map((l) => {
    const c = new Int32Array(alpha);
    for (let len = 1, code = 0; len <= 17; len++, code <<= 1) for (let i = 0; i < alpha; i++) if (l[i] === len) c[i] = code++;
    let cur = l[0]!;
    w.put(cur, 5);
    for (let i = 0; i < alpha; i++) { while (cur !== l[i]) { w.put(cur < l[i]! ? 2 : 3, 2); cur += cur < l[i]! ? 1 : -1; } w.put(0, 1); }
    return c;
  });
  for (let i = 0; i < m; i++) { const g = sel[Math.floor(i / 50)]!, x = syms[i]!; w.put(codes[g]![x]!, lens[g]![x]!); }
}

export class Bzip2Encoder {
  private readonly w = new BitWriter();
  private readonly max: number;
  private readonly block: Uint8Array;
  private n = 0;
  private blockCrc = -1;
  private crc = 0;
  private prev = -1;
  private same = 0;
  constructor(level = 9) {
    this.max = level * 100000 - 19;
    this.block = new Uint8Array(level * 100000);
    this.w.put(0x425a68, 24);
    this.w.put(48 + level, 8);
  }
  write(src: Uint8Array): Uint8Array {
    for (let i = 0; i < src.length; i++) {
      const c = src[i]!;
      if (c === this.prev && this.same < 255) this.same++;
      else { this.endRun(); if (this.n >= this.max) this.endBlock(); this.prev = c; this.same = 1; }
      this.blockCrc = (this.blockCrc << 8) ^ CRC[(this.blockCrc >>> 24) ^ c]!;
    }
    return this.w.flush();
  }
  private endRun(): void {
    const { same, prev, block } = this;
    for (let k = 0; k < Math.min(same, 4); k++) block[this.n++] = prev;
    if (same >= 4) block[this.n++] = same - 4;
    this.same = 0;
  }
  private endBlock(): void {
    if (this.n === 0) return;
    const crc = ~this.blockCrc;
    encodeBlock(this.w, this.block.subarray(0, this.n), crc);
    this.crc = ((this.crc << 1) | (this.crc >>> 31)) ^ crc;
    this.n = 0;
    this.blockCrc = -1;
  }
  finish(): Uint8Array {
    this.endRun();
    this.endBlock();
    const { w } = this;
    w.put(FINAL, 48);
    w.put(this.crc >>> 0, 32);
    if (w.n > 0) w.put(0, 8 - w.n);
    return w.flush();
  }
}
export function bzip2(src: Uint8Array, level = 9): Uint8Array {
  const e = new Bzip2Encoder(level);
  return joinBytes([e.write(src), e.finish()]);
}
