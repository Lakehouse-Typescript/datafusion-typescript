/* LZ4 frame format (https://github.com/lz4/lz4/blob/dev/doc/lz4_Frame_format.md). */
import { DataFusionError } from './errors.ts';
import { lz4Compress, lz4DecompressInto } from './lz4.ts';
import { joinBytes } from './bytequeue.ts';
import { xxhash32 } from './xxhash.ts';

const bad = (m: string): DataFusionError => new DataFusionError('IO', `lz4: ${m}`);
const le32 = (b: Uint8Array, p: number): number => (b[p]! | (b[p + 1]! << 8) | (b[p + 2]! << 16) | (b[p + 3]! << 24)) >>> 0;
const MAGIC = 0x184d2204;

/** Decompresses all frames of `src` into a buffer of exactly `size` bytes. */
export function lz4FrameDecompress(src: Uint8Array, size: number): Uint8Array {
  // One input byte makes at most 255 output bytes.
  if (size > src.length * 255) throw bad(`cannot decompress ${src.length} bytes to ${size}`);
  const out = new Uint8Array(size);
  let p = 0, o = 0;
  const need = (n: number): void => { if (p + n > src.length) throw bad('unexpected end of input'); };
  while (p < src.length) {
    need(7);
    const magic = le32(src, p);
    if ((magic & 0xfffffff0) === 0x184d2a50) { const n = le32(src, p + 4); p += 8; need(n); p += n; continue; }
    if (magic !== MAGIC) throw bad('not an LZ4 frame');
    const flags = src[p + 4]!, head = p + 4;
    if (flags >> 6 !== 1) throw bad('unknown version');
    p += 6 + (flags & 8 ? 8 : 0) + (flags & 1 ? 4 : 0);
    need(1);
    if (src[p] !== ((xxhash32(src.subarray(head, p)) >>> 8) & 255)) throw bad('header checksum does not match');
    p++;
    const start = o, linked = (flags & 0x20) === 0;
    for (;;) {
      need(4);
      const word = le32(src, p), n = word & 0x7fffffff;
      p += 4;
      if (word === 0) break;
      need(n);
      const body = src.subarray(p, p + n);
      if (word > 0x7fffffff) { if (o + n > size) throw bad('output is too long'); out.set(body, o); o += n; }
      else if (linked) o += linkedBlock(body, out, start, o);
      else o += lz4DecompressInto(body, out, o);
      p += n;
      if (flags & 0x10) { need(4); if (le32(src, p) !== xxhash32(body)) throw bad('block checksum does not match'); p += 4; }
    }
    if (flags & 4) { need(4); if (le32(src, p) !== xxhash32(out.subarray(start, o))) throw bad('checksum does not match'); p += 4; }
  }
  if (o !== size) throw bad(`expected ${size} bytes but got ${o}`);
  return out;
}
/** Decodes a block that may refer to earlier blocks, back to `start`. */
function linkedBlock(src: Uint8Array, out: Uint8Array, start: number, at: number): number {
  const end = src.length;
  let p = 0, o = at;
  const length = (n: number): number => { if (n === 15) for (let b = 255; b === 255; n += b) { if (p >= end) throw bad('corrupt block'); b = src[p++]!; } return n; };
  while (p < end) {
    const token = src[p++]!, lit = length(token >> 4);
    if (p + lit > end || o + lit > out.length) throw bad('corrupt block');
    out.set(src.subarray(p, p + lit), o);
    p += lit;
    o += lit;
    if (p >= end) break;
    const off = src[p]! | ((src[p + 1] ?? 0) << 8);
    p += 2;
    const len = length(token & 15) + 4;
    if (off === 0 || off > o - start || o + len > out.length) throw bad('corrupt block');
    for (let i = o - off, e = i + len; i < e; i++) out[o++] = out[i]!;
  }
  return o - at;
}

const BLOCK = 1 << 22;
export function lz4FrameCompress(src: Uint8Array): Uint8Array {
  // Independent blocks of up to 4 MiB with the content size, no checksums.
  const head = new Uint8Array(15), v = new DataView(head.buffer), parts: Uint8Array[] = [head];
  v.setUint32(0, MAGIC, true);
  head[4] = 0x68;
  head[5] = 0x70;
  v.setUint32(6, src.length >>> 0, true);
  v.setUint32(10, Math.floor(src.length / 2 ** 32), true);
  head[14] = (xxhash32(head.subarray(4, 14)) >>> 8) & 255;
  for (let at = 0; at < src.length; at += BLOCK) {
    const raw = src.subarray(at, at + BLOCK), c = lz4Compress(raw), stored = c.length >= raw.length, body = stored ? raw : c;
    const n = new Uint8Array(4);
    new DataView(n.buffer).setUint32(0, (body.length | (stored ? 0x80000000 : 0)) >>> 0, true);
    parts.push(n, body);
  }
  parts.push(new Uint8Array(4));
  return joinBytes(parts);
}
