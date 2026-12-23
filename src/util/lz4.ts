/* LZ4 block format (https://github.com/lz4/lz4/blob/dev/doc/lz4_Block_format.md) and Hadoop's framing of it. */
import { DataFusionError } from './errors.ts';

const bad = (m: string): DataFusionError => new DataFusionError('PARQUET', `External: lz4: ${m}`);

/** Decompresses one block into `out` starting at `at`. Returns the number of bytes written. */
export function lz4DecompressInto(src: Uint8Array, out: Uint8Array, at = 0, limit = out.length): number {
  const end = src.length;
  let ip = 0, op = at;
  while (ip < end) {
    const token = src[ip++]!;
    let len = token >> 4;
    if (len === 15) { let b = 255; while (b === 255) { if (ip >= end) throw bad('truncated input'); b = src[ip++]!; len += b; } }
    if (ip + len > end || op + len > limit) throw bad('literal is out of bounds');
    if (len <= 48) for (let i = 0; i < len; i++) out[op + i] = src[ip + i]!;
    else out.set(src.subarray(ip, ip + len), op);
    ip += len;
    op += len;
    if (ip >= end) break;
    if (ip + 2 > end) throw bad('truncated input');
    const off = src[ip]! | (src[ip + 1]! << 8);
    ip += 2;
    len = token & 15;
    if (len === 15) { let b = 255; while (b === 255) { if (ip >= end) throw bad('truncated input'); b = src[ip++]!; len += b; } }
    len += 4;
    if (off === 0 || off > op - at || op + len > limit) throw bad('match is out of bounds');
    if (off >= len && len > 64) { out.copyWithin(op, op - off, op - off + len); op += len; }
    else for (let i = op - off, e = i + len; i < e; i++) out[op++] = out[i]!;
  }
  return op - at;
}

const HASH_BITS = 14;
export const lz4MaxLength = (n: number): number => n + Math.floor(n / 255) + 16;

function emit(src: Uint8Array, lit: number, nlit: number, out: Uint8Array, op: number, off: number, len: number): number {
  const m = len - 4;
  out[op++] = (Math.min(nlit, 15) << 4) | (off === 0 ? 0 : Math.min(m, 15));
  if (nlit >= 15) { let r = nlit - 15; while (r >= 255) { out[op++] = 255; r -= 255; } out[op++] = r; }
  if (nlit <= 48) for (let i = 0; i < nlit; i++) out[op + i] = src[lit + i]!;
  else out.set(src.subarray(lit, lit + nlit), op);
  op += nlit;
  if (off === 0) return op;
  out[op++] = off & 255;
  out[op++] = off >> 8;
  if (m >= 15) { let r = m - 15; while (r >= 255) { out[op++] = 255; r -= 255; } out[op++] = r; }
  return op;
}

export function lz4Compress(src: Uint8Array): Uint8Array {
  const n = src.length;
  const out = new Uint8Array(lz4MaxLength(n));
  const table = new Int32Array(1 << HASH_BITS).fill(-1);
  // The format wants the last match to start 12 bytes, and end 5 bytes, before the end.
  const limit = n - 12, matchEnd = n - 5;
  let ip = 0, lit = 0, op = 0, skip = 64;
  while (ip < limit) {
    const x = src[ip]! | (src[ip + 1]! << 8) | (src[ip + 2]! << 16) | (src[ip + 3]! << 24);
    const h = Math.imul(x, 0x9e3779b1) >>> (32 - HASH_BITS);
    const c = table[h]!;
    table[h] = ip;
    if (c < 0 || ip - c > 65535 || src[c]! !== (x & 255) || src[c + 1]! !== ((x >>> 8) & 255) || src[c + 2]! !== ((x >>> 16) & 255) || src[c + 3]! !== (x >>> 24)) { ip += skip++ >> 6; continue; }
    skip = 64;
    let len = 4;
    while (ip + len < matchEnd && src[c + len] === src[ip + len]) len++;
    op = emit(src, lit, ip - lit, out, op, ip - c, len);
    ip += len;
    lit = ip;
  }
  op = emit(src, lit, n - lit, out, op, 0, 0);
  return out.subarray(0, op);
}

/** Hadoop's `Lz4Codec` framing: repeated [size, compressed size] (big endian) and block. False when the input is not framed like that. */
export function lz4HadoopDecompressInto(src: Uint8Array, out: Uint8Array): boolean {
  let ip = 0, op = 0;
  const u32 = (p: number): number => ((src[p]! << 24) | (src[p + 1]! << 16) | (src[p + 2]! << 8) | src[p + 3]!) >>> 0;
  while (src.length - ip >= 8) {
    const size = u32(ip), csize = u32(ip + 4);
    ip += 8;
    if (csize > src.length - ip || size > out.length - op) return false;
    try { if (lz4DecompressInto(src.subarray(ip, ip + csize), out, op, op + size) !== size) return false; } catch { return false; }
    ip += csize;
    op += size;
  }
  return ip === src.length && op === out.length;
}
export function lz4HadoopCompress(src: Uint8Array): Uint8Array {
  const body = lz4Compress(src), out = new Uint8Array(body.length + 8), v = new DataView(out.buffer);
  v.setUint32(0, src.length);
  v.setUint32(4, body.length);
  out.set(body, 8);
  return out;
}
