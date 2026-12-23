/* Snappy raw format (https://github.com/google/snappy/blob/main/format_description.txt). */
import { DataFusionError } from './errors.ts';
import { align, kernels, SPARE } from './kernels.ts';

const bad = (m: string): DataFusionError => new DataFusionError('PARQUET', `External: snappy: ${m}`);

/** Length the input says it decompresses to, and where its data starts. */
function header(src: Uint8Array): [size: number, start: number] {
  let size = 0, shift = 1, p = 0;
  for (;;) {
    if (p >= src.length || p > 4) throw bad('corrupt input (invalid header)');
    const b = src[p++]!;
    size += (b & 127) * shift;
    if (b < 128) break;
    shift *= 128;
  }
  if (size > 0xffffffff) throw bad('corrupt input (invalid header)');
  return [size, p];
}
export const snappyLength = (src: Uint8Array): number => header(src)[0];

const checked = (src: Uint8Array, want: number): number => {
  const [size, start] = header(src);
  if (size !== want) throw bad(`corrupt input (expected ${want} bytes but the header says ${size})`);
  return start;
};
/**
 * Decompresses `src`, which must give `size` bytes, in the memory of the kernels. Returns where the result is until the next
 * use of that memory, or -1 if it does not fit. The result starts at a multiple of 16, after `before` free bytes and before
 * `after` of them.
 */
export function snappyInHeap(src: Uint8Array, size: number, before = 0, after = 0): number {
  const start = checked(src, size), at = align(src.length + SPARE + before);
  if (kernels === null || !kernels.room(at + size + SPARE + after)) return -1;
  kernels.heap.u8.set(src, 0);
  if (kernels.run.snappy(start, src.length, at, at + size) !== at + size) throw bad('corrupt input');
  return at;
}
/** Decompresses `src` into `out`, which must have exactly the right size. */
export function snappyDecompressInto(src: Uint8Array, out: Uint8Array): void {
  const at = snappyInHeap(src, out.length);
  if (at >= 0) out.set(kernels!.heap.u8.subarray(at, at + out.length)); else decompressSlowly(src, out);
}
/** The same without WebAssembly. */
export function decompressSlowly(src: Uint8Array, out: Uint8Array): void {
  const start = checked(src, out.length), size = out.length, end = src.length;
  let ip = start, op = 0;
  while (ip < end) {
    const tag = src[ip++]!;
    let len = 0, off = 0;
    switch (tag & 3) {
      case 0: {
        len = (tag >> 2) + 1;
        if (len > 60) {
          const n = len - 60;
          if (ip + n > end) throw bad('corrupt input (truncated literal)');
          len = 0;
          for (let i = n - 1; i >= 0; i--) len = len * 256 + src[ip + i]!;
          len++;
          ip += n;
        }
        if (ip + len > end || op + len > size) throw bad('corrupt input (literal out of range)');
        if (len <= 48) for (let i = 0; i < len; i++) out[op + i] = src[ip + i]!;
        else out.set(src.subarray(ip, ip + len), op);
        ip += len;
        op += len;
        continue;
      }
      case 1:
        if (ip >= end) throw bad('corrupt input (truncated copy)');
        len = ((tag >> 2) & 7) + 4;
        off = ((tag & 0xe0) << 3) | src[ip++]!;
        break;
      case 2:
        if (ip + 2 > end) throw bad('corrupt input (truncated copy)');
        len = (tag >> 2) + 1;
        off = src[ip]! | (src[ip + 1]! << 8);
        ip += 2;
        break;
      default:
        if (ip + 4 > end) throw bad('corrupt input (truncated copy)');
        len = (tag >> 2) + 1;
        off = (src[ip]! | (src[ip + 1]! << 8) | (src[ip + 2]! << 16) | (src[ip + 3]! << 24)) >>> 0;
        ip += 4;
    }
    if (off === 0 || off > op || op + len > size) throw bad('corrupt input (copy out of range)');
    for (let i = op - off, e = i + len; i < e; i++) out[op++] = out[i]!;
  }
  if (op !== size) throw bad(`corrupt input (expected ${size} bytes but got ${op})`);
}
export function snappyDecompress(src: Uint8Array): Uint8Array {
  const n = snappyLength(src);
  // A copy of 64 bytes takes 3 input bytes, so a larger ratio cannot be real.
  if (n > src.length * 32) throw bad('corrupt input (invalid header)');
  const out = new Uint8Array(n);
  snappyDecompressInto(src, out);
  return out;
}

const BLOCK = 65536, HASH_BITS = 14;
export const snappyMaxLength = (n: number): number => 32 + n + Math.floor(n / 6);

function literal(src: Uint8Array, ip: number, len: number, out: Uint8Array, op: number): number {
  if (len <= 60) {
    out[op++] = (len - 1) << 2;
    for (let i = 0; i < len; i++) out[op + i] = src[ip + i]!;
    return op + len;
  }
  if (len <= 256) { out[op++] = 60 << 2; out[op++] = len - 1; } else { out[op++] = 61 << 2; out[op++] = (len - 1) & 255; out[op++] = (len - 1) >> 8; }
  out.set(src.subarray(ip, ip + len), op);
  return op + len;
}

export function snappyCompress(src: Uint8Array): Uint8Array {
  const n = src.length;
  const out = new Uint8Array(snappyMaxLength(n));
  let op = 0;
  for (let v = n; ;) { if (v < 128) { out[op++] = v; break; } out[op++] = (v % 128) | 128; v = Math.floor(v / 128); }
  const table = new Uint16Array(1 << HASH_BITS);
  for (let base = 0; base < n; base += BLOCK) {
    const end = Math.min(base + BLOCK, n);
    if (base > 0) table.fill(0);
    let ip = base, lit = base;
    if (end - base >= 15) {
      const limit = end - 4;
      let skip = 32;
      ip++;
      while (ip <= limit) {
        const x = src[ip]! | (src[ip + 1]! << 8) | (src[ip + 2]! << 16) | (src[ip + 3]! << 24);
        const h = Math.imul(x, 0x1e35a7bd) >>> (32 - HASH_BITS);
        const c = base + table[h]!;
        table[h] = ip - base;
        if (c >= ip || src[c]! !== (x & 255) || src[c + 1]! !== ((x >>> 8) & 255) || src[c + 2]! !== ((x >>> 16) & 255) || src[c + 3]! !== (x >>> 24)) { ip += skip++ >> 5; continue; }
        skip = 32;
        if (ip > lit) op = literal(src, lit, ip - lit, out, op);
        const off = ip - c;
        let len = 4;
        while (ip + len < end && src[c + len] === src[ip + len]) len++;
        ip += len;
        while (len >= 68) { out[op++] = (63 << 2) | 2; out[op++] = off & 255; out[op++] = off >> 8; len -= 64; }
        if (len > 64) { out[op++] = (59 << 2) | 2; out[op++] = off & 255; out[op++] = off >> 8; len -= 60; }
        if (len < 12 && off < 2048) { out[op++] = ((off >> 8) << 5) | ((len - 4) << 2) | 1; out[op++] = off & 255; }
        else { out[op++] = ((len - 1) << 2) | 2; out[op++] = off & 255; out[op++] = off >> 8; }
        lit = ip;
        if (ip <= limit) {
          const y = src[ip - 1]! | (src[ip]! << 8) | (src[ip + 1]! << 16) | (src[ip + 2]! << 24);
          table[Math.imul(y, 0x1e35a7bd) >>> (32 - HASH_BITS)] = ip - 1 - base;
        }
      }
    }
    if (lit < end) op = literal(src, lit, end - lit, out, op);
  }
  return out.subarray(0, op);
}
