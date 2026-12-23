/* Compression of Parquet pages. */
import zlib from 'node:zlib';
import { lz4Compress, lz4DecompressInto, lz4HadoopCompress, lz4HadoopDecompressInto } from '../../util/lz4.ts';
import { snappyCompress, snappyDecompressInto } from '../../util/snappy.ts';
import { nyiErr, parquetErr, type Codec } from './format.ts';

const wrongSize = (want: number, got: number | string) => parquetErr(`Actual decompressed size doesn't match the expected one (${got} vs ${want})`);
const failed = (codec: Codec, e: unknown) => parquetErr(`External: ${codec.toLowerCase()}: ${(e as Error).message}`);
/** Fails before allocating when the format cannot compress `size` bytes this well. */
export function plausible(size: number, compressed: number, ratio: number): void {
  if (size > (compressed + 1) * ratio) throw parquetErr(`${compressed} compressed bytes cannot hold ${size} bytes`);
}
// One byte of room to spare tells the codec apart that is done from one that has more to give.
const options = (size: number, compressed: number): { chunkSize: number; maxOutputLength: number } => ({ chunkSize: Math.max(64, Math.min(size, Math.max(1 << 16, compressed * 64)) + 1), maxOutputLength: size + 1 });
const sized = (out: Uint8Array, size: number): Uint8Array => { if (out.length !== size) throw wrongSize(size, out.length); return out; };
const tooLarge = (e: unknown): boolean => (e as { code?: string }).code === 'ERR_BUFFER_TOO_LARGE';

/** Decompresses a page to exactly `size` bytes. */
export function decompress(codec: Codec, src: Uint8Array, size: number): Uint8Array {
  if (codec === 'UNCOMPRESSED') return sized(src, size);
  // An empty page may be stored without a single compressed byte.
  if (size === 0) return new Uint8Array(0);
  switch (codec) {
    case 'SNAPPY': { plausible(size, src.length, 22); const out = Buffer.allocUnsafeSlow(size); snappyDecompressInto(src, out); return out; }
    case 'LZ4_RAW': { plausible(size, src.length, 256); const out = Buffer.allocUnsafeSlow(size), n = lz4DecompressInto(src, out); return n === size ? out : sized(out.subarray(0, n), size); }
    case 'LZ4': {
      plausible(size, src.length, 256);
      const out = Buffer.allocUnsafeSlow(size);
      // Hadoop frames come first; some writers used the LZ4 frame format or bare blocks under the same name.
      if (lz4HadoopDecompressInto(src, out)) return out;
      const n = lz4Frame(src, out) ?? lz4DecompressInto(src, out);
      return sized(out.subarray(0, n), size);
    }
    case 'GZIP': case 'BROTLI': case 'ZSTD': {
      const o = options(size, src.length);
      let out: Uint8Array;
      try { out = codec === 'GZIP' ? zlib.unzipSync(src, o) : codec === 'BROTLI' ? zlib.brotliDecompressSync(src, o) : zlib.zstdDecompressSync(src, o); }
      catch (e) { throw tooLarge(e) ? wrongSize(size, `more than ${size}`) : failed(codec, e); }
      return sized(out, size);
    }
    case 'LZO': throw nyiErr('The codec type LZO is not supported yet');
  }
}
/** Whether `decompressAsync` runs on another thread, which pays off for all but small pages. */
export const threaded = (codec: Codec, compressed: number): boolean => compressed >= 8192 && (codec === 'ZSTD' || codec === 'GZIP' || codec === 'BROTLI');
/** Same as `decompress`, but on Node's thread pool, so several pages decompress at once. */
export function decompressAsync(codec: Codec, src: Uint8Array, size: number): Promise<Uint8Array> {
  return new Promise((resolve, reject) => {
    const done = (e: Error | null, out: Uint8Array): void => {
      if (e !== null) reject(tooLarge(e) ? wrongSize(size, `more than ${size}`) : failed(codec, e));
      else if (out.length !== size) reject(wrongSize(size, out.length));
      else resolve(out);
    };
    const o = options(size, src.length);
    if (codec === 'GZIP') zlib.unzip(src, o, done); else if (codec === 'BROTLI') zlib.brotliDecompress(src, o, done); else zlib.zstdDecompress(src, o, done);
  });
}

/** Reads the LZ4 frame format. Null when the input is not one. */
function lz4Frame(src: Uint8Array, out: Uint8Array): number | null {
  if (src.length < 7 || src[0] !== 0x04 || src[1] !== 0x22 || src[2] !== 0x4d || src[3] !== 0x18) return null;
  const flags = src[4]!;
  let p = 7 + (flags & 8 ? 8 : 0) + (flags & 1 ? 4 : 0), o = 0;
  while (p + 4 <= src.length) {
    const h = (src[p]! | (src[p + 1]! << 8) | (src[p + 2]! << 16) | (src[p + 3]! << 24)) >>> 0, n = h & 0x7fffffff;
    p += 4;
    if (n === 0) return o;
    if (p + n > src.length) return null;
    const block = src.subarray(p, p + n);
    if (h >>> 31) { if (o + n > out.length) return null; out.set(block, o); o += n; }
    else o += lz4DecompressInto(block, out, o);
    p += n + (flags & 16 ? 4 : 0);
  }
  return o;
}

/** A codec with its level, e.g. `{ codec: 'ZSTD', level: 3 }`. */
export interface Compression { readonly codec: Codec; readonly level: number }
const gzipOptions = (c: Compression) => ({ level: c.level });
const brotliOptions = (c: Compression, size: number) => ({ params: { [zlib.constants.BROTLI_PARAM_QUALITY]: c.level, [zlib.constants.BROTLI_PARAM_LGWIN]: 22, [zlib.constants.BROTLI_PARAM_SIZE_HINT]: size } });
const zstdOptions = (c: Compression) => ({ params: { [zlib.constants.ZSTD_c_compressionLevel]: c.level } });
export function compress(c: Compression, src: Uint8Array): Uint8Array {
  switch (c.codec) {
    case 'UNCOMPRESSED': return src;
    case 'SNAPPY': return snappyCompress(src);
    case 'LZ4_RAW': return lz4Compress(src);
    case 'LZ4': return lz4HadoopCompress(src);
    case 'GZIP': return zlib.gzipSync(src, gzipOptions(c));
    case 'BROTLI': return zlib.brotliCompressSync(src, brotliOptions(c, src.length));
    case 'ZSTD': return zlib.zstdCompressSync(src, zstdOptions(c));
    case 'LZO': throw nyiErr('The codec type LZO is not supported yet');
  }
}
/** Same as `compress`, but on Node's thread pool. Only for codecs and sizes for which `threaded` is true. */
export function compressAsync(c: Compression, src: Uint8Array): Promise<Uint8Array> {
  return new Promise((resolve, reject) => {
    const done = (e: Error | null, out: Uint8Array): void => { if (e !== null) reject(failed(c.codec, e)); else resolve(out); };
    if (c.codec === 'GZIP') zlib.gzip(src, gzipOptions(c), done); else if (c.codec === 'BROTLI') zlib.brotliCompress(src, brotliOptions(c, src.length), done); else zlib.zstdCompress(src, zstdOptions(c), done);
  });
}
