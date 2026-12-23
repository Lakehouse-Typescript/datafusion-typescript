/* Whole file compression of text formats, chosen by name or file extension. */
import { Readable, pipeline, type Transform } from 'node:stream';
import { constants, createGunzip, createGzip, createZstdCompress, createZstdDecompress } from 'node:zlib';
import { DataFusionError, notImpl } from '../util/errors.ts';
import { Bzip2Encoder, bunzip2 } from '../util/bzip2.ts';
import type { Chunks } from '../util/bytequeue.ts';
import { XzEncoder, unxz } from '../util/xz.ts';
import type { ByteSink, ByteSource } from './source.ts';

/** How a whole file is compressed. */
export type Compression = 'uncompressed' | 'gzip' | 'bzip2' | 'xz' | 'zstd';

/** Parses the value of a `compression` option. */
export function parseCompression(name: string): Compression {
  switch (name.toUpperCase()) {
    case 'GZIP': case 'GZ': return 'gzip';
    case 'BZIP2': case 'BZ2': return 'bzip2';
    case 'XZ': return 'xz';
    case 'ZST': case 'ZSTD': return 'zstd';
    case '': case 'UNCOMPRESSED': return 'uncompressed';
    default: throw notImpl(`Unknown FileCompressionType: ${name}`);
  }
}
const EXTENSION: Record<Compression, string> = { uncompressed: '', gzip: '.gz', bzip2: '.bz2', xz: '.xz', zstd: '.zst' };
export const compressionExtension = (c: Compression): string => EXTENSION[c];
/** The compression a file name's extension stands for. */
export function compressionOfPath(path: string): Compression {
  for (const [c, ext] of Object.entries(EXTENSION) as [Compression, string][]) if (ext !== '' && path.toLowerCase().endsWith(ext)) return c;
  return 'uncompressed';
}

const wrap = (kind: Compression, e: unknown): DataFusionError => (e instanceof DataFusionError ? e : new DataFusionError('IO', `${kind}: ${(e as Error).message}`, { cause: e }));
const CHUNK = 1 << 18;

async function* through(chunks: Chunks, t: Transform, kind: Compression): AsyncGenerator<Uint8Array> {
  // Errors of either side end the iteration below, so the callback has nothing to do.
  pipeline(Readable.from(chunks, { objectMode: true }), t, () => undefined);
  try { for await (const c of t) yield c as Uint8Array; } catch (e) { throw wrap(kind, e); }
}

/** Passes zstd frames on and fails when the last one is incomplete, which zlib does not report. */
async function* wholeFrames(chunks: Chunks): AsyncGenerator<Uint8Array> {
  let skip = 0, want = 5, inFrame = false, checksum = 0, h: number[] = [];
  for await (const c of chunks) {
    for (let p = 0; p < c.length;) {
      if (skip > 0) { const k = Math.min(skip, c.length - p); skip -= k; p += k; continue; }
      h.push(c[p++]!);
      if (h.length < want) continue;
      if (inFrame) {
        const word = h[0]! | (h[1]! << 8) | (h[2]! << 16), last = (word & 1) === 1;
        skip = (((word >> 1) & 3) === 1 ? 1 : word >> 3) + (last ? checksum : 0);
        if (last) { inFrame = false; want = 5; }
      } else if ((h[0]! & 0xf0) === 0x50 && h[1] === 0x2a && h[2] === 0x4d && h[3] === 0x18) {
        if (want === 5) { want = 8; continue; }
        skip = h[4]! + h[5]! * 256 + h[6]! * 65536 + h[7]! * 16777216;
        want = 5;
      } else {
        const d = h[4]!, single = (d >> 5) & 1;
        skip = 1 - single + [0, 1, 2, 4][d & 3]! + [single, 2, 4, 8][d >> 6]!;
        checksum = d & 4;
        inFrame = true;
        want = 3;
      }
      h = [];
    }
    yield c;
  }
  if (inFrame || skip > 0 || h.length > 0) throw new DataFusionError('IO', 'zstd: unexpected end of input');
}

/** Decompresses a stream. Files made of several concatenated streams are read to the end. */
export function decompress(chunks: Chunks, kind: Compression): AsyncIterable<Uint8Array> {
  switch (kind) {
    case 'uncompressed': return Symbol.asyncIterator in chunks ? chunks : Readable.from(chunks, { objectMode: true });
    case 'gzip': return through(chunks, createGunzip({ chunkSize: CHUNK }), kind);
    case 'zstd': return through(wholeFrames(chunks), createZstdDecompress({ chunkSize: CHUNK }), kind);
    case 'bzip2': return bunzip2(chunks);
    case 'xz': return unxz(chunks);
  }
}

interface Encoder { write(chunk: Uint8Array): Promise<Uint8Array[]> | Uint8Array[]; finish(): Promise<Uint8Array[]> | Uint8Array[] }
class ZlibEncoder implements Encoder {
  private out: Uint8Array[] = [];
  private readonly t: Transform;
  constructor(t: Transform) { this.t = t; t.on('data', (c: Uint8Array) => { this.out.push(c); }); }
  private take(): Uint8Array[] { const o = this.out; this.out = []; return o; }
  write(chunk: Uint8Array): Promise<Uint8Array[]> {
    return new Promise((resolve, reject) => { this.t.write(chunk, (e) => { if (e) reject(e); else resolve(this.take()); }); });
  }
  finish(): Promise<Uint8Array[]> {
    return new Promise((resolve, reject) => { this.t.once('error', reject); this.t.once('end', () => { resolve(this.take()); }); this.t.end(); });
  }
}
function encoder(kind: Compression, level: number | undefined): Encoder {
  const check = (lo: number, hi: number): void => { if (level !== undefined && !(level >= lo && level <= hi)) throw new DataFusionError('IO', `${kind}: compression level ${level} is not between ${lo} and ${hi}`); };
  switch (kind) {
    case 'gzip': check(0, 9); return new ZlibEncoder(createGzip({ chunkSize: CHUNK, ...(level === undefined ? {} : { level }) }));
    case 'zstd': check(1, 22); return new ZlibEncoder(createZstdCompress({ chunkSize: CHUNK, params: { [constants.ZSTD_c_compressionLevel]: level ?? 3 } }));
    case 'bzip2': { check(1, 9); const e = new Bzip2Encoder(level ?? 6); return { write: (c) => [e.write(c)], finish: () => [e.finish()] }; }
    case 'xz': { check(0, 9); const e = new XzEncoder(); return { write: (c) => [e.write(c)], finish: () => [e.finish()] }; }
    case 'uncompressed': return { write: (c) => [c], finish: () => [] };
  }
}

/** Compresses pieces of bytes as one file. */
export async function* compress(chunks: Chunks, kind: Compression, level?: number): AsyncGenerator<Uint8Array> {
  const e = encoder(kind, level);
  for await (const c of chunks) for (const x of await e.write(c)) if (x.length > 0) yield x;
  for (const x of await e.finish()) if (x.length > 0) yield x;
}
/** A sink that compresses what it is given. Closing it closes `sink`. */
export function compressedSink(sink: ByteSink, kind: Compression, level?: number): ByteSink {
  if (kind === 'uncompressed') return sink;
  const e = encoder(kind, level);
  const pass = async (out: Uint8Array[]): Promise<void> => { for (const x of out) if (x.length > 0) await sink.write(x); };
  return { write: async (c) => { await pass(await e.write(c)); }, close: async () => { try { await pass(await e.finish()); } finally { await sink.close?.(); } }, abort: async () => { await sink.abort?.(); } };
}

/** Reads a source, or a range of it, from start to end. */
export async function* sourceChunks(source: ByteSource, chunkSize = 1 << 20, from = 0, to = source.size): AsyncGenerator<Uint8Array> {
  for (let at = from; at < to; at += chunkSize) yield await source.read(at, Math.min(chunkSize, to - at));
}
