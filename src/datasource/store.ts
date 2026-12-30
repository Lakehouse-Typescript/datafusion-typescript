/* Where tables keep their files. */
import type { Dirent } from 'node:fs';
import { readdir, stat } from 'node:fs/promises';
import { DataFusionError } from '../util/errors.ts';
import { type ByteSink, type ByteSource, type RangeSource, FileSource, MemorySource, StagedFileSink, isStaged } from './source.ts';

/** A file. Paths are absolute, without the leading slash. */
export interface FileInfo { readonly path: string; readonly size: number; /** Last change, in milliseconds since the epoch. */ readonly modified: number }
/** Holds files: the local disk, or something that can be used like one. Implement it to read tables from elsewhere. */
export interface FileStore {
  /** What is known of a file, or null if there is none of that name. */
  info(path: string): Promise<FileInfo | null>;
  /** All files below a directory, at any depth. */
  list(directory: string): Promise<FileInfo[]>;
  open(path: string, signal?: AbortSignal): Promise<ByteSource>;
  /** Writes a file, which appears, in place of one of that name, when the sink is closed. */
  create(path: string): ByteSink;
}

/** One caller-owned file. Each scan borrows it independently and leaves its lifetime to the caller. */
export function borrowedParquetFile(path: string, input: ByteSource | RangeSource | Uint8Array | ArrayBuffer, session: AbortSignal): FileStore {
  const source: ByteSource | RangeSource = input instanceof Uint8Array || input instanceof ArrayBuffer ? new MemorySource(input) : input;
  const size = source?.size;
  if (!Number.isSafeInteger(size) || size < 0) { throw new DataFusionError('IO', 'Expected a nonnegative safe integer for the source size'); }
  // Directory listings skip empty objects. A single file must carry a Parquet footer.
  if (size < 8) { throw new DataFusionError('PARQUET', 'Parquet source is shorter than its 8-byte trailer'); }
  const ranged = 'readRange' in source;
  if (typeof (ranged ? source.readRange : source.read) !== 'function') { throw new DataFusionError('IO', 'Expected a readRange or read method'); }
  const file = { path, size, modified: 0 };
  return {
    async info(name) { return name === path ? file : null; },
    async list() { return []; },
    async open(name, parent = session) {
      if (name !== path) { throw new DataFusionError('IO', `Unknown file ${name}`); }
      // Concurrent reads belong to this scan. One failed range can otherwise leave its siblings waiting.
      const stop = new AbortController(), signal = AbortSignal.any([parent, stop.signal]);
      let pending = 0;
      return {
        size,
        maxReadGap: ranged ? 0 : source.maxReadGap,
        async read(offset, length) {
          signal.throwIfAborted();
          if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length) || offset < 0 || length < 0 || length > size - offset) {
            throw new DataFusionError('IO', `Invalid range of ${length} bytes at offset ${offset} in ${size} bytes`);
          }
          if (length === 0) { return new Uint8Array(); }
          pending++;
          try {
            const bytes = await (ranged ? source.readRange(offset, length, signal) : source.read(offset, length));
            signal.throwIfAborted();
            if (!(bytes instanceof Uint8Array) || bytes.byteLength !== length) {
              throw new DataFusionError('IO', `Expected exactly ${length} bytes at offset ${offset} from the source`);
            }
            return new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength);
          } catch (error) {
            stop.abort(error);
            throw error;
          } finally { pending--; }
        },
        async close() { if (pending > 0) { stop.abort(); } },
      };
    },
    create() { throw new DataFusionError('IO', 'A borrowed file is read-only'); },
  };
}

const MISSING = new Set(['ENOENT', 'ENOTDIR']);
/** The result, or null when there is no such file. */
async function ifThere<T>(p: Promise<T>): Promise<T | null> {
  try { return await p; } catch (e) {
    if (MISSING.has((e as NodeJS.ErrnoException).code ?? '')) return null;
    throw new DataFusionError('IO', (e as Error).message, { cause: e });
  }
}
/** Files looked up at the same time. */
const AT_ONCE = 64;

/** The files on the disk of this computer. */
export class LocalStore implements FileStore {
  async info(path: string): Promise<FileInfo | null> {
    const s = await ifThere(stat(`/${path}`));
    return s === null || s.isDirectory() ? null : { path, size: s.size, modified: s.mtimeMs };
  }
  async list(directory: string): Promise<FileInfo[]> {
    const out: FileInfo[] = [];
    await this.walk(directory, new Set(), out);
    return out;
  }
  /** Follows links, but not in circles. */
  private async walk(directory: string, above: ReadonlySet<string>, out: FileInfo[]): Promise<void> {
    const entries: Dirent[] | null = await ifThere(readdir(`/${directory}`, { withFileTypes: true })), files: string[] = [];
    for (const e of entries ?? []) {
      const path = directory === '' ? e.name : `${directory}/${e.name}`;
      if (isStaged(path)) continue;
      if (e.isDirectory()) await this.walk(path, above, out);
      else if (!e.isSymbolicLink()) files.push(path);
      else {
        const s = await ifThere(stat(`/${path}`));
        if (s === null) continue;
        const id = `${s.dev}:${s.ino}`;
        if (!s.isDirectory()) files.push(path);
        else if (!above.has(id)) await this.walk(path, new Set([...above, id]), out);
      }
    }
    for (let i = 0; i < files.length; i += AT_ONCE) for (const f of await Promise.all(files.slice(i, i + AT_ONCE).map((p) => this.info(p)))) if (f !== null) out.push(f);
  }
  open(path: string): Promise<ByteSource> { return FileSource.open(`/${path}`); }
  create(path: string): ByteSink { return new StagedFileSink(`/${path}`); }
}
/** The disk of this machine. */
export const LOCAL: FileStore = new LocalStore();
