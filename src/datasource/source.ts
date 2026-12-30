/* Where file formats read bytes from and write them to. */
import { mkdir, open, rename, rm, type FileHandle } from 'node:fs/promises';
import { dirname } from 'node:path';
import { DataFusionError } from '../util/errors.ts';

/** Random access to a file's bytes. */
export interface ByteSource {
  readonly size: number;
  /** Set to zero to merge only adjacent reads when projecting Parquet columns. */
  readonly maxReadGap?: number;
  /** Reads `length` bytes from `offset`. Fails when the range is not inside the source. The bytes must not be modified. */
  read(offset: number, length: number): Promise<Uint8Array>;
  close?(): Promise<void>;
}
/** A stable object such as an OpenDAL snapshot. Keep returned bytes immutable. */
export interface RangeSource {
  readonly size: number;
  readRange(offset: number, length: number, signal?: AbortSignal): Uint8Array | Promise<Uint8Array>;
}
/** Takes a file's bytes in order. A chunk belongs to the sink once written. */
export interface ByteSink {
  write(chunk: Uint8Array): Promise<void> | void;
  close?(): Promise<void>;
  /** Gives up. What was written so far must not appear as a file. */
  abort?(): Promise<void>;
}

const outside = (offset: number, length: number, size: number): DataFusionError =>
  new DataFusionError('IO', `cannot read ${length} bytes at offset ${offset} of a source of ${size} bytes`);
const SYSTEM: Readonly<Record<string, string>> = { ENOENT: 'No such file or directory', EACCES: 'Permission denied', EEXIST: 'File exists', ENOTDIR: 'Not a directory', EISDIR: 'Is a directory', ENOSPC: 'No space left on device', EMFILE: 'Too many open files' };
/** An error of the operating system, in the words that DataFusion has for it. */
export function ioError(e: unknown): DataFusionError {
  if (e instanceof DataFusionError) return e;
  const { message, code = '', errno = 0 } = e as NodeJS.ErrnoException, text = SYSTEM[code];
  return new DataFusionError('IO', text === undefined ? message : `${text} (os error ${Math.abs(errno)})`, { cause: e });
}

/** A file that is in memory. */
export class MemorySource implements ByteSource {
  readonly bytes: Uint8Array;
  constructor(bytes: Uint8Array | ArrayBuffer) { this.bytes = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes); }
  get size(): number { return this.bytes.length; }
  async read(offset: number, length: number): Promise<Uint8Array> {
    if (!(offset >= 0 && length >= 0 && offset + length <= this.size)) throw outside(offset, length, this.size);
    return this.bytes.subarray(offset, offset + length);
  }
}

/** A file on disk. Close it when done. */
export class FileSource implements ByteSource {
  readonly path: string;
  readonly size: number;
  /** Last change, in milliseconds since the epoch. */
  readonly mtimeMs: number;
  private readonly handle: FileHandle;
  private constructor(path: string, handle: FileHandle, size: number, mtimeMs: number) {
    this.path = path;
    this.handle = handle;
    this.size = size;
    this.mtimeMs = mtimeMs;
  }
  static async open(path: string): Promise<FileSource> {
    let handle: FileHandle | undefined;
    try {
      handle = await open(path, 'r');
      const s = await handle.stat();
      if (s.isDirectory()) throw new Error(`${path} is a directory`);
      return new FileSource(path, handle, s.size, s.mtimeMs);
    } catch (e) { await handle?.close(); throw ioError(e); }
  }
  async read(offset: number, length: number): Promise<Uint8Array> {
    if (!(offset >= 0 && length >= 0 && offset + length <= this.size)) throw outside(offset, length, this.size);
    // Not zeroed: every byte is filled below or the read fails.
    const buf = Buffer.allocUnsafeSlow(length);
    let at = 0;
    try {
      while (at < length) {
        const { bytesRead } = await this.handle.read(buf, at, Math.min(length - at, 1 << 30), offset + at);
        if (bytesRead === 0) throw new Error(`${this.path} is shorter than expected`);
        at += bytesRead;
      }
    } catch (e) { throw ioError(e); }
    return buf;
  }
  async close(): Promise<void> { await this.handle.close(); }
}

/** Collects everything in memory. */
export class MemorySink implements ByteSink {
  private readonly chunks: Uint8Array[] = [];
  private n = 0;
  get size(): number { return this.n; }
  write(chunk: Uint8Array): void { this.chunks.push(chunk); this.n += chunk.length; }
  bytes(): Uint8Array {
    if (this.chunks.length === 1) return this.chunks[0]!;
    const out = new Uint8Array(this.n);
    let at = 0;
    for (const c of this.chunks) { out.set(c, at); at += c.length; }
    this.chunks.splice(0, this.chunks.length, out);
    return out;
  }
}

/** Writes a file on disk, gathering small chunks. */
export class FileSink implements ByteSink {
  private readonly handle: FileHandle;
  private pending: Uint8Array[] = [];
  private size = 0;
  private constructor(handle: FileHandle) { this.handle = handle; }
  /** Creates the file, or empties it if it exists. With `flags` 'a' appends to it, with 'wx' fails if it exists. */
  static async create(path: string, flags: 'w' | 'wx' | 'a' = 'w'): Promise<FileSink> {
    try { return new FileSink(await open(path, flags)); } catch (e) { throw ioError(e); }
  }
  async write(chunk: Uint8Array): Promise<void> {
    if (chunk.length === 0) return;
    this.pending.push(chunk);
    this.size += chunk.length;
    if (this.size >= 1 << 20) await this.flush();
  }
  /** Hands everything to the system, so that it can be read. */
  async flush(): Promise<void> {
    let chunks = this.pending;
    this.pending = [];
    this.size = 0;
    try {
      while (chunks.length > 0) {
        // The system takes at most 1024 pieces per call and may write fewer bytes than asked.
        const part = chunks.slice(0, 1024);
        let { bytesWritten: left } = await this.handle.writev(part);
        let k = 0;
        while (k < part.length && left >= part[k]!.length) left -= part[k++]!.length;
        chunks = chunks.slice(k);
        if (left > 0) chunks[0] = chunks[0]!.subarray(left);
      }
    } catch (e) { throw ioError(e); }
  }
  /** Closes a temporary file without flushing buffered writes. The caller removes the file. */
  async discard(): Promise<void> {
    this.pending = [];
    this.size = 0;
    await this.handle.close();
  }
  async close(): Promise<void> {
    try { await this.flush(); } finally { await this.handle.close(); }
  }
}

/** Writes a file that others see once it is closed. No handle stays open in between, so any number may be written together. */
export class StagedFileSink implements ByteSink {
  private static count = 0;
  private readonly path: string;
  private readonly staged: string;
  private pending: Uint8Array[] = [];
  private size = 0;
  private started = false;
  constructor(path: string) { this.path = path; this.staged = `${path}#${process.pid}${StagedFileSink.count++}`; }
  async write(chunk: Uint8Array): Promise<void> {
    if (chunk.length === 0) return;
    this.pending.push(chunk);
    this.size += chunk.length;
    if (this.size >= 1 << 20) await this.flush();
  }
  private async flush(): Promise<void> {
    const { pending, staged } = this;
    this.pending = [];
    this.size = 0;
    if (!this.started) { try { await mkdir(dirname(staged), { recursive: true }); } catch (e) { throw ioError(e); } }
    const f = await FileSink.create(staged, this.started ? 'a' : 'wx');
    this.started = true;
    try { for (const c of pending) await f.write(c); } finally { await f.close(); }
  }
  async close(): Promise<void> {
    if (!this.started || this.size > 0) await this.flush();
    try { await rename(this.staged, this.path); } catch (e) { await this.abort(); throw ioError(e); }
  }
  async abort(): Promise<void> { if (this.started) await rm(this.staged, { force: true }); }
}
/** Names of files that are still being written. */
export const isStaged = (path: string): boolean => /#\d+$/.test(path);
