// Ported from Apache DataFusion's execution/disk_manager.rs and physical-plan/spill (Apache-2.0).
/* Rows that do not fit in memory, on disk as Arrow streams. */
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { open, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { isMainThread, workerData } from 'node:worker_threads';
import { RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import { sliceBytes } from '../arrow/size.ts';
import { Vector } from '../arrow/vector.ts';
import { type IpcCompression, IpcStreamReader, IpcWriter } from '../datasource/ipc.ts';
import { FileSink } from '../datasource/source.ts';
import { type Metric, readableSize } from '../physical/metrics.ts';
import type { Config } from '../session/config.ts';
import { DataFusionError, arrowErr } from '../util/errors.ts';

/** What a session has on disk at the moment. */
export class DiskUsage { bytes = 0; files = 0; }
export interface SpillMetrics { readonly count: Metric; readonly bytes: Metric; readonly rows: Metric }

/** Stops work that goes on after its query has failed or nobody wants more rows. Nobody sees this error. */
export const queryOver = (): DataFusionError => new DataFusionError('EXECUTION', 'the query is over');
/** Part of the names of all folders that this program makes, on any of its threads. */
export const RUN: string = (workerData as { readonly datafusionRun?: string } | null)?.datafusionRun ?? randomUUID().slice(0, 8);
/** Whether the threads of this engine work here. The one that started them looks after what they leave. */
const HELPS = (workerData as { readonly datafusionRun?: string } | null)?.datafusionRun !== undefined;
/** Removes the folders of queries that are still running when the program ends. It is told of queries that may have some. */
class Sweeper {
  private queries = 0;
  private readonly roots = new Set<string>();
  /** Ending by a signal is not an exit, so the folders would stay. */
  private readonly onSignal = (signal: NodeJS.Signals): void => {
    // If the program has a listener of its own, it is up to that what happens.
    if (process.listenerCount(signal) > 1) return;
    this.sweep();
    this.listen(false);
    process.kill(process.pid, signal);
  };
  private readonly sweep = (): void => {
    for (const root of this.roots) try { for (const d of readdirSync(root)) if (d.startsWith(`datafusion-${RUN}-`)) rmSync(join(root, d), { recursive: true, force: true }); } catch { /* There is nobody left to tell. */ }
  };
  private listen(on: boolean): void {
    if (isMainThread) for (const s of ['SIGINT', 'SIGTERM', 'SIGHUP'] as const) if (on) process.on(s, this.onSignal); else process.off(s, this.onSignal);
    if (on) process.on('exit', this.sweep); else process.off('exit', this.sweep);
  }
  began(root: string): void { this.roots.add(root); if (this.queries++ === 0 && !HELPS) this.listen(true); }
  ended(): void { if (--this.queries === 0 && !HELPS) this.listen(false); }
}
const SWEEPER = new Sweeper();
/** Temporary files of one query. They are in a folder of their own, which goes away with the query. */
export class SpillFolder {
  readonly usage: DiskUsage;
  readonly config: Config;
  /** Each file belongs to one query, even when several queries share the session quota. */
  private readonly files = new Map<string, { bytes: number; sink: FileSink | null }>();
  private dir: string | null = null;
  private count = 0;
  private watched = false;
  /** Set at the end of the query. What still runs then must not leave files behind. */
  over = false;
  constructor(config: Config, usage: DiskUsage) { this.config = config; this.usage = usage; }
  private get root(): string { const chosen = this.config.get('runtime.temp_directory'); return chosen === null ? tmpdir() : resolve(chosen); }
  /** Says that this query may write files, here or on other threads. */
  watch(): void { if (!this.watched && !this.over) { this.watched = true; SWEEPER.began(this.root); } }
  /** A path for a new file. */
  path(what: string): string {
    if (this.over) throw queryOver();
    if (this.dir === null) {
      const { root } = this;
      this.watch();
      try {
        if (this.config.get('runtime.temp_directory') !== null) mkdirSync(root, { recursive: true });
        this.dir = mkdtempSync(join(root, `datafusion-${RUN}-`));
      } catch (e) { throw new DataFusionError('IO', (e as Error).message, { cause: e }); }
    }
    return join(this.dir, `${what.replace(/[^\w-]+/g, '_').slice(0, 60)}-${this.count++}.arrow`);
  }
  /** Bytes that may be on disk at once. */
  get limit(): number { return this.config.bytes('runtime.max_temp_directory_size') ?? Infinity; }
  async open(what: string): Promise<{ path: string; sink: FileSink }> {
    const path = this.path(what), sink = await FileSink.create(path, 'wx');
    if (this.over) { await sink.discard(); throw queryOver(); }
    this.files.set(path, { bytes: 0, sink });
    this.usage.files++;
    return { path, sink };
  }
  grow(path: string, bytes: number): void {
    const file = this.files.get(path), { usage, limit } = this;
    if (file === undefined) throw queryOver();
    if (usage.bytes + bytes > limit) throw arrowErr(`Io error: The used disk space during the spilling process has exceeded the allowable limit of ${readableSize(limit)}. Please try increasing the config: \`datafusion.runtime.max_temp_directory_size\`.`);
    file.bytes += bytes;
    usage.bytes += bytes;
  }
  async finish(path: string): Promise<void> {
    const file = this.files.get(path);
    if (file?.sink == null) throw queryOver();
    const sink = file.sink;
    file.sink = null;
    await sink.close();
    if (this.over) throw queryOver();
  }
  /** A late cleanup after query teardown has nothing left to release. */
  async drop(path: string): Promise<void> {
    const file = this.files.get(path);
    if (file === undefined) return;
    this.files.delete(path);
    this.usage.files--;
    this.usage.bytes -= file.bytes;
    try { await file.sink?.discard(); } finally { await rm(path, { force: true }); }
  }
  remove(): void {
    this.over = true;
    this.usage.files -= this.files.size;
    for (const { bytes, sink } of this.files.values()) {
      this.usage.bytes -= bytes;
      sink?.discard().catch(() => {});
    }
    this.files.clear();
    if (this.watched) { this.watched = false; SWEEPER.ended(); }
    if (this.dir === null) return;
    const { dir } = this;
    // This fails if a file is just being created, or on some systems if one is still being read. Both end soon. Nothing more can be done about it here.
    try { rmSync(dir, { recursive: true, force: true }); } catch { rm(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 20 }).catch(() => {}); }
    this.dir = null;
  }
}

/** Batches on disk, which can be read any number of times. */
export class SpillFile {
  readonly path: string;
  readonly schema: Schema;
  readonly bytes: number;
  readonly rows: number;
  /** Size in memory of the largest batch. */
  readonly largestBatch: number;
  /** Rows of the longest batch. */
  readonly longestBatch: number;
  private readonly folder: SpillFolder;
  constructor(path: string, schema: Schema, o: { readonly bytes: number; readonly rows: number; readonly largestBatch: number; readonly longestBatch: number }, folder: SpillFolder) {
    this.path = path; this.schema = schema; this.bytes = o.bytes; this.rows = o.rows; this.largestBatch = o.largestBatch; this.longestBatch = o.longestBatch; this.folder = folder;
  }
  async *read(): AsyncGenerator<RecordBatch, void, undefined> {
    const r = await IpcStreamReader.open(chunksOf(this.path));
    for await (const b of r.batches()) yield b.withSchema(this.schema);
  }
  /** Deletes the file. Files that are left go away with the query. */
  remove(): Promise<void> { return this.folder.drop(this.path); }
  /** Reads the batches and then deletes the file. */
  async *consume(): AsyncGenerator<RecordBatch, void, undefined> { try { yield* this.read(); } finally { await this.remove(); } }
}
const CHUNK = 1 << 18;
async function* chunksOf(path: string): AsyncGenerator<Uint8Array, void, undefined> {
  const f = await open(path, 'r');
  try {
    for (;;) {
      const buf = Buffer.allocUnsafeSlow(CHUNK), { bytesRead } = await f.read(buf, 0, CHUNK);
      if (bytesRead === 0) return;
      yield bytesRead === CHUNK ? buf : buf.subarray(0, bytesRead);
    }
  } finally { await f.close(); }
}

/** Leaves out the dictionary values that no row has, if there are more values than rows. */
export function trimDictionary(v: Vector): Vector {
  const { dict, codes, validity, length: n } = v;
  if (v.type.kind !== 'Dictionary' || dict === null || codes === null || n === 0 || dict.length <= n) return v;
  const place = new Int32Array(dict.length).fill(-1), used = new Int32Array(n), out = new Int32Array(n);
  let count = 0;
  for (let i = 0; i < n; i++) {
    if (validity !== null && validity[i] === 0) continue;
    const c = codes[i]!;
    if (place[c]! < 0) { place[c] = count; used[count++] = c; }
    out[i] = place[c]!;
  }
  return Vector.encoded(v.type, out, dict.take(used.subarray(0, Math.max(1, count))), validity);
}
/** Writes one file. The file is created with the first batch. */
export class SpillWriter {
  private readonly spiller: Spiller;
  private readonly what: string;
  private out: { readonly path: string; readonly sink: FileSink; readonly ipc: IpcWriter } | null = null;
  private bytes = 0;
  private rows = 0;
  private largest = 0;
  private longest = 0;
  constructor(spiller: Spiller, what: string) { this.spiller = spiller; this.what = what; }
  private async put(chunk: Uint8Array): Promise<void> {
    const { folder, metrics } = this.spiller;
    folder.grow(this.out!.path, chunk.length);
    this.bytes += chunk.length;
    metrics?.bytes.add(chunk.length);
    await this.out!.sink.write(chunk);
  }
  /** Adds a batch and gives the memory it will take when read again. */
  async append(all: RecordBatch): Promise<number> {
    const { spiller } = this, { schema, folder, metrics, compression } = spiller, b = all.columns.some((c) => c.dict !== null) ? new RecordBatch(all.schema, all.columns.map(trimDictionary), all.numRows) : all;
    if (this.out === null) {
      const ipc = new IpcWriter(schema, { format: 'stream', compression, alignment: 8 });
      this.out = { ...await folder.open(this.what), ipc };
      metrics?.count.add(1);
    }
    await this.put(this.out.ipc.encode(b.withSchema(schema)));
    const size = b.columns.reduce((n, c) => n + sliceBytes(c), 0);
    this.rows += b.numRows;
    metrics?.rows.add(b.numRows);
    if (size > this.largest) this.largest = size;
    if (b.numRows > this.longest) this.longest = b.numRows;
    return size;
  }
  /** Makes what was added readable while the file is still being written. Gives its path and length. */
  async flush(): Promise<{ readonly path: string; readonly bytes: number }> { const { path, sink } = this.out!; await sink.flush(); return { path, bytes: this.bytes }; }
  /** Ends the file, or gives null if nothing was written. */
  async finish(): Promise<SpillFile | null> {
    const { out } = this;
    if (out === null) return null;
    try {
      await this.put(out.ipc.finish());
      await this.spiller.folder.finish(out.path);
    } catch (e) { await this.abort(); throw e; }
    this.out = null;
    return new SpillFile(out.path, this.spiller.schema, { bytes: this.bytes, rows: this.rows, largestBatch: this.largest, longestBatch: this.longest }, this.spiller.folder);
  }
  /** Gives up on the file. */
  async abort(): Promise<void> {
    const { out } = this;
    if (out === null) return;
    this.out = null;
    await this.spiller.folder.drop(out.path);
  }
}
/** Writes batches of one schema to disk for an operator. Get one from `TaskContext.spiller`. */
export class Spiller {
  readonly schema: Schema;
  readonly folder: SpillFolder;
  readonly metrics: SpillMetrics | null;
  readonly compression: IpcCompression;
  constructor(schema: Schema, folder: SpillFolder, metrics: SpillMetrics | null) { this.schema = schema; this.folder = folder; this.metrics = metrics; this.compression = folder.config.get('execution.spill_compression') as IpcCompression; }
  start(what: string): SpillWriter { return new SpillWriter(this, what); }
  /** Writes one file, or gives null when there are no batches. */
  async write(batches: Iterable<RecordBatch> | AsyncIterable<RecordBatch>, what: string): Promise<SpillFile | null> {
    const w = this.start(what);
    try { for await (const b of batches) if (b.numRows > 0) await w.append(b); } catch (e) { await w.abort(); throw e; }
    return w.finish();
  }
}
