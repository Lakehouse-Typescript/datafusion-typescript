// Ported from Apache DataFusion's execution/disk_manager.rs and physical-plan/spill (Apache-2.0).
/* Rows that do not fit in memory, on disk as Arrow streams. */
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { open, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import type { RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import { sliceBytes } from '../arrow/size.ts';
import { type IpcCompression, IpcStreamReader, IpcWriter } from '../datasource/ipc.ts';
import { FileSink } from '../datasource/source.ts';
import { type Metric, readableSize } from '../physical/metrics.ts';
import type { Config } from '../session/config.ts';
import { DataFusionError, arrowErr } from '../util/errors.ts';

/** What a session has on disk at the moment. */
export class DiskUsage { bytes = 0; files = 0; }
export interface SpillMetrics { readonly count: Metric; readonly bytes: Metric; readonly rows: Metric }

/** Temporary files of one query. They are in a folder of their own, which goes away with the query. */
export class SpillFolder {
  readonly usage: DiskUsage;
  readonly config: Config;
  private dir: string | null = null;
  private count = 0;
  constructor(config: Config, usage: DiskUsage) { this.config = config; this.usage = usage; }
  /** A path for a new file. */
  path(what: string): string {
    if (this.dir === null) {
      const chosen = this.config.get('runtime.temp_directory'), root = chosen === null ? tmpdir() : resolve(chosen);
      try {
        if (chosen !== null) mkdirSync(root, { recursive: true });
        this.dir = mkdtempSync(join(root, 'datafusion-'));
      } catch (e) { throw new DataFusionError('IO', (e as Error).message, { cause: e }); }
    }
    return join(this.dir, `${what.replace(/[^\w-]+/g, '_').slice(0, 60)}-${this.count++}.arrow`);
  }
  /** Bytes that may be on disk at once. */
  get limit(): number { return this.config.bytes('runtime.max_temp_directory_size') ?? Infinity; }
  remove(): void {
    if (this.dir === null) return;
    // A file that is still being read cannot be removed on every system. Nothing more can be done about it here.
    try { rmSync(this.dir, { recursive: true, force: true, maxRetries: 3 }); } catch { /* left to the system */ }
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
  private readonly usage: DiskUsage;
  private kept = true;
  constructor(path: string, schema: Schema, o: { readonly bytes: number; readonly rows: number; readonly largestBatch: number; readonly longestBatch: number }, usage: DiskUsage) {
    this.path = path; this.schema = schema; this.bytes = o.bytes; this.rows = o.rows; this.largestBatch = o.largestBatch; this.longestBatch = o.longestBatch; this.usage = usage;
  }
  async *read(): AsyncGenerator<RecordBatch, void, undefined> {
    const r = await IpcStreamReader.open(chunksOf(this.path));
    for await (const b of r.batches()) yield b.withSchema(this.schema);
  }
  /** Deletes the file. Files that are left go away with the query. */
  async remove(): Promise<void> {
    if (!this.kept) return;
    this.kept = false;
    this.usage.bytes -= this.bytes;
    this.usage.files--;
    await rm(this.path, { force: true });
  }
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
    const { folder, metrics } = this.spiller, { usage } = folder, { limit } = folder;
    if (usage.bytes + chunk.length > limit) throw arrowErr(`Io error: The used disk space during the spilling process has exceeded the allowable limit of ${readableSize(limit)}. Please try increasing the config: \`datafusion.runtime.max_temp_directory_size\`.`);
    usage.bytes += chunk.length;
    this.bytes += chunk.length;
    metrics?.bytes.add(chunk.length);
    await this.out!.sink.write(chunk);
  }
  /** Adds a batch and gives the memory it will take when read again. */
  async append(b: RecordBatch): Promise<number> {
    const { spiller } = this, { schema, folder, metrics, compression } = spiller;
    if (this.out === null) {
      const path = folder.path(this.what);
      this.out = { path, sink: await FileSink.create(path, 'wx'), ipc: new IpcWriter(schema, { format: 'stream', compression, alignment: 8 }) };
      folder.usage.files++;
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
  /** Ends the file, or gives null if nothing was written. */
  async finish(): Promise<SpillFile | null> {
    const { out } = this;
    if (out === null) return null;
    try { await this.put(out.ipc.finish()); } finally { this.out = null; await out.sink.close(); }
    return new SpillFile(out.path, this.spiller.schema, { bytes: this.bytes, rows: this.rows, largestBatch: this.largest, longestBatch: this.longest }, this.spiller.folder.usage);
  }
  /** Gives up on the file. */
  async abort(): Promise<void> {
    const { out } = this, { usage } = this.spiller.folder;
    if (out === null) return;
    this.out = null;
    usage.bytes -= this.bytes;
    usage.files--;
    await out.sink.close();
    await rm(out.path, { force: true });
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
