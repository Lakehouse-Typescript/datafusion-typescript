// Ported from Apache DataFusion's physical-plan/spill/spill_pool.rs (Apache-2.0).
/* A queue of batches on disk, for operators that hand rows on and have no memory left for those that wait. */
import { type FileHandle, open } from 'node:fs/promises';
import type { RecordBatch } from '../arrow/batch.ts';
import { batchSize } from '../arrow/size.ts';
import { IpcStreamReader } from '../datasource/ipc.ts';
import { internalErr } from '../util/errors.ts';
import type { SpillFile, SpillWriter, Spiller } from './spill.ts';

const CHUNK = 1 << 18;
/** One file of the queue. Its first batches can be read while more are being added. */
class PoolFile {
  private readonly writer: SpillWriter;
  /** Size in memory of the batches so far. */
  size = 0;
  written = 0;
  read = 0;
  private bytes = 0;
  private path = '';
  private whole: SpillFile | null = null;
  private batches: AsyncGenerator<RecordBatch, void, undefined> | null = null;
  /** Ends when nothing is being read. */
  private busy: Promise<unknown> = Promise.resolve();
  constructor(writer: SpillWriter) { this.writer = writer; }
  async add(b: RecordBatch): Promise<void> {
    await this.writer.append(b);
    ({ path: this.path, bytes: this.bytes } = await this.writer.flush());
    this.size += batchSize(b.columns);
    this.written++;
  }
  async end(): Promise<void> { this.whole = await this.writer.finish(); }
  /** The bytes written so far. Nobody asks for more than those of the batches that are there. */
  private async *chunks(): AsyncGenerator<Uint8Array, void, undefined> {
    let f: FileHandle | null = null, at = 0;
    try {
      f = await open(this.path, 'r');
      while (at < this.bytes) {
        const n = Math.min(CHUNK, this.bytes - at), { bytesRead, buffer } = await f.read(Buffer.allocUnsafeSlow(n), 0, n, at);
        if (bytesRead === 0) return;
        at += bytesRead;
        yield buffer.subarray(0, bytesRead);
      }
    } finally { await f?.close(); }
  }
  take(): Promise<RecordBatch> { const r = this.next(); this.busy = r.catch(() => {}); return r; }
  private async next(): Promise<RecordBatch> {
    this.batches ??= (await IpcStreamReader.open(this.chunks())).batches();
    const r = await this.batches.next();
    if (r.done === true) throw internalErr('a batch is missing in a spill file');
    this.read++;
    return r.value;
  }
  async remove(): Promise<void> {
    await this.busy;
    await this.batches?.return();
    if (this.whole !== null) await this.whole.remove(); else await this.writer.abort();
  }
}
/** Batches on disk, in the order in which they were added. A new file is begun whenever one has become large. */
export class SpillQueue {
  private readonly spiller: Spiller;
  private readonly most: number;
  private readonly files: PoolFile[] = [];
  /** The file that takes more batches. */
  private open: PoolFile | null = null;
  /** Ends when the last batch so far has been written. Batches are written one after the other. */
  private last: Promise<void> = Promise.resolve();
  private closed = false;
  constructor(spiller: Spiller) { this.spiller = spiller; this.most = spiller.folder.config.num('execution.max_spill_file_size_bytes'); }
  /** Writes a batch. Once this has resolved, the batch can be taken. */
  push(b: RecordBatch): Promise<void> {
    const done = this.last.then(() => this.write(b));
    this.last = done.catch(() => {});
    return done;
  }
  private async write(b: RecordBatch): Promise<void> {
    if (this.closed) return;
    if (this.open === null) this.files.push((this.open = new PoolFile(this.spiller.start('SpillPool'))));
    const f = this.open;
    await f.add(b);
    if (f.size <= this.most) return;
    await f.end();
    this.open = null;
    if (f.read === f.written) await this.drop(f);
  }
  /** Gives the next batch. There must be one. */
  async take(): Promise<RecordBatch> {
    const f = this.files[0]!, b = await f.take();
    if (f !== this.open && f.read === f.written) await this.drop(f);
    return b.withSchema(this.spiller.schema);
  }
  private async drop(f: PoolFile): Promise<void> { const i = this.files.indexOf(f); if (i >= 0) { this.files.splice(i, 1); await f.remove(); } }
  /** Deletes the files once nothing is being written any more. */
  close(): Promise<void> {
    this.closed = true;
    const done = this.last.then(async () => { await Promise.all(this.files.splice(0).map((f) => f.remove())); });
    this.last = done.catch(() => {});
    return done;
  }
}
