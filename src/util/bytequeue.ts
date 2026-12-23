/* Pulls chunks from an async source and presents them as one contiguous window. */

export type Chunks = AsyncIterable<Uint8Array> | Iterable<Uint8Array>;

export class ByteQueue {
  /** Unread bytes are `buf[pos..end]`. */
  buf: Uint8Array = new Uint8Array(0);
  pos = 0;
  end = 0;
  /** True once the source has no more chunks. */
  done = false;
  private readonly it: AsyncIterator<Uint8Array> | Iterator<Uint8Array>;
  constructor(chunks: Chunks) {
    this.it = Symbol.asyncIterator in chunks ? chunks[Symbol.asyncIterator]() : chunks[Symbol.iterator]();
  }
  get length(): number { return this.end - this.pos; }
  /** Makes at least `n` bytes available. False when the source ends before. */
  async need(n: number): Promise<boolean> {
    while (this.end - this.pos < n) if (!(await this.more())) return false;
    return true;
  }
  /** Adds one chunk to the window. False at the end of the source. */
  async more(): Promise<boolean> {
    while (!this.done) {
      const r = await this.it.next();
      if (r.done === true) { this.done = true; break; }
      const c = r.value;
      if (c.length === 0) continue;
      const have = this.end - this.pos;
      if (have === 0) { this.buf = c; this.pos = 0; this.end = c.length; this.owned = false; return true; }
      if (!this.owned || this.end + c.length > this.buf.length) {
        const size = have + c.length;
        const buf = this.owned && size <= this.buf.length / 2 ? this.buf : new Uint8Array(Math.max(size * 2, 4096));
        if (buf === this.buf) buf.copyWithin(0, this.pos, this.end); else buf.set(this.buf.subarray(this.pos, this.end));
        this.buf = buf;
        this.pos = 0;
        this.end = have;
        this.owned = true;
      }
      this.buf.set(c, this.end);
      this.end += c.length;
      return true;
    }
    return false;
  }
  private owned = false;
  /** Takes `n` available bytes; they stay valid after later reads. */
  take(n: number): Uint8Array {
    const s = this.buf.subarray(this.pos, this.pos + n);
    this.pos += n;
    return this.owned ? s.slice() : s;
  }
  async close(): Promise<void> { if (!this.done) { this.done = true; await this.it.return?.(); } }
}

export async function collect(chunks: Chunks): Promise<Uint8Array> {
  const all: Uint8Array[] = [];
  let n = 0;
  for await (const c of chunks) { all.push(c); n += c.length; }
  return joinBytes(all, n);
}
export function joinBytes(all: readonly Uint8Array[], n = all.reduce((a, c) => a + c.length, 0)): Uint8Array<ArrayBuffer> {
  if (all.length === 1) return all[0]! as Uint8Array<ArrayBuffer>;
  const out = new Uint8Array(n);
  let at = 0;
  for (const c of all) { out.set(c, at); at += c.length; }
  return out;
}
