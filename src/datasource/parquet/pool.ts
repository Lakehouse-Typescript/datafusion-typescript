/* Distinct texts of a column, so that values which come again and again become strings only once. */
import { DataType as D, type DataType } from '../../arrow/datatype.ts';
import { Vector } from '../../arrow/vector.ts';
import { SPARE, align, start, type Kernels } from '../../util/kernels.ts';
import { eofErr } from './format.ts';
import type { Slices } from './decode.ts';
import { fromSlices } from './values.ts';

/** Most texts of a pool and most bytes in them, and the fewest rows of a file for which one is worth its while. */
const MOST = 1 << 20, MOST_BYTES = 1 << 28, WORTH = 50000;
/** Rows to look at before deciding. */
const SAMPLE = 4096;
/** Bytes per place in the table, and in front of everything else. */
const PLACE = 16, HEAD = 16;

/** How many different values there seem to be, when `n` rows drawn from them hold `fresh` which are not among the `known` ones. */
function estimate(n: number, fresh: number, known: number): number {
  if (fresh >= n) return Infinity;
  let low = known + fresh, high = (known + n) * n;
  for (let i = 0; i < 60; i++) { const d = (low + high) / 2; if ((d - known) * -Math.expm1(-n / d) < fresh) low = d; else high = d; }
  return high;
}

/**
 * Its memory holds the state of the kernel, room for one page with its codes, the bytes of all texts, and the table that
 * finds them.
 */
class TextPool {
  /** Rows that will be read. */
  private readonly rows: number;
  private readonly values: string[] = [];
  private read = 0;
  /** Rows of the sample, and how many texts were known before it and are new in it. */
  private sample: { rows: number; known: number; fresh: number } | null = { rows: 0, known: 0, fresh: 0 };
  private dict: Vector | null = null;
  /** What the dictionaries made by this pool have in common. */
  private readonly series = {};
  /** Null once the texts turned out to be too different, or when there is no WebAssembly. */
  private kernels: Kernels | null;
  /** Bytes for a page and for the texts, and places in the table. */
  private size = { page: 0, store: 1 << 16, places: 4096 };
  constructor(rows: number) {
    this.rows = rows;
    this.kernels = rows >= WORTH ? start() : null;
    if (this.kernels !== null && !this.arrange(1 << 20, 1 << 16, 4096)) this.kernels = null;
  }

  /** The code of each of the `n` texts in a page, which are in PLAIN encoding from `src[p]` on. Null when it is better to do without codes. */
  plain(src: Uint8Array, p: number, n: number): Int32Array | null {
    const bytes = src.length - p, at = this.enter(bytes, n);
    if (at < 0) return null;
    const { heap, run } = this.kernels!;
    heap.u8.set(src.subarray(p), HEAD);
    if (!run.slices(HEAD, HEAD + bytes, at, at + 4 * n, n)) throw eofErr('Not enough bytes to decode');
    return this.lookUp(at, n, 0);
  }
  /** The same for texts that have been found already. */
  codes({ buf, starts, ends, n }: Slices): Int32Array | null {
    if (n === 0) return null;
    const from = starts[0]!, to = ends[n - 1]!, at = this.enter(to - from, n);
    if (at < 0) return null;
    this.fill(buf, starts, ends, n, from, to, at);
    return this.lookUp(at, n, 0);
  }
  /** The code of each text of a dictionary that stands for `rows` rows, or null if it should stay as it is. */
  adopt({ buf, starts, ends, n }: Slices, rows: number): Int32Array | null {
    const from = starts[0]!, to = ends[n - 1]!, at = this.enter(to - from, n);
    if (at < 0) return null;
    this.fill(buf, starts, ends, n, from, to, at);
    return this.lookUp(at, n, rows);
  }
  /** Says that `n` rows were read with codes of a dictionary. */
  note(n: number): void { this.read += n; }
  dictionary(type: DataType): Vector {
    if (this.dict === null || this.dict.length !== this.values.length) this.dict = Vector.ofSeries(type, this.values.slice(), this.series);
    return this.dict;
  }

  private fill(buf: Uint8Array, starts: Int32Array, ends: Int32Array, n: number, from: number, to: number, at: number): void {
    const { u8, i32 } = this.kernels!.heap, a = at >> 2, by = HEAD - from;
    u8.set(buf.subarray(from, to), HEAD);
    for (let i = 0; i < n; i++) { i32[a + i] = starts[i]! + by; i32[a + n + i] = ends[i]! + by; }
  }
  /** Where the positions of `n` texts with this many bytes go, followed by their codes. Negative if there is no room. */
  private enter(bytes: number, n: number): number {
    if (this.kernels === null || n === 0) return -1;
    const at = align(HEAD + bytes + SPARE), need = at + 12 * n - HEAD, { page, store, places } = this.size;
    if (need > page && !this.arrange(need + (need >> 1), store, places)) { this.stop(); return -1; }
    return at;
  }
  /** Moves things so that there is at least this much room for each. */
  private arrange(page: number, store: number, places: number): boolean {
    const { kernels: k, size: old } = this, was = HEAD + old.page, table = was + old.store;
    page = align(page); store = align(store);
    const to = HEAD + page, next = to + store;
    if (store > MOST_BYTES || !k!.room(next + places * PLACE)) return false;
    const { u8, i32 } = k!.heap;
    if (old.page === 0) i32[1] = to;
    else {
      const slots = i32.slice(table >> 2, (table + old.places * PLACE) >> 2), used = i32[1]! - was, by = to - was;
      u8.copyWithin(to, was, was + used);
      i32[1] = to + used;
      i32.fill(0, next >> 2, (next + places * PLACE) >> 2);
      for (let i = 0; i < slots.length; i += 4) {
        if (slots[i] === 0) continue;
        let at = slots[i + 1]! & (places - 1);
        while (i32[(next >> 2) + at * 4] !== 0) at = (at + 1) & (places - 1);
        i32.set([slots[i]!, slots[i + 1]!, slots[i + 2]! + by, slots[i + 3]!], (next >> 2) + at * 4);
      }
    }
    this.size = { page, store, places };
    return true;
  }
  /** Looks up the texts of a page, or with `rows` those of a dictionary for that many rows. */
  private lookUp(at: number, n: number, rows: number): Int32Array | null {
    const k = this.kernels!, ends = at + 4 * n, codes = at + 8 * n, before = this.values.length;
    for (let done = 0; ;) {
      const { page, store, places } = this.size, texts = HEAD + page, table = texts + store;
      done = k.run.texts(at, ends, done, n, codes, table, places, 0, table);
      const size = k.heap.i32[0]!;
      if (done === n) break;
      if (size > MOST) return this.stop();
      const full = size >= places >> 1, need = k.heap.i32[(ends >> 2) + done]! - k.heap.i32[(at >> 2) + done]!;
      if (!this.arrange(page, full ? store : store * 2 + need, full ? places * 4 : places)) return this.stop();
    }
    if (rows === 0) this.read += n;
    const size = k.heap.i32[0]!, read = this.read + rows, { sample } = this;
    let poor = size > MOST || (read > this.rows / 4 && size * 3 > read);
    if (rows > 0) this.sample = null;
    else if (sample !== null) {
      if (sample.rows === 0) sample.known = before;
      sample.rows += n; sample.fresh += size - before;
      if (sample.rows >= SAMPLE) { this.sample = null; poor ||= estimate(sample.rows, sample.fresh, sample.known) * 8 > this.rows; }
    }
    if (poor) return this.stop();
    const out = k.heap.i32.slice(codes >> 2, (codes >> 2) + n);
    if (size > before) this.keep(k.heap.u8, k.heap.i32, at >> 2, n, out, size);
    return out;
  }
  /** Makes strings of the texts that are new. */
  private keep(buf: Uint8Array, at: Int32Array, from: number, n: number, codes: Int32Array, size: number): void {
    const { values } = this, first = values.length, starts = new Int32Array(size - first), ends = new Int32Array(size - first);
    for (let i = 0, next = first; next < size; i++) if (codes[i] === next) { starts[next - first] = at[from + i]!; ends[next - first] = at[from + n + i]!; next++; }
    for (const s of fromSlices({ buf, starts, ends, n: size - first }, D.Utf8, true) as string[]) values.push(s);
  }
  private stop(): null {
    this.kernels = null;
    this.dict = null;
    return null;
  }
}
export type { TextPool };
/** The pools of a file's columns, by leaf column. Row groups that are read one by one should share them. */
export class TextPools {
  private readonly rows: number;
  private readonly pools = new Map<number, TextPool>();
  /** `rows` is the number of rows that will be read. */
  constructor(rows: number) { this.rows = rows; }
  of(leaf: number): TextPool {
    let p = this.pools.get(leaf);
    if (p === undefined) this.pools.set(leaf, (p = new TextPool(this.rows)));
    return p;
  }
}
