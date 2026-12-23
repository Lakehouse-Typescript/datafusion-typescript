/* A sorted list of numbers that values can enter and leave cheaply. */
const ROOM = 512;
/** Kept in pieces of up to `ROOM` numbers, so that little has to move. NaN is last, and -0.0 comes before 0.0. */
export class SortedNumbers {
  private chunks: Float64Array[] = [new Float64Array(ROOM)];
  private sizes: number[] = [0];
  private numbers = 0;
  private nans = 0;
  get size(): number { return this.numbers + this.nans; }
  clear(): void { this.chunks.length = this.sizes.length = 1; this.sizes[0] = this.numbers = this.nans = 0; }
  /** The first piece whose last number is not before `x`, or is after it. Without one, the last piece. */
  private chunkOf(x: number, after: boolean): number {
    const { chunks, sizes } = this;
    let lo = 0, hi = chunks.length - 1;
    while (lo < hi) { const m = (lo + hi) >> 1, y = chunks[m]![sizes[m]! - 1]!; if (after ? y > x : y >= x) hi = m; else lo = m + 1; }
    return lo;
  }
  private placeIn(c: Float64Array, n: number, x: number, after: boolean): number {
    let lo = 0, hi = n;
    while (lo < hi) { const m = (lo + hi) >> 1; if (after ? c[m]! <= x : c[m]! < x) lo = m + 1; else hi = m; }
    return lo;
  }
  add(x: number): void {
    if (x !== x) { this.nans++; return; }
    const { chunks, sizes } = this, after = Object.is(x, 0), at = this.chunkOf(x, after), c = chunks[at]!, n = sizes[at]!, p = this.placeIn(c, n, x, after);
    c.copyWithin(p + 1, p, n);
    c[p] = x;
    this.numbers++;
    if ((sizes[at] = n + 1) < ROOM) return;
    const half = ROOM >> 1, rest = new Float64Array(ROOM);
    rest.set(c.subarray(half));
    chunks.splice(at + 1, 0, rest);
    sizes[at] = half;
    sizes.splice(at + 1, 0, ROOM - half);
  }
  /** Takes out a number that is there. */
  remove(x: number): void {
    if (x !== x) { this.nans--; return; }
    const { chunks, sizes } = this, after = Object.is(x, 0);
    let at = this.chunkOf(x, after), p = this.placeIn(chunks[at]!, sizes[at]!, x, after);
    if (after && p-- === 0) p = sizes[--at]! - 1;
    chunks[at]!.copyWithin(p, p + 1, sizes[at]!);
    this.numbers--;
    if (--sizes[at]! === 0 && chunks.length > 1) { chunks.splice(at, 1); sizes.splice(at, 1); }
  }
  /** The number of rank `k`, from 0. */
  at(k: number): number {
    if (k >= this.numbers) return NaN;
    const { chunks, sizes } = this;
    let c = 0;
    while (k >= sizes[c]!) k -= sizes[c++]!;
    return chunks[c]![k]!;
  }
}
