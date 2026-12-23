/* A max-heap that arranges its items exactly like Rust's `BinaryHeap`, so that ties come out in the same order. */
export class MaxHeap<T> {
  items: T[] = [];
  private readonly cmp: (a: T, b: T) => number;
  constructor(cmp: (a: T, b: T) => number, items: T[] = []) {
    this.cmp = cmp;
    this.items = items;
    for (let i = items.length >> 1; i-- > 0;) this.down(i, items.length);
  }
  get size(): number { return this.items.length; }
  get max(): T | undefined { return this.items[0]; }
  push(x: T): void {
    const { items, cmp } = this;
    let at = items.length;
    items.push(x);
    while (at > 0) { const up = (at - 1) >> 1; if (cmp(x, items[up]!) <= 0) break; items[at] = items[up]!; at = up; }
    items[at] = x;
  }
  replaceMax(x: T): void { this.items[0] = x; this.maxChanged(); }
  /** Finds the place of the largest item after it got a smaller value. */
  maxChanged(): void { this.down(0, this.items.length); }
  private down(at: number, end: number): void {
    const { items, cmp } = this, x = items[at]!;
    let child = 2 * at + 1;
    while (child <= end - 2) {
      if (cmp(items[child]!, items[child + 1]!) <= 0) child++;
      if (cmp(x, items[child]!) >= 0) { items[at] = x; return; }
      items[at] = items[child]!;
      at = child;
      child = 2 * at + 1;
    }
    if (child === end - 1 && cmp(x, items[child]!) < 0) { items[at] = items[child]!; at = child; }
    items[at] = x;
  }
  /** Empties the heap: all items, smallest first. */
  drain(): T[] {
    const { items } = this;
    for (let end = items.length - 1; end > 0; end--) { const t = items[0]!; items[0] = items[end]!; items[end] = t; this.down(0, end); }
    this.items = [];
    return items;
  }
}
