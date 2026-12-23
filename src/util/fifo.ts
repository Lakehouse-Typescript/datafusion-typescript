/** A queue. Unlike with `Array.shift`, taking an item takes the same time however many follow it. */
export class Fifo<T> {
  private items: T[] = [];
  private head = 0;
  get length(): number { return this.items.length - this.head; }
  push(v: T): void { this.items.push(v); }
  shift(): T | undefined {
    const { items } = this;
    if (this.head === items.length) return undefined;
    const v = items[this.head]!;
    items[this.head++] = undefined as T; // lets go of it
    if (this.head >= 1024 && this.head * 2 >= items.length) { this.items = items.slice(this.head); this.head = 0; }
    return v;
  }
  clear(): void { this.items = []; this.head = 0; }
}
