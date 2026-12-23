/* The parts of FlatBuffers (https://flatbuffers.dev/internals) that Arrow metadata needs. */
import { arrowErr } from '../util/errors.ts';

const corrupt = (): Error => arrowErr('Ipc error: corrupt metadata');

/** A table inside a buffer. Every access is checked against the buffer, and absent fields read as their default. */
export class FbTable {
  readonly b: Uint8Array;
  private readonly v: DataView;
  private readonly at: number;
  private readonly vtable: number;
  private readonly slots: number;
  constructor(b: Uint8Array, at: number, view = new DataView(b.buffer, b.byteOffset, b.byteLength)) {
    this.b = b;
    this.v = view;
    this.at = at;
    if (at + 4 > b.length) throw corrupt();
    this.vtable = at - view.getInt32(at, true);
    if (this.vtable < 0 || this.vtable + 4 > b.length) throw corrupt();
    const size = view.getUint16(this.vtable, true);
    if (this.vtable + size > b.length) throw corrupt();
    this.slots = Math.max(0, (size - 4) >> 1);
  }
  static root(b: Uint8Array): FbTable {
    if (b.length < 8) throw corrupt();
    const v = new DataView(b.buffer, b.byteOffset, b.byteLength);
    return new FbTable(b, v.getUint32(0, true), v);
  }
  /** Position of a field of `size` bytes, or 0 when it is absent. */
  private pos(i: number, size: number): number {
    const o = i < this.slots ? this.v.getUint16(this.vtable + 4 + i * 2, true) : 0;
    if (o === 0) return 0;
    if (this.at + o + size > this.b.length) throw corrupt();
    return this.at + o;
  }
  has(i: number): boolean { return this.pos(i, 1) !== 0; }
  u8(i: number, d = 0): number { const p = this.pos(i, 1); return p === 0 ? d : this.b[p]!; }
  bool(i: number): boolean { return this.u8(i) !== 0; }
  i16(i: number, d = 0): number { const p = this.pos(i, 2); return p === 0 ? d : this.v.getInt16(p, true); }
  i32(i: number, d = 0): number { const p = this.pos(i, 4); return p === 0 ? d : this.v.getInt32(p, true); }
  i64(i: number, d = 0): number { const p = this.pos(i, 8); return p === 0 ? d : i64At(this.v, p); }
  private ref(i: number): number {
    const p = this.pos(i, 4);
    if (p === 0) return 0;
    const to = p + this.v.getUint32(p, true);
    if (to + 4 > this.b.length) throw corrupt();
    return to;
  }
  table(i: number): FbTable | null { const p = this.ref(i); return p === 0 ? null : new FbTable(this.b, p, this.v); }
  private stringAt(p: number): string {
    const n = this.v.getUint32(p, true);
    if (p + 4 + n > this.b.length) throw corrupt();
    return Buffer.from(this.b.buffer, this.b.byteOffset + p + 4, n).toString('utf8');
  }
  string(i: number): string | null { const p = this.ref(i); return p === 0 ? null : this.stringAt(p); }
  /** Start and length of a vector whose elements take `size` bytes. */
  vector(i: number, size: number): [start: number, length: number] {
    const p = this.ref(i);
    if (p === 0) return [0, 0];
    const n = this.v.getUint32(p, true);
    if (p + 4 + n * size > this.b.length) throw corrupt();
    return [p + 4, n];
  }
  tables(i: number): FbTable[] {
    const [p, n] = this.vector(i, 4), out: FbTable[] = [];
    for (let k = 0; k < n; k++) { const at = p + k * 4; out.push(new FbTable(this.b, at + this.v.getUint32(at, true), this.v)); }
    return out;
  }
  i32s(i: number): number[] { const [p, n] = this.vector(i, 4); return Array.from({ length: n }, (_, k) => this.v.getInt32(p + k * 4, true)); }
  /** A vector of structs made of 64-bit integers, `width` to a struct, flattened. */
  i64s(i: number, width = 1): number[] { const [p, n] = this.vector(i, 8 * width); return Array.from({ length: n * width }, (_, k) => i64At(this.v, p + k * 8)); }
  /** The `Block` structs of a file's footer: offset, metadata length and body length of a message. */
  blocks(i: number): [offset: number, metadata: number, body: number][] {
    const [p, n] = this.vector(i, 24);
    return Array.from({ length: n }, (_, k) => [i64At(this.v, p + k * 24), this.v.getInt32(p + k * 24 + 8, true), i64At(this.v, p + k * 24 + 16)]);
  }
}
/** A 64-bit integer as a double. Sizes beyond 2^53 lose precision but fail range checks all the same. */
export const i64At = (v: DataView, p: number): number => v.getInt32(p + 4, true) * 4294967296 + v.getUint32(p, true);

/** The value of a table's field: a scalar of 1, 2, 4 or 8 bytes, or (`ref`) something written before. Null leaves the field out. */
export type FbField = { size: 1 | 2 | 4 | 8; value: number } | { ref: number } | null;
/** Scalars are left out when they are what a reader takes for a field that is not there. */
const scalar = (size: 1 | 2 | 4 | 8) => (value: number, usual = 0): FbField => (value === usual ? null : { size, value });
export const i8 = scalar(1), i16 = scalar(2), i32 = scalar(4), i64 = scalar(8);
export const ref = (r: number | null): FbField => (r === null ? null : { ref: r });

/** Writes from the back to the front. References are distances from the end of the buffer. */
export class FbBuilder {
  private b = new Uint8Array(1024);
  private v = new DataView(this.b.buffer);
  private n = 0;
  /** The widest value so far, which the whole buffer is aligned to. */
  private widest = 4;
  /** Where the field offsets of tables are, by their content: tables alike share them. */
  private readonly shapes = new Map<string, number>();
  /** Reserves `size` bytes such that what follows them is aligned after `extra` more bytes. */
  private prep(align: number, extra: number): void {
    const pad = -(this.n + extra) & (align - 1);
    if (align > this.widest) this.widest = align;
    while (this.n + pad + extra + 16 > this.b.length) {
      const x = new Uint8Array(this.b.length * 2);
      x.set(this.b, x.length - this.b.length);
      this.b = x;
      this.v = new DataView(x.buffer);
    }
    this.n += pad;
  }
  private put(size: number, value: number): void {
    this.n += size;
    const p = this.b.length - this.n;
    if (size === 1) this.v.setInt8(p, value);
    else if (size === 2) this.v.setInt16(p, value, true);
    else if (size === 4) this.v.setInt32(p, value, true);
    else { this.v.setUint32(p, value >>> 0, true); this.v.setInt32(p + 4, Math.floor(value / 4294967296), true); }
  }
  private putRef(to: number): void { this.put(4, 0); this.v.setUint32(this.b.length - this.n, this.n - to, true); }

  string(s: string): number {
    const x = Buffer.from(s, 'utf8');
    this.prep(4, x.length + 1);
    this.n++;
    this.n += x.length;
    this.b.set(x, this.b.length - this.n);
    this.put(4, x.length);
    return this.n;
  }
  refs(items: readonly number[]): number {
    this.prep(4, items.length * 4);
    for (let i = items.length - 1; i >= 0; i--) this.putRef(items[i]!);
    this.put(4, items.length);
    return this.n;
  }
  i32s(items: readonly number[]): number {
    this.prep(4, items.length * 4);
    for (let i = items.length - 1; i >= 0; i--) this.put(4, items[i]!);
    this.put(4, items.length);
    return this.n;
  }
  /** A vector of structs of `width` 64-bit integers. */
  i64s(items: readonly number[], width = 1): number {
    this.prep(4, items.length * 8);
    this.prep(8, items.length * 8);
    for (let i = items.length - 1; i >= 0; i--) this.put(8, items[i]!);
    this.put(4, items.length / width);
    return this.n;
  }
  /** Fields are given with their numbers, in the order in which to write them. */
  table(...fields: readonly (readonly [number: number, value: FbField])[]): number {
    const start = this.n, at: number[] = [];
    for (const [k, f] of fields) {
      if (f === null) continue;
      const size = 'ref' in f ? 4 : f.size;
      this.prep(size, size);
      if ('ref' in f) this.putRef(f.ref); else this.put(f.size, f.value);
      at[k] = this.n;
    }
    this.prep(4, 4);
    this.put(4, 0);
    const table = this.n, shape = [4 + at.length * 2, table - start, ...Array.from(at, (x) => (x === undefined ? 0 : table - x))], key = shape.join();
    let known = this.shapes.get(key);
    if (known === undefined) {
      this.prep(2, 0);
      for (let i = shape.length - 1; i >= 0; i--) this.put(2, shape[i]!);
      this.shapes.set(key, (known = this.n));
    }
    this.v.setInt32(this.b.length - table, known - table, true);
    return table;
  }
  finish(root: number): Uint8Array {
    this.prep(this.widest, 4);
    this.putRef(root);
    return this.b.slice(this.b.length - this.n);
  }
}
