/* Thrift compact protocol, as far as Parquet needs it. */
import { DataFusionError } from './errors.ts';

export const TType = { Stop: 0, True: 1, False: 2, I8: 3, I16: 4, I32: 5, I64: 6, Double: 7, Binary: 8, List: 9, Set: 10, Map: 11, Struct: 12 } as const;
const err = (m: string): DataFusionError => new DataFusionError('PARQUET', `Parquet error: ${m}`);
const MAX_DEPTH = 64;
const utf8 = new TextDecoder('utf-8', { ignoreBOM: true });

/** Reads compact-protocol values. Every read is bounds-checked, so corrupt input ends in an error, never in a long loop. */
export class ThriftReader {
  readonly buf: Uint8Array;
  pos: number;
  readonly end: number;
  /** Wire type of the field `field()` found last. */
  type = 0;
  /** Element type of the list `list()` found last. */
  elem = 0;
  private readonly view: DataView;

  constructor(buf: Uint8Array, pos = 0, end = buf.length) {
    this.buf = buf;
    this.pos = pos;
    this.end = end;
    this.view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  }
  byte(): number {
    if (this.pos >= this.end) throw err('Unexpected end of Thrift data');
    return this.buf[this.pos++]!;
  }
  /** Unsigned varint. Exact up to 2^53, which covers every size and offset a real file can hold. */
  varint(): number {
    let b = this.byte();
    if (b < 128) return b;
    let v = b & 127, m = 128;
    for (let i = 0; i < 9; i++) {
      b = this.byte();
      v += (b & 127) * m;
      if (b < 128) return v;
      m *= 128;
    }
    throw err('Thrift integer is too long');
  }
  /** Zigzag integer (i16, i32 and i64 look the same). */
  int(): number { const v = this.varint(); return v % 2 === 0 ? v / 2 : -(v + 1) / 2; }
  i8(): number { return (this.byte() << 24) >> 24; }
  double(): number {
    if (this.pos + 8 > this.end) throw err('Unexpected end of Thrift data');
    const v = this.view.getFloat64(this.pos, true);
    this.pos += 8;
    return v;
  }
  /** Reads a field header. Returns the field id, or -1 at the end of the struct. */
  field(last: number): number {
    const b = this.byte();
    this.type = b & 15;
    if (this.type === TType.Stop) return -1;
    const delta = b >> 4;
    const id = delta !== 0 ? last + delta : this.int();
    return id < 0 ? 0x7fff : id;
  }
  /** Value of a boolean field: compact protocol keeps it in the field header. */
  bool(): boolean {
    if (this.type === TType.True) return true;
    if (this.type === TType.False) return false;
    throw err('Expected a Thrift boolean');
  }
  binary(): Uint8Array {
    const n = this.varint();
    if (n > this.end - this.pos) throw err('Unexpected end of Thrift data');
    const v = this.buf.subarray(this.pos, this.pos + n);
    this.pos += n;
    return v;
  }
  string(): string { return utf8.decode(this.binary()); }
  /** Reads a list header and returns its length, which can never exceed the bytes left. */
  list(): number {
    const b = this.byte();
    this.elem = b & 15;
    let n = b >> 4;
    if (n === 15) n = this.varint();
    if (n > this.end - this.pos) throw err(`Thrift list of ${n} elements does not fit in the ${this.end - this.pos} bytes left`);
    return n;
  }
  structList<T>(read: (r: ThriftReader) => T): T[] {
    const n = this.list();
    if (this.elem !== TType.Struct) throw err('Expected a Thrift list of structs');
    const out: T[] = [];
    for (let i = 0; i < n; i++) out.push(read(this));
    return out;
  }
  intList(): number[] {
    const n = this.list(), out: number[] = [];
    for (let i = 0; i < n; i++) out.push(this.int());
    return out;
  }
  skip(type: number = this.type, depth = 0): void {
    if (depth > MAX_DEPTH) throw err('Thrift data is nested too deeply');
    switch (type) {
      case TType.True: case TType.False: return;
      case TType.I8: this.byte(); return;
      case TType.I16: case TType.I32: case TType.I64: this.varint(); return;
      case TType.Double: this.double(); return;
      case TType.Binary: this.binary(); return;
      case TType.List: case TType.Set: {
        const n = this.list(), e = this.elem;
        for (let i = 0; i < n; i++) { if (e === TType.True || e === TType.False) this.byte(); else this.skip(e, depth + 1); }
        return;
      }
      case TType.Map: {
        const n = this.varint();
        if (n === 0) return;
        if (n > this.end - this.pos) throw err('Thrift map does not fit in the bytes left');
        const kv = this.byte();
        for (let i = 0; i < n; i++) for (const t of [kv >> 4, kv & 15]) { if (t === TType.True || t === TType.False) this.byte(); else this.skip(t, depth + 1); }
        return;
      }
      case TType.Struct: { let id = 0; while ((id = this.field(id)) >= 0) this.skip(this.type, depth + 1); return; }
      default: throw err(`Unknown Thrift type ${type}`);
    }
  }
}

/** Writes compact-protocol values into a growing buffer. */
export class ThriftWriter {
  private buf = new Uint8Array(256);
  private len = 0;
  private last = 0;
  private readonly stack: number[] = [];

  private room(n: number): void {
    if (this.len + n <= this.buf.length) return;
    const b = new Uint8Array(Math.max(this.buf.length * 2, this.len + n));
    b.set(this.buf.subarray(0, this.len));
    this.buf = b;
  }
  byte(b: number): void { this.room(1); this.buf[this.len++] = b; }
  varint(v: number): void {
    this.room(10);
    while (v >= 128) { this.buf[this.len++] = (v % 128) | 128; v = Math.floor(v / 128); }
    this.buf[this.len++] = v;
  }
  int(v: number): void { this.varint(v >= 0 ? v * 2 : -v * 2 - 1); }
  private header(id: number, type: number): void {
    const d = id - this.last;
    if (d > 0 && d < 16) this.byte((d << 4) | type);
    else { this.byte(type); this.int(id); }
    this.last = id;
  }
  i32(id: number, v: number | null | undefined): void { if (v !== null && v !== undefined) { this.header(id, TType.I32); this.int(v); } }
  i64(id: number, v: number | null | undefined): void { if (v !== null && v !== undefined) { this.header(id, TType.I64); this.int(v); } }
  i16(id: number, v: number): void { this.header(id, TType.I16); this.int(v); }
  i8(id: number, v: number): void { this.header(id, TType.I8); this.byte(v & 255); }
  bool(id: number, v: boolean | null | undefined): void { if (v !== null && v !== undefined) this.header(id, v ? TType.True : TType.False); }
  bytes(v: Uint8Array): void { this.varint(v.length); this.room(v.length); this.buf.set(v, this.len); this.len += v.length; }
  binary(id: number, v: Uint8Array | null | undefined): void { if (v !== null && v !== undefined) { this.header(id, TType.Binary); this.bytes(v); } }
  string(id: number, v: string | null | undefined): void { if (v !== null && v !== undefined) this.binary(id, Buffer.from(v, 'utf8')); }
  list(id: number, elem: number, n: number): void {
    this.header(id, TType.List);
    if (n < 15) this.byte((n << 4) | elem);
    else { this.byte(0xf0 | elem); this.varint(n); }
  }
  i64List(id: number, v: readonly number[]): void { this.list(id, TType.I64, v.length); for (const x of v) this.int(x); }
  /** Writes a struct-typed field. */
  struct(id: number, body: () => void): void { this.header(id, TType.Struct); this.element(body); }
  /** Writes a struct that has no field header: a list element or the outermost struct. */
  element(body: () => void): void {
    this.stack.push(this.last);
    this.last = 0;
    body();
    this.byte(0);
    this.last = this.stack.pop()!;
  }
  finish(): Uint8Array { return this.buf.subarray(0, this.len); }
}
