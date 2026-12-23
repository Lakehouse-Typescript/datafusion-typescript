/* Avro object container files. Types map to Arrow the way DataFusion (the arrow-avro crate) maps them. */
import { Buffer, isUtf8 } from 'node:buffer';
import { randomBytes } from 'node:crypto';
import { crc32, deflateRawSync, inflateRawSync, zstdCompressSync, zstdDecompressSync } from 'node:zlib';
import { RecordBatch } from '../arrow/batch.ts';
import { DataType as D, Field, Schema, isDecimal, mapKeyField, mapValueField, typeToString, type DataType, type StructType, type UnionType } from '../arrow/datatype.ts';
import { Vector, allocBig, isBig, type BigData, type Data } from '../arrow/vector.ts';
import { ByteQueue, joinBytes, type Chunks } from '../util/bytequeue.ts';
import { bunzip2, bzip2 } from '../util/bzip2.ts';
import { DataFusionError, arrowErr, notImpl } from '../util/errors.ts';
import { snappyCompress, snappyDecompress, snappyLength } from '../util/snappy.ts';
import { IntervalValue } from '../util/time.ts';
import { unxz, xz } from '../util/xz.ts';
import { StringColumn, asBuffer } from './textparse.ts';

const parseErr = (m: string): DataFusionError => arrowErr(`Avro error: Parser error: ${m}`);
const eofErr = (m: string): DataFusionError => arrowErr(`Avro error: EOF: ${m}`);
const schemaErr = (m: string): DataFusionError => arrowErr(`Parser error: ${m}`);
const MAGIC = Buffer.from([79, 98, 106, 1]);
/** Limits what a corrupt file can make us allocate. */
const MAX_BLOCK = 1 << 30;
const MAX_EMPTY_ITEMS = 1 << 26;

class Cursor {
  b: Uint8Array = new Uint8Array(0);
  view = new DataView(this.b.buffer);
  p = 0;
  end = 0;
  /** The last value that `long` could not return as a number. */
  big = 0n;
  /** How many more items without any bytes, such as nulls in an array, are allowed. */
  private empty = MAX_EMPTY_ITEMS;

  set(b: Uint8Array, p = 0, end = b.length): this { this.b = b; this.view = new DataView(b.buffer, b.byteOffset, b.byteLength); this.p = p; this.end = end; this.empty = MAX_EMPTY_ITEMS; return this; }

  /** A zigzag varint. NaN when the value is not a safe integer; `big` has it then. */
  long(): number {
    const { b, end } = this;
    let { p } = this, c = 0, lo = 0, mid = 0, hi = 0;
    for (let s = 0; s < 28; s += 7) {
      if (p >= end) throw parseErr('bad varint');
      c = b[p++]!;
      lo |= (c & 127) << s;
      if (c < 128) { this.p = p; return (lo >>> 1) ^ -(lo & 1); }
    }
    for (let s = 0; s < 28 && c >= 128; s += 7) { if (p >= end) throw parseErr('bad varint'); c = b[p++]!; mid |= (c & 127) << s; }
    if (c >= 128) {
      if (p >= end) throw parseErr('bad varint');
      c = b[p++]!;
      hi = c & 127;
      if (c >= 128) { c = p < end ? b[p++]! : 2; if (c > 1) throw parseErr('bad varint'); hi |= c << 7; }
    }
    this.p = p;
    const half = (lo >>> 1) + mid * 134217728 + hi * 36028797018963968, neg = (lo & 1) === 1;
    if (half < Number.MAX_SAFE_INTEGER) return neg ? -half - 1 : half;
    const x = BigInt(lo >>> 1) + BigInt(mid) * 134217728n + (BigInt(hi) << 55n);
    this.big = neg ? -x - 1n : x;
    return NaN;
  }
  int(): number { const v = this.long(), i = v | 0; if (i !== v) throw parseErr('varint overflow'); return i; }
  /** Moves past `n` bytes and returns where they started. */
  advance(n: number, what: string): number {
    const { p } = this;
    if (n > this.end - p) throw eofErr(`Unexpected EOF reading ${what}`);
    this.p = p + n;
    return p;
  }
  /** Moves past a length and that many bytes. */
  bytes(): number {
    const n = this.long();
    if (!(n >= 0)) throw parseErr('offset overflow reading avro bytes');
    return this.advance(n, 'bytes');
  }
  /** Checks that `n` items of at least `min` bytes can follow. */
  items(n: number, min: number): number {
    if (min === 0 ? !((this.empty -= n) >= 0) : !(n * min <= this.end - this.p)) throw eofErr(`Unexpected EOF reading a block of ${n} items`);
    return n;
  }
}

type Numbers = Int32Array | Float32Array | Float64Array | Uint8Array | Int8Array;
function grown<T extends Numbers>(a: T): T { const x = new (a.constructor as new (n: number) => T)(a.length * 2); x.set(a); return x; }
const trim = <T extends Numbers>(a: T, n: number): T => (n === a.length ? a : n * 2 > a.length ? a.subarray(0, n) : a.slice(0, n)) as T;

/** Reads the values of one schema node into a column, one value at a time. */
interface Column {
  read(): void;
  /** Adds a slot for a null. */
  nil(): void;
  skip(): void;
  /** The column so far, after which the next one starts. */
  take(): Vector;
}

/** Numbers of up to 32 bits and doubles. */
class NumberColumn<T extends Numbers> implements Column {
  private n = 0;
  private data: T;
  private readonly type: DataType;
  private readonly next: () => number;
  private readonly pass: () => void;
  constructor(type: DataType, data: T, next: () => number, pass: () => void) { this.type = type; this.data = data; this.next = next; this.pass = pass; }
  read(): void { const v = this.next(); if (this.n === this.data.length) this.data = grown(this.data); this.data[this.n++] = v; }
  nil(): void { if (this.n === this.data.length) this.data = grown(this.data); this.n++; }
  skip(): void { this.pass(); }
  take(): Vector { const { n, data } = this; this.n = 0; this.data = new (data.constructor as new (n: number) => T)(data.length); return new Vector(this.type, n, trim(data, n)); }
}

/** 64-bit integers and decimals. `next` gives NaN when the value is in `c.big`. */
class WideColumn implements Column {
  private n = 0;
  private data: Float64Array;
  private big: BigData | null = null;
  private readonly c: Cursor;
  private readonly type: DataType;
  private readonly next: () => number;
  private readonly pass: () => void;
  constructor(c: Cursor, type: DataType, cap: number, next: () => number, pass: () => void) { this.c = c; this.type = type; this.data = new Float64Array(cap); this.next = next; this.pass = pass; }
  private room(): void {
    if (this.n < this.data.length) return;
    this.data = grown(this.data);
    if (this.big !== null) this.big = this.widen(this.big);
  }
  private widen(from: ArrayLike<number | bigint>): BigData { const x = allocBig(this.type, this.data.length); for (let i = 0; i < this.n; i++) x[i] = BigInt(from[i]!); return x; }
  read(): void {
    const v = this.next();
    this.room();
    if (v !== v || this.big !== null) { this.big ??= this.widen(this.data); this.big[this.n++] = v !== v ? this.c.big : BigInt(v); } else this.data[this.n++] = v;
  }
  nil(): void { this.room(); this.n++; }
  skip(): void { this.pass(); }
  take(): Vector {
    const { n, big, data } = this, all: Data = big === null ? trim(data, n) : Array.isArray(big) ? big.slice(0, n) : big.slice(0, n);
    this.n = 0;
    this.big = null;
    this.data = new Float64Array(data.length);
    return new Vector(this.type, n, all);
  }
}

/** Values that are ranges of bytes, turned into a vector by `finish`. Fixed ones have `size` bytes, the others start with their length. */
class RangeColumn implements Column {
  private n = 0;
  private at: Int32Array;
  private readonly c: Cursor;
  private readonly size: number;
  private readonly finish: (at: Int32Array, n: number) => Vector;
  constructor(c: Cursor, size: number, cap: number, finish: (at: Int32Array, n: number) => Vector) { this.c = c; this.size = size; this.at = new Int32Array(cap * 2); this.finish = finish; }
  read(): void {
    const { c, n } = this, s = this.size < 0 ? c.bytes() : c.advance(this.size, 'fixed');
    if (n * 2 === this.at.length) this.at = grown(this.at);
    this.at[n * 2] = s;
    this.at[n * 2 + 1] = c.p;
    this.n = n + 1;
  }
  nil(): void { const n = this.n++; if (n * 2 === this.at.length) this.at = grown(this.at); this.at[n * 2] = this.at[n * 2 + 1] = 0; }
  skip(): void { if (this.size < 0) this.c.bytes(); else this.c.advance(this.size, 'fixed'); }
  take(): Vector { const { n } = this; this.n = 0; return this.finish(this.at, n); }
}

class NullColumn implements Column {
  private n = 0;
  read(): void { this.n++; }
  nil(): void { this.n++; }
  skip(): void { /* no bytes */ }
  take(): Vector { const { n } = this; this.n = 0; return Vector.nulls(D.Null, n); }
}

/** A union of null and one other type. */
class NullableColumn implements Column {
  private n = 0;
  private nulls = 0;
  private valid: Uint8Array;
  private readonly c: Cursor;
  private readonly inner: Column;
  private readonly nullAt: number;
  constructor(c: Cursor, inner: Column, nullAt: number, cap: number) { this.c = c; this.inner = inner; this.nullAt = nullAt; this.valid = new Uint8Array(cap); }
  private branch(): boolean { const k = this.c.long(); if (k !== 0 && k !== 1) throw parseErr(`Union branch index ${k} out of range (2 branches)`); return k !== this.nullAt; }
  private push(v: 0 | 1): void { if (this.n === this.valid.length) this.valid = grown(this.valid); this.valid[this.n++] = v; if (v === 0) this.nulls++; }
  read(): void { if (this.branch()) { this.inner.read(); this.push(1); } else { this.inner.nil(); this.push(0); } }
  nil(): void { this.inner.nil(); this.push(0); }
  skip(): void { if (this.branch()) this.inner.skip(); }
  take(): Vector {
    const v = this.inner.take(), { n, nulls, valid } = this;
    this.n = this.nulls = 0;
    if (nulls === 0 || v.type.kind === 'Null') return v;
    this.valid = new Uint8Array(valid.length);
    // An inner union with null knows about its own nulls and those of this one.
    if (v.validity !== null) return v;
    return new Vector(v.type, n, v.data, trim(valid, n), v.offsets, v.children, v.codes, v.dict);
  }
}

class RecordColumn implements Column {
  private n = 0;
  private readonly type: StructType;
  private readonly fields: readonly Column[];
  constructor(type: StructType, fields: readonly Column[]) { this.type = type; this.fields = fields; }
  read(): void { for (const f of this.fields) f.read(); this.n++; }
  nil(): void { for (const f of this.fields) f.nil(); this.n++; }
  skip(): void { for (const f of this.fields) f.skip(); }
  take(): Vector { const { n } = this; this.n = 0; return Vector.struct(this.type, this.fields.map((f) => f.take()), n); }
}

/** Arrays and maps: blocks of items, ended by an empty one. */
class ListColumn implements Column {
  private n = 0;
  private total = 0;
  private offsets: Int32Array;
  private readonly c: Cursor;
  private readonly type: DataType;
  private readonly item: Column;
  private readonly min: number;
  constructor(c: Cursor, type: DataType, item: Column, min: number, cap: number) { this.c = c; this.type = type; this.item = item; this.min = min; this.offsets = new Int32Array(cap + 1); }
  read(): void {
    const { c, item, min } = this;
    for (let k = c.long(); k !== 0; k = c.long()) {
      if (k < 0) { k = -k; c.long(); }
      c.items(k, min);
      for (let i = 0; i < k; i++) item.read();
      this.total += k;
    }
    this.nil();
  }
  nil(): void { if (++this.n === this.offsets.length) this.offsets = grown(this.offsets); this.offsets[this.n] = this.total; }
  skip(): void {
    const { c, item, min } = this;
    for (let k = c.long(); k !== 0; k = c.long()) {
      if (k < 0) c.bytes();
      else { c.items(k, min); for (let i = 0; i < k; i++) item.skip(); }
    }
  }
  take(): Vector { const { n, offsets } = this; this.n = this.total = 0; this.offsets = new Int32Array(offsets.length); return Vector.list(this.type, trim(offsets, n + 1), this.item.take()); }
}

class UnionColumn implements Column {
  private n = 0;
  private ids: Int8Array;
  private offsets: Int32Array;
  private readonly counts: number[];
  private readonly c: Cursor;
  private readonly type: UnionType;
  private readonly branches: readonly Column[];
  constructor(c: Cursor, type: UnionType, branches: readonly Column[], cap: number) { this.c = c; this.type = type; this.branches = branches; this.counts = branches.map(() => 0); this.ids = new Int8Array(cap); this.offsets = new Int32Array(cap); }
  private branch(): number { const k = this.c.long(), n = this.branches.length; if (!(k >= 0 && k < n)) throw parseErr(`Union branch index ${k} out of range (${n} branches)`); return k; }
  private push(k: number): void { if (this.n === this.ids.length) { this.ids = grown(this.ids); this.offsets = grown(this.offsets); } this.ids[this.n] = k; this.offsets[this.n++] = this.counts[k]!++; }
  read(): void { const k = this.branch(); this.branches[k]!.read(); this.push(k); }
  nil(): void { this.branches[0]!.nil(); this.push(0); }
  skip(): void { this.branches[this.branch()]!.skip(); }
  take(): Vector { const { n } = this; this.n = 0; this.counts.fill(0); return Vector.union(this.type, this.ids.slice(0, n), this.offsets.slice(0, n), this.branches.map((b) => b.take())); }
}

/**
 * A schema node. `min` is the least number of bytes a value has, `label` its name as a union branch and `base`, when that
 * differs, the primitive type behind it; `cap` is a first guess for the number of rows.
 */
interface Node { readonly type: DataType; readonly nullable: boolean; readonly min: number; readonly label: string; readonly base?: string; make(c: Cursor, cap: number): Column }

const skipLong = (c: Cursor) => (): void => { c.long(); };
const intNode = (type: DataType, label = 'int'): Node => ({ type, nullable: false, min: 1, label, base: 'int', make: (c, cap) => new NumberColumn(type, new Int32Array(cap), () => c.int(), skipLong(c)) });
const longNode = (type: DataType, label = 'long'): Node => ({ type, nullable: false, min: 1, label, base: 'long', make: (c, cap) => new WideColumn(c, type, cap, () => c.long(), skipLong(c)) });
const PRIMITIVE: Record<string, Node> = {
  null: { type: D.Null, nullable: false, min: 0, label: 'null', make: () => new NullColumn() },
  boolean: { type: D.Boolean, nullable: false, min: 1, label: 'boolean', make: (c, cap) => new NumberColumn(D.Boolean, new Uint8Array(cap), () => (c.b[c.advance(1, 'bool')]! === 0 ? 0 : 1), () => { c.advance(1, 'bool'); }) },
  int: intNode(D.Int32),
  long: longNode(D.Int64),
  float: { type: D.Float32, nullable: false, min: 4, label: 'float', make: (c, cap) => new NumberColumn(D.Float32, new Float32Array(cap), () => c.view.getFloat32(c.advance(4, 'float'), true), () => { c.advance(4, 'float'); }) },
  double: { type: D.Float64, nullable: false, min: 8, label: 'double', make: (c, cap) => new NumberColumn(D.Float64, new Float64Array(cap), () => c.view.getFloat64(c.advance(8, 'double'), true), () => { c.advance(8, 'double'); }) },
  bytes: rangeNode(D.Binary, -1, 'bytes', (c) => (at, n) => new Vector(D.Binary, n, Array.from({ length: n }, (_, i) => c.b.subarray(at[i * 2]!, at[i * 2 + 1]!)))),
  string: rangeNode(D.Utf8, -1, 'string', (c) => {
    const strings = new StringColumn(D.Utf8);
    let known: Vector | null = null;
    return (at, n) => {
      const v = strings.read({ b: c.b, P: at, base: 0, step: 2, n, valid: null, ascii: false });
      // Replacement characters are the only trace that invalid bytes leave in the text.
      const text = v.dict === null || v.dict !== known ? ((v.dict ?? v).data as string[]) : [];
      known = v.dict;
      if (text.some((s) => s.includes('\ufffd'))) for (let i = 0; i < n; i++) if (!isUtf8(c.b.subarray(at[i * 2]!, at[i * 2 + 1]!))) throw arrowErr('Invalid argument error: Encountered non UTF-8 data');
      return v;
    };
  }),
};
function rangeNode(type: DataType, size: number, label: string, finish: (c: Cursor) => (at: Int32Array, n: number) => Vector): Node {
  return { type, nullable: false, min: size < 0 ? 1 : size, label, make: (c, cap) => new RangeColumn(c, size, cap, finish(c)) };
}

const HEX = Uint8Array.from({ length: 256 }, (_, i) => (i >= 48 && i < 58 ? i - 48 : (i | 32) >= 97 && (i | 32) < 103 ? (i | 32) - 87 : 255));
/** The bytes of a UUID in any of its usual spellings. */
function parseUuid(b: Uint8Array, s: number, e: number): Uint8Array {
  const out = new Uint8Array(16), text = (): string => asBuffer(b).toString('utf8', s, e), bad = (): DataFusionError => parseErr(`Failed to parse uuid: failed to parse a UUID`);
  let p = s, q = e;
  if (q - p === 45 && text().startsWith('urn:uuid:')) p += 9;
  else if (q - p === 38 && b[p] === 123 && b[q - 1] === 125) { p++; q--; }
  const dashes = q - p === 36;
  if (!dashes && q - p !== 32) throw bad();
  for (let i = 0; i < 16; i++) {
    if (dashes && (i === 4 || i === 6 || i === 8 || i === 10) && b[p++] !== 45) throw bad();
    const h = HEX[b[p++]!]!, l = HEX[b[p++]!]!;
    if ((h | l) > 15) throw bad();
    out[i] = (h << 4) | l;
  }
  return out;
}
const uuidNode = (size: number, label: string): Node => rangeNode(D.FixedSizeBinary(16), size, label, (c) => (at, n) => new Vector(D.FixedSizeBinary(16), n, Array.from({ length: n }, (_, i) => {
  const s = at[i * 2]!, e = at[i * 2 + 1]!;
  return e === 0 ? new Uint8Array(16) : size > 0 ? c.b.subarray(s, e) : parseUuid(c.b, s, e);
})));

/** A two's complement big-endian integer of any length. NaN when it is in `c.big`. */
function bigEndian(c: Cursor, s: number, e: number, width: number): number {
  const { b } = c;
  const sign = e > s && b[s]! > 127 ? 255 : 0;
  if (e - s > width) {
    let extra = e - s - width, ok = true;
    for (let p = s; extra > 0; p++, extra--) if (b[p] !== sign) ok = false;
    if (!ok || (b[e - width]! > 127) !== (sign === 255)) throw parseErr(`Decimal value with ${e - s} bytes cannot be represented in ${width} bytes without overflow`);
  }
  let p = s;
  while (p < e - 1 && b[p] === sign && b[p + 1]! > 127 === (sign === 255)) p++;
  if (e - p <= 6) { let v = sign === 255 ? -1 : 0; for (; p < e; p++) v = v * 256 + b[p]!; return v; }
  const v = BigInt.asIntN((e - p) * 8, BigInt(`0x${asBuffer(b).toString('hex', p, e)}`));
  if (v <= Number.MAX_SAFE_INTEGER && v >= -Number.MAX_SAFE_INTEGER) return Number(v);
  c.big = v;
  return NaN;
}
function decimalNode(attrs: Json, size: number, label: string): Node {
  const precision = Number(attrs['precision'] ?? 10), scale = Number(attrs['scale'] ?? 0);
  if (!Number.isInteger(precision) || precision < 1 || !Number.isInteger(scale) || scale < 0) throw schemaErr(`Decimal has invalid precision or scale: precision=${precision}, scale=${scale}`);
  if (scale > precision) throw schemaErr(`Decimal has invalid scale > precision: scale=${scale}, precision=${precision}`);
  if (precision > 76) throw schemaErr(`Decimal precision ${precision} exceeds maximum supported by Arrow (76)`);
  const type = precision > 38 ? D.Decimal256(precision, scale) : D.Decimal128(precision, scale), width = precision > 38 ? 32 : 16;
  return {
    type, nullable: false, min: size < 0 ? 1 : size, label,
    make: (c, cap) => (size < 0
      ? new WideColumn(c, type, cap, () => { const s = c.bytes(); return bigEndian(c, s, c.p, width); }, () => { c.bytes(); })
      : new WideColumn(c, type, cap, () => { const s = c.advance(size, 'fixed'); return bigEndian(c, s, c.p, width); }, () => { c.advance(size, 'fixed'); })),
  };
}
const durationNode = (label: string): Node => rangeNode(D.Interval('MonthDayNano'), 12, label, (c) => (at, n) => new Vector(D.Interval('MonthDayNano'), n, Array.from({ length: n }, (_, i) => {
  if (at[i * 2 + 1] === 0) return new IntervalValue(0, 0, 0n);
  const u = (k: number): number => c.view.getUint32(at[i * 2]! + k, true), months = u(0), days = u(4);
  if (months > 0x7fffffff || days > 0x7fffffff) throw parseErr(`Duration of ${months} months and ${days} days is out of range`);
  return new IntervalValue(months, days, BigInt(u(8)) * 1000000n);
})));

type Json = Record<string, unknown>;
const isObject = (x: unknown): x is Json => typeof x === 'object' && x !== null && !Array.isArray(x);
const LOGICAL: Record<string, (() => Node) | undefined> = {
  'int date': () => intNode(D.Date32, 'date'), 'int time-millis': () => intNode(D.Time32('Millisecond'), 'time_millis'), 'long time-micros': () => longNode(D.Time64('Microsecond'), 'time_micros'),
  'string uuid': () => ({ ...uuidNode(-1, 'uuid'), base: 'string' }),
};

for (const [name, unit] of [['millis', 'Millisecond'], ['micros', 'Microsecond'], ['nanos', 'Nanosecond']] as const) {
  LOGICAL[`long timestamp-${name}`] = () => longNode(D.Timestamp(unit, '+00:00'), `timestamp_${name}_utc`);
  LOGICAL[`long local-timestamp-${name}`] = () => longNode(D.Timestamp(unit, null), `timestamp_${name}_local`);
}

class SchemaParser {
  private readonly named = new Map<string, Node>();

  /** The columns of the top level record. */
  root(json: unknown): Node[] {
    if (!isObject(json) || (json['type'] !== 'record' && json['type'] !== 'error') || !Array.isArray(json['fields']) || typeof json['name'] !== 'string') throw schemaErr(`Expected a Record schema to build an AvroField, but got ${JSON.stringify(json)}`);
    const { nodes, names } = this.record(json, '', 0);
    this.names = names;
    return nodes;
  }
  names: string[] = [];

  private record(t: Json, ns: string, depth: number): { nodes: Node[]; names: string[] } {
    const nodes: Node[] = [], names: string[] = [], [, space] = this.fullName(t, ns);
    for (const f of t['fields'] as unknown[]) {
      if (!isObject(f) || typeof f['name'] !== 'string') throw schemaErr(`Invalid field in record: ${JSON.stringify(f)}`);
      names.push(f['name']);
      // Some writers put the attributes of a type next to the field's name.
      nodes.push(this.node(f['type'], space, depth + 1));
    }
    return { nodes, names };
  }
  private fullName(t: Json, ns: string): [name: string, namespace: string] {
    const name = t['name'];
    if (typeof name !== 'string' || name === '') throw schemaErr(`Missing name in ${JSON.stringify(t)}`);
    const dot = name.lastIndexOf('.');
    if (dot >= 0) return [name, name.slice(0, dot)];
    const space = typeof t['namespace'] === 'string' ? t['namespace'] : ns;
    return [space === '' ? name : `${space}.${name}`, space];
  }
  private node(t: unknown, ns: string, depth: number): Node {
    if (depth > 100) throw schemaErr('Avro schema is nested too deeply');
    if (typeof t === 'string') {
      const found = Object.hasOwn(PRIMITIVE, t) ? PRIMITIVE[t] : this.named.get(t.includes('.') || ns === '' ? t : `${ns}.${t}`);
      if (found === undefined) throw schemaErr(`Failed to resolve ${t.includes('.') ? t : `${ns}.${t}`}`);
      return found;
    }
    if (Array.isArray(t)) return this.union(t, ns, depth);
    if (!isObject(t)) throw schemaErr(`Invalid Avro type ${JSON.stringify(t)}`);
    const { type } = t, logical = typeof t['logicalType'] === 'string' ? t['logicalType'] : '';
    if (typeof type !== 'string') return this.node(type, ns, depth + 1);
    switch (type) {
      case 'record': case 'error': {
        if (!Array.isArray(t['fields'])) throw schemaErr(`Missing fields in ${JSON.stringify(t)}`);
        const [name] = this.fullName(t, ns), { nodes, names } = this.record(t, ns, depth), struct = D.Struct(nodes.map((n, i) => new Field(names[i]!, n.type, n.nullable))) as StructType;
        return this.define(name, { type: struct, nullable: false, min: nodes.reduce((a, n) => a + n.min, 0), label: name, make: (c, cap) => new RecordColumn(struct, nodes.map((n) => n.make(c, cap))) });
      }
      case 'enum': {
        const [name] = this.fullName(t, ns), { symbols } = t;
        if (!Array.isArray(symbols) || !symbols.every((s) => typeof s === 'string')) throw schemaErr(`Invalid symbols in enum ${name}`);
        const n = symbols.length, dict = new Vector(D.Utf8, Math.max(n, 1), n === 0 ? [''] : symbols as string[]), dtype = D.Dictionary(D.Int32, D.Utf8);
        const check = (c: Cursor) => (): number => { const k = c.int(); if (k < 0 || k >= n) throw arrowErr(`Invalid argument error: Invalid dictionary key ${k}, expected 0 <= key < ${n}`); return k; };
        return this.define(name, { type: dtype, nullable: false, min: 1, label: name, make: (c, cap) => {
          const codes = new NumberColumn(D.Int32, new Int32Array(cap), check(c), skipLong(c));
          return { read: () => { codes.read(); }, nil: () => { codes.nil(); }, skip: () => { codes.skip(); }, take: () => Vector.encoded(dtype, codes.take().data as Int32Array, dict) };
        } });
      }
      case 'fixed': {
        const [name] = this.fullName(t, ns), size = Number(t['size']);
        if (!Number.isInteger(size) || size < 0 || size > 0x7fffffff) throw schemaErr(`Invalid size in fixed ${name}`);
        const type = D.FixedSizeBinary(size);
        return this.define(name, logical === 'decimal' ? decimalNode(t, size, name) : logical === 'duration' && size === 12 ? durationNode(name) : logical === 'uuid' && size === 16 ? uuidNode(16, name)
          : rangeNode(type, size, name, (c) => (at, n) => new Vector(type, n, Array.from({ length: n }, (_, i) => (at[i * 2 + 1] === 0 ? new Uint8Array(size) : c.b.subarray(at[i * 2]!, at[i * 2 + 1]!))))));
      }
      case 'array': {
        const item = this.node(t['items'], ns, depth + 1), type = D.List(new Field('item', item.type, item.nullable));
        return { type, nullable: false, min: 1, label: 'array', make: (c, cap) => new ListColumn(c, type, item.make(c, cap), item.min, cap) };
      }
      case 'map': {
        const value = this.node(t['values'], ns, depth + 1), base = D.Map(D.Utf8, value.type), entry = D.Struct([mapKeyField(base), new Field(mapValueField(base).name, value.type, value.nullable)]) as StructType;
        const type: DataType = { ...base, entries: new Field(base.entries.name, entry, false) };
        return { type, nullable: false, min: 1, label: 'map', make: (c, cap) => new ListColumn(c, type, new RecordColumn(entry, [PRIMITIVE['string']!.make(c, cap), value.make(c, cap)]), 1 + value.min, cap) };
      }
      case 'bytes': if (logical === 'decimal') return { ...decimalNode(t, -1, 'decimal'), base: 'bytes' }; break;
      default:
    }
    return LOGICAL[`${type} ${logical}`]?.() ?? this.node(type, ns, depth + 1);
  }
  private define(name: string, node: Node): Node { this.named.set(name, node); return node; }

  private union(t: readonly unknown[], ns: string, depth: number): Node {
    const nodes = t.map((x) => this.node(x, ns, depth + 1)), [a, b] = nodes;
    if (nodes.length === 2) {
      const nullAt = a!.label === 'null' ? 0 : b!.label === 'null' ? 1 : -1, inner = nullAt === 0 ? b! : a!;
      if (nullAt >= 0) return { type: inner.type, nullable: true, min: 1, label: 'union', make: (c, cap) => new NullableColumn(c, inner.make(c, cap), nullAt, cap) };
    }
    const seen = new Set<string>();
    for (const { label, base = label } of nodes) {
      if (seen.has(base)) throw arrowErr(`Schema error: Avro union contains duplicate branch type: ${Object.hasOwn(PRIMITIVE, base) ? 'primitive ' : ''}${base}`);
      seen.add(base);
    }
    if (nodes.length > 127) throw notImpl(`Avro union with ${nodes.length} branches`);
    const type = D.Union(nodes.map((n, i): [number, Field] => [i, new Field(n.label, n.type, n.nullable)]), 'Dense') as UnionType;
    return { type, nullable: seen.has('null'), min: 1, label: 'union', make: (c, cap) => new UnionColumn(c, type, nodes.map((n) => n.make(c, cap)), cap) };
  }
}

/** How the blocks of an Avro file are compressed. */
export type AvroCodec = 'null' | 'deflate' | 'snappy' | 'zstandard' | 'bzip2' | 'xz';
const isCodec = (s: string): s is AvroCodec => ['null', 'deflate', 'snappy', 'zstandard', 'bzip2', 'xz'].includes(s);

async function gather(chunks: AsyncIterable<Uint8Array>): Promise<Uint8Array> {
  const all: Uint8Array[] = [];
  let n = 0;
  for await (const c of chunks) { all.push(c); n += c.length; if (n > MAX_BLOCK) throw parseErr('Avro block is too large'); }
  return joinBytes(all, n);
}
async function decompressBlock(b: Uint8Array, codec: AvroCodec): Promise<Uint8Array> {
  try {
    switch (codec) {
      case 'null': return b;
      case 'deflate': return inflateRawSync(b, { maxOutputLength: MAX_BLOCK });
      case 'zstandard': return zstdDecompressSync(b, { maxOutputLength: MAX_BLOCK });
      case 'bzip2': return await gather(bunzip2([b]));
      case 'xz': return await gather(unxz([b]));
      case 'snappy': {
        const n = b.length - 4, body = b.subarray(0, Math.max(n, 0));
        // A snappy copy takes at least two bytes for 64.
        if (n < 1 || snappyLength(body) > n * 64) throw parseErr('Invalid Snappy block');
        const out = snappyDecompress(body);
        if (crc32(out) !== asBuffer(b).readUInt32BE(n)) throw parseErr('Snappy CRC mismatch');
        return out;
      }
    }
  } catch (e) {
    if (e instanceof DataFusionError && e.code !== 'PARQUET') throw e;
    throw arrowErr(`External error: ${codec}: ${e instanceof DataFusionError ? e.detail : (e as Error).message}`);
  }
}

/** What to read of an Avro file. */
export interface AvroReadOptions {
  /** Which columns to read, by position in the file's schema. */
  readonly projection?: readonly number[] | undefined;
  /** Rows per batch at most. */
  readonly batchSize?: number | undefined;
}

/** Reads an Avro object container file from pieces of its bytes. `AvroReader.open` reads the header. */
export class AvroReader {
  readonly schema: Schema;
  readonly codec: AvroCodec;
  private readonly q: ByteQueue;
  private readonly nodes: readonly Node[];
  private readonly sync: Uint8Array;
  private constructor(q: ByteQueue, schema: Schema, codec: AvroCodec, nodes: readonly Node[], sync: Uint8Array) { this.q = q; this.schema = schema; this.codec = codec; this.nodes = nodes; this.sync = sync; }

  static async open(chunks: Chunks): Promise<AvroReader> {
    const q = new ByteQueue(chunks);
    try {
      const eof = (): DataFusionError => eofErr('Unexpected EOF while reading Avro header');
      if (!(await q.need(4))) throw eof();
      if (!MAGIC.equals(q.take(4))) throw parseErr('Incorrect avro magic');
      const meta = new Map<string, Uint8Array>();
      for (let k = await varint(q, eof); k !== 0; k = await varint(q, eof)) {
        if (k < 0) { k = -k; await varint(q, eof); }
        for (; k > 0; k--) {
          const pair: Uint8Array[] = [];
          for (let j = 0; j < 2; j++) { const n = await varint(q, eof); if (!(n >= 0 && n <= MAX_BLOCK && await q.need(n))) throw eof(); pair.push(q.take(n)); }
          meta.set(asBuffer(pair[0]!).toString(), pair[1]!);
        }
      }
      if (!(await q.need(16))) throw eof();
      const sync = q.take(16), text = meta.get('avro.schema'), codec = meta.has('avro.codec') ? asBuffer(meta.get('avro.codec')!).toString() : 'null';
      if (text === undefined) throw parseErr('No Avro schema present in file header');
      let json: unknown;
      try { json = JSON.parse(asBuffer(text).toString()); } catch (e) { throw parseErr(`Failed to parse Avro schema JSON: ${(e as Error).message}`); }
      const parser = new SchemaParser(), nodes = parser.root(json);
      if (!isCodec(codec)) throw parseErr(`Unrecognized compression codec '${codec}'`);
      return new AvroReader(q, new Schema(nodes.map((n, i) => new Field(parser.names[i]!, n.type, n.nullable))), codec, nodes, sync);
    } catch (e) { await q.close(); throw e; }
  }

  async *batches({ projection, batchSize = 8192 }: AvroReadOptions = {}): AsyncGenerator<RecordBatch> {
    const { q, nodes, sync } = this, c = new Cursor(), size = Math.max(1, batchSize), cap = Math.min(size, 8192);
    const schema = projection === undefined ? this.schema : this.schema.project([...projection]);
    const columns = nodes.map((n, i) => (projection === undefined || projection.includes(i) ? n.make(c, cap) : null));
    // Reads every field in the order of the file, skipping those that nobody asked for.
    const steps = nodes.map((n, i): Pick<Column, 'read'> => { const col = columns[i]; if (col != null) return col; const s = n.make(c, 1); return { read: () => { s.skip(); } }; });
    while (steps.length > 0 && nodes[steps.length - 1]!.min === 0 && columns[steps.length - 1] === null) steps.pop();
    const take = (rows: number): RecordBatch => { const all = columns.map((x) => x?.take() ?? null); return new RecordBatch(schema, projection === undefined ? all as Vector[] : projection.map((i) => all[i]!), rows); };
    const min = nodes.reduce((a, n) => a + n.min, 0);
    // Small blocks are put together until they fill a batch, large ones are cut up.
    let group: { rows: number; body: Uint8Array }[] = [], rows = 0;
    const flush = function* (): Generator<RecordBatch> {
      if (group.length === 0) return;
      const parts = group, body = joinBytes(parts.map((g) => g.body));
      let start = 0, have = 0;
      group = [];
      rows = 0;
      for (const g of parts) {
        c.set(body, start, start + g.body.length);
        for (let left = g.rows; left > 0;) {
          const k = Math.min(left, size - have);
          for (let i = 0; i < k; i++) for (const s of steps) s.read();
          left -= k;
          have += k;
          if (have === size) { yield take(have); have = 0; }
        }
        start += g.body.length;
        if (c.p !== start) throw parseErr(`Avro block has ${start - c.p} bytes left over after its last record`);
      }
      if (have > 0) yield take(have);
    };
    const eof = (): DataFusionError => eofErr('Unexpected EOF while reading Avro block');
    try {
      while (await q.need(1)) {
        const n = await varint(q, eof), len = await varint(q, eof);
        if (!(n >= 0)) throw parseErr(`Block count cannot be negative, got ${n}`);
        if (!(len >= 0)) throw parseErr(`Block size cannot be negative, got ${len}`);
        if (len > MAX_BLOCK || !(await q.need(len + 16))) throw eof();
        const data = q.take(len);
        if (!asBuffer(sync).equals(q.take(16))) throw parseErr('Avro block sync marker does not match file header');
        if (n === 0) continue;
        const body = await decompressBlock(data, this.codec);
        if (n * min > body.length || (min === 0 && n > MAX_EMPTY_ITEMS)) throw eofErr(`Unexpected EOF reading ${n} records`);
        if (rows + n > size) yield* flush();
        group.push({ rows: n, body });
        rows += n;
        if (rows >= size) yield* flush();
      }
      yield* flush();
    } finally { await q.close(); }
  }
  /** Lets go of the source when `batches` is not used. */
  async close(): Promise<void> { await this.q.close(); }
}
async function varint(q: ByteQueue, eof: () => DataFusionError): Promise<number> {
  if (!(await q.need(10)) && q.length === 0) throw eof();
  const c = new Cursor().set(q.buf, q.pos, q.end), v = c.long();
  q.pos = c.p;
  if (v !== v) throw parseErr(`Length ${c.big} is out of range`);
  return v;
}

/** The Arrow schema of an Avro file. Reads its header only. */
export async function inferAvroSchema(chunks: Chunks): Promise<Schema> { const r = await AvroReader.open(chunks); await r.close(); return r.schema; }
/** The rows of an Avro file in batches. */
export async function* readAvro(chunks: Chunks, options: AvroReadOptions = {}): AsyncGenerator<RecordBatch> { yield* (await AvroReader.open(chunks)).batches(options); }

/** How an Avro file is written. */
export interface AvroWriteOptions { readonly codec?: AvroCodec; /** For deflate, zstandard and bzip2. */ readonly compressionLevel?: number }

/** A growing buffer of Avro values. */
class Out {
  b = Buffer.allocUnsafe(1 << 16);
  n = 0;
  room(k: number): void { if (this.n + k > this.b.length) { const x = Buffer.allocUnsafe((this.n + k) * 2); x.set(this.b.subarray(0, this.n)); this.b = x; } }
  byte(v: number): void { this.room(1); this.b[this.n++] = v; }
  long(v: number | bigint): void {
    this.room(10);
    const { b } = this;
    if (typeof v === 'bigint') { let x = (v << 1n) ^ (v >> 63n); for (; x > 127n; x >>= 7n) b[this.n++] = Number(x & 127n) | 128; b[this.n++] = Number(x); return; }
    let x = v < 0 ? -v * 2 - 1 : v * 2;
    if (x > Number.MAX_SAFE_INTEGER) { this.long(BigInt(v)); return; }
    for (; x > 0x7fffffff; x = Math.floor(x / 128)) b[this.n++] = (x % 128) | 128;
    for (; x > 127; x >>>= 7) b[this.n++] = (x & 127) | 128;
    b[this.n++] = x;
  }
  raw(v: Uint8Array): void { this.room(v.length); this.b.set(v, this.n); this.n += v.length; }
  bytes(v: Uint8Array): void { this.long(v.length); this.raw(v); }
  text(s: string): void { const k = Buffer.byteLength(s); this.long(k); this.room(k); this.n += this.b.write(s, this.n, 'utf8'); }
  take(): Uint8Array { const x = Uint8Array.from(this.b.subarray(0, this.n)); this.n = 0; return x; }
}

/** The Avro schema of an Arrow schema, as DataFusion writes it. */
export function avroSchemaOf(schema: Schema): Json {
  const used = new Set(['topLevelRecord']);
  const unique = (base: string): string => { const clean = base.replace(/[^A-Za-z0-9_]/g, '_').replace(/^(?=[0-9]|$)/, '_'); let s = clean; for (let i = 1; used.has(s); i++) s = `${clean}_${i}`; used.add(s); return s; };
  const attrs = (meta: Readonly<Record<string, string>>): Json => Object.fromEntries(Object.entries(meta).filter(([k]) => !k.startsWith('avro.') && !k.startsWith('ARROW:')));
  const nullable = (f: Field): unknown => { const t = node(f.type, f.name); return f.nullable ? ['null', t] : t; };
  const node = (t: DataType, name: string): unknown => {
    if (isDecimal(t)) {
      if (t.scale < 0) throw arrowErr(`Schema error: Invalid Avro decimal for field '${name}': scale (${t.scale}) must be >= 0`);
      return { logicalType: 'decimal', precision: t.precision, scale: t.scale, type: 'bytes' };
    }
    const local = (tz: string | null, unit: string): Json => ({ type: 'long', logicalType: `${tz === null ? 'local-' : ''}timestamp-${unit}` });
    switch (t.kind) {
      case 'Null': return 'null';
      case 'Boolean': return 'boolean';
      case 'Int8': case 'Int16': case 'Int32': case 'UInt8': case 'UInt16': return 'int';
      case 'UInt32': case 'Int64': case 'UInt64': case 'Duration': return 'long';
      case 'Float16': case 'Float32': return 'float';
      case 'Float64': return 'double';
      case 'Utf8': case 'LargeUtf8': case 'Utf8View': return 'string';
      case 'Binary': case 'LargeBinary': case 'BinaryView': return 'bytes';
      case 'FixedSizeBinary': return { type: 'fixed', name: unique(name), size: t.size };
      case 'Date32': return { type: 'int', logicalType: 'date' };
      case 'Date64': return local(null, 'millis');
      case 'Time32': return { type: 'int', logicalType: 'time-millis' };
      case 'Time64': return { type: 'long', logicalType: 'time-micros' };
      case 'Timestamp': return local(t.tz, t.unit === 'Nanosecond' ? 'nanos' : t.unit === 'Microsecond' ? 'micros' : 'millis');
      case 'Interval': return { type: 'fixed', name: unique(name), size: 12, logicalType: 'duration' };
      case 'List': case 'LargeList': case 'ListView': case 'LargeListView': case 'FixedSizeList': return { type: 'array', items: nullable(new Field(name, t.item.type, t.item.nullable)) };
      case 'Map': {
        const key = mapKeyField(t).type, value = mapValueField(t);
        if (key.kind !== 'Utf8' && key.kind !== 'LargeUtf8' && key.kind !== 'Utf8View') throw arrowErr(`Schema error: Avro map requires string keys; Arrow key type must be Utf8/LargeUtf8, found: ${typeToString(key)}`);
        return { type: 'map', values: nullable(new Field(name, value.type, value.nullable)) };
      }
      case 'Struct': return { type: 'record', name: unique(name), fields: t.fields.map((f) => ({ name: f.name, type: nullable(f), ...attrs(f.metadata) })) };
      case 'Dictionary': return node(t.value, name);
      case 'RunEndEncoded': return node(t.values.type, name);
      case 'Union': throw notImpl('Writing unions as Avro');
    }
  };
  return { type: 'record', name: 'topLevelRecord', fields: schema.fields.map((f) => ({ name: f.name, type: nullable(f), ...attrs(f.metadata) })), ...attrs(schema.metadata) };
}

/** Writes slot `i` of `v` to `out`. */
type Put = (i: number) => void;
function putter(out: Out, v: Vector, name: string, nullable: boolean): Put {
  const put = values(out, v), missing = (): never => { throw arrowErr(`Invalid argument error: Avro field '${name}' is not nullable but has a null`); };
  if (v.type.kind === 'Null') return nullable ? () => { out.byte(0); } : () => undefined;
  if (!nullable) return v.nullCount === 0 ? put : (i) => { if (!v.isValid(i)) missing(); put(i); };
  // Null is the first branch of the union.
  return v.nullCount === 0 ? (i) => { out.byte(2); put(i); } : (i) => { if (v.isValid(i)) { out.byte(2); put(i); } else out.byte(0); };
}
function values(out: Out, v: Vector): Put {
  const { type: t } = v;
  if (v.codes !== null) { const put = values(out, v.dict!), { codes } = v; return (i) => { put(codes[i]!); }; }
  const data = v.data as ArrayLike<number | bigint>, scaled = (by: number): Put => (i) => { const x = data[i]!; out.long(typeof x === 'number' && Number.isSafeInteger(x * by) ? x * by : BigInt(x) * BigInt(by)); };
  const micros: Put = (i) => { const x = data[i]!; out.long(typeof x === 'number' ? Math.trunc(x / 1000) : x / 1000n); };
  if (isDecimal(t)) return (i) => { out.bytes(minimalBytes(BigInt(data[i]!))); };
  switch (t.kind) {
    case 'Boolean': return (i) => { out.byte(Number(data[i])); };
    case 'Float16': case 'Float32': return (i) => { out.room(4); out.n = out.b.writeFloatLE(data[i] as number, out.n); };
    case 'Float64': return (i) => { out.room(8); out.n = out.b.writeDoubleLE(data[i] as number, out.n); };
    case 'UInt64': return isBig(v.data) ? (i) => { const x = data[i] as bigint; if (x >> 63n !== 0n) throw arrowErr(`Avro error: Invalid argument: UInt64 value ${x} is too large for an Avro long`); out.long(x); } : scaled(1);
    case 'Time32': case 'Timestamp': return scaled(t.unit === 'Second' ? 1000 : 1);
    case 'Time64': return t.unit === 'Nanosecond' ? micros : scaled(1);
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': { const text = v.data as string[]; return (i) => { out.text(text[i]!); }; }
    case 'Binary': case 'LargeBinary': case 'BinaryView': { const bytes = v.data as Uint8Array[]; return (i) => { out.bytes(bytes[i]!); }; }
    case 'FixedSizeBinary': { const bytes = v.data as Uint8Array[]; return (i) => { out.raw(bytes[i]!); }; }
    case 'Interval': { const all = v.data as IntervalValue[]; return (i) => { putDuration(out, all[i]!); }; }
    case 'Struct': { const fields = t.fields.map((f, k) => putter(out, v.children[k]!, f.name, f.nullable)); return (i) => { for (const f of fields) f(i); }; }
    case 'Map': {
      const entries = v.children[0]!, value = mapValueField(t), key = putter(out, entries.children[0]!, 'key', false), put = putter(out, entries.children[1]!, value.name, value.nullable);
      return items(out, v.offsets!, (i) => { key(i); put(i); });
    }
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': case 'FixedSizeList': return items(out, v.offsets!, putter(out, v.children[0]!, t.item.name, t.item.nullable));
    default: return scaled(1);
  }
}
const items = (out: Out, offsets: Int32Array, put: Put): Put => (i) => {
  const s = offsets[i]!, e = offsets[i + 1]!;
  if (e > s) { out.long(e - s); for (let j = s; j < e; j++) put(j); }
  out.byte(0);
};
/** The shortest big-endian two's complement form. */
function minimalBytes(v: bigint): Uint8Array {
  let n = 1;
  while (BigInt.asIntN(n * 8, v) !== v) n++;
  return Buffer.from(BigInt.asUintN(n * 8, v).toString(16).padStart(n * 2, '0'), 'hex');
}
function putDuration(out: Out, { months, days, nanos }: IntervalValue): void {
  if (months < 0 || days < 0 || nanos < 0n) throw arrowErr("Avro error: Invalid argument: Avro 'duration' cannot encode negative months/days/nanoseconds");
  if (nanos % 1000000n !== 0n) throw arrowErr("Avro error: Invalid argument: Avro 'duration' requires whole milliseconds");
  const ms = nanos / 1000000n;
  if (ms > 0xffffffffn) throw arrowErr("Avro error: Invalid argument: Avro 'duration' milliseconds exceed u32::MAX");
  out.room(12);
  out.n = out.b.writeUInt32LE(Number(ms), out.b.writeUInt32LE(days, out.b.writeUInt32LE(months, out.n)));
}

/** Writes one block for each batch. */
export class AvroWriter {
  private readonly schema: Schema;
  private readonly codec: AvroCodec;
  private readonly level: number | undefined;
  private readonly sync = randomBytes(16);
  private readonly out = new Out();
  private readonly header: string;
  private started = false;
  constructor(schema: Schema, options: AvroWriteOptions = {}) {
    this.schema = schema;
    this.codec = options.codec ?? 'null';
    this.level = options.compressionLevel;
    this.header = JSON.stringify(avroSchemaOf(schema));
  }
  private start(): void {
    if (this.started) return;
    this.started = true;
    const { out } = this;
    out.raw(MAGIC);
    out.long(2);
    for (const s of ['avro.schema', this.header, 'avro.codec', this.codec]) out.text(s);
    out.byte(0);
    out.raw(this.sync);
  }
  private compress(b: Uint8Array): Uint8Array {
    const { level } = this;
    switch (this.codec) {
      case 'null': return b;
      case 'deflate': return deflateRawSync(b, level === undefined ? {} : { level });
      case 'zstandard': return zstdCompressSync(b, level === undefined ? {} : { params: { 100: level } });
      case 'bzip2': return bzip2(b, level);
      case 'xz': return xz(b);
      case 'snappy': { const body = snappyCompress(b), x = Buffer.alloc(body.length + 4); x.set(body); x.writeUInt32BE(crc32(b), body.length); return x; }
    }
  }
  encode(batch: RecordBatch): Uint8Array {
    const { out } = this;
    this.start();
    if (batch.numRows === 0) return out.take();
    const head = out.take(), fields = this.schema.fields.map((f, k) => putter(out, batch.columns[k]!, f.name, f.nullable));
    try { for (let i = 0; i < batch.numRows; i++) for (const f of fields) f(i); } catch (e) { out.n = 0; throw e; }
    const body = this.compress(out.b.subarray(0, out.n)), start = new Out();
    start.long(batch.numRows);
    start.long(body.length);
    const all = joinBytes([head, start.take(), body, this.sync]);
    out.n = 0;
    return all;
  }
  /** The header, when nothing was written before. */
  finish(): Uint8Array { this.start(); return this.out.take(); }
}
