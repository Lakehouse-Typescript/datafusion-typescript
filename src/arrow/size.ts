/* The memory that Arrow's Rust implementation would use for our columns. Plans depend on it: joins keep the smaller input in memory. */
import type { DataType } from './datatype.ts';
import type { Vector } from './vector.ts';

const WIDTH: Partial<Record<DataType['kind'], number>> = {
  Int8: 1, UInt8: 1, Int16: 2, UInt16: 2, Float16: 2, Int32: 4, UInt32: 4, Float32: 4, Date32: 4, Time32: 4, Decimal32: 4,
  Int64: 8, UInt64: 8, Float64: 8, Date64: 8, Time64: 8, Timestamp: 8, Duration: 8, Decimal64: 8, Decimal128: 16, Decimal256: 32,
};
/** Bytes per value, or null for types whose values differ in size. */
export const widthOf = (t: DataType): number | null => (t.kind === 'Interval' ? { YearMonth: 4, DayTime: 8, MonthDayNano: 16 }[t.unit] : WIDTH[t.kind] ?? null);
/** Room for `n` values in a list that starts with four and doubles. */
export const room = (n: number): number => { if (n === 0) return 0; let c = 4; while (c < n) c *= 2; return c; };
/** Bytes of a hash table of `n` entries with `item` bytes each, which is at most seven eighths full. */
export function tableBytes(n: number, item: number): number {
  if (n === 0) return 0;
  let slots = 4;
  while (n > (slots < 16 ? slots - 1 : (slots / 8) * 7)) slots *= 2;
  return slots * (item + 1) + 16;
}
const block = (n: number): number => Math.ceil(n / 64) * 64;
const doubled = (n: number, from: number): number => { let c = from; while (c < n) c *= 2; return c; };

/** Bytes of all texts longer than `over`. Long columns are sampled. */
export function textBytes(v: Vector, over = 0): number {
  const step = v.length > 8192 ? Math.floor(v.length / 1024) : 1;
  let sum = 0, seen = 0;
  for (let i = 0; i < v.length; i += step, seen++) {
    if (v.isNull(i)) continue;
    const x = v.get(i), n = typeof x === 'string' ? Buffer.byteLength(x) : x instanceof Uint8Array ? x.length : 0;
    if (n > over) sum += n;
  }
  return seen === 0 ? 0 : Math.round((sum / seen) * v.length);
}
const known = new WeakMap<Vector, number>();
/** Columns that were made with room for more rows than they have. */
const rooms = new WeakMap<Vector, number>();
export function arrowSize(v: Vector): number {
  const have = known.get(v);
  if (have !== undefined) return have;
  const whole = origins.get(v), rows = rooms.get(v), size = tight.has(v) ? overhead(v) + sliceBytes(v) : whole !== undefined ? arrowSize(whole) : rows === undefined ? measure(v) : withRoom(v, rows);
  known.set(v, size);
  return size;
}
/** A column whose size was found out elsewhere. */
export function sizeKnown(v: Vector, bytes: number): void { known.set(v, bytes); }
/** The columns that others are slices of. */
const origins = new WeakMap<Vector, Vector>();
/** The column whose memory this one uses. All slices of a column have the same one. */
const originOf = (v: Vector): Vector => origins.get(v) ?? v;
/** A slice shares the memory of the whole. */
export function sizeAs(slice: Vector, whole: Vector): void { if (slice !== whole) origins.set(slice, originOf(whole)); }
/** A column that was made with room for `rows` values. Types whose memory grows with their contents stay as they are. */
export function sizeFor(v: Vector, rows: number): void { if (v.length <= rows && (widthOf(v.type) !== null || isView(v.type))) rooms.set(v, rows); }
/** Columns whose texts still are where a Parquet file has them, each with its length. */
const paged = new WeakSet<Vector>();
/** A column as the readers of file formats make it: some have room for exactly its rows, others let it grow. */
export function sizeRead(v: Vector, from: 'csv' | 'json' | 'parquet' | 'constant'): void {
  const n = v.length, view = isView(v.type), width = widthOf(v.type);
  if (n === 0 || origins.has(v)) return;
  sizeFor(v, from === 'json' && view ? doubled(n, 4) : from === 'csv' && width !== null && !v.type.kind.startsWith('Decimal') ? doubled(n, width === 1 ? 8 : 4) : n);
  if (from === 'parquet' && view) paged.add(v);
}
const isView = (t: DataType): boolean => t.kind === 'Utf8View' || t.kind === 'BinaryView';
function withRoom(v: Vector, rows: number): number {
  const texts = paged.has(v) && v.dict !== null ? v.dict : v, long = isView(v.type) ? (paged.has(v) ? textBytes(texts) + 4 * (texts.length - texts.nullCount) : blocks(textBytes(texts, 12))) : 0;
  return overhead(v) + rows * (widthOf(v.type) ?? 16) + long + (v.nullCount > 0 ? block(rows / 8) : 0);
}
/** Memory for long texts that come one by one: blocks of which each is twice as large as the one before. */
function blocks(bytes: number): number {
  let sum = 0;
  for (let size = 16384, left = bytes; left > 0; left -= size, size = Math.min(size * 2, 2 << 20)) sum += size;
  return sum;
}
const tight = new WeakSet<Vector>();
/** Columns made by picking rows of others, which have room for exactly those. */
export function sizeExact(columns: readonly Vector[]): void { for (const v of columns) { known.delete(v); tight.add(v); } }
/** The part of a column's memory that is not data. */
function overhead(v: Vector): number {
  const inner = v.children.reduce((s, c) => s + overhead(c), 0);
  switch (v.type.kind) {
    case 'Null': return 8;
    case 'Boolean': return 88;
    case 'Utf8': case 'Binary': case 'LargeUtf8': case 'LargeBinary': return 120;
    case 'Utf8View': case 'BinaryView': case 'List': case 'LargeList': case 'FixedSizeBinary': return 112 + inner;
    case 'Struct': case 'FixedSizeList': return 104 + inner;
    case 'Map': return 200 + inner;
    case 'RunEndEncoded': return 80 + (v.dict === null ? 0 : overhead(v.dict));
    case 'Dictionary': return 144 + (v.dict === null ? 0 : overhead(v.dict));
    default: return 96 + inner;
  }
}
/** Bytes of data in a batch. Columns that are there twice count once. */
export function batchBytes(columns: readonly Vector[]): number {
  let sum = 0;
  for (const v of new Set(columns)) sum += Math.max(0, arrowSize(v) - overhead(v));
  return sum;
}
/** Adds up the data of batches of which some may be slices of the same rows. */
export class SharedBytes {
  private readonly seen = new Set<Vector>();
  /** Bytes that this batch adds to those before it. */
  add(columns: readonly Vector[]): number {
    let sum = 0;
    for (const v of columns) { const o = originOf(v); if (!this.seen.has(o)) { this.seen.add(o); sum += Math.max(0, arrowSize(v) - overhead(v)); } }
    return sum;
  }
}
/** Bytes that are copied when a column is put together with others. Long texts of a view stay where they are. */
export const copyBytes = (v: Vector): number => (isView(v.type) ? v.length * 16 + (v.nullCount > 0 ? Math.ceil(v.length / 8) : 0) : sliceBytes(v));
/** Bytes of a column that was put together from `parts`. */
export function joinedBytes(v: Vector, parts: readonly Vector[]): number {
  const n = v.length, width = isView(v.type) ? 16 : widthOf(v.type), nulls = v.nullCount > 0 ? block(n / 8) : 0;
  if (width === null) return copyBytes(v);
  return block(n * width) + nulls + (isView(v.type) ? parts.reduce((sum, p) => { const long = textBytes(p, 12); return sum + (long === 0 ? 0 : doubled(long, 16384)); }, 0) : 0);
}
/** Bytes of a batch with everything around the data. */
export const batchSize = (columns: readonly Vector[]): number => columns.reduce((n, v) => n + arrowSize(v), 0);
/** Bytes of the values alone, as they are once written and read again. */
export function sliceBytes(v: Vector): number {
  const { type: t, length: n } = v, nulls = v.nullCount > 0 ? Math.ceil(n / 8) : 0, width = widthOf(t);
  if (width !== null) return n * width + nulls;
  const inner = (): number => v.children.reduce((s, c) => s + sliceBytes(c), 0);
  switch (t.kind) {
    case 'Null': return 0;
    case 'Boolean': return Math.ceil(n / 8) + nulls;
    case 'Utf8': case 'Binary': return (n + 1) * 4 + textBytes(v) + nulls;
    case 'LargeUtf8': case 'LargeBinary': return (n + 1) * 8 + textBytes(v) + nulls;
    case 'Utf8View': case 'BinaryView': return n * 16 + textBytes(v, 12) + nulls;
    case 'FixedSizeBinary': return n * t.size + nulls;
    case 'Dictionary': return n * (widthOf(t.key) ?? 4) + (v.dict === null ? 0 : sliceBytes(v.dict)) + nulls;
    case 'List': case 'Map': return (n + 1) * 4 + inner() + nulls;
    case 'LargeList': return (n + 1) * 8 + inner() + nulls;
    case 'RunEndEncoded': {
      const starts = Array.from({ length: n }, (_, i) => i).filter((i) => i === 0 || v.get(i) !== v.get(i - 1));
      return starts.length * widthOf(t.runEnds.type)! + sliceBytes(v.plain().take(Int32Array.from(starts)));
    }
    default: return inner() + nulls;
  }
}
/** Adds up `sliceBytes` of a list of columns that grows, measuring each just once. */
export class GrowingBytes {
  private count = 0;
  private sum = 0;
  of(parts: readonly Vector[]): number {
    if (parts.length < this.count) this.count = this.sum = 0;
    while (this.count < parts.length) this.sum += sliceBytes(parts[this.count++]!);
    return this.sum;
  }
}
const pad = (n: number): number => Math.ceil(n / 8) * 8;
/** Bytes of a column in an Arrow stream, and how many of its buffers still point there after reading. */
function streamed(v: Vector): { bytes: number; buffers: number } {
  const { type: t, length: n } = v, width = isView(t) ? 16 : widthOf(t);
  let bytes = v.nullCount > 0 && t.kind !== 'Null' ? pad(n / 8) : 0, buffers = bytes > 0 ? 1 : 0;
  if (width !== null) { const long = isView(t) ? textBytes(v, 12) : 0; bytes += pad(n * width) + pad(long); buffers += long > 0 ? 2 : 1; }
  else switch (t.kind) {
    case 'Null': case 'Struct': break;
    case 'Boolean': bytes += pad(n / 8); buffers++; break;
    case 'Utf8': case 'Binary': bytes += pad((n + 1) * 4) + pad(textBytes(v)); buffers += 2; break;
    case 'LargeUtf8': case 'LargeBinary': bytes += pad((n + 1) * 8) + pad(textBytes(v)); buffers += 2; break;
    case 'FixedSizeBinary': bytes += pad(n * t.size); buffers++; break;
    case 'Dictionary': bytes += pad(n * (widthOf(t.key) ?? 4)); buffers++; break;
    case 'LargeList': bytes += pad((n + 1) * 8); buffers++; break;
    default: bytes += pad((n + 1) * 4); buffers++;
  }
  for (const c of v.children) { const s = streamed(c); bytes += s.bytes; buffers += s.buffers; }
  return { bytes, buffers };
}
/** Bytes that the original counts for a batch after reading it from disk: each buffer as all of the batch, since they share one block. */
export function readSize(columns: readonly Vector[]): number {
  const parts = columns.map(streamed), all = parts.reduce((n, p) => n + p.bytes, 0);
  return columns.reduce((n, v, i) => n + overhead(v) + parts[i]!.buffers * all, 0);
}
/** Bytes that a text takes in Arrow's row format: short ones are cut into pieces of 8 bytes, longer ones into pieces of 32. */
const textInRow = (n: number): number => (n === 0 ? 1 : n <= 32 ? 1 + Math.ceil(n / 8) * 9 : 4 + Math.ceil(n / 32) * 33);
/** Bytes of these columns in Arrow's row format, which is what the original compares rows in. */
export function rowBytes(columns: readonly Vector[], n: number): number {
  let sum = (n + 1) * 8;
  for (const v of columns) sum += keyBytes(v, n);
  return sum;
}
function keyBytes(v: Vector, n: number): number {
  const { type: t } = v, width = widthOf(t.kind === 'Dictionary' ? t.value : t);
  if (width !== null) return n * (1 + width);
  if (t.kind === 'Null') return 0;
  if (t.kind === 'Boolean') return n * 2;
  if (v.children.length > 0) return v.children.reduce((s, c) => s + keyBytes(c, c.length), n);
  const step = n > 8192 ? Math.floor(n / 1024) : 1;
  let sum = 0, seen = 0;
  for (let i = 0; i < n; i += step, seen++) { const x = v.get(i); sum += textInRow(typeof x === 'string' ? Buffer.byteLength(x) : x instanceof Uint8Array ? x.length : 0); }
  return seen === 0 ? 0 : Math.round((sum / seen) * n);
}
/** Null bitmaps that were collected value by value. Columns computed from others often share their bitmap. */
const bitmaps = new WeakSet<Uint8Array>();
/** A column that was collected value by value, so that its memory doubled whenever it was full. */
export function sizeGrown(v: Vector): void { if (v.validity !== null) bitmaps.add(v.validity); known.set(v, measure(v, true)); }
/** A column whose rows were copied in ranges, into buffers of whole blocks. */
export function sizeCopied(v: Vector): void {
  const width = widthOf(v.type) ?? (isView(v.type) ? 16 : null);
  if (width !== null) known.set(v, overhead(v) + block(v.length * width) + (isView(v.type) ? textBytes(v, 12) : 0) + (v.nullCount > 0 ? block(v.length / 8) : 0));
}
/** Arrow makes most columns with room for exactly what is in them. `grown` ones got their values one by one. */
function measure(v: Vector, grown = false): number {
  const { type: t, length: n } = v, bits = grown || (v.validity !== null && bitmaps.has(v.validity)) ? block(n / 8) : Math.ceil(n / 8), nulls = v.nullCount > 0 ? bits : 0, width = widthOf(t);
  if (width !== null) return 96 + (grown ? Math.max(room(n) * width, 8) : n * width) + nulls;
  const inner = (): number => v.children.reduce((s, c) => s + measure(c, true), 0);
  switch (t.kind) {
    case 'Null': return 8;
    case 'Boolean': return 88 + (grown ? bits : Math.ceil(n / 64) * 8) + nulls;
    // Kernels write texts with a builder that has room for 1024 of them at first.
    case 'Utf8': case 'Binary': return 120 + 4 * (grown ? room(n + 1) : Math.max(1025, n + 1)) + doubled(textBytes(v), 1024) + nulls;
    case 'LargeUtf8': case 'LargeBinary': return 120 + 8 * (grown ? room(n + 1) : Math.max(1025, n + 1)) + doubled(textBytes(v), 1024) + nulls;
    case 'Utf8View': case 'BinaryView': return 112 + (grown ? room(n) : n) * 16 + blocks(textBytes(v, 12)) + nulls;
    case 'FixedSizeBinary': return 112 + n * t.size + nulls;
    case 'Dictionary': return 144 + n * (widthOf(t.key) ?? 4) + (v.dict === null ? 0 : arrowSize(v.dict)) + nulls;
    case 'List': case 'Map': return 112 + room(n + 1) * 4 + inner() + nulls;
    default: return 104 + inner() + nulls;
  }
}
