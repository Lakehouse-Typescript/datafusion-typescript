/* The memory that Arrow's Rust implementation would use for our columns. Plans depend on it: joins keep the smaller input in memory. */
import type { DataType } from './datatype.ts';
import type { Vector } from './vector.ts';

const WIDTH: Partial<Record<DataType['kind'], number>> = {
  Int8: 1, UInt8: 1, Int16: 2, UInt16: 2, Float16: 2, Int32: 4, UInt32: 4, Float32: 4, Date32: 4, Time32: 4, Decimal32: 4,
  Int64: 8, UInt64: 8, Float64: 8, Date64: 8, Time64: 8, Timestamp: 8, Duration: 8, Decimal64: 8, Decimal128: 16, Decimal256: 32,
};
const widthOf = (t: DataType): number | null => (t.kind === 'Interval' ? { YearMonth: 4, DayTime: 8, MonthDayNano: 16 }[t.unit] : WIDTH[t.kind] ?? null);
/** Room for `n` values in a list that starts with four and doubles. */
const room = (n: number): number => { if (n === 0) return 0; let c = 4; while (c < n) c *= 2; return c; };
const block = (n: number): number => Math.ceil(n / 64) * 64;
const doubled = (n: number, from: number): number => { let c = from; while (c < n) c *= 2; return c; };

/** Bytes of all texts longer than `over`. Long columns are sampled. */
function textBytes(v: Vector, over = 0): number {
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
export function arrowSize(v: Vector): number {
  const have = known.get(v);
  if (have !== undefined) return have;
  const size = measure(v);
  known.set(v, size);
  return size;
}
/** A slice shares the memory of the whole. */
export function sizeAs(slice: Vector, whole: Vector): void { known.set(slice, arrowSize(whole)); }
/** A column that was made with room for `rows` values. Types whose memory grows with their contents stay as they are. */
export function sizeFor(v: Vector, rows: number): void {
  const width = widthOf(v.type) ?? (v.type.kind === 'Utf8View' || v.type.kind === 'BinaryView' ? 16 : null);
  if (width === null || v.length > rows) return;
  const long = width === 16 && widthOf(v.type) === null ? textBytes(v, 12) : 0;
  known.set(v, overhead(v) + rows * width + (long === 0 ? 0 : doubled(long, 16384)) + (v.nullCount > 0 ? block(rows / 8) : 0));
}
/** The part of a column's memory that is not data. */
function overhead(v: Vector): number {
  const inner = v.children.reduce((s, c) => s + overhead(c), 0);
  switch (v.type.kind) {
    case 'Null': return 32;
    case 'Boolean': return 88;
    case 'Utf8': case 'Binary': case 'LargeUtf8': case 'LargeBinary': return 120;
    case 'Utf8View': case 'BinaryView': case 'List': case 'Map': case 'Struct': case 'LargeList': return 112 + inner;
    case 'Dictionary': return 160 + (v.dict === null ? 0 : overhead(v.dict));
    default: return 96 + inner;
  }
}
/** Bytes of data in a batch. Columns that are there twice count once. */
export function batchBytes(columns: readonly Vector[]): number {
  let sum = 0;
  for (const v of new Set(columns)) sum += Math.max(0, arrowSize(v) - overhead(v));
  return sum;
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
    default: return inner() + nulls;
  }
}
/** A column that was collected value by value, so that its memory doubled whenever it was full. */
export function sizeGrown(v: Vector): void { known.set(v, measure(v, true)); }
function measure(v: Vector, grown = false): number {
  const { type: t, length: n } = v, nulls = v.nullCount > 0 ? block(n / 8) : 0, width = widthOf(t);
  if (width !== null) return 96 + (grown ? room(n) * width : block(n * width)) + nulls;
  const inner = (): number => v.children.reduce((s, c) => s + measure(c, true), 0);
  switch (t.kind) {
    case 'Null': return 32;
    case 'Boolean': return 88 + block(n / 8) + nulls;
    case 'Utf8': case 'Binary': return 120 + room(n + 1) * 4 + doubled(textBytes(v), 1024) + nulls;
    case 'LargeUtf8': case 'LargeBinary': return 120 + room(n + 1) * 8 + doubled(textBytes(v), 1024) + nulls;
    case 'Utf8View': case 'BinaryView': { const long = textBytes(v, 12); return 112 + room(n) * 16 + (long === 0 ? 0 : doubled(long, 16384)) + nulls; }
    case 'FixedSizeBinary': return 96 + n * t.size + nulls;
    case 'Dictionary': return v.dict === null ? 96 : 96 + room(n) * (widthOf(t.key) ?? 4) + 64 + arrowSize(v.dict) + nulls;
    case 'List': case 'Map': return 112 + room(n + 1) * 4 + inner() + nulls;
    default: return 112 + inner() + nulls;
  }
}
