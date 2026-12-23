/* Shared by the Parquet tests. */
import { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D, Field, Schema, typeToString, type DataType, type StructType } from '../../src/arrow/datatype.ts';
import { Vector, elementField, storageOf, type Raw } from '../../src/arrow/vector.ts';
import { IntervalValue } from '../../src/util/time.ts';
import { MemorySink, MemorySource } from '../../src/datasource/source.ts';
import { openParquet, writeParquet, type OpenOptions, type ParquetFile, type ParquetWriteOptions, type ReadOptions } from '../../src/datasource/parquet/index.ts';

const bits = new DataView(new ArrayBuffer(8));
const float = (v: number): string => { if (v !== v) return 'nan'; bits.setFloat64(0, v); return bits.getBigUint64(0).toString(16).padStart(16, '0'); };
/** Each row as text, the same for equal values however they are stored. Floats show their bits, decimals their unscaled value. */
export function canon(v: Vector): string[] {
  const n = v.length, t = v.type, out = new Array<string>(n);
  if (v.codes !== null) { const d = canon(v.dict!); for (let i = 0; i < n; i++) out[i] = v.isValid(i) ? d[v.codes[i]!]! : 'null'; return out; }
  const s = storageOf(t);
  if (s === 'struct') { const k = v.children.map(canon); for (let i = 0; i < n; i++) out[i] = v.isValid(i) ? `{${k.map((c) => c[i]).join(',')}}` : 'null'; return out; }
  if (s === 'list') { const k = canon(v.children[0]!); for (let i = 0; i < n; i++) out[i] = v.isValid(i) ? `[${k.slice(v.offsets![i], v.offsets![i + 1]).join(',')}]` : 'null'; return out; }
  const fl = s === 'f16' || s === 'f32' || s === 'f64';
  for (let i = 0; i < n; i++) {
    const x = v.get(i);
    out[i] = x === null ? 'null' : fl ? float(x as number) : typeof x === 'string' ? JSON.stringify(x) : x instanceof Uint8Array ? 'x' + Buffer.from(x).toString('hex') : x instanceof IntervalValue ? `${x.months}/${x.days}/${x.nanos}` : Object.is(x, -0) ? '0' : String(x);
  }
  return out;
}
export const canonBatches = (batches: readonly RecordBatch[], columns: number): string[][] => Array.from({ length: columns }, (_, i) => batches.flatMap((b) => canon(b.columns[i]!)));

export async function readAll(f: ParquetFile, o?: ReadOptions): Promise<RecordBatch[]> { const out: RecordBatch[] = []; for await (const b of f.read(o)) out.push(b); return out; }
export async function writeBytes(schema: Schema, batches: readonly RecordBatch[], o: ParquetWriteOptions = {}): Promise<Uint8Array> { const s = new MemorySink(); await writeParquet(s, schema, batches, o); return s.bytes(); }
export const openBytes = (b: Uint8Array, o: OpenOptions = {}): Promise<ParquetFile> => openParquet(new MemorySource(b), { forceViewTypes: false, skipMetadata: false, ...o });
export const fieldStrings = (s: Schema): string[] => s.fields.map((f) => `${f.name}: ${f.nullable ? '' : 'non-null '}${typeToString(f.type)}`);

/** Repeatable pseudo random integers below a bound. */
export type Random = (n: number) => number;
export function random(seed: number): Random { return (n) => { seed = (seed + 0x6d2b79f5) | 0; let t = Math.imul(seed ^ (seed >>> 15), 1 | seed); t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t; return ((t ^ (t >>> 14)) >>> 0) % n; }; }

const UNITS = ['Second', 'Millisecond', 'Microsecond', 'Nanosecond'] as const;
export const FLAT: readonly DataType[] = [
  D.Boolean, D.Int8, D.Int16, D.Int32, D.Int64, D.UInt8, D.UInt16, D.UInt32, D.UInt64, D.Float16, D.Float32, D.Float64, D.Utf8, D.LargeUtf8, D.Utf8View, D.Binary, D.LargeBinary, D.BinaryView, D.FixedSizeBinary(1), D.FixedSizeBinary(7),
  D.Date32, D.Date64, D.Time32('Second'), D.Time32('Millisecond'), D.Time64('Microsecond'), D.Time64('Nanosecond'), ...UNITS.map((u) => D.Timestamp(u, null)), D.Timestamp('Microsecond', 'UTC'), ...UNITS.map((u) => D.Duration(u)),
  D.Decimal32(7, 2), D.Decimal64(15, 4), D.Decimal128(9, 2), D.Decimal128(18, 0), D.Decimal128(38, 9), D.Decimal256(76, 3), D.Interval('YearMonth'), D.Interval('DayTime'), D.Null, D.Dictionary(D.Int32, D.Utf8), D.Dictionary(D.Int8, D.Binary),
];
export function randomType(r: Random, depth: number): DataType {
  if (depth === 0 || r(2) === 0) return FLAT[r(FLAT.length)]!;
  const field = (name: string): Field => { const t = randomType(r, depth - 1); return new Field(name, t, t.kind === 'Null' || r(3) > 0); };
  switch (r(5)) {
    case 0: return D.List(field('item'));
    case 1: return D.LargeList(field('element'));
    case 2: return D.FixedSizeList(field('item'), 1 + r(3));
    case 3: { let key: DataType; do key = FLAT[r(FLAT.length)]!; while (key.kind === 'Null'); const value = field('value'), entries = new Field('entries', D.Struct([new Field('key', key, false), value]), false); return { kind: 'Map', entries, sorted: false }; }
    default: return D.Struct(Array.from({ length: 1 + r(3) }, (_, i) => field(`f${i}`)));
  }
}
function randomValue(r: Random, t: DataType, few: boolean): Raw {
  const int = (bits: number, signed: boolean): Raw => {
    if (few || r(3) > 0) return r(20) - (signed ? 5 : 0);
    const b = BigInt.asUintN(64, (BigInt(r(2 ** 31)) << 40n) ^ (BigInt(r(2 ** 31)) << 20n) ^ BigInt(r(2 ** 31))), x = signed ? BigInt.asIntN(bits, b) : BigInt.asUintN(bits, b);
    return Number.isSafeInteger(Number(x)) ? Number(x) : x;
  };
  switch (t.kind) {
    case 'Boolean': return r(2) === 1;
    case 'Int8': case 'Int16': case 'Int32': case 'Int64': return int(Number(t.kind.slice(3)), true);
    case 'UInt8': case 'UInt16': case 'UInt32': case 'UInt64': return int(Number(t.kind.slice(4)), false);
    case 'Float16': case 'Float32': case 'Float64': return few ? r(5) / 2 : [NaN, -0, 0, Infinity, -Infinity, (r(4000) - 2000) / 8][r(6)]!;
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': return few ? ['a', 'bb', '', 'ä'][r(4)]! : Array.from({ length: r(20) === 0 ? 100 + r(100) : r(14) }, () => ['x', 'y', 'ß', '€', '😀', ' '][r(6)]).join('');
    case 'Binary': case 'LargeBinary': case 'BinaryView': return Uint8Array.from({ length: few ? r(2) : r(20) === 0 ? 90 : r(14) }, () => r(few ? 2 : 256));
    case 'FixedSizeBinary': return Uint8Array.from({ length: t.size }, () => r(few ? 2 : 256));
    case 'Date32': return r(60000) - 30000;
    case 'Date64': return (r(60000) - 30000) * 86400000;
    case 'Time32': case 'Time64': return r(86399);
    case 'Timestamp': case 'Duration': return int(64, true);
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': {
      let x = 0n;
      for (let i = few ? 2 : r(t.precision + 1); i > 0; i--) x = x * 10n + BigInt(r(10));
      if (r(2)) x = -x;
      return Number.isSafeInteger(Number(x)) ? Number(x) : x;
    }
    case 'Interval': return t.unit === 'YearMonth' ? new IntervalValue(r(100) - 50, 0, 0n) : new IntervalValue(0, r(100) - 50, BigInt(r(100000)) * 1000000n);
    default: return null;
  }
}
/** A random column, built from its leaves up. */
export function randomVector(r: Random, t: DataType, n: number, nullable: boolean): Vector {
  const p = nullable ? [0, 0, 10, 50, 95][r(5)]! : 0, valid = Uint8Array.from({ length: n }, () => (r(100) < p ? 0 : 1)), validity = p === 0 ? null : valid;
  switch (storageOf(t)) {
    case 'null': return Vector.nulls(t, n);
    case 'struct': return Vector.struct(t as StructType, (t as StructType).fields.map((f) => randomVector(r, f.type, n, f.nullable)), n, validity);
    case 'list': {
      const most = 1 + r(5), size = t.kind === 'FixedSizeList' ? t.size : -1, offsets = new Int32Array(n + 1), item = elementField(t);
      for (let i = 0; i < n; i++) offsets[i + 1] = offsets[i]! + (size >= 0 ? size : valid[i] === 0 ? 0 : r(most + 1));
      return Vector.list(t, offsets, randomVector(r, item.type, offsets[n]!, item.nullable), validity);
    }
    default: {
      const vt = t.kind === 'Dictionary' ? t.value : t, few = r(2) === 0 || t.kind === 'Dictionary', pool = Array.from({ length: few ? 5 : 1 + r(n + 1) }, () => randomValue(r, vt, few));
      return Vector.from(t, Array.from(valid, (v) => (v === 0 && nullable ? null : pool[r(pool.length)]!)));
    }
  }
}
export function randomBatches(r: Random, rows: readonly number[], columns: number, depth: number): { schema: Schema; batches: RecordBatch[] } {
  const schema = new Schema(Array.from({ length: columns }, (_, i) => { const t = randomType(r, depth); return new Field(`c${i}`, t, t.kind === 'Null' || r(4) > 0); }));
  return { schema, batches: rows.map((n) => new RecordBatch(schema, schema.fields.map((f) => randomVector(r, f.type, n, f.nullable)), n)) };
}
