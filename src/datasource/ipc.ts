/* Arrow IPC streams and files (https://arrow.apache.org/docs/format/Columnar.html#serialization-and-interprocess-communication-ipc). */
import { isAscii, isUtf8 } from 'node:buffer';
import { constants, zstdCompressSync, zstdDecompressSync } from 'node:zlib';
import { DataType as D, Field, NO_META, Schema, UNITS, isFloat, typeToString, type DataType, type IntervalUnit, type Metadata, type UnionType } from '../arrow/datatype.ts';
import { NO_DATA, Vector, allocBig, concat, isBig, storageOf, take, type NumData } from '../arrow/vector.ts';
import { RecordBatch } from '../arrow/batch.ts';
import { f16FromBits, f16ToBits } from '../util/num.ts';
import { IntervalValue } from '../util/time.ts';
import { DataFusionError, arrowErr, notImpl } from '../util/errors.ts';
import { ByteQueue, joinBytes, type Chunks } from '../util/bytequeue.ts';
import { lz4FrameCompress, lz4FrameDecompress } from '../util/lz4frame.ts';
import { FbBuilder, FbTable, i8, i16, i32, i64, i64At, ref, type FbField } from './flatbuffers.ts';
import { StringColumn, decodeStrings } from './textparse.ts';
import type { ByteSource } from './source.ts';

const ipcErr = (m: string): DataFusionError => arrowErr(`Ipc error: ${m}`);
/** Runs a decoder. What runs out of bounds or out of stack on corrupt input becomes a regular error. */
function guard<T>(f: () => T): T {
  try { return f(); } catch (e) {
    if (e instanceof RangeError || e instanceof TypeError) throw ipcErr(`corrupt data: ${e.message}`);
    // Codecs report errors in their own words.
    if (e instanceof DataFusionError && (e.code === 'IO' || e.code === 'PARQUET')) throw ipcErr(e.detail);
    throw e;
  }
}

// ---------------------------------------------------------------------------------------------------------------- schema

/** A column of the wire format: its type, with the id of the dictionary where there is one. */
interface Layout { type: DataType; dictId: number; children: Layout[]; strings?: StringColumn }

const INTERVALS: readonly IntervalUnit[] = ['YearMonth', 'DayTime', 'MonthDayNano'];
const pick = <T>(list: readonly T[], i: number, what: string): T => { const x = list[i]; if (x === undefined) throw ipcErr(`unknown ${what} ${i}`); return x; };

function readMeta(t: FbTable, slot: number): Metadata {
  const kv = t.tables(slot);
  return kv.length === 0 ? NO_META : Object.fromEntries(kv.map((x) => [x.string(0) ?? '', x.string(1) ?? '']));
}
function intType(t: FbTable | null): DataType {
  const bits = t?.i32(0) ?? 0, kind = `${t?.bool(1) ? '' : 'U'}Int${bits}`;
  if (bits !== 8 && bits !== 16 && bits !== 32 && bits !== 64) throw ipcErr(`integers of ${bits} bits are not supported`);
  return D[kind as 'Int8'];
}
class SchemaReader {
  /** Fields left to read. Shared parts could otherwise blow up into a huge schema. */
  private budget: number;
  constructor(size: number) { this.budget = size; }
  schema(t: FbTable): { schema: Schema; layouts: Layout[] } {
    if (t.i16(0) !== 0) throw notImpl('Arrow IPC data in big endian order');
    const fields = t.tables(1).map((f) => this.field(f));
    return { schema: new Schema(fields.map((f) => f.field), readMeta(t, 2)), layouts: fields.map((f) => f.layout) };
  }
  private field(t: FbTable): { field: Field; layout: Layout } {
    if (--this.budget < 0) throw ipcErr('corrupt schema');
    const kids = t.tables(5).map((c) => this.field(c));
    let type = this.type(t.u8(2), t.table(3), kids.map((k) => k.field)), layout: Layout = { type, dictId: -1, children: kids.map((k) => k.layout) };
    const dict = t.table(4);
    if (dict !== null) {
      type = D.Dictionary(dict.has(1) ? intType(dict.table(1)) : D.Int32, type);
      layout = { type, dictId: dict.i64(0), children: [layout] };
    }
    return { field: new Field(t.string(0) ?? '', type, t.bool(1), readMeta(t, 6)), layout };
  }
  private type(kind: number, t: FbTable | null, kids: Field[]): DataType {
    const int = (slot: number, d = 0): number => t?.i32(slot, d) ?? d, short = (slot: number, d = 0): number => t?.i16(slot, d) ?? d;
    const kid = (i: number): Field => { const k = kids[i]; if (k === undefined) throw ipcErr('a nested type lacks a child'); return k; };
    switch (kind) {
      case 1: return D.Null;
      case 2: return intType(t);
      case 3: return pick([D.Float16, D.Float32, D.Float64], short(0), 'precision');
      case 4: return D.Binary;
      case 5: return D.Utf8;
      case 6: return D.Boolean;
      case 7: {
        const bits = int(2, 128), p = int(0), s = int(1);
        const make = { 32: D.Decimal32, 64: D.Decimal64, 128: D.Decimal128, 256: D.Decimal256 }[bits];
        if (make === undefined || p < 1 || p > 76 || s < -128 || s > 127) throw ipcErr(`decimal of ${bits} bits with precision ${p} and scale ${s} is not supported`);
        return make(p, s);
      }
      case 8: return pick([D.Date32, D.Date64], short(0, 1), 'date unit');
      case 9: { const unit = pick(UNITS, short(0, 1), 'time unit'); return int(1, 32) === 32 ? D.Time32(unit) : D.Time64(unit); }
      case 10: return D.Timestamp(pick(UNITS, short(0), 'time unit'), t?.string(1) ?? null);
      case 11: return D.Interval(pick(INTERVALS, short(0), 'interval unit'));
      case 12: return D.List(kid(0));
      case 13: return D.Struct(kids);
      case 14: {
        const ids = t?.has(1) ? t.i32s(1) : kids.map((_, i) => i);
        if (ids.length !== kids.length || ids.some((x) => x < 0 || x > 127)) throw ipcErr('bad union type ids');
        return D.Union(ids.map((id, i) => [id, kids[i]!]), short(0) === 0 ? 'Sparse' : 'Dense');
      }
      case 15: { const n = int(0); if (n < 0) throw ipcErr('negative width'); return D.FixedSizeBinary(n); }
      case 16: { const n = int(0); if (n < 0) throw ipcErr('negative size'); return D.FixedSizeList(kid(0), n); }
      case 17: {
        const e = kid(0);
        if (e.type.kind !== 'Struct' || e.type.fields.length !== 2) throw ipcErr('the entries of a map must be a struct of two fields');
        return { kind: 'Map', entries: e, sorted: t?.bool(0) ?? false };
      }
      case 18: return D.Duration(pick(UNITS, short(0, 1), 'time unit'));
      case 19: return D.LargeBinary;
      case 20: return D.LargeUtf8;
      case 21: return D.LargeList(kid(0));
      case 22: return { kind: 'RunEndEncoded', runEnds: kid(0), values: kid(1) };
      case 23: return D.BinaryView;
      case 24: return D.Utf8View;
      case 25: return D.ListView(kid(0));
      case 26: return D.LargeListView(kid(0));
      default: throw ipcErr(`unknown type ${kind}`);
    }
  }
}

/** Child fields of a type, in the order of the wire format. */
function childFields(t: DataType): readonly Field[] {
  switch (t.kind) {
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': case 'FixedSizeList': return [t.item];
    case 'Struct': return t.fields;
    case 'Map': return [t.entries];
    case 'Union': return t.fields.map((f) => f[1]);
    case 'RunEndEncoded': return [t.runEnds, t.values];
    default: return [];
  }
}
class SchemaWriter {
  readonly fb = new FbBuilder();
  /** Layouts of all fields, with dictionary ids given out in order. */
  private ids = 0;
  schema(s: Schema): { at: number; layouts: Layout[] } {
    const fields = s.fields.map((f) => this.field(f)), list = this.fb.refs(fields.map((f) => f.at)), meta = this.meta(s.metadata);
    return { at: this.fb.table([1, ref(list)], [2, meta]), layouts: fields.map((f) => f.layout) };
  }
  meta(m: Metadata): FbField {
    const kv = Object.entries(m).sort(([a], [b]) => (a < b ? -1 : 1));
    if (kv.length === 0) return null;
    return ref(this.fb.refs(kv.map(([k, v]) => { const key = this.fb.string(k), value = this.fb.string(v); return this.fb.table([0, ref(key)], [1, ref(value)]); })));
  }
  private int(t: DataType): number { return this.fb.table([1, i8(t.kind.startsWith('U') ? 0 : 1)], [0, i32(Number(/\d+$/.exec(t.kind)![0]))]); }
  private field(f: Field): { at: number; layout: Layout } {
    const { fb } = this, value = f.type.kind === 'Dictionary' ? f.type.value : f.type;
    if (value.kind === 'Dictionary') throw notImpl('Arrow IPC with a dictionary of dictionaries');
    const meta = this.meta(f.metadata), name = fb.string(f.name), primitive = /^U?Int\d|^Float/.test(value.kind);
    // The original writes the empty list of children before some types and after others.
    const before = primitive ? fb.refs([]) : -1, kids = childFields(value).map((c) => this.field(c)), [kind, type] = this.type(value), children = primitive ? before : fb.refs(kids.map((k) => k.at));
    let layout: Layout = { type: value, dictId: -1, children: kids.map((k) => k.layout) }, dict: number | null = null;
    if (f.type.kind === 'Dictionary') {
      layout = { type: f.type, dictId: this.ids++, children: [layout] };
      dict = this.int(f.type.key);
      dict = fb.table([0, i64(layout.dictId)], [1, ref(dict)]);
    }
    return { at: fb.table([0, ref(name)], [4, ref(dict)], [2, i8(kind)], [1, i8(f.nullable ? 1 : 0)], [5, ref(children)], [3, ref(type)], [6, meta]), layout };
  }
  private type(t: DataType): [kind: number, at: number] {
    const { fb } = this, plain = (kind: number): [number, number] => [kind, fb.table()];
    switch (t.kind) {
      case 'Null': return plain(1);
      case 'Int8': case 'Int16': case 'Int32': case 'Int64': case 'UInt8': case 'UInt16': case 'UInt32': case 'UInt64': return [2, this.int(t)];
      case 'Float16': return [3, fb.table()];
      case 'Float32': return [3, fb.table([0, i16(1)])];
      case 'Float64': return [3, fb.table([0, i16(2)])];
      case 'Binary': return plain(4);
      case 'Utf8': return plain(5);
      case 'Boolean': return plain(6);
      case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': return [7, fb.table([0, i32(t.precision)], [1, i32(t.scale)], [2, i32(Number(t.kind.slice(7)), 128)])];
      case 'Date32': return [8, fb.table([0, i16(0, 1)])];
      case 'Date64': return [8, fb.table()];
      case 'Time32': case 'Time64': return [9, fb.table([1, i32(t.kind === 'Time32' ? 32 : 64, 32)], [0, i16(UNITS.indexOf(t.unit), 1)])];
      case 'Timestamp': { const tz = fb.string(t.tz ?? ''); return [10, fb.table([0, i16(UNITS.indexOf(t.unit))], [1, t.tz === null ? null : ref(tz)])]; }
      case 'Interval': return [11, fb.table([0, i16(INTERVALS.indexOf(t.unit))])];
      case 'List': return plain(12);
      case 'Struct': return plain(13);
      case 'Union': { const ids = fb.i32s(t.fields.map((f) => f[0])); return [14, fb.table([0, i16(t.mode === 'Dense' ? 1 : 0)], [1, ref(ids)])]; }
      case 'FixedSizeBinary': return [15, fb.table([0, i32(t.size)])];
      case 'FixedSizeList': return [16, fb.table([0, i32(t.size)])];
      case 'Map': return [17, fb.table([0, i8(t.sorted ? 1 : 0)])];
      case 'Duration': return [18, fb.table([0, i16(UNITS.indexOf(t.unit), 1)])];
      case 'LargeBinary': return plain(19);
      case 'LargeUtf8': return plain(20);
      case 'LargeList': return plain(21);
      case 'RunEndEncoded': return plain(22);
      case 'BinaryView': return plain(23);
      case 'Utf8View': return plain(24);
      case 'ListView': return plain(25);
      case 'LargeListView': return plain(26);
      case 'Dictionary': throw notImpl('Arrow IPC with a dictionary of dictionaries');
    }
  }
}

const V5 = 4, HEADER_SCHEMA = 1, HEADER_DICTIONARY = 2, HEADER_BATCH = 3;

/** Puts the length in front of a message and pads it, so that the body that follows is aligned. */
function frame(meta: Uint8Array, align = 8): Uint8Array {
  const size = Math.ceil((meta.length + 8) / align) * align, out = new Uint8Array(size), v = new DataView(out.buffer);
  v.setInt32(0, -1, true);
  v.setInt32(4, size - 8, true);
  out.set(meta, 8);
  return out;
}
function schemaMessage(schema: Schema, align = 8): { bytes: Uint8Array; layouts: Layout[] } {
  const w = new SchemaWriter(), { at, layouts } = w.schema(schema);
  return { bytes: frame(w.fb.finish(w.fb.table([0, i16(V5)], [1, i8(HEADER_SCHEMA)], [2, ref(at)])), align), layouts };
}
/** The message a stream starts with, which is also how Parquet files keep an Arrow schema. */
export const encodeSchemaMessage = (schema: Schema): Uint8Array => schemaMessage(schema, 4).bytes;
export function decodeSchemaMessage(bytes: Uint8Array): Schema {
  return guard(() => {
    if (bytes.length < 8) throw ipcErr('the schema message is too short');
    const v = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength), start = v.getInt32(0, true) === -1 ? 8 : 4, size = v.getInt32(start - 4, true);
    if (size < 0 || start + size > bytes.length) throw ipcErr('the schema message is too short');
    return readSchemaMessage(FbTable.root(bytes.subarray(start, start + size)), size).schema;
  });
}
function readSchemaMessage(m: FbTable, size: number): { schema: Schema; layouts: Layout[] } {
  const t = m.u8(1) === HEADER_SCHEMA ? m.table(2) : null;
  if (t === null) throw ipcErr('Unable to read IPC message schema');
  return new SchemaReader(size).schema(t);
}

// --------------------------------------------------------------------------------------------------------------- reading

type Counters = { node: number; buffer: number; variadic: number };
interface Head { rows: number; nodes: number[]; buffers: number[]; variadic: number[]; codec: number; version: number }

function readHead(t: FbTable | null, version: number): Head {
  if (t === null) throw ipcErr('Unable to read IPC message as record batch');
  const c = t.table(3), rows = t.i64(0);
  if (rows < 0 || rows > 0x7fffffff) throw ipcErr(`a batch of ${rows} rows is not supported`);
  if (c !== null && c.u8(1) !== 0) throw ipcErr('unknown compression method');
  return { rows, nodes: t.i64s(1, 2), buffers: t.i64s(2, 2), variadic: t.i64s(4), codec: c === null ? -1 : c.u8(0), version };
}
/** Moves past a column. */
function skip(l: Layout, at: Counters, h: Head): void {
  at.node++;
  switch (l.type.kind) {
    case 'Null': case 'RunEndEncoded': break;
    case 'Utf8': case 'LargeUtf8': case 'Binary': case 'LargeBinary': at.buffer += 3; break;
    case 'Utf8View': case 'BinaryView': at.buffer += 2 + (h.variadic[at.variadic++] ?? 0); break;
    case 'ListView': case 'LargeListView': at.buffer += 3; break;
    case 'Struct': case 'FixedSizeList': at.buffer += 1; break;
    case 'Union': at.buffer += (l.type.mode === 'Dense' ? 2 : 1) + (h.version < V5 ? 1 : 0); break;
    default: at.buffer += 2;
  }
  if (l.dictId < 0) for (const c of l.children) skip(c, at, h);
}

type NumCtor = { new (b: ArrayBufferLike, o: number, n: number): NumData | BigInt64Array | BigUint64Array; readonly BYTES_PER_ELEMENT: number };

class BatchReader {
  private readonly h: Head;
  /** The bytes of a buffer as stored. */
  private readonly fetch: (i: number) => Uint8Array;
  private readonly dicts: ReadonlyMap<number, Vector>;
  private readonly at: Counters;
  constructor(h: Head, at: Counters, fetch: (i: number) => Uint8Array, dicts: ReadonlyMap<number, Vector>) { this.h = h; this.at = at; this.fetch = fetch; this.dicts = dicts; }

  private buffer(): Uint8Array {
    const i = this.at.buffer++, { codec, buffers } = this.h;
    if (i * 2 >= buffers.length) throw ipcErr('a batch has too few buffers');
    const b = this.fetch(i);
    if (codec < 0 || b.length === 0) return b;
    if (b.length < 8) throw ipcErr('a compressed buffer is too short');
    const size = i64At(new DataView(b.buffer, b.byteOffset, 8), 0), body = b.subarray(8);
    if (size === -1) return body;
    if (size < 0 || size > 0x7fffffff) throw ipcErr(`bad size ${size} of a compressed buffer`);
    if (size === 0) return body.subarray(0, 0);
    if (codec === 0) return lz4FrameDecompress(body, size);
    if (codec !== 1) throw ipcErr(`unknown compression codec ${codec}`);
    let out: Uint8Array;
    try { out = zstdDecompressSync(body, { maxOutputLength: size }); } catch (e) { throw ipcErr(`zstd: ${(e as Error).message}`); }
    if (out.length !== size) throw ipcErr(`expected ${size} bytes but got ${out.length}`);
    return new Uint8Array(out.buffer, out.byteOffset, size);
  }
  private view<C extends NumCtor>(ctor: C, n: number): InstanceType<C> {
    const b = this.buffer(), size = n * ctor.BYTES_PER_ELEMENT;
    if (b.length < size) throw ipcErr(`a buffer has ${b.length} bytes but needs ${size}`);
    if (b.byteOffset % ctor.BYTES_PER_ELEMENT === 0) return new ctor(b.buffer, b.byteOffset, n) as InstanceType<C>;
    return new ctor(b.slice(0, size).buffer, 0, n) as InstanceType<C>;
  }
  /** Validity as bytes. Null when nothing is null. */
  private validity(n: number, nulls: number): Uint8Array | null {
    const b = this.buffer();
    if (nulls === 0 || n === 0 || b.length === 0) return null;
    return expandBits(b, n);
  }
  /** Offsets as 32-bit integers, checked to be in order and within `limit` elements. */
  private offsets(n: number, large: boolean, limit: () => number): Int32Array {
    // The offsets of an empty column may be missing altogether.
    const { buffers } = this.h, i = this.at.buffer;
    if (n === 0 && !(buffers[i * 2 + 1]! > 0)) { this.at.buffer++; limit(); return new Int32Array(1); }
    let out: Int32Array;
    if (large) {
      const w = this.view(Int32Array, (n + 1) * 2) as Int32Array;
      out = new Int32Array(n + 1);
      for (let k = 0; k <= n; k++) { if (w[k * 2 + 1] !== 0 || w[k * 2]! < 0) throw ipcErr('offsets beyond 2 GiB are not supported'); out[k] = w[k * 2]!; }
    } else out = this.view(Int32Array, n + 1) as Int32Array;
    let bad = out[0]! < 0;
    for (let k = 0; k < n; k++) if (out[k]! > out[k + 1]!) bad = true;
    if (bad || out[n]! > limit()) throw ipcErr('offsets are out of order or out of range');
    return out;
  }

  /** Reads the next column. `plain` keeps strings from being dictionary-encoded. */
  column(l: Layout, plain = false): Vector {
    const { type } = l, { nodes } = this.h, i = this.at.node++;
    if (i * 2 >= nodes.length) throw ipcErr('a batch has too few field nodes');
    const n = nodes[i * 2]!, nulls = nodes[i * 2 + 1]!;
    if (n < 0 || n > 0x7fffffff) throw ipcErr(`bad column length ${n}`);
    if (l.dictId >= 0) return this.encoded(l, n, nulls);
    switch (type.kind) {
      case 'Null': return new Vector(type, n, NO_DATA);
      case 'RunEndEncoded': return this.runs(l, n);
      case 'Union': return this.union(l, type, n);
      default:
    }
    const valid = this.validity(n, nulls);
    const child = (k: number): Vector => this.column(l.children[k]!, plain);
    switch (type.kind) {
      case 'Boolean': { const b = this.buffer(); return new Vector(type, n, n === 0 ? new Uint8Array(0) : expandBits(b, n), valid); }
      case 'Int8': return new Vector(type, n, this.view(Int8Array, n), valid);
      case 'UInt8': return new Vector(type, n, this.view(Uint8Array, n), valid);
      case 'Int16': return new Vector(type, n, this.view(Int16Array, n), valid);
      case 'UInt16': return new Vector(type, n, this.view(Uint16Array, n), valid);
      case 'Int32': case 'Date32': case 'Time32': return new Vector(type, n, this.view(Int32Array, n), valid);
      case 'UInt32': return new Vector(type, n, this.view(Uint32Array, n), valid);
      case 'Float16': return new Vector(type, n, Float32Array.from(this.view(Uint16Array, n) as Uint16Array, f16FromBits), valid);
      case 'Float32': return new Vector(type, n, this.view(Float32Array, n), valid);
      case 'Float64': return new Vector(type, n, this.view(Float64Array, n), valid);
      case 'Decimal32': return new Vector(type, n, Float64Array.from(this.view(Int32Array, n) as Int32Array), valid);
      case 'Int64': case 'UInt64': case 'Date64': case 'Time64': case 'Timestamp': case 'Duration': case 'Decimal64': case 'Decimal128': case 'Decimal256': {
        const width = type.kind === 'Decimal128' ? 4 : type.kind === 'Decimal256' ? 8 : 2;
        return wide(type, this.view(Int32Array, n * width) as Int32Array, n, width, valid);
      }
      case 'Interval': return this.intervals(type, type.unit, n, valid);
      case 'Utf8': case 'LargeUtf8': case 'Binary': case 'LargeBinary': {
        let data = NO_DATA as Uint8Array;
        const offsets = this.offsets(n, type.kind.startsWith('Large'), () => { data = this.buffer(); return data.length; });
        return this.varlen(l, n, data, offsets, valid, plain);
      }
      case 'Utf8View': case 'BinaryView': return this.views(l, n, valid, plain);
      case 'FixedSizeBinary': {
        const { size } = type, b = this.buffer(), out = new Array<Uint8Array>(n);
        if (b.length < n * size) throw ipcErr(`a buffer has ${b.length} bytes but needs ${n * size}`);
        for (let k = 0; k < n; k++) out[k] = b.subarray(k * size, (k + 1) * size);
        return new Vector(type, n, out, valid);
      }
      case 'List': case 'LargeList': case 'Map': {
        let c: Vector | null = null;
        const offsets = this.offsets(n, type.kind === 'LargeList', () => { c = child(0); return c.length; });
        return Vector.list(type, offsets, c!, valid);
      }
      case 'ListView': case 'LargeListView': return this.listViews(l, n, valid, plain);
      case 'FixedSizeList': {
        const { size } = type, c = child(0);
        if (c.length < n * size) throw ipcErr('the child of a fixed size list is too short');
        if (size === 0 && n > 1 << 27) throw ipcErr(`a column of ${n} rows is not supported`);
        return Vector.list(type, Int32Array.from({ length: n + 1 }, (_, k) => k * size), c, valid);
      }
      case 'Struct': {
        const kids = l.children.map((_, k) => child(k));
        if (kids.some((c) => c.length < n)) throw ipcErr('the child of a struct is too short');
        return Vector.struct(type, kids.map((c) => c.slice(0, n)), n, valid);
      }
      default: throw ipcErr(`unexpected type ${typeToString(type)}`);
    }
  }

  private varlen(l: Layout, n: number, data: Uint8Array, offsets: Int32Array, valid: Uint8Array | null, plain: boolean): Vector {
    const { type } = l;
    if (storageOf(type) === 'bin') {
      const out = new Array<Uint8Array>(n);
      for (let k = 0; k < n; k++) out[k] = data.subarray(offsets[k], offsets[k + 1]);
      return new Vector(type, n, out, valid);
    }
    const used = data.subarray(offsets[0], offsets[n]), ascii = isAscii(used);
    if (!ascii && !isUtf8(used)) throw arrowErr('Invalid argument error: Encountered non UTF-8 data');
    if (plain) return new Vector(type, n, decodeStrings(data, offsets, 0, 1, n, valid, ascii), valid);
    return (l.strings ??= new StringColumn(type)).read({ b: data, P: offsets, base: 0, step: 1, n, valid, ascii });
  }
  private views(l: Layout, n: number, valid: Uint8Array | null, plain: boolean): Vector {
    const w = this.view(Int32Array, n * 4) as Int32Array, inline = new Uint8Array(w.buffer, w.byteOffset, n * 16), count = this.h.variadic[this.at.variadic++] ?? 0;
    if (count < 0 || this.at.buffer + count > this.h.buffers.length / 2) throw ipcErr('a batch has too few buffers');
    const data = Array.from({ length: count }, () => this.buffer()), offsets = new Int32Array(n + 1), parts = new Array<Uint8Array>(n);
    let total = 0;
    for (let k = 0; k < n; k++) {
      const len = valid !== null && valid[k] === 0 ? 0 : w[k * 4]!, b = len <= 12 ? inline : data[w[k * 4 + 2]!], from = len <= 12 ? k * 16 + 4 : w[k * 4 + 3]!;
      if (len < 0 || b === undefined || from < 0 || from + len > b.length) throw ipcErr('a view is out of range');
      parts[k] = b.subarray(from, from + len);
      offsets[k + 1] = total += len;
      if (total > 0x7fffffff) throw ipcErr('columns of more than 2 GiB are not supported');
    }
    if (storageOf(l.type) === 'bin') return new Vector(l.type, n, parts, valid);
    return this.varlen(l, n, joinBytes(parts, total), offsets, valid, plain);
  }
  private listViews(l: Layout, n: number, valid: Uint8Array | null, plain: boolean): Vector {
    const wide = l.type.kind === 'LargeListView';
    const ints = (): Int32Array => {
      if (!wide) return this.view(Int32Array, n) as Int32Array;
      const w = this.view(Int32Array, n * 2) as Int32Array, out = new Int32Array(n);
      for (let k = 0; k < n; k++) { if (w[k * 2 + 1] !== 0) throw ipcErr('offsets beyond 2 GiB are not supported'); out[k] = w[k * 2]!; }
      return out;
    };
    const starts = ints(), sizes = ints(), child = this.column(l.children[0]!, plain), offsets = new Int32Array(n + 1);
    let total = 0, inOrder = true;
    for (let k = 0; k < n; k++) {
      const s = starts[k]!, len = valid !== null && valid[k] === 0 ? 0 : sizes[k]!;
      if (len > 0 && s !== total) inOrder = false;
      if (len < 0 || (len > 0 && (s < 0 || s + len > child.length))) throw ipcErr('a list view is out of range');
      offsets[k + 1] = total += len;
      if (total > 1 << 28) throw ipcErr('list views with this many elements are not supported');
    }
    if (inOrder) return Vector.list(l.type, offsets, child, valid);
    const idx = new Int32Array(total);
    for (let k = 0, at = 0; k < n; k++) for (let j = 0, len = offsets[k + 1]! - offsets[k]!; j < len; j++) idx[at++] = starts[k]! + j;
    return Vector.list(l.type, offsets, take(child, idx), valid);
  }
  private intervals(type: DataType, unit: IntervalUnit, n: number, valid: Uint8Array | null): Vector {
    const w = this.view(Int32Array, n * (unit === 'YearMonth' ? 1 : unit === 'DayTime' ? 2 : 4)) as Int32Array, out = new Array<IntervalValue>(n);
    for (let k = 0; k < n; k++) {
      if (unit === 'YearMonth') out[k] = new IntervalValue(w[k]!, 0, 0n);
      else if (unit === 'DayTime') out[k] = new IntervalValue(0, w[k * 2]!, BigInt(w[k * 2 + 1]!) * 1_000_000n);
      else out[k] = new IntervalValue(w[k * 4]!, w[k * 4 + 1]!, (BigInt(w[k * 4 + 3]!) << 32n) | BigInt(w[k * 4 + 2]! >>> 0));
    }
    return new Vector(type, n, out, valid);
  }
  private union(l: Layout, type: UnionType, n: number): Vector {
    if (this.h.version < V5) this.buffer();
    const ids = this.view(Int8Array, n) as Int8Array, offsets = type.mode === 'Dense' ? (this.view(Int32Array, n) as Int32Array) : null;
    const kids = l.children.map((c) => this.column(c)), length = new Int32Array(256).fill(-1);
    for (const [k, [id]] of type.fields.entries()) length[id] = kids[k]!.length;
    for (let k = 0; k < n; k++) { const at = offsets === null ? k : offsets[k]!; if (at < 0 || at >= length[ids[k]! & 255]!) throw ipcErr('a union slot is out of range'); }
    if (offsets === null && kids.some((c) => c.length < n)) throw ipcErr('the child of a union is too short');
    return Vector.union(type, ids, offsets, offsets === null ? kids.map((c) => c.slice(0, n)) : kids);
  }
  private runs(l: Layout, n: number): Vector {
    const ends = this.column(l.children[0]!), values = this.column(l.children[1]!, true);
    if (n > 1 << 27) throw ipcErr(`a run-end encoded column of ${n} rows is not supported`);
    if (ends.nullCount > 0 || isBig(ends.data) && storageOf(ends.type) === 'wide') throw ipcErr('bad run ends');
    const e = ends.data as NumData, codes = new Int32Array(n);
    let from = 0;
    for (let k = 0; from < n; k++) {
      const to = k < ends.length ? e[k]! : -1;
      if (to <= from || k >= values.length) throw ipcErr('run ends are out of order or too short');
      codes.fill(k, from, Math.min(to, n));
      from = to;
    }
    if (n === 0) return Vector.empty(l.type);
    return Vector.encoded(l.type, codes, values);
  }
  private encoded(l: Layout, n: number, nulls: number): Vector {
    const { type } = l, valid = this.validity(n, nulls), key = type.kind === 'Dictionary' ? type.key.kind : 'Null';
    const dict = this.dicts.get(l.dictId), size = dict?.length ?? 0;
    const ctor = ({ Int8: Int8Array, Int16: Int16Array, UInt8: Uint8Array, UInt16: Uint16Array, UInt32: Uint32Array } as Record<string, NumCtor>)[key] ?? Int32Array;
    const step = key.endsWith('64') ? 2 : 1, raw = this.view(ctor, n * step) as NumData;
    let codes = new Int32Array(n);
    if (raw instanceof Int32Array && step === 1 && valid === null) codes = raw as Int32Array<ArrayBuffer>;
    else for (let k = 0; k < n; k++) if (valid === null || valid[k] === 1) codes[k] = step === 2 && raw[k * 2 + 1] !== 0 ? -1 : raw[k * step]!;
    let bad = false, any = false;
    for (let k = 0; k < n; k++) if (valid === null || valid[k] === 1) { any = true; if (codes[k]! < 0 || codes[k]! >= size) bad = true; }
    if (bad) throw ipcErr(dict === undefined ? `no dictionary with id ${l.dictId}` : 'a dictionary key is out of range');
    return any ? Vector.encoded(type, codes, dict!, valid) : Vector.nulls(type, n);
  }
}

function expandBits(b: Uint8Array, n: number): Uint8Array {
  if (b.length < Math.ceil(n / 8)) throw ipcErr(`a bitmap has ${b.length} bytes for ${n} rows`);
  const out = new Uint8Array(n), whole = n & ~7;
  for (let i = 0, k = 0; i < whole; i += 8) {
    const x = b[k++]!;
    if (x === 255) { out[i] = out[i + 1] = out[i + 2] = out[i + 3] = out[i + 4] = out[i + 5] = out[i + 6] = out[i + 7] = 1; continue; }
    if (x === 0) continue;
    out[i] = x & 1; out[i + 1] = (x >> 1) & 1; out[i + 2] = (x >> 2) & 1; out[i + 3] = (x >> 3) & 1;
    out[i + 4] = (x >> 4) & 1; out[i + 5] = (x >> 5) & 1; out[i + 6] = (x >> 6) & 1; out[i + 7] = x >> 7;
  }
  for (let i = whole; i < n; i++) out[i] = (b[i >> 3]! >> (i & 7)) & 1;
  return out;
}

/** Integers of 2, 4 or 8 words. They become doubles when all are exact, and are only then free of BigInt. */
function wide(type: DataType, w: Int32Array, n: number, width: number, valid: Uint8Array | null): Vector {
  const out = new Float64Array(n), unsigned = type.kind === 'UInt64';
  let k = 0;
  for (; k < n; k++) {
    const p = k * width, hi = w[p + 1]!, lo = w[p]!;
    let ok = hi < 0x200000 && (hi > -0x200000 || (hi === -0x200000 && lo !== 0)) && !(unsigned && hi < 0);
    for (let j = 2; j < width; j++) if (w[p + j] !== hi >> 31) ok = false;
    if (ok) out[k] = hi * 4294967296 + (lo >>> 0);
    else if (valid === null || valid[k] === 1) break;
  }
  if (k === n) return new Vector(type, n, out, valid);
  if (width === 2) {
    // Reuse the abandoned double buffer. The source may be shared or unaligned.
    new Int32Array(out.buffer).set(w.subarray(0, n * 2));
    const typed = unsigned ? new BigUint64Array(out.buffer) : new BigInt64Array(out.buffer);
    if (valid !== null) for (let i = 0; i < n; i++) if (valid[i] === 0) typed[i] = 0n;
    return new Vector(type, n, typed, valid);
  }
  const big = allocBig(type, n);
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    let v = BigInt(w[i * width + width - 1]!);
    for (let j = width - 2; j >= 0; j--) v = (v << 32n) | BigInt(w[i * width + j]! >>> 0);
    big[i] = v;
  }
  return new Vector(type, n, big, valid);
}

const bodySlice = (body: Uint8Array, buffers: number[]) => (i: number): Uint8Array => {
  const o = buffers[i * 2]!, n = buffers[i * 2 + 1]!;
  if (o < 0 || n < 0 || o + n > body.length) throw ipcErr('a buffer is out of range');
  return body.subarray(o, o + n);
};
/** Drops subclasses such as Buffer, whose `slice` does not copy. */
const plainBytes = (b: Uint8Array): Uint8Array => new Uint8Array(b.buffer, b.byteOffset, b.length);

function valueLayouts(layouts: readonly Layout[], into = new Map<number, Layout>()): Map<number, Layout> {
  for (const l of layouts) { if (l.dictId >= 0) into.set(l.dictId, l.children[0]!); valueLayouts(l.children, into); }
  return into;
}
function readDictionary(t: FbTable | null, version: number, body: Uint8Array, values: ReadonlyMap<number, Layout>, dicts: Map<number, Vector>): void {
  const id = t?.i64(0) ?? 0, layout = values.get(id);
  if (t === null || layout === undefined) throw ipcErr(`dictionary id ${id} not found in schema`);
  const h = readHead(t.table(1), version), v = new BatchReader(h, { node: 0, buffer: 0, variadic: 0 }, bodySlice(body, h.buffers), dicts).column(layout, true);
  const before = t.bool(2) ? dicts.get(id) : undefined;
  dicts.set(id, before === undefined || before.length === 0 ? v : concat([before, v]));
}
/** Reads the columns of `projection`. `fetch` gives the bytes of a buffer by its position. */
function readBatch(h: Head, schema: Schema, layouts: readonly Layout[], projection: readonly number[] | undefined, out: Schema, fetch: (i: number) => Uint8Array, dicts: ReadonlyMap<number, Vector>): RecordBatch {
  const starts = columnStarts(h, layouts), columns = (projection ?? layouts.map((_, i) => i)).map((c) => {
    const v = new BatchReader(h, { ...starts[c]! }, fetch, dicts).column(layouts[c]!);
    if (v.length !== h.rows) throw ipcErr(`column ${schema.fields[c]!.name} has ${v.length} rows in a batch of ${h.rows}`);
    return v;
  });
  return new RecordBatch(out, columns, h.rows);
}
function columnStarts(h: Head, layouts: readonly Layout[]): Counters[] {
  const at = { node: 0, buffer: 0, variadic: 0 };
  return layouts.map((l) => { const start = { ...at }; skip(l, at, h); return start; });
}

/** Nearby buffers share a read, even when the output reorders or repeats columns. */
async function projectedBuffers(source: ByteSource, offset: number, size: number, h: Head, layouts: readonly Layout[], projection: readonly number[]): Promise<(i: number) => Uint8Array> {
  const starts = guard(() => columnStarts(h, layouts)), count = h.buffers.length / 2;
  const selected: number[] = [], parts = new Map<number, Uint8Array>();
  const empty = new Uint8Array(0);
  for (const c of new Set(projection)) {
    const end = starts[c + 1]?.buffer ?? count;
    for (let k = starts[c]!.buffer; k < end; ++k) {
      if (k >= count) throw ipcErr('a batch has too few buffers');
      const lo = h.buffers[k * 2]!, length = h.buffers[k * 2 + 1]!;
      if (lo < 0 || length < 0 || lo + length > size) throw ipcErr('a buffer is out of range');
      if (length === 0) parts.set(k, empty);
      else selected.push(k);
    }
  }
  const at = (k: number): number => h.buffers[k * 2]!;
  selected.sort((a, b) => at(a) - at(b));
  // A short gap usually costs less to transfer than another range request.
  const gap = Math.min(64 * 1024, size / 16);
  for (let i = 0; i < selected.length;) {
    const begin = i, lo = at(selected[i]!);
    let hi = lo;
    do {
      const k = selected[i++]!;
      hi = Math.max(hi, at(k) + h.buffers[k * 2 + 1]!);
    } while (i < selected.length && at(selected[i]!) - hi <= gap);
    const bytes = plainBytes(await source.read(offset + lo, hi - lo));
    for (let j = begin; j < i; ++j) {
      const k = selected[j]!, pos = at(k) - lo;
      parts.set(k, bytes.subarray(pos, pos + h.buffers[k * 2 + 1]!));
    }
  }
  return (k) => {
    const bytes = parts.get(k);
    if (bytes === undefined) throw ipcErr('a batch has too few buffers');
    return bytes;
  };
}

/** What to read of data in Arrow's IPC format. */
export interface IpcReadOptions {
  /** Columns to read, as positions in the schema. */
  projection?: readonly number[];
}

/** Reads the streaming format. */
export class IpcStreamReader {
  readonly schema: Schema;
  private readonly layouts: Layout[];
  private readonly q: ByteQueue;
  private constructor(q: ByteQueue, schema: Schema, layouts: Layout[]) { this.q = q; this.schema = schema; this.layouts = layouts; }
  static async open(chunks: Chunks | ByteQueue): Promise<IpcStreamReader> {
    const q = chunks instanceof ByteQueue ? chunks : new ByteQueue(chunks);
    try {
      const m = await nextMessage(q);
      if (m === null) throw ipcErr('the stream is empty');
      const { schema, layouts } = guard(() => readSchemaMessage(FbTable.root(m), m.length));
      return new IpcStreamReader(q, schema, layouts);
    } catch (error) {
      await q.close().catch(() => {});
      throw error;
    }
  }
  async *batches(options: IpcReadOptions = {}): AsyncGenerator<RecordBatch> {
    const { q, schema, layouts } = this;
    let failed = false;
    try {
      const { projection } = options, out = projection === undefined ? schema : schema.project([...projection]);
      const values = valueLayouts(layouts), dicts = new Map<number, Vector>();
      for (let m = await nextMessage(q); m !== null; m = await nextMessage(q)) {
        const msg = guard(() => { const t = FbTable.root(m); return { version: t.i16(0), kind: t.u8(1), header: t.table(2), size: t.i64(3) }; });
        if (msg.size < 0 || !(await q.need(msg.size))) throw ipcErr('unexpected end of the stream');
        const body = plainBytes(q.take(msg.size));
        if (msg.kind === HEADER_DICTIONARY) guard(() => { readDictionary(msg.header, msg.version, body, values, dicts); });
        else if (msg.kind === HEADER_BATCH) yield guard(() => { const h = readHead(msg.header, msg.version); return readBatch(h, schema, layouts, projection, out, bodySlice(body, h.buffers), dicts); });
        else if (msg.kind === HEADER_SCHEMA) throw ipcErr('Expected a record batch, but found a schema');
        else throw arrowErr(`Parser error: Unsupported message header type in IPC stream: '${['NONE', '', '', '', 'Tensor', 'SparseTensor'][msg.kind] ?? msg.kind}'`);
      }
    } catch (error) {
      failed = true;
      throw error;
    } finally {
      // Report a cleanup error only when the read itself succeeded.
      await q.close().catch((error: unknown) => { if (!failed) throw error; });
    }
  }
}
/** The metadata of the next message, or null at the end of the stream. */
async function nextMessage(q: ByteQueue): Promise<Uint8Array | null> {
  if (!(await q.need(1))) return null;
  const int = async (): Promise<number> => { if (!(await q.need(4))) throw ipcErr('unexpected end of the stream'); const b = q.take(4); return b[0]! | (b[1]! << 8) | (b[2]! << 16) | (b[3]! << 24); };
  let size = await int();
  // Streams from before Arrow 0.15 lack the continuation marker.
  if (size === -1) size = await int();
  if (size === 0) return null;
  if (size < 0 || !(await q.need(size))) throw ipcErr('unexpected end of the stream');
  return q.take(size);
}

const MAGIC = Buffer.from('ARROW1');
/** Peek at the marker while leaving the stream header in the queue. */
export async function isIpcFile(source: ByteSource | ByteQueue): Promise<boolean> {
  if (source instanceof ByteQueue) {
    return await source.need(1) && source.buf[source.pos] === MAGIC[0] && await source.need(MAGIC.length)
      && MAGIC.equals(source.buf.subarray(source.pos, source.pos + MAGIC.length));
  }
  return source.size >= MAGIC.length && MAGIC.equals(await source.read(0, MAGIC.length));
}

/** Reads the file format, which gives access to batches in any order. */
export class IpcFileReader {
  readonly schema: Schema;
  readonly metadata: Metadata;
  private readonly source: ByteSource;
  private readonly layouts: Layout[];
  private readonly dictBlocks: [number, number, number][];
  private readonly blocks: [number, number, number][];
  private dicts: Promise<Map<number, Vector>> | null = null;
  private constructor(source: ByteSource, footer: FbTable, size: number) {
    const t = footer.table(1);
    if (t === null) throw ipcErr('the footer lacks a schema');
    const { schema, layouts } = new SchemaReader(size).schema(t);
    this.source = source;
    this.schema = schema;
    this.layouts = layouts;
    this.metadata = readMeta(footer, 4);
    this.dictBlocks = footer.blocks(2);
    this.blocks = footer.blocks(3);
  }
  static async open(source: ByteSource): Promise<IpcFileReader> {
    const n = source.size, bad = (): DataFusionError => arrowErr('Parser error: Arrow file does not contain correct footer');
    if (n < 18) throw bad();
    const tail = await source.read(n - 10, 10);
    if (!MAGIC.equals(tail.subarray(4))) throw bad();
    const size = tail[0]! | (tail[1]! << 8) | (tail[2]! << 16) | (tail[3]! << 24);
    if (size <= 0 || size > n - 10 - 8) throw arrowErr(`Parser error: Invalid footer length: ${size}`);
    const footer = await source.read(n - 10 - size, size);
    return guard(() => new IpcFileReader(source, FbTable.root(footer), size));
  }
  get numBatches(): number { return this.blocks.length; }
  /** Where a batch begins in the file. */
  offset(i: number): number { return this.blocks[i]![0]; }

  private async message([offset, meta, body]: [number, number, number], kind: number): Promise<{ header: FbTable | null; version: number; start: number; size: number }> {
    const { source } = this;
    if (offset < 0 || meta < 8 || body < 0 || offset + meta + body > source.size) throw ipcErr('a block of the footer is out of range');
    const b = await source.read(offset, meta);
    return guard(() => {
      const t = FbTable.root(b.subarray(b[0] === 255 && b[1] === 255 && b[2] === 255 && b[3] === 255 ? 8 : 4));
      if (t.u8(1) !== kind) throw ipcErr(`unexpected message of kind ${t.u8(1)} in a file`);
      return { header: t.table(2), version: t.i16(0), start: offset + meta, size: body };
    });
  }
  private async readDictionaries(): Promise<Map<number, Vector>> {
    const dicts = new Map<number, Vector>(), values = valueLayouts(this.layouts);
    for (const block of this.dictBlocks) {
      const m = await this.message(block, HEADER_DICTIONARY), body = plainBytes(await this.source.read(m.start, m.size));
      guard(() => { readDictionary(m.header, m.version, body, values, dicts); });
    }
    return dicts;
  }
  /** Number of rows of a batch, from its metadata. */
  async batchRows(i: number): Promise<number> { const m = await this.message(this.blocks[i]!, HEADER_BATCH); return guard(() => readHead(m.header, m.version).rows); }

  async batch(i: number, options: IpcReadOptions = {}): Promise<RecordBatch> {
    const { source, schema, layouts } = this, { projection } = options, block = this.blocks[i];
    if (block === undefined) throw ipcErr(`the file has ${this.blocks.length} batches but batch ${i} was asked for`);
    const dicts = await (this.dicts ??= this.readDictionaries()), m = await this.message(block, HEADER_BATCH), out = projection === undefined ? schema : schema.project([...projection]);
    const h = guard(() => readHead(m.header, m.version));
    if (projection !== undefined) {
      const fetch = await projectedBuffers(source, m.start, m.size, h, layouts, projection);
      return guard(() => readBatch(h, schema, layouts, projection, out, fetch, dicts));
    }
    const body = plainBytes(await source.read(m.start, m.size));
    return guard(() => readBatch(h, schema, layouts, projection, out, bodySlice(body, h.buffers), dicts));
  }
  async *batches(options: IpcReadOptions = {}): AsyncGenerator<RecordBatch> { for (let i = 0; i < this.blocks.length; i++) yield await this.batch(i, options); }
}

// --------------------------------------------------------------------------------------------------------------- writing

/** How the buffers of Arrow's IPC format are compressed. */
export type IpcCompression = 'uncompressed' | 'lz4_frame' | 'zstd';
/** How data is written in Arrow's IPC format. */
export interface IpcWriteOptions {
  /** `file` by default. */
  format?: 'file' | 'stream';
  /** `uncompressed` by default. DataFusion writes files with `lz4_frame`. */
  compression?: IpcCompression;
  compressionLevel?: number | null;
  /** Buffers start at multiples of this: 8, 16, 32 or 64 (the default). */
  alignment?: 8 | 16 | 32 | 64;
  metadata?: Metadata;
}

/** Strings as UTF-8 with offsets, the layout most formats share. */
export function encodeStrings(strings: readonly string[], valid: Uint8Array | null = null): { bytes: Uint8Array; offsets: Int32Array } {
  const n = strings.length, offsets = new Int32Array(n + 1);
  if (valid !== null) strings = strings.map((s, i) => (valid[i] === 1 ? s : ''));
  // In ASCII text the lengths of the strings are the lengths in bytes.
  const all = strings.join(''), bytes = Buffer.from(all, 'utf8');
  if (bytes.length > 0x7fffffff) throw arrowErr('Offset overflow error: a column has more than 2 GiB of text');
  if (bytes.length === all.length) for (let i = 0, at = 0; i < n; i++) offsets[i + 1] = at += strings[i]!.length;
  else {
    // A pair of surrogates split over two strings would join up in `all`.
    let at = 0;
    for (let i = 0; i < n; i++) offsets[i + 1] = at += Buffer.byteLength(strings[i]!, 'utf8');
    if (at !== bytes.length) return { bytes: joinBytes(strings.map((s) => Buffer.from(s, 'utf8'))), offsets };
  }
  return { bytes, offsets };
}
function packBits(b: Uint8Array): Uint8Array {
  const n = b.length, out = new Uint8Array((n + 7) >> 3);
  for (let i = 0; i < n; i++) out[i >> 3]! |= b[i]! << (i & 7);
  return out;
}
const bytesOf = (a: ArrayBufferView): Uint8Array => new Uint8Array(a.buffer, a.byteOffset, a.byteLength);
const EMPTY = new Uint8Array(0);

/** Doubles or BigInts as little endian integers of 2, 4 or 8 words. */
function wideBytes(v: Vector, width: number): Uint8Array {
  const n = v.length, d = v.data, w = new Int32Array(n * width);
  if (!isBig(d)) {
    const x = d as Float64Array;
    for (let i = 0; i < n; i++) {
      const y = x[i]!, hi = Math.floor(y / 4294967296), p = i * width;
      w[p] = y - hi * 4294967296;
      w[p + 1] = hi;
      for (let j = 2; j < width; j++) w[p + j] = hi >> 31;
    }
  } else if (width === 2) return bytesOf(d as BigInt64Array);
  else for (let i = 0; i < n; i++) { let y = BigInt((d as bigint[])[i]!); for (let j = 0; j < width; j++) { w[i * width + j] = Number(BigInt.asIntN(32, y)); y >>= 32n; } }
  return bytesOf(w);
}

/** What has been written of one dictionary. */
interface DictState { last: Vector | null; size: number; codes: Map<unknown, number> | null; keys: Int32Array | null }

// Map merges the two signs of zero. A floating dictionary preserves them on the wire.
const MINUS_ZERO = Symbol('IPC negative zero');

class BodyWriter {
  readonly nodes: number[] = [];
  readonly buffers: number[] = [];
  readonly variadic: number[] = [];
  readonly parts: Uint8Array[] = [];
  size = 0;
  private readonly owner: IpcWriter;
  constructor(owner: IpcWriter) { this.owner = owner; }

  private add(raw: Uint8Array): void {
    const b = raw.length === 0 ? raw : this.owner.pack(raw), pad = -b.length & (this.owner.alignment - 1);
    this.buffers.push(this.size, b.length);
    if (b.length > 0) this.parts.push(b);
    if (pad > 0) this.parts.push(new Uint8Array(pad));
    this.size += b.length + pad;
  }
  column(v0: Vector, l: Layout): void {
    const { type } = l, n = v0.length;
    if (type.kind === 'Dictionary') { this.dictionary(v0, l); return; }
    if (type.kind === 'RunEndEncoded') { this.runs(v0, l); return; }
    // Text and bytes keep their encoding for a cheaper copy below.
    const store = storageOf(type), v = v0.codes !== null && !(store === 'str' && v0.dict!.codes === null) ? v0.plain() : v0;
    if (type.kind === 'Union') { this.union(v, type, l); return; }
    const nulls = v.nullCount;
    this.nodes.push(n, nulls);
    if (type.kind === 'Null') return;
    this.add(nulls === 0 ? EMPTY : packBits(v.validBytes()!));
    const list = (large: boolean): void => {
      const o = v.offsets!, from = o[0]!, rebased = from === 0 ? o : o.map((x) => x - from);
      this.add(large ? wideBytes(new Vector(D.Int64, n + 1, Float64Array.from(rebased)), 2) : bytesOf(rebased));
      this.column(v.children[0]!.slice(from, o[n]! - from), l.children[0]!);
    };
    switch (type.kind) {
      case 'Boolean': this.add(packBits(v.data as Uint8Array)); break;
      case 'Int8': case 'UInt8': case 'Int16': case 'UInt16': case 'Int32': case 'Date32': case 'Time32': case 'UInt32': case 'Float32': case 'Float64': this.add(bytesOf(v.data as NumData)); break;
      case 'Float16': this.add(bytesOf(Uint16Array.from(v.data as Float32Array, f16ToBits))); break;
      case 'Decimal32': this.add(bytesOf(Int32Array.from(v.data as Float64Array))); break;
      case 'Int64': case 'UInt64': case 'Date64': case 'Time64': case 'Timestamp': case 'Duration': case 'Decimal64': this.add(wideBytes(v, 2)); break;
      case 'Decimal128': this.add(wideBytes(v, 4)); break;
      case 'Decimal256': this.add(wideBytes(v, 8)); break;
      case 'Interval': this.add(intervalBytes(v.data as IntervalValue[], type.unit)); break;
      case 'FixedSizeBinary': {
        const out = new Uint8Array(n * type.size), ok = v.validity;
        for (let i = 0; i < n; i++) if (ok === null || ok[i] === 1) out.set((v.data as Uint8Array[])[i]!, i * type.size);
        this.add(out);
        break;
      }
      case 'Utf8': case 'LargeUtf8': case 'Binary': case 'LargeBinary': {
        const { bytes, offsets } = varBytes(v);
        this.add(type.kind.startsWith('Large') ? wideBytes(new Vector(D.Int64, n + 1, Float64Array.from(offsets)), 2) : bytesOf(offsets));
        this.add(bytes);
        break;
      }
      case 'Utf8View': case 'BinaryView': {
        const { bytes, offsets } = varBytes(v), w = new Int32Array(n * 4), views = bytesOf(w);
        let long = false;
        for (let i = 0; i < n; i++) {
          const s = offsets[i]!, e = offsets[i + 1]!, len = e - s;
          w[i * 4] = len;
          views.set(bytes.subarray(s, len <= 12 ? e : s + 4), i * 16 + 4);
          if (len > 12) { w[i * 4 + 3] = s; long = true; }
        }
        this.add(views);
        if (long) this.add(bytes);
        this.variadic.push(long ? 1 : 0);
        break;
      }
      case 'List': case 'Map': list(false); break;
      case 'LargeList': list(true); break;
      case 'ListView': case 'LargeListView': {
        const o = v.offsets!, from = o[0]!, starts = new Int32Array(n), sizes = new Int32Array(n), big = type.kind === 'LargeListView';
        for (let i = 0; i < n; i++) { starts[i] = o[i]! - from; sizes[i] = o[i + 1]! - o[i]!; }
        for (const x of [starts, sizes]) this.add(big ? wideBytes(new Vector(D.Int64, n, Float64Array.from(x)), 2) : bytesOf(x));
        this.column(v.children[0]!.slice(from, o[n]! - from), l.children[0]!);
        break;
      }
      case 'FixedSizeList': {
        const { size } = type, o = v.offsets!, from = o[0]!, c = v.children[0]!;
        // Null lists may have no elements in memory, but must have them here.
        if (o.every((x, i) => x === from + i * size)) this.column(c.slice(from, n * size), l.children[0]!);
        else this.column(take(c, Int32Array.from({ length: n * size }, (_, k) => { const i = Math.floor(k / size); return o[i + 1]! - o[i]! === size ? o[i]! + (k % size) : -1; }), true), l.children[0]!);
        break;
      }
      case 'Struct': for (const [i, c] of v.children.entries()) this.column(c, l.children[i]!); break;
      default: throw notImpl(`Arrow IPC for ${typeToString(type)}`);
    }
  }
  private union(v: Vector, type: UnionType, l: Layout): void {
    const n = v.length, ids = v.data as Int8Array;
    this.nodes.push(n, 0);
    this.add(bytesOf(ids));
    let kids = v.children;
    if (type.mode === 'Dense') this.add(bytesOf(v.offsets ?? Int32Array.from({ length: n }, (_, i) => i)));
    else if (v.offsets !== null) kids = kids.map((c, k) => take(c, Int32Array.from(ids, (id, i) => (id === type.fields[k]![0] ? v.offsets![i]! : -1)), true));
    for (const [i, c] of kids.entries()) this.column(c, l.children[i]!);
  }
  private runs(v: Vector, l: Layout): void {
    const { type } = l, n = v.length, codes = v.codes!, ok = v.validity, at: number[] = [], ends: number[] = [];
    if (type.kind !== 'RunEndEncoded') return;
    for (let i = 0; i < n; i++) {
      const c = ok !== null && ok[i] === 0 ? -1 : codes[i]!;
      if (at.length === 0 || at[at.length - 1] !== c) { if (i > 0) ends.push(i); at.push(c); }
    }
    if (n > 0) ends.push(n);
    if (type.runEnds.type.kind === 'Int16' && n > 32767) throw arrowErr('Invalid argument error: run end does not fit in Int16');
    this.nodes.push(n, 0);
    this.column(Vector.from(type.runEnds.type, ends), l.children[0]!);
    this.column(take(v.dict!, Int32Array.from(at), true), l.children[1]!);
  }
  private dictionary(v: Vector, l: Layout): void {
    const n = v.length, keys = this.owner.dictionaryKeys(v, l), nulls = v.nullCount;
    if (l.type.kind !== 'Dictionary') return;
    const key = l.type.key, codes = keys === null ? v.codes! : v.codes!.map((c) => keys[c]!), ok = nulls === 0 ? null : v.validBytes()!;
    this.nodes.push(n, nulls);
    this.add(ok === null ? EMPTY : packBits(ok));
    switch (key.kind) {
      case 'Int8': case 'UInt8': this.add(Uint8Array.from(codes)); break;
      case 'Int16': case 'UInt16': this.add(bytesOf(Uint16Array.from(codes))); break;
      case 'Int64': case 'UInt64': this.add(wideBytes(new Vector(D.Int64, n, Float64Array.from(codes)), 2)); break;
      default: this.add(bytesOf(codes));
    }
  }
}
function intervalBytes(d: readonly IntervalValue[], unit: IntervalUnit): Uint8Array {
  const n = d.length, step = unit === 'YearMonth' ? 1 : unit === 'DayTime' ? 2 : 4, w = new Int32Array(n * step);
  for (let i = 0; i < n; i++) {
    const v = d[i]!, p = i * step;
    if (unit === 'YearMonth') w[p] = v.months;
    else if (unit === 'DayTime') { w[p] = v.days; w[p + 1] = Number(v.nanos / 1_000_000n); }
    else { w[p] = v.months; w[p + 1] = v.days; w[p + 2] = Number(BigInt.asIntN(32, v.nanos)); w[p + 3] = Number(BigInt.asIntN(32, v.nanos >> 32n)); }
  }
  return bytesOf(w);
}
/** The bytes and offsets of a text or binary column, encoded or not. */
function varBytes(v: Vector): { bytes: Uint8Array; offsets: Int32Array } {
  if (v.codes !== null) {
    const d = varBytes(v.dict!), n = v.length, offsets = new Int32Array(n + 1), { codes } = v, ok = v.nullCount === 0 ? null : v.validBytes();
    let at = 0;
    for (let i = 0; i < n; i++) { const c = codes[i]!; if (ok === null || ok[i] === 1) at += d.offsets[c + 1]! - d.offsets[c]!; offsets[i + 1] = at; }
    if (at > 0x7fffffff) throw arrowErr('Offset overflow error: a column has more than 2 GiB of data');
    const bytes = new Uint8Array(at), src = d.bytes;
    for (let i = 0; i < n; i++) {
      const o = offsets[i]!, len = offsets[i + 1]! - o, s = d.offsets[codes[i]!]!;
      if (len <= 32) for (let j = 0; j < len; j++) bytes[o + j] = src[s + j]!;
      else bytes.set(src.subarray(s, s + len), o);
    }
    return { bytes, offsets };
  }
  if (storageOf(v.type) === 'str') return encodeStrings(v.data as string[], v.validity);
  const parts = v.validity === null ? (v.data as Uint8Array[]) : (v.data as Uint8Array[]).map((b, i) => (v.validity![i] === 1 ? b : EMPTY)), offsets = new Int32Array(v.length + 1);
  let at = 0;
  for (const [i, p] of parts.entries()) { at += p.length; if (at > 0x7fffffff) throw arrowErr('Offset overflow error: a column has more than 2 GiB of data'); offsets[i + 1] = at; }
  return { bytes: joinBytes(parts, at), offsets };
}

/** Writes the stream or the file format. The schema goes out with the first call. */
export class IpcWriter {
  readonly alignment: number;
  private readonly schema: Schema;
  private readonly file: boolean;
  private readonly compression: IpcCompression;
  private readonly level: number;
  private readonly metadata: Metadata;
  private readonly layouts: Layout[];
  private readonly dicts = new Map<number, DictState>();
  private readonly dictBlocks: number[] = [];
  private readonly blocks: number[] = [];
  /** Messages of dictionaries that must precede the current batch. */
  private out: Uint8Array[] = [];
  private written = 0;
  constructor(schema: Schema, options: IpcWriteOptions = {}) {
    this.schema = schema;
    this.file = (options.format ?? 'file') === 'file';
    this.compression = options.compression ?? 'uncompressed';
    this.alignment = options.alignment ?? 64;
    this.metadata = options.metadata ?? NO_META;
    if (options.compressionLevel !== undefined && options.compressionLevel !== null && this.compression === 'lz4_frame') throw arrowErr('Invalid argument error: LZ4 Frame compression does not support configurable compression levels');
    this.level = options.compressionLevel ?? 3;
    if (![8, 16, 32, 64].includes(this.alignment)) throw arrowErr('Invalid argument error: Alignment should be 8, 16, 32, or 64.');
    const { bytes, layouts } = schemaMessage(schema, this.alignment);
    this.layouts = layouts;
    if (this.file) { const magic = new Uint8Array(this.alignment); magic.set(MAGIC); this.push(magic); }
    this.push(bytes);
  }
  private push(b: Uint8Array): void { this.out.push(b); this.written += b.length; }
  /** @internal A streaming consumer can take the schema before the first batch is ready. */
  flush(): Uint8Array { const b = joinBytes(this.out); this.out = []; return b; }

  /** Compresses a buffer as asked, with its size in front. */
  pack(raw: Uint8Array): Uint8Array {
    if (this.compression === 'uncompressed') return raw;
    const c = this.compression === 'zstd' ? zstdCompressSync(raw, { params: { [constants.ZSTD_c_compressionLevel]: this.level } }) : lz4FrameCompress(raw);
    const stored = c.length >= raw.length, body = stored ? raw : c, out = new Uint8Array(body.length + 8), v = new DataView(out.buffer);
    if (stored) { v.setInt32(0, -1, true); v.setInt32(4, -1, true); } else v.setUint32(0, raw.length, true);
    out.set(body, 8);
    return out;
  }
  /**
   * Makes sure that readers know the values of `v`'s dictionary, by sending those that are new as a delta. Gives the
   * key of each value, or null when they are the codes.
   */
  dictionaryKeys(v: Vector, l: Layout): Int32Array | null {
    const { dictId } = l, dict = v.dict!, layout = l.children[0]!, key = l.type.kind === 'Dictionary' ? l.type.key : D.Int32;
    let s = this.dicts.get(dictId);
    if (s === undefined) { s = { last: null, size: 0, codes: null, keys: null }; this.dicts.set(dictId, s); }
    if (s.last === dict) return s.keys;
    const first = s.last === null, simple = !['list', 'struct', 'union', 'code', 'bin', 'interval', 'null'].includes(storageOf(layout.type));
    let fresh = dict, keys: Int32Array | null = null;
    if (first && s.size === 0) { s.size = dict.length; s.last = dict; }
    else {
      keys = new Int32Array(dict.length);
      if (simple) {
        const floating = isFloat(layout.type);
        const codeKey = (x: unknown): unknown => floating && Object.is(x, -0) ? MINUS_ZERO : x;
        if (s.codes === null) {
          s.codes = new Map();
          for (let i = 0; i < s.last!.length; i++) {
            const x = codeKey(s.last!.get(i));
            if (!s.codes.has(x)) s.codes.set(x, i);
          }
        }
        const add: number[] = [];
        for (let i = 0; i < keys.length; i++) {
          const x = codeKey(dict.get(i));
          let c = s.codes.get(x);
          if (c === undefined) { c = s.size + add.length; add.push(i); s.codes.set(x, c); }
          keys[i] = c;
        }
        fresh = dict.take(Int32Array.from(add));
      } else for (let i = 0; i < keys.length; i++) keys[i] = s.size + i;
      s.size += fresh.length;
      s.last = dict;
    }
    s.keys = keys;
    const max = key.kind === 'Int8' ? 128 : key.kind === 'UInt8' ? 256 : key.kind === 'Int16' ? 32768 : key.kind === 'UInt16' ? 65536 : 2 ** 31;
    if (s.size > max) throw arrowErr('Dictionary key bigger than the key type');
    if (first || fresh.length > 0) this.message(HEADER_DICTIONARY, fresh.length, (w) => { w.column(fresh, layout); }, dictId, !first);
    return keys;
  }
  private message(kind: number, rows: number, write: (w: BodyWriter) => void, dictId = 0, delta = false): void {
    const w = new BodyWriter(this);
    write(w);
    const fb = new FbBuilder(), codec = this.compression === 'uncompressed' ? null : fb.table([0, i8(this.compression === 'zstd' ? 1 : 0)]);
    const buffers = fb.i64s(w.buffers, 2), nodes = fb.i64s(w.nodes, 2), variadic = w.variadic.length === 0 ? null : fb.i64s(w.variadic);
    let header = fb.table([0, i64(rows)], [1, ref(nodes)], [2, ref(buffers)], [3, ref(codec)], [4, ref(variadic)]);
    if (kind === HEADER_DICTIONARY) header = fb.table([0, i64(dictId)], [1, ref(header)], [2, i8(delta ? 1 : 0)]);
    const meta = frame(fb.finish(fb.table([0, i16(V5)], [1, i8(kind)], [3, i64(w.size)], [2, ref(header)])), this.alignment);
    // Only files need block offsets for a footer. A stream can run indefinitely.
    if (this.file) (kind === HEADER_BATCH ? this.blocks : this.dictBlocks).push(this.written, meta.length, w.size);
    this.push(meta);
    for (const p of w.parts) this.push(p);
  }
  encode(batch: RecordBatch): Uint8Array {
    this.message(HEADER_BATCH, batch.numRows, (w) => { for (const [i, c] of batch.columns.entries()) w.column(c, this.layouts[i]!); });
    return this.flush();
  }
  finish(): Uint8Array {
    this.push(Uint8Array.of(255, 255, 255, 255, 0, 0, 0, 0));
    if (!this.file) return this.flush();
    const w = new SchemaWriter(), dicts = w.fb.i64s(this.dictBlocks, 3), blocks = w.fb.i64s(this.blocks, 3), { at } = w.schema(this.schema), meta = w.meta(this.metadata);
    const footer = w.fb.finish(w.fb.table([0, i16(V5)], [1, ref(at)], [2, ref(dicts)], [3, ref(blocks)], [4, meta])), size = new Uint8Array(4);
    new DataView(size.buffer).setInt32(0, footer.length, true);
    for (const b of [footer, size, MAGIC]) this.push(b);
    return this.flush();
  }
}
