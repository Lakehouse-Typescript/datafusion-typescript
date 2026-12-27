/* The Arrow schema that writers embed in a Parquet file (`ARROW:schema`): an IPC schema message in FlatBuffers form. */
import { DataType, Field, Schema, type DataType as DT, type IntervalUnit, type Metadata, type TimeUnit, type UnionMode } from '../../arrow/datatype.ts';
import { encodeSchemaMessage } from '../ipc.ts';
import { arrowSchemaErr } from './format.ts';

const UNITS: TimeUnit[] = ['Second', 'Millisecond', 'Microsecond', 'Nanosecond'];
const INTERVALS: IntervalUnit[] = ['YearMonth', 'DayTime', 'MonthDayNano'];
const TYPE_IDS = ['', 'Null', 'Int', 'FloatingPoint', 'Binary', 'Utf8', 'Bool', 'Decimal', 'Date', 'Time', 'Timestamp', 'Interval', 'List', 'Struct', 'Union', 'FixedSizeBinary',
  'FixedSizeList', 'Map', 'Duration', 'LargeBinary', 'LargeUtf8', 'LargeList', 'RunEndEncoded', 'BinaryView', 'Utf8View', 'ListView', 'LargeListView'];
const utf8 = new TextDecoder('utf-8', { ignoreBOM: true });

// ---- reading ----

/** Reads FlatBuffers tables. A DataView checks every access, so corrupt offsets end in a RangeError. */
class Reader {
  readonly v: DataView;
  readonly b: Uint8Array;
  budget: number;
  constructor(b: Uint8Array) { this.b = b; this.v = new DataView(b.buffer, b.byteOffset, b.byteLength); this.budget = b.length >> 2; }
  /** Position of field `i` of the table at `t`, or 0 when it is absent. */
  slot(t: number, i: number): number {
    const vt = t - this.v.getInt32(t, true), at = 4 + i * 2;
    if (at >= this.v.getUint16(vt, true)) return 0;
    const o = this.v.getUint16(vt + at, true);
    return o === 0 ? 0 : t + o;
  }
  ref(p: number): number { return p + this.v.getUint32(p, true); }
  child(t: number, i: number): number { const p = this.slot(t, i); return p === 0 ? 0 : this.ref(p); }
  i32(t: number, i: number, d = 0): number { const p = this.slot(t, i); return p === 0 ? d : this.v.getInt32(p, true); }
  i16(t: number, i: number, d = 0): number { const p = this.slot(t, i); return p === 0 ? d : this.v.getInt16(p, true); }
  u8(t: number, i: number): number { const p = this.slot(t, i); return p === 0 ? 0 : this.v.getUint8(p); }
  str(t: number, i: number): string | null {
    const p = this.child(t, i);
    if (p === 0) return null;
    const n = this.v.getUint32(p, true);
    if (p + 4 + n > this.b.length) throw new RangeError('string is out of bounds');
    return utf8.decode(this.b.subarray(p + 4, p + 4 + n));
  }
  /** Tables of the vector in field `i`. */
  tables<T>(t: number, i: number, f: (at: number) => T): T[] {
    const p = this.child(t, i), out: T[] = [];
    if (p === 0) return out;
    const n = this.v.getUint32(p, true);
    if (p + 4 + n * 4 > this.b.length || (this.budget -= n) < 0) throw new RangeError('vector is out of bounds');
    for (let k = 0; k < n; k++) out.push(f(this.ref(p + 4 + k * 4)));
    return out;
  }
  metadata(t: number, i: number): Metadata {
    const kv = this.tables(t, i, (e) => [this.str(e, 0) ?? '', this.str(e, 1) ?? ''] as const);
    return Object.fromEntries(kv);
  }
}

function readField(r: Reader, t: number, depth: number): Field {
  if (depth > 200) throw new RangeError('schema is nested too deeply');
  const kids = r.tables(t, 5, (c) => readField(r, c, depth + 1));
  let type = readType(r, r.u8(t, 2), r.child(t, 3), kids);
  const dict = r.child(t, 4);
  if (dict !== 0) { const k = r.child(dict, 1); type = DataType.Dictionary(k === 0 ? DataType.Int32 : intType(r.i32(k, 0), r.u8(k, 1) === 1), type); }
  return new Field(r.str(t, 0) ?? '', type, r.u8(t, 1) === 1, r.metadata(t, 6));
}
function intType(bits: number, signed: boolean): DT {
  const t = (DataType as unknown as Record<string, DT>)[`${signed ? 'Int' : 'UInt'}${bits}`];
  if (t === undefined) throw arrowSchemaErr(`Unexpected bit width ${bits} for an integer type`);
  return t;
}
function pick<T>(names: readonly T[], i: number, what: string): T {
  const n = names[i];
  if (n === undefined) throw arrowSchemaErr(`Unexpected ${what} ${i}`);
  return n;
}
function readType(r: Reader, id: number, t: number, kids: Field[]): DT {
  const unit = (i: number, d = 0): TimeUnit => pick(UNITS, r.i16(t, i, d), 'time unit');
  const only = (): Field => { if (kids.length !== 1) throw arrowSchemaErr('expect a list to have one child'); return kids[0]!; };
  const name = pick(TYPE_IDS, id, 'type');
  switch (name) {
    case 'Null': case 'Utf8': case 'LargeUtf8': case 'Utf8View': case 'Binary': case 'LargeBinary': case 'BinaryView': return DataType[name];
    case 'Bool': return DataType.Boolean;
    case 'Int': return intType(r.i32(t, 0), r.u8(t, 1) === 1);
    case 'FloatingPoint': return pick([DataType.Float16, DataType.Float32, DataType.Float64], r.i16(t, 0), 'precision');
    case 'Decimal': {
      const bits = r.i32(t, 2, 128), p = r.i32(t, 0), s = r.i32(t, 1);
      if (bits !== 32 && bits !== 64 && bits !== 128 && bits !== 256) throw arrowSchemaErr(`Unexpected decimal bit width ${bits}`);
      return DataType[`Decimal${bits}`](p, s);
    }
    case 'Date': return r.i16(t, 0, 1) === 0 ? DataType.Date32 : DataType.Date64;
    case 'Time': { const u = unit(0, 1); return r.i32(t, 1, 32) === 32 ? DataType.Time32(u) : DataType.Time64(u); }
    case 'Timestamp': return DataType.Timestamp(unit(0), r.str(t, 1));
    case 'Duration': return DataType.Duration(unit(0, 1));
    case 'Interval': return DataType.Interval(pick(INTERVALS, r.i16(t, 0), 'interval unit'));
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': return DataType[name](only());
    case 'FixedSizeList': return DataType.FixedSizeList(only(), r.i32(t, 0));
    case 'FixedSizeBinary': return DataType.FixedSizeBinary(r.i32(t, 0));
    case 'Struct': return DataType.Struct(kids);
    case 'Map': return { kind: 'Map', entries: only(), sorted: r.u8(t, 0) === 1 };
    case 'RunEndEncoded': if (kids.length !== 2) throw arrowSchemaErr('RunEndEncoded type requires two children'); return { kind: 'RunEndEncoded', runEnds: kids[0]!, values: kids[1]! };
    case 'Union': {
      const mode: UnionMode = r.i16(t, 0) === 0 ? 'Sparse' : 'Dense', p = r.child(t, 1);
      return DataType.Union(kids.map((f, i) => [p === 0 ? i : r.v.getInt32(p + 4 + i * 4, true), f] as const), mode);
    }
    default: throw arrowSchemaErr(`Unexpected type ${id}`);
  }
}

/** Decodes the base64 text stored under `ARROW:schema`. */
export function decodeArrowSchema(text: string): Schema {
  if (!/^[A-Za-z0-9+/]*={0,2}$/.test(text)) throw arrowSchemaErr('Unable to decode the encoded schema stored in ARROW:schema');
  let b: Uint8Array = Buffer.from(text, 'base64');
  try {
    // Current writers put a marker and the length first; older ones only the length.
    if (b.length > 8 && b[0] === 255 && b[1] === 255 && b[2] === 255 && b[3] === 255) b = b.subarray(8);
    else if (b.length > 8 && new DataView(b.buffer, b.byteOffset).getUint32(0, true) === b.length - 4) b = b.subarray(4);
    return decodeAt(new Reader(b));
  } catch (e) {
    if (e instanceof RangeError) throw arrowSchemaErr(`Unable to get root as message stored in ARROW:schema: ${e.message}`);
    throw e;
  }
}
function decodeAt(r: Reader): Schema {
  const msg = r.ref(0);
  if (r.u8(msg, 1) !== 1) throw arrowSchemaErr('the message in ARROW:schema is not Arrow Schema');
  const s = r.child(msg, 2);
  if (s === 0) throw arrowSchemaErr('the message in ARROW:schema is not Arrow Schema');
  return new Schema(r.tables(s, 1, (f) => readField(r, f, 0)), r.metadata(s, 2));
}

/** The base64 text for `ARROW:schema`. */
export const encodeArrowSchema = (s: Schema): string => Buffer.from(encodeSchemaMessage(s)).toString('base64');
