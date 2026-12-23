/* The Arrow schema that writers embed in a Parquet file (`ARROW:schema`): an IPC schema message in FlatBuffers form. */
import { DataType, Field, Schema, type DataType as DT, type IntervalUnit, type Metadata, type TimeUnit, type UnionMode } from '../../arrow/datatype.ts';
import { arrowSchemaErr } from './format.ts';

const UNITS: TimeUnit[] = ['Second', 'Millisecond', 'Microsecond', 'Nanosecond'];
const INTERVALS: IntervalUnit[] = ['YearMonth', 'DayTime', 'MonthDayNano'];
const TYPE_IDS = ['', 'Null', 'Int', 'FloatingPoint', 'Binary', 'Utf8', 'Bool', 'Decimal', 'Date', 'Time', 'Timestamp', 'Interval', 'List', 'Struct', 'Union', 'FixedSizeBinary',
  'FixedSizeList', 'Map', 'Duration', 'LargeBinary', 'LargeUtf8', 'LargeList', 'RunEndEncoded', 'BinaryView', 'Utf8View', 'ListView', 'LargeListView'];
const utf8 = new TextDecoder();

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

// ---- writing ----

type Slot = { readonly size: 1 | 2 | 4 | 8; readonly value: number; readonly ref?: boolean } | null;
/** Builds a FlatBuffer from its end to its start. Positions count from the end, as in the official builders. */
class Builder {
  private buf = new Uint8Array(1024);
  private view = new DataView(this.buf.buffer);
  private head = 1024;
  /** Dictionary-encoded fields so far. Readers tell them apart by number. */
  dictionaries = 0;
  get offset(): number { return this.buf.length - this.head; }
  /** Leaves room for `extra` bytes that, once written, end aligned to `size`. */
  private prep(size: number, extra: number): void {
    const pad = (size - ((this.offset + extra) % size)) % size, need = pad + extra + size;
    if (this.head < need) {
      const b = new Uint8Array(Math.max(this.buf.length * 2, this.buf.length + need));
      b.set(this.buf, b.length - this.buf.length);
      this.head += b.length - this.buf.length;
      this.buf = b;
      this.view = new DataView(b.buffer);
    }
    this.head -= pad;
  }
  private put(size: number, v: number): void {
    this.head -= size;
    if (size === 1) this.view.setUint8(this.head, v);
    else if (size === 2) this.view.setInt16(this.head, v, true);
    else if (size === 4) this.view.setInt32(this.head, v, true);
    else this.view.setBigInt64(this.head, BigInt(v), true);
  }
  private putRef(target: number): void { this.put(4, this.offset + 4 - target); }
  string(s: string): number {
    const b = Buffer.from(s, 'utf8');
    this.prep(4, b.length + 1);
    this.put(1, 0);
    this.head -= b.length;
    this.buf.set(b, this.head);
    this.put(4, b.length);
    return this.offset;
  }
  refs(targets: readonly number[]): number {
    this.prep(4, targets.length * 4);
    for (let i = targets.length - 1; i >= 0; i--) this.putRef(targets[i]!);
    this.put(4, targets.length);
    return this.offset;
  }
  ints(values: readonly number[]): number {
    this.prep(4, values.length * 4);
    for (let i = values.length - 1; i >= 0; i--) this.put(4, values[i]!);
    this.put(4, values.length);
    return this.offset;
  }
  table(slots: readonly Slot[]): number {
    const start = this.offset, at: number[] = [];
    for (const size of [8, 4, 2, 1]) {
      slots.forEach((s, i) => {
        if (s === null || s.size !== size) return;
        this.prep(size, 0);
        if (s.ref) this.putRef(s.value); else this.put(size, s.value);
        at[i] = this.offset;
      });
    }
    this.prep(4, 0);
    this.put(4, 0);
    const t = this.offset;
    this.prep(2, 4 + slots.length * 2);
    for (let i = slots.length - 1; i >= 0; i--) this.put(2, at[i] === undefined ? 0 : t - at[i]!);
    this.put(2, t - start);
    this.put(2, 4 + slots.length * 2);
    this.view.setInt32(this.buf.length - t, this.offset - t, true);
    return t;
  }
  finish(root: number): Uint8Array {
    this.prep(8, 4);
    this.putRef(root);
    return this.buf.subarray(this.head);
  }
}
const i32 = (value: number): Slot => ({ size: 4, value }), i16 = (value: number): Slot => ({ size: 2, value }), u8 = (value: number): Slot => ({ size: 1, value }), at = (value: number): Slot => ({ size: 4, value, ref: true });

function writeMetadata(b: Builder, m: Metadata): Slot {
  const keys = Object.keys(m).sort();
  if (keys.length === 0) return null;
  return at(b.refs(keys.map((k) => { const key = b.string(k), v = b.string(m[k]!); return b.table([at(key), at(v)]); })));
}
function writeType(b: Builder, t: DT): { id: number; body: number; kids: readonly Field[] } {
  const out = (name: string, slots: readonly Slot[] = [], kids: readonly Field[] = []) => ({ id: TYPE_IDS.indexOf(name), body: b.table(slots), kids });
  switch (t.kind) {
    case 'Boolean': return out('Bool');
    case 'Int8': case 'Int16': case 'Int32': case 'Int64': return out('Int', [i32(Number(t.kind.slice(3))), u8(1)]);
    case 'UInt8': case 'UInt16': case 'UInt32': case 'UInt64': return out('Int', [i32(Number(t.kind.slice(4))), u8(0)]);
    case 'Float16': return out('FloatingPoint', [i16(0)]);
    case 'Float32': return out('FloatingPoint', [i16(1)]);
    case 'Float64': return out('FloatingPoint', [i16(2)]);
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': return out('Decimal', [i32(t.precision), i32(t.scale), i32(Number(t.kind.slice(7)))]);
    case 'Date32': return out('Date', [i16(0)]);
    case 'Date64': return out('Date', [i16(1)]);
    case 'Time32': return out('Time', [i16(UNITS.indexOf(t.unit)), i32(32)]);
    case 'Time64': return out('Time', [i16(UNITS.indexOf(t.unit)), i32(64)]);
    case 'Timestamp': { const tz = t.tz === null ? null : at(b.string(t.tz)); return out('Timestamp', [i16(UNITS.indexOf(t.unit)), tz]); }
    case 'Duration': return out('Duration', [i16(UNITS.indexOf(t.unit))]);
    case 'Interval': return out('Interval', [i16(INTERVALS.indexOf(t.unit))]);
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': return out(t.kind, [], [t.item]);
    case 'FixedSizeList': return out('FixedSizeList', [i32(t.size)], [t.item]);
    case 'FixedSizeBinary': return out('FixedSizeBinary', [i32(t.size)]);
    case 'Struct': return out('Struct', [], t.fields);
    case 'Map': return out('Map', [u8(t.sorted ? 1 : 0)], [t.entries]);
    case 'RunEndEncoded': return out('RunEndEncoded', [], [t.runEnds, t.values]);
    case 'Union': { const ids = b.ints(t.fields.map(([id]) => id)); return out('Union', [i16(t.mode === 'Sparse' ? 0 : 1), at(ids)], t.fields.map(([, f]) => f)); }
    case 'Dictionary': return writeType(b, t.value);
    default: return out(t.kind);
  }
}
function writeField(b: Builder, f: Field): number {
  const meta = writeMetadata(b, f.metadata), name = b.string(f.name), { id, body, kids } = writeType(b, f.type);
  let dict: Slot = null;
  if (f.type.kind === 'Dictionary') { const { body: key } = writeType(b, f.type.key); dict = at(b.table([{ size: 8, value: b.dictionaries++ }, at(key), u8(0)])); }
  const children = at(b.refs(kids.map((k) => writeField(b, k))));
  return b.table([at(name), u8(f.nullable ? 1 : 0), u8(id), at(body), dict, children, meta]);
}
/** The IPC message for a schema, without the marker and length in front. */
export function encodeSchemaMessage(s: Schema): Uint8Array {
  const b = new Builder();
  const fields = b.refs(s.fields.map((f) => writeField(b, f))), meta = writeMetadata(b, s.metadata);
  const schema = b.table([i16(0), at(fields), meta]);
  return b.finish(b.table([i16(4), u8(1), at(schema), { size: 8, value: 0 }]));
}
/** The base64 text for `ARROW:schema`. */
export function encodeArrowSchema(s: Schema): string {
  const m = encodeSchemaMessage(s), out = Buffer.alloc(8 + m.length);
  out.writeUInt32LE(0xffffffff, 0);
  out.writeUInt32LE(m.length, 4);
  out.set(m, 8);
  return out.toString('base64');
}
