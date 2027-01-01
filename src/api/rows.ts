/* Turns JavaScript values into columns and back. */
import { RecordBatch } from '../arrow/batch.ts';
import { castVector, fitsInt } from '../arrow/cast.ts';
import { DataType as D, type DataType, Field, type FixedSizeListType, type ListType, Schema, type StructType, type TimeUnit, isDecimal, isInteger, typeToString, valueType } from '../arrow/datatype.ts';
import { formatter } from '../arrow/display.ts';
import { type Raw, UnionValue, Vector, encodeAs } from '../arrow/vector.ts';
import { execErr, schemaErr } from '../util/errors.ts';
import { I64_MAX, I64_MIN, U64_MAX, formatDecimal, norm } from '../util/num.ts';
import type { RowOptions } from './types.ts';

// ---- columns to values ----
type Convert = (raw: Raw) => unknown;
const PER_MS: Record<TimeUnit, number> = { Second: 0.001, Millisecond: 1, Microsecond: 1000, Nanosecond: 1_000_000 };
const DAY = 86_400_000, MAX_MS = 8.64e15;
const quoted = (s: string): string => JSON.stringify(s);
function date(ms: number, name: string): Date {
  if (Math.abs(ms) > MAX_MS) throw execErr(`Column ${quoted(name)} has a date that a JavaScript Date cannot hold. Read the rows with { dates: 'string' }`);
  return new Date(ms);
}
function ticksToMs(v: number | bigint, per: number): number {
  if (typeof v === 'number') return per < 1 ? v * 1000 : Math.floor(v / per);
  const p = BigInt(Math.max(1, per)), q = v / p;
  return Number(v % p < 0n ? q - 1n : q) * (per < 1 ? 1000 : 1);
}
/** What turns the engine's form of a value into the one rows have, or null if they are the same. */
function converter(t: DataType, o: RowOptions, name: string): Convert | null {
  switch (t.kind) {
    case 'Int64': case 'UInt64':
      if (o.integers === 'bigint') return (v) => BigInt(v as number | bigint);
      return (v) => {
        if (typeof v === 'bigint') throw execErr(`Column ${quoted(name)} has the integer ${v}, which a JavaScript number cannot hold exactly. Read the rows with { integers: 'bigint' }`);
        return v;
      };
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': {
      const { scale } = t;
      return o.decimals === 'number' ? (v) => Number(formatDecimal(v as number | bigint, scale)) : (v) => formatDecimal(v as number | bigint, scale);
    }
    case 'Binary': case 'BinaryView': case 'LargeBinary': case 'FixedSizeBinary': return (v) => new Uint8Array(v as Uint8Array);
    case 'Date32': return o.dates === 'string' ? formatter(t) : (v) => date((v as number) * DAY, name);
    case 'Date64': return o.dates === 'string' ? formatter(D.Timestamp('Millisecond')) : (v) => date(Number(v), name);
    case 'Timestamp': { const per = PER_MS[t.unit]; return o.dates === 'string' ? formatter(t) : (v) => date(ticksToMs(v as number | bigint, per), name); }
    case 'Time32': case 'Time64': case 'Duration': case 'Interval': return formatter(t);
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': case 'FixedSizeList': return (v) => vectorValues(v as Vector, o, name);
    case 'Map': return (v) => {
      const [keys, values] = (v as Vector).children, n = (v as Vector).length;
      const k = vectorValues(keys!, o, name), w = vectorValues(values!, o, name), out = new Map<unknown, unknown>();
      for (let i = 0; i < n; i++) out.set(k[i], w[i]);
      return out;
    };
    case 'Struct': {
      const parts = t.fields.map((f) => ({ name: f.name, convert: converter(f.type, o, `${name}.${f.name}`) }));
      return (v) => {
        const out: Record<string, unknown> = {};
        parts.forEach((p, i) => { const x = (v as readonly Raw[])[i]!; put(out, p.name, x === null || p.convert === null ? x : p.convert(x)); });
        return out;
      };
    }
    case 'Union': {
      const by = new Map(t.fields.map(([id, f]) => [id, converter(f.type, o, name)]));
      return (v) => { const { typeId, value } = v as UnionValue, c = by.get(typeId) ?? null; return value === null || c === null ? value : c(value); };
    }
    case 'Dictionary': return converter(t.value, o, name);
    case 'RunEndEncoded': return converter(t.values.type, o, name);
    default: return null;
  }
}
/** Sets a member, also one called `__proto__`. */
function put(o: Record<string, unknown>, name: string, v: unknown): void {
  if (name === '__proto__') Object.defineProperty(o, name, { value: v, enumerable: true, configurable: true, writable: true });
  else o[name] = v;
}
/** The values of a column as rows show them. */
export function vectorValues(v: Vector, o: RowOptions = {}, name = ''): unknown[] {
  const n = v.length, out = new Array<unknown>(n), convert = converter(v.type, o, name);
  // Convert only referenced values. An unused entry may overflow, and mutable results belong to each row.
  if (convert === null && v.codes !== null && v.dict!.length <= n) {
    const dict = vectorValues(v.dict!, o, name), { codes, validity } = v;
    for (let i = 0; i < n; i++) out[i] = validity !== null && validity[i] === 0 ? null : dict[codes[i]!];
    return out;
  }
  if (convert === null) for (let i = 0; i < n; i++) out[i] = v.get(i);
  else for (let i = 0; i < n; i++) { const x = v.get(i); out[i] = x === null ? null : convert(x); }
  return out;
}
/** Fails when two columns have the same name, as one of them would be missing in a row. */
export function checkRowNames(s: Schema): void {
  const seen = new Set<string>();
  for (const { name } of s.fields) {
    if (seen.has(name)) throw schemaErr(`Two columns are called ${quoted(name)}, but a row can only have one. Select them under different names, or read batches`);
    seen.add(name);
  }
}
/** The rows of a batch as objects. */
export function batchRows(b: RecordBatch, o: RowOptions = {}): Record<string, unknown>[] {
  const names = b.schema.names(), columns = b.columns.map((c, i) => vectorValues(c, o, names[i])), out = new Array<Record<string, unknown>>(b.numRows), k = names.length;
  if (names.includes('__proto__')) for (let i = 0; i < b.numRows; i++) { const r: Record<string, unknown> = {}; for (let j = 0; j < k; j++) put(r, names[j]!, columns[j]![i]); out[i] = r; }
  else for (let i = 0; i < b.numRows; i++) { const r: Record<string, unknown> = {}; for (let j = 0; j < k; j++) r[names[j]!] = columns[j]![i]; out[i] = r; }
  return out;
}

// ---- values to columns ----
/** What the values of a column have in common. */
type Guess =
  | { readonly k: 'null' | 'boolean' | 'float' | 'string' | 'date' | 'binary' }
  | { readonly k: 'int'; readonly negative: boolean }
  | { readonly k: 'bigint'; readonly low: bigint; readonly high: bigint }
  | { readonly k: 'list'; readonly item: Guess } | { readonly k: 'map'; readonly key: Guess; readonly value: Guess } | { readonly k: 'struct'; readonly fields: Map<string, Guess> };
const NAMES: Record<Guess['k'], string> = { null: 'nulls', boolean: 'booleans', int: 'numbers', float: 'numbers', bigint: 'bigints', string: 'strings', date: 'dates', binary: 'bytes', list: 'arrays', map: 'maps', struct: 'objects' };
const NOTHING: Guess = { k: 'null' };
const ONE = {
  boolean: { k: 'boolean' }, int: { k: 'int', negative: false }, negative: { k: 'int', negative: true },
  float: { k: 'float' }, string: { k: 'string' }, date: { k: 'date' }, binary: { k: 'binary' },
} as const;
const isBytes = (v: object): v is Uint8Array | ArrayBuffer => v instanceof Uint8Array || v instanceof ArrayBuffer;
const isArray = (v: object): v is ArrayLike<unknown> & Iterable<unknown> => Array.isArray(v) || (ArrayBuffer.isView(v) && !(v instanceof DataView));
function guess(v: unknown, so: Guess, path: string): Guess {
  switch (typeof v) {
    case 'undefined': return so;
    case 'boolean': return merge(so, ONE.boolean, path);
    case 'number': return merge(so, Number.isSafeInteger(v) && !Object.is(v, -0) ? (v < 0 ? ONE.negative : ONE.int) : ONE.float, path);
    case 'bigint': {
      // Track the range of each field independently, including map keys and values.
      if (so.k === 'bigint') {
        if (v >= so.low && v <= so.high) return so;
        return { k: 'bigint', low: v < so.low ? v : so.low, high: v > so.high ? v : so.high };
      }
      return merge(so, { k: 'bigint', low: v, high: v }, path);
    }
    case 'string': return merge(so, ONE.string, path);
    case 'object': break;
    default: throw schemaErr(`${path} has a ${typeof v}, which no column can hold`);
  }
  if (v === null) return so;
  if (v instanceof Date) return merge(so, ONE.date, path);
  if (isBytes(v)) return merge(so, ONE.binary, path);
  if (isArray(v)) {
    let item: Guess = so.k === 'list' ? so.item : NOTHING;
    for (let i = 0; i < v.length; i++) item = guess(v[i], item, path);
    return so.k === 'list' ? (item === so.item ? so : { k: 'list', item }) : merge(so, { k: 'list', item }, path);
  }
  if (v instanceof Map) {
    let key: Guess = so.k === 'map' ? so.key : NOTHING, value: Guess = so.k === 'map' ? so.value : NOTHING;
    for (const [a, b] of v) { key = guess(a, key, `Keys of ${path}`); value = guess(b, value, path); }
    return merge(so, { k: 'map', key, value }, path);
  }
  const fields = so.k === 'struct' ? so.fields : new Map<string, Guess>();
  for (const name of Object.keys(v)) fields.set(name, guess((v as Record<string, unknown>)[name], fields.get(name) ?? NOTHING, `${path}.${name}`));
  return so.k === 'struct' ? so : merge(so, { k: 'struct', fields }, path);
}
function merge(a: Guess, b: Guess, path: string): Guess {
  if (a.k === 'int' && b.k === 'int') return a.negative ? a : b;
  if (a.k === 'bigint' && b.k === 'int') return merge(b, a, path);
  // A safe number already fits Int64. Its sign matters when a bigint needs UInt64.
  if (a.k === 'int' && b.k === 'bigint') return a.negative && b.low >= 0n ? { ...b, low: -1n } : b;
  if (a.k === b.k) return a.k === 'list' || a.k === 'map' ? b : a;
  if (a.k === 'null') return b;
  if (b.k === 'null') return a;
  if (a.k === 'int' && b.k === 'float') return b;
  if (b.k === 'int' && a.k === 'float') return a;
  throw schemaErr(`${path} has both ${NAMES[a.k]} and ${NAMES[b.k]}. Give a schema that says what it should hold`);
}
function typeFor(g: Guess): DataType {
  switch (g.k) {
    case 'null': return D.Null;
    case 'boolean': return D.Boolean;
    case 'int': return D.Int64;
    case 'float': return D.Float64;
    case 'bigint': return g.high <= I64_MAX && g.low >= I64_MIN ? D.Int64 : g.low >= 0n && g.high <= U64_MAX ? D.UInt64 : D.Decimal256(76, 0);
    case 'string': return D.Utf8;
    case 'date': return D.Timestamp('Millisecond', 'UTC');
    case 'binary': return D.Binary;
    case 'list': return D.List(typeFor(g.item));
    case 'map': return D.Map(typeFor(g.key), typeFor(g.value));
    case 'struct': return D.Struct([...g.fields].map(([n, f]) => new Field(n, typeFor(f))));
  }
}
/** Finds the type of a column from its values. */
export const inferType = (values: ArrayLike<unknown> & Iterable<unknown>, name: string): DataType => {
  let g: Guess = NOTHING;
  const path = `Column ${quoted(name)}`;
  for (let i = 0; i < values.length; i++) g = guess(values[i], g, path);
  return typeFor(g);
};

const wrong = (v: unknown, t: DataType, path: string): Error => schemaErr(`${path} should hold ${typeToString(t)} but has ${v === null ? 'null' : v instanceof Date && Number.isNaN(v.getTime()) ? 'an invalid Date' : typeof v === 'object' ? `a ${v.constructor?.name ?? 'object'}` : `the ${typeof v} ${typeof v === 'string' ? quoted(v) : String(v)}`}`);
/** Text that the engine reads as a value of the type. */
function asText(v: unknown, t: DataType, path: string): string {
  if (typeof v === 'string') return v;
  if ((typeof v === 'number' && Number.isFinite(v)) || typeof v === 'bigint') { if (t.kind.startsWith('Decimal')) return plainNumber(v); }
  else if (v instanceof Date && (t.kind === 'Time32' || t.kind === 'Time64')) return v.toISOString().slice(11, 23);
  throw wrong(v, t, path);
}
/** A number without an exponent. */
function plainNumber(v: number | bigint): string {
  const s = String(v), m = /^(-?)(\d+)(?:\.(\d+))?e([+-]\d+)$/.exec(s);
  if (m === null) return s;
  const [, sign, whole, part = '', e] = m, digits = whole + part, at = whole!.length + Number(e);
  if (at <= 0) return `${sign}0.${'0'.repeat(-at)}${digits}`;
  return at >= digits.length ? `${sign}${digits}${'0'.repeat(at - digits.length)}` : `${sign}${digits.slice(0, at)}.${digits.slice(at)}`;
}
function rawOf(t: DataType, path: string): ((v: unknown) => Raw) | null {
  const bad = (v: unknown): Error => wrong(v, t, path);
  switch (t.kind) {
    case 'Null': return (v) => { throw bad(v); };
    case 'Boolean': return (v) => { if (typeof v !== 'boolean') throw bad(v); return v; };
    case 'Int8': case 'Int16': case 'Int32': case 'Int64': case 'UInt8': case 'UInt16': case 'UInt32': case 'UInt64':
      return (v) => { if (!(typeof v === 'bigint' || (typeof v === 'number' && Number.isSafeInteger(v))) || !fitsInt(t, v)) throw bad(v); return typeof v === 'bigint' ? norm(v) : v === 0 ? 0 : v; };
    case 'Float16': case 'Float32': case 'Float64': return (v) => { if (typeof v === 'number') return v; if (typeof v === 'bigint') return Number(v); throw bad(v); };
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': return (v) => { if (typeof v !== 'string') throw bad(v); return v; };
    case 'Binary': case 'LargeBinary': case 'BinaryView': case 'FixedSizeBinary': return (v) => {
      if (!(v instanceof Uint8Array || v instanceof ArrayBuffer) || (t.kind === 'FixedSizeBinary' && v.byteLength !== t.size)) throw bad(v);
      return new Uint8Array(v instanceof ArrayBuffer ? v.slice(0) : v);
    };
    case 'Duration': return (v) => { if (typeof v === 'bigint' && fitsInt(D.Int64, v)) return norm(v); if (typeof v === 'number' && Number.isSafeInteger(v)) return v; throw bad(v); };
    default: return null;
  }
}
/** Makes a column of a type from JavaScript values: the same ones that rows have, with dates, objects and arrays. */
export const vectorOf = (type: DataType, values: ArrayLike<unknown>): Vector => encode(type, values, 'the column');
/** Makes a column, with the name for errors. */
export function encode(t: DataType, values: ArrayLike<unknown>, path: string, nullable = true, parent: Uint8Array | null = null, width = 1): Vector {
  const n = values.length, isNull = (v: unknown): boolean => v === null || v === undefined;
  // A null struct or fixed-size list has unused child slots, even for required children.
  if (!nullable) for (let i = 0; i < n; i++) if (isNull(values[i]) && parent?.[Math.floor(i / width)] !== 0) throw schemaErr(`${path} must not have nulls, but the value of row ${i} is missing`);
  const raw = rawOf(t, path);
  if (raw !== null) { const out = new Array<Raw>(n); for (let i = 0; i < n; i++) out[i] = isNull(values[i]) ? null : raw(values[i]); return Vector.from(t, out); }
  let validity: Uint8Array | null = null;
  for (let i = 0; i < n; i++) if (isNull(values[i])) (validity ??= new Uint8Array(n).fill(1))[i] = 0;
  switch (t.kind) {
    case 'Date32': case 'Date64': case 'Timestamp': {
      const out = new Array<Raw>(n), text: number[] = [], per = t.kind === 'Timestamp' ? PER_MS[t.unit] : 1;
      for (let i = 0; i < n; i++) {
        const v = values[i];
        if (isNull(v)) out[i] = null;
        else if (typeof v === 'string') { out[i] = null; text.push(i); }
        else if (!(v instanceof Date) || Number.isNaN(v.getTime())) throw wrong(v, t, path);
        else {
          const ms = v.getTime();
          if (t.kind === 'Date32') out[i] = Math.floor(ms / DAY);
          else if (t.kind === 'Date64') out[i] = Math.floor(ms / DAY) * DAY;
          else if (per < 1) out[i] = Math.floor(ms / 1000);
          else if (Number.isSafeInteger(ms * per)) out[i] = ms * per;
          else {
            const ticks = BigInt(ms) * BigInt(per);
            if (!fitsInt(D.Int64, ticks)) throw schemaErr(`${path} has ${v.toISOString()}, outside the range of ${typeToString(t)}`);
            out[i] = ticks;
          }
        }
      }
      if (text.length > 0) { const parsed = castVector(Vector.from(D.Utf8, text.map((i) => values[i] as string)), t); text.forEach((i, k) => { out[i] = parsed.get(k); }); }
      return Vector.from(t, out);
    }
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': case 'Time32': case 'Time64': case 'Interval':
      return castVector(Vector.from(D.Utf8, Array.from({ length: n }, (_, i) => (isNull(values[i]) ? null : asText(values[i], t, path)))), t);
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': case 'FixedSizeList': {
      const offsets = new Int32Array(n + 1), items: unknown[] = [], size = t.kind === 'FixedSizeList' ? (t as FixedSizeListType).size : null, { item } = t as ListType;
      for (let i = 0; i < n; i++) {
        const v = values[i];
        if (isNull(v)) for (let k = 0; k < (size ?? 0); k++) items.push(null);
        else {
          if (typeof v !== 'object' || !isArray(v!) || (size !== null && v.length !== size)) throw wrong(v, t, path);
          for (let k = 0; k < v.length; k++) items.push(v[k]);
        }
        offsets[i + 1] = items.length;
      }
      return Vector.list(t, offsets, encode(item.type, items, path, item.nullable, size === null ? null : validity, size ?? 1), validity);
    }
    case 'Struct': {
      for (let i = 0; i < n; i++) { const v = values[i]; if (!isNull(v) && (typeof v !== 'object' || isArray(v!) || v instanceof Date || v instanceof Map)) throw wrong(v, t, path); }
      return Vector.struct(t as StructType, t.fields.map((f) => encode(f.type, column(values, f.name), `${path}.${f.name}`, f.nullable, validity)), n, validity);
    }
    case 'Map': {
      const offsets = new Int32Array(n + 1), keys: unknown[] = [], entries: unknown[] = [], [key, value] = (t.entries.type as StructType).fields;
      for (let i = 0; i < n; i++) {
        const v = values[i];
        if (!isNull(v)) {
          if (typeof v !== 'object' || isArray(v!) || v instanceof Date) throw wrong(v, t, path);
          for (const [a, b] of v instanceof Map ? v : Object.entries(v!)) { keys.push(a); entries.push(b); }
        }
        offsets[i + 1] = keys.length;
      }
      return Vector.list(t, offsets, Vector.struct(t.entries.type as StructType, [encode(key!.type, keys, `Keys of ${path}`, false), encode(value!.type, entries, path, value!.nullable)], keys.length), validity);
    }
    case 'Dictionary': return encodeAs(t, encode(t.value, values, path));
    case 'RunEndEncoded': return encodeAs(t, encode(t.values.type, values, path));
    default: throw schemaErr(`${path} cannot be made from JavaScript values: ${typeToString(t)}`);
  }
}
/** Keep projected values while a producer reuses its objects and buffers. */
function capture(v: unknown, type?: DataType): unknown {
  if (v === null || typeof v !== 'object') return v;
  if (v instanceof Date) return new Date(v.getTime());
  if (v instanceof Uint8Array) return new Uint8Array(v);
  if (v instanceof ArrayBuffer) return v.slice(0);
  const t = type && valueType(type);
  if (t && !('item' in t) && t.kind !== 'Struct' && t.kind !== 'Map') return v;
  if (isArray(v)) {
    const item = t && 'item' in t ? t.item.type : undefined, out = new Array<unknown>(v.length);
    for (let i = 0; i < out.length; i++) out[i] = capture(v[i], item);
    return out;
  }
  if (v instanceof Map || t?.kind === 'Map') {
    const [key, value] = t?.kind === 'Map' ? (t.entries.type as StructType).fields : [], out = new Map();
    if (v instanceof Map) for (const [k, w] of v) out.set(capture(k, key?.type), capture(w, value?.type));
    else for (const k of Object.keys(v)) out.set(k, capture((v as Row)[k], value?.type));
    return out;
  }
  const out: Row = {};
  if (t?.kind === 'Struct') {
    for (const f of t.fields) put(out, f.name, capture(member(v as Row, f.name), f.type));
  } else {
    for (const k of Object.keys(v)) put(out, k, capture((v as Row)[k]));
  }
  return out;
}

type Row = Record<string, unknown>;
function member(r: Row | null | undefined, name: string, inherited = name in Object.prototype): unknown {
  return r == null || (inherited && !Object.hasOwn(r, name)) ? null : r[name];
}
/** The values of one member of all rows. */
function column(rows: ArrayLike<unknown>, name: string): unknown[] {
  const n = rows.length, out = new Array<unknown>(n), inherited = name in Object.prototype;
  for (let i = 0; i < n; i++) out[i] = member(rows[i] as Row, name, inherited);
  return out;
}
const CHUNK = 8192;
const chunked = (n: number, make: (from: number, to: number) => RecordBatch): RecordBatch[] => Array.from({ length: Math.ceil(n / CHUNK) }, (_, i) => make(i * CHUNK, Math.min(n, (i + 1) * CHUNK)));

/** Collect projected rows directly into one bounded set of columns. Counts rows even for COUNT(*). */
export function rowBuffer(schema: Schema, batchSize: number) {
  const columns = schema.fields.map(({ name, type, nullable }) => ({
    name, type, nullable, inherited: name in Object.prototype, path: `Column ${quoted(name)}`, values: [] as unknown[],
  }));
  let length = 0;
  return {
    capacity: Math.min(CHUNK, batchSize),
    get length() { return length; },
    push(row: object): void {
      for (const c of columns) c.values.push(capture(member(row as Row, c.name, c.inherited), c.type));
      length++;
    },
    take(): RecordBatch {
      const vectors = columns.map((c) => encode(c.type, c.values, c.path, c.nullable));
      const batch = new RecordBatch(schema, vectors, length);
      for (const c of columns) c.values.length = 0;
      length = 0;
      return batch;
    },
  };
}

/** Makes batches of rows given as objects. Without a schema, the columns are all names in any row, with the types their values have. */
export function rowsToBatches(rows: readonly object[], schema: Schema | null): { readonly schema: Schema; readonly batches: RecordBatch[] } {
  if (schema !== null) {
    const buffer = rowBuffer(schema, CHUNK);
    return { schema, batches: chunked(rows.length, (from, to) => {
      for (let i = from; i < to; i++) buffer.push(rows[i]!);
      return buffer.take();
    }) };
  }
  // An indexed getter can refill the same row for every slot. Read all its fields before advancing.
  const n = rows.length, columns = new Map<string, unknown[]>();
  let last: string[] = [], targets: unknown[][] = [];
  for (let i = 0; i < n; i++) {
    const r = rows[i] as Row;
    if (r === null || typeof r !== 'object' || Array.isArray(r)) throw schemaErr(`Rows must be objects, but one is ${r === null ? 'null' : Array.isArray(r) ? 'an array' : `a ${typeof r}`}`);
    const keys = Object.keys(r);
    if (keys.length !== last.length || keys.some((k, j) => k !== last[j])) {
      targets = keys.map((name) => {
        let values = columns.get(name);
        if (!values) columns.set(name, values = new Array<unknown>(n));
        return values;
      });
      last = keys;
    }
    for (let j = 0; j < keys.length; j++) targets[j]![i] = capture(r[keys[j]!]);
  }
  // Infer across batch boundaries. Release each staged column as soon as it is encoded.
  const parts = Array.from({ length: Math.ceil(n / CHUNK) }, (): Vector[] => []);
  const fields = Array.from(columns, ([name, values]) => {
    const type = inferType(values, name), path = `Column ${quoted(name)}`;
    parts.forEach((part, i) => part.push(encode(type, parts.length === 1 ? values : values.slice(i * CHUNK, (i + 1) * CHUNK), path)));
    columns.delete(name);
    return new Field(name, type);
  });
  const s = new Schema(fields);
  return { schema: s, batches: parts.map((part, i) => new RecordBatch(s, part, Math.min(CHUNK, n - i * CHUNK))) };
}

/** Arrays that already are what a column holds. */
function wrapped(v: ArrayLike<unknown>): Vector | null {
  // Copied, since the program may go on to fill its array with other values.
  const make = (t: DataType): Vector => new Vector(t, v.length, (v as Float64Array).slice() as never);
  if (v instanceof Float64Array) return make(D.Float64);
  if (v instanceof Float32Array) return make(D.Float32);
  if (v instanceof Int32Array) return make(D.Int32);
  if (v instanceof Int16Array) return make(D.Int16);
  if (v instanceof Int8Array) return make(D.Int8);
  if (v instanceof Uint32Array) return make(D.UInt32);
  if (v instanceof Uint16Array) return make(D.UInt16);
  if (v instanceof Uint8Array || v instanceof Uint8ClampedArray) return new Vector(D.UInt8, v.length, new Uint8Array(v));
  if (v instanceof BigInt64Array) return make(D.Int64);
  return v instanceof BigUint64Array ? make(D.UInt64) : null;
}
/** An iterable, array-like column for `fromColumns`, such as an array or a typed array. */
export type ColumnValues = ArrayLike<unknown> & Iterable<unknown>;
/** Makes batches of columns given as arrays. */
export function columnsToBatches(columns: Readonly<Record<string, ColumnValues>>, schema: Schema | null): { readonly schema: Schema; readonly batches: RecordBatch[] } {
  const names = schema?.names() ?? Object.keys(columns);
  let n = 0;
  const vectors = names.map((name, i) => {
    const values = columns[name];
    if (values === undefined || !Object.hasOwn(columns, name)) throw schemaErr(`Column ${quoted(name)} is missing`);
    const size = values.length;
    if (i === 0) n = size;
    if (size !== n) throw schemaErr(`Column ${quoted(name)} has ${size} values, but ${quoted(names[0]!)} has ${n}`);
    const f = schema?.fields[i];
    if (f) {
      // Use the same validation and decimal rounding as ordinary arrays.
      const type = valueType(f.type), floats = values instanceof Float32Array || values instanceof Float64Array;
      if (type.kind === 'Null' || (floats && (type.kind === 'Duration' || isInteger(type) || isDecimal(type)))) {
        return encode(f.type, values, `Column ${quoted(name)}`, f.nullable);
      }
    }
    const own = wrapped(values);
    if (own !== null) return f === undefined ? own : castVector(own, f.type);
    const cells = new Array<unknown>(size);
    for (let j = 0; j < size; j++) cells[j] = capture(values[j], f?.type);
    return encode(f?.type ?? inferType(cells, name), cells, `Column ${quoted(name)}`, f?.nullable ?? true);
  });
  const s = schema ?? new Schema(names.map((name, i) => new Field(name, vectors[i]!.type))), whole = new RecordBatch(s, vectors, n);
  return { schema: s, batches: chunked(n, (from, to) => whole.slice(from, to - from)) };
}
