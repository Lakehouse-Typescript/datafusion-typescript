
/** How exact a time, timestamp or duration is. */
export type TimeUnit = 'Second' | 'Millisecond' | 'Microsecond' | 'Nanosecond';
/** What an interval consists of: months, days with milliseconds, or months with days and nanoseconds. */
export type IntervalUnit = 'YearMonth' | 'DayTime' | 'MonthDayNano';
/** Whether every child of a union is as long as the union (`Sparse`), or an offset for each row points into them (`Dense`). */
export type UnionMode = 'Sparse' | 'Dense';
/** Texts that a field or schema carries along. */
export type Metadata = Readonly<Record<string, string>>;

type Simple<K extends string> = { readonly kind: K };
export type SimpleKind =
  | 'Null' | 'Boolean' | 'Int8' | 'Int16' | 'Int32' | 'Int64' | 'UInt8' | 'UInt16' | 'UInt32' | 'UInt64'
  | 'Float16' | 'Float32' | 'Float64' | 'Utf8' | 'LargeUtf8' | 'Utf8View' | 'Binary' | 'LargeBinary' | 'BinaryView'
  | 'Date32' | 'Date64';
export type DecimalKind = 'Decimal32' | 'Decimal64' | 'Decimal128' | 'Decimal256';
export type ListKind = 'List' | 'LargeList' | 'ListView' | 'LargeListView';

export type DecimalType = { readonly kind: DecimalKind; readonly precision: number; readonly scale: number };
export type TimestampType = { readonly kind: 'Timestamp'; readonly unit: TimeUnit; readonly tz: string | null };
export type ListType = { readonly kind: ListKind; readonly item: Field };
export type FixedSizeListType = { readonly kind: 'FixedSizeList'; readonly item: Field; readonly size: number };
export type StructType = { readonly kind: 'Struct'; readonly fields: readonly Field[] };
export type MapType = { readonly kind: 'Map'; readonly entries: Field; readonly sorted: boolean };
export type UnionType = { readonly kind: 'Union'; readonly fields: readonly (readonly [number, Field])[]; readonly mode: UnionMode };
export type DictionaryType = { readonly kind: 'Dictionary'; readonly key: DataType; readonly value: DataType };
export type RunEndEncodedType = { readonly kind: 'RunEndEncoded'; readonly runEnds: Field; readonly values: Field };

/** An Arrow data type. Build one with the `DataType` helpers, e.g. `DataType.Int64` or `DataType.Decimal128(10, 2)`. */
export type DataType =
  | { [K in SimpleKind]: Simple<K> }[SimpleKind]
  | DecimalType | TimestampType | ListType | FixedSizeListType | StructType | MapType | UnionType | DictionaryType | RunEndEncodedType
  | { readonly kind: 'FixedSizeBinary'; readonly size: number }
  | { readonly kind: 'Time32' | 'Time64' | 'Duration'; readonly unit: TimeUnit }
  | { readonly kind: 'Interval'; readonly unit: IntervalUnit };
/** The name of a type without its parameters, such as `Timestamp`. */
export type TypeKind = DataType['kind'];

declare const VALUE: unique symbol;
/** Marks a type with the JavaScript value it stands for. Only the compiler sees it. */
export interface Typed<out V> { readonly [VALUE]?: V }
declare const MARK: unique symbol;
/**
 * A decimal in a row: text with all its digits, such as `'12.50'`. It can be used as any string. The mark tells TypeScript that the
 * column is a number, which can be summed and compared with numbers. For a query in SQL, write it in the type of the rows: `{ price: Decimal }`.
 */
export type Decimal = string & { readonly [MARK]: 'decimal' };
/** A span of time in a row, as text such as `'1 days'`. It can be used as any string, and columns of it can be added to dates. */
export type Interval = string & { readonly [MARK]: 'interval' };
/** The JavaScript value that rows hold for an Arrow type: `ValueOf<typeof DataType.Int64>` is `number`. */
export type ValueOf<D> =
  typeof VALUE extends keyof D ? Exclude<D[typeof VALUE & keyof D], undefined>
  : D extends { readonly kind: infer K } ?
    K extends 'Boolean' ? boolean
    : K extends 'Int8' | 'Int16' | 'Int32' | 'Int64' | 'UInt8' | 'UInt16' | 'UInt32' | 'UInt64' | 'Float16' | 'Float32' | 'Float64' ? number
    : K extends 'Utf8' | 'LargeUtf8' | 'Utf8View' | 'Time32' | 'Time64' ? string
    : K extends DecimalKind ? Decimal
    : K extends 'Duration' | 'Interval' ? Interval
    : K extends 'Date32' | 'Date64' | 'Timestamp' ? Date
    : K extends 'Binary' | 'LargeBinary' | 'BinaryView' | 'FixedSizeBinary' ? Uint8Array
    : K extends 'Null' ? null
    : unknown
  : unknown;

const NO_META: Metadata = Object.freeze({});

/** A named, typed column slot. */
export class Field {
  readonly name: string;
  readonly type: DataType;
  readonly nullable: boolean;
  readonly metadata: Metadata;
  constructor(name: string, type: DataType, nullable = true, metadata: Metadata = NO_META) {
    this.name = name;
    this.type = type;
    this.nullable = nullable;
    this.metadata = metadata;
  }
  withName(name: string): Field { return name === this.name ? this : new Field(name, this.type, this.nullable, this.metadata); }
  withType(type: DataType): Field { return type === this.type ? this : new Field(this.name, type, this.nullable, this.metadata); }
  withNullable(nullable: boolean): Field { return nullable === this.nullable ? this : new Field(this.name, this.type, nullable, this.metadata); }
  withMetadata(metadata: Metadata): Field { return new Field(this.name, this.type, this.nullable, metadata); }
  equals(o: Field): boolean {
    return this === o || (this.name === o.name && this.nullable === o.nullable && typeEquals(this.type, o.type) && metaEquals(this.metadata, o.metadata));
  }
  toString(): string { return formatField(this); }
}

export function metaEquals(a: Metadata, b: Metadata): boolean {
  if (a === b) return true;
  const ka = Object.keys(a), kb = Object.keys(b);
  return ka.length === kb.length && ka.every((k) => a[k] === b[k]);
}

/** An ordered list of fields plus metadata. */
export class Schema {
  readonly fields: readonly Field[];
  readonly metadata: Metadata;
  constructor(fields: readonly Field[], metadata: Metadata = NO_META) {
    this.fields = fields;
    this.metadata = metadata;
  }
  static empty(): Schema { return new Schema([]); }
  indexOf(name: string): number { return this.fields.findIndex((f) => f.name === name); }
  field(name: string): Field | undefined { return this.fields.find((f) => f.name === name); }
  names(): string[] { return this.fields.map((f) => f.name); }
  project(indices: readonly number[]): Schema { return new Schema(indices.map((i) => this.fields[i]!), this.metadata); }
  toString(): string { return `{ ${this.fields.map((f) => `${f.name}: ${f.nullable ? '' : 'non-null '}${typeToString(f.type)}`).join(', ')} }`; }
  equals(o: Schema): boolean {
    return this === o || (this.fields.length === o.fields.length && this.fields.every((f, i) => f.equals(o.fields[i]!)) && metaEquals(this.metadata, o.metadata));
  }
}

const simple = <K extends SimpleKind>(kind: K): Simple<K> => Object.freeze({ kind });
const asField = (t: DataType | Field): Field => (t instanceof Field ? t : new Field('item', t, true));
const UNITS: TimeUnit[] = ['Second', 'Millisecond', 'Microsecond', 'Nanosecond'];
type TimeType<K extends 'Time32' | 'Time64' | 'Duration'> = { readonly kind: K; readonly unit: TimeUnit };
const per = <K extends 'Time32' | 'Time64' | 'Duration'>(kind: K): Record<TimeUnit, TimeType<K>> =>
  Object.fromEntries(UNITS.map((unit) => [unit, Object.freeze({ kind, unit })])) as never;
const TIME32 = per('Time32'), TIME64 = per('Time64'), DURATION = per('Duration');
const TS = Object.fromEntries(UNITS.map((unit) => [unit, Object.freeze({ kind: 'Timestamp', unit, tz: null })])) as Record<TimeUnit, TimestampType>;

/** Constructors for every Arrow data type. */
export const DataType = Object.freeze({
  Null: simple('Null'), Boolean: simple('Boolean'),
  Int8: simple('Int8'), Int16: simple('Int16'), Int32: simple('Int32'), Int64: simple('Int64'),
  UInt8: simple('UInt8'), UInt16: simple('UInt16'), UInt32: simple('UInt32'), UInt64: simple('UInt64'),
  Float16: simple('Float16'), Float32: simple('Float32'), Float64: simple('Float64'),
  Utf8: simple('Utf8'), LargeUtf8: simple('LargeUtf8'), Utf8View: simple('Utf8View'),
  Binary: simple('Binary'), LargeBinary: simple('LargeBinary'), BinaryView: simple('BinaryView'),
  Date32: simple('Date32'), Date64: simple('Date64'),
  FixedSizeBinary: (size: number): Extract<DataType, { kind: 'FixedSizeBinary' }> => ({ kind: 'FixedSizeBinary', size }),
  Decimal32: (precision: number, scale: number): DecimalType => ({ kind: 'Decimal32', precision, scale }),
  Decimal64: (precision: number, scale: number): DecimalType => ({ kind: 'Decimal64', precision, scale }),
  Decimal128: (precision: number, scale: number): DecimalType => ({ kind: 'Decimal128', precision, scale }),
  Decimal256: (precision: number, scale: number): DecimalType => ({ kind: 'Decimal256', precision, scale }),
  Time32: (unit: TimeUnit): TimeType<'Time32'> => TIME32[unit],
  Time64: (unit: TimeUnit): TimeType<'Time64'> => TIME64[unit],
  Duration: (unit: TimeUnit): TimeType<'Duration'> => DURATION[unit],
  Timestamp: (unit: TimeUnit, tz: string | null = null): TimestampType => (tz === null ? TS[unit] : { kind: 'Timestamp', unit, tz }),
  Interval: (unit: IntervalUnit): Extract<DataType, { kind: 'Interval' }> => ({ kind: 'Interval', unit }),
  List: <T extends DataType | Field>(item: T): ListType & Typed<(ValueOf<T> | null)[]> => ({ kind: 'List', item: asField(item) }),
  LargeList: <T extends DataType | Field>(item: T): ListType & Typed<(ValueOf<T> | null)[]> => ({ kind: 'LargeList', item: asField(item) }),
  ListView: <T extends DataType | Field>(item: T): ListType & Typed<(ValueOf<T> | null)[]> => ({ kind: 'ListView', item: asField(item) }),
  LargeListView: <T extends DataType | Field>(item: T): ListType & Typed<(ValueOf<T> | null)[]> => ({ kind: 'LargeListView', item: asField(item) }),
  FixedSizeList: <T extends DataType | Field>(item: T, size: number): FixedSizeListType & Typed<(ValueOf<T> | null)[]> => ({ kind: 'FixedSizeList', item: asField(item), size }),
  Struct: <const F extends readonly Field[] | Readonly<Record<string, DataType>>>(fields: F): StructType & Typed<F extends readonly Field[] ? Record<string, unknown> : { -readonly [K in keyof F]: ValueOf<F[K]> | null }> =>
    ({ kind: 'Struct', fields: Array.isArray(fields) ? fields : Object.entries(fields).map(([n, t]) => new Field(n, t as DataType)) }),
  Map: <K extends DataType, V extends DataType>(key: K, value: V, sorted = false): MapType & Typed<Map<ValueOf<K>, ValueOf<V> | null>> => ({
    kind: 'Map', sorted,
    entries: new Field('entries', { kind: 'Struct', fields: [new Field('key', key, false), new Field('value', value, true)] }, false),
  }),
  Union: (fields: readonly (readonly [number, Field])[], mode: UnionMode): UnionType => ({ kind: 'Union', fields, mode }),
  Dictionary: <V extends DataType>(key: DataType, value: V): DictionaryType & Typed<ValueOf<V>> => ({ kind: 'Dictionary', key, value }),
  RunEndEncoded: <V extends DataType>(runEnds: DataType, values: V): RunEndEncodedType & Typed<ValueOf<V>> =>
    ({ kind: 'RunEndEncoded', runEnds: new Field('run_ends', runEnds, false), values: new Field('values', values, true) }),
});

/** Whether two types are the same in all parameters. */
export function typeEquals(a: DataType, b: DataType): boolean {
  if (a === b) return true;
  if (a.kind !== b.kind) return false;
  switch (a.kind) {
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': {
      const o = b as DecimalType;
      return a.precision === o.precision && a.scale === o.scale;
    }
    case 'Timestamp': return a.unit === (b as TimestampType).unit && a.tz === (b as TimestampType).tz;
    case 'Time32': case 'Time64': case 'Duration': case 'Interval': return a.unit === (b as typeof a).unit;
    case 'FixedSizeBinary': return a.size === (b as typeof a).size;
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': return a.item.equals((b as ListType).item);
    case 'FixedSizeList': return a.size === (b as FixedSizeListType).size && a.item.equals((b as FixedSizeListType).item);
    case 'Struct': { const o = b as StructType; return a.fields.length === o.fields.length && a.fields.every((f, i) => f.equals(o.fields[i]!)); }
    case 'Map': return a.sorted === (b as MapType).sorted && a.entries.equals((b as MapType).entries);
    case 'Union': { const o = b as UnionType; return a.mode === o.mode && a.fields.length === o.fields.length && a.fields.every((f, i) => f[0] === o.fields[i]![0] && f[1].equals(o.fields[i]![1])); }
    case 'Dictionary': return typeEquals(a.key, (b as DictionaryType).key) && typeEquals(a.value, (b as DictionaryType).value);
    case 'RunEndEncoded': return a.runEnds.equals((b as RunEndEncodedType).runEnds) && a.values.equals((b as RunEndEncodedType).values);
    default: return true;
  }
}

/** Whether two types differ at most in the names and the metadata of their fields. */
export function typeEquivalent(a: DataType, b: DataType): boolean {
  if (a === b) return true;
  if (a.kind !== b.kind) return false;
  const same = (x: Field, y: Field): boolean => x.nullable === y.nullable && typeEquivalent(x.type, y.type);
  switch (a.kind) {
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': return same(a.item, (b as ListType).item);
    case 'FixedSizeList': return a.size === (b as FixedSizeListType).size && same(a.item, (b as FixedSizeListType).item);
    case 'Struct': { const o = b as StructType; return a.fields.length === o.fields.length && a.fields.every((f, i) => same(f, o.fields[i]!)); }
    case 'Map': return a.sorted === (b as MapType).sorted && same(a.entries, (b as MapType).entries);
    case 'Dictionary': return typeEquivalent(a.key, (b as DictionaryType).key) && typeEquivalent(a.value, (b as DictionaryType).value);
    case 'RunEndEncoded': return same(a.runEnds, (b as RunEndEncodedType).runEnds) && same(a.values, (b as RunEndEncodedType).values);
    default: return typeEquals(a, b);
  }
}

/** Whether two types hold the same kind of values, however these are encoded: precision, time units and zones do not matter. */
export function typeAlike(a: DataType, b: DataType): boolean {
  if (a === b) return true;
  if (a.kind === 'Dictionary') return typeAlike(a.value, b.kind === 'Dictionary' ? b.value : b);
  if (b.kind === 'Dictionary') return typeAlike(a, b.value);
  if (a.kind === 'RunEndEncoded') return typeAlike(a.values.type, b.kind === 'RunEndEncoded' ? b.values.type : b);
  if (b.kind === 'RunEndEncoded') return typeAlike(a, b.values.type);
  if (a.kind !== b.kind) return (a.kind === 'Utf8' && b.kind === 'Utf8View') || (a.kind === 'Utf8View' && b.kind === 'Utf8');
  switch (a.kind) {
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': case 'FixedSizeList': return typeAlike(a.item.type, (b as ListType).item.type);
    case 'Struct': { const o = b as StructType; return a.fields.length === o.fields.length && a.fields.every((f, i) => f.name === o.fields[i]!.name && typeAlike(f.type, o.fields[i]!.type)); }
    case 'Map': return typeAlike(mapKeyType(a), mapKeyType(b as MapType)) && typeAlike(mapValueType(a), mapValueType(b as MapType));
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': case 'Timestamp': return true;
    default: return typeEquals(a, b);
  }
}

export const mapKeyField = (t: MapType): Field => (t.entries.type as StructType).fields[0]!;
export const mapValueField = (t: MapType): Field => (t.entries.type as StructType).fields[1]!;
export const mapKeyType = (t: MapType): DataType => mapKeyField(t).type;
export const mapValueType = (t: MapType): DataType => mapValueField(t).type;

const UNIT_SHORT: Record<TimeUnit, string> = { Second: 's', Millisecond: 'ms', Microsecond: 'µs', Nanosecond: 'ns' };
export const unitShort = (u: TimeUnit): string => UNIT_SHORT[u];
/** Ticks per second. */
export const unitPerSecond = (u: TimeUnit): number => (u === 'Second' ? 1 : u === 'Millisecond' ? 1e3 : u === 'Microsecond' ? 1e6 : 1e9);

/** Rust `{:?}` for strings. */
export function debugStr(s: string): string {
  let out = '"';
  for (const ch of s) {
    switch (ch) {
      case '"': out += '\\"'; break;
      case '\\': out += '\\\\'; break;
      case '\n': out += '\\n'; break;
      case '\r': out += '\\r'; break;
      case '\t': out += '\\t'; break;
      case '\0': out += '\\0'; break;
      case "'": out += "'"; break;
      default: {
        const c = ch.codePointAt(0)!;
        out += c < 0x20 || c === 0x7f || (c >= 0x80 && c < 0xa0) ? `\\u{${c.toString(16)}}` : ch;
      }
    }
  }
  return out + '"';
}

export function formatMeta(m: Metadata): string {
  const keys = Object.keys(m);
  if (keys.length === 0) return '';
  return `, metadata: {${keys.sort().map((k) => `${debugStr(k)}: ${debugStr(m[k]!)}`).join(', ')}}`;
}
function formatField(f: Field): string { return `${debugStr(f.name)}: ${f.nullable ? '' : 'non-null '}${typeToString(f.type)}${formatMeta(f.metadata)}`; }

/** Arrow's `Display` for a data type, e.g. `Timestamp(ns, "UTC")` or `List(Int64)`. */
export function typeToString(t: DataType): string {
  switch (t.kind) {
    case 'Timestamp': return t.tz === null ? `Timestamp(${UNIT_SHORT[t.unit]})` : `Timestamp(${UNIT_SHORT[t.unit]}, ${debugStr(t.tz)})`;
    case 'Time32': case 'Time64': case 'Duration': return `${t.kind}(${UNIT_SHORT[t.unit]})`;
    case 'Interval': return `Interval(${t.unit})`;
    case 'FixedSizeBinary': return `FixedSizeBinary(${t.size})`;
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': return `${t.kind}(${t.precision}, ${t.scale})`;
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': case 'FixedSizeList': {
      const f = t.item;
      const size = t.kind === 'FixedSizeList' ? `${t.size} x ` : '';
      return `${t.kind}(${size}${f.nullable ? '' : 'non-null '}${typeToString(f.type)}${f.name === 'item' ? '' : `, field: '${f.name}'`}${formatMeta(f.metadata)})`;
    }
    case 'Struct': return `Struct(${t.fields.map(formatField).join(', ')})`;
    case 'Union': return `Union(${t.mode}${t.fields.length ? ', ' : ''}${t.fields.map(([id, f]) => `${id}: (${formatField(f)})`).join(', ')})`;
    case 'Dictionary': return `Dictionary(${typeToString(t.key)}, ${typeToString(t.value)})`;
    case 'Map': return `Map(${formatField(t.entries)}, ${t.sorted ? 'sorted' : 'unsorted'})`;
    case 'RunEndEncoded':
      if (t.runEnds.name === 'run_ends' && t.values.name === 'values' && !Object.keys(t.runEnds.metadata).length && !Object.keys(t.values.metadata).length) {
        return `RunEndEncoded(${t.runEnds.nullable ? '' : 'non-null '}${typeToString(t.runEnds.type)}, ${t.values.nullable ? '' : 'non-null '}${typeToString(t.values.type)})`;
      }
      return `RunEndEncoded(${formatField(t.runEnds)}, ${formatField(t.values)})`;
    default: return t.kind;
  }
}

const SIGNED = new Set<TypeKind>(['Int8', 'Int16', 'Int32', 'Int64']);
const UNSIGNED = new Set<TypeKind>(['UInt8', 'UInt16', 'UInt32', 'UInt64']);
const FLOATS = new Set<TypeKind>(['Float16', 'Float32', 'Float64']);
const DECIMALS = new Set<TypeKind>(['Decimal32', 'Decimal64', 'Decimal128', 'Decimal256']);
const STRINGS = new Set<TypeKind>(['Utf8', 'LargeUtf8', 'Utf8View']);
const BINARIES = new Set<TypeKind>(['Binary', 'LargeBinary', 'BinaryView', 'FixedSizeBinary']);
const LISTS = new Set<TypeKind>(['List', 'LargeList', 'ListView', 'LargeListView', 'FixedSizeList']);
const TEMPORAL = new Set<TypeKind>(['Date32', 'Date64', 'Time32', 'Time64', 'Timestamp', 'Duration', 'Interval']);
export const isSigned = (t: DataType): boolean => SIGNED.has(t.kind);
export const isUnsigned = (t: DataType): boolean => UNSIGNED.has(t.kind);
/** Whether a type is a signed or unsigned integer. */
export const isInteger = (t: DataType): boolean => SIGNED.has(t.kind) || UNSIGNED.has(t.kind);
/** Whether a type is a floating-point number. */
export const isFloat = (t: DataType): boolean => FLOATS.has(t.kind);
/** Whether there are floating-point numbers in the values of a type. */
export function hasFloat(t: DataType): boolean {
  switch (t.kind) {
    case 'List': case 'LargeList': case 'FixedSizeList': case 'ListView': case 'LargeListView': return hasFloat(t.item.type);
    case 'Struct': return t.fields.some((f) => hasFloat(f.type));
    case 'Union': return t.fields.some(([, f]) => hasFloat(f.type));
    case 'Map': return hasFloat(t.entries.type);
    case 'Dictionary': return hasFloat(t.value);
    case 'RunEndEncoded': return hasFloat(t.values.type);
    default: return isFloat(t);
  }
}
/** Whether a type is a decimal of any width. */
export const isDecimal = (t: DataType): t is DecimalType => DECIMALS.has(t.kind);
/** Whether a type is an integer, a floating-point number or a decimal. */
export const isNumeric = (t: DataType): boolean => isInteger(t) || isFloat(t) || isDecimal(t);
/** Whether a type holds text, in any layout. */
export const isString = (t: DataType): boolean => STRINGS.has(t.kind);
/** Whether a type holds bytes, in any layout. */
export const isBinary = (t: DataType): boolean => BINARIES.has(t.kind);
/** Whether a type is a list, in any layout. */
export const isList = (t: DataType): t is ListType | FixedSizeListType => LISTS.has(t.kind);
/** Whether a type is a date, time, timestamp, duration or interval. */
export const isTemporal = (t: DataType): boolean => TEMPORAL.has(t.kind);
/** Whether a type has children: lists, structs, maps and unions. */
export const isNested = (t: DataType): boolean => isList(t) || t.kind === 'Struct' || t.kind === 'Map' || t.kind === 'Union';
export const isNull = (t: DataType): boolean => t.kind === 'Null';
/** The type values have once any dictionary or run-end encoding is removed. */
export const valueType = (t: DataType): DataType => (t.kind === 'Dictionary' ? valueType(t.value) : t.kind === 'RunEndEncoded' ? valueType(t.values.type) : t);

/** A field as Rust's `{:?}` prints it. */
export const debugMeta = (m: Metadata): string => `{${Object.entries(m).map(([k, v]) => `${debugStr(k)}: ${debugStr(v)}`).join(', ')}}`;
export function debugField(f: Field): string {
  return `Field { ${f.name === 'item' ? '' : `name: ${debugStr(f.name)}, `}data_type: ${debugType(f.type)}${f.nullable ? ', nullable: true' : ''}${Object.keys(f.metadata).length === 0 ? '' : `, metadata: ${debugMeta(f.metadata)}`} }`;
}
/** A type as Rust's `{:?}` prints it, which some of arrow's messages use. */
export function debugType(t: DataType): string {
  switch (t.kind) {
    case 'Timestamp': return `Timestamp(${t.unit}, ${t.tz === null ? 'None' : `Some(${debugStr(t.tz)})`})`;
    case 'Time32': case 'Time64': case 'Duration': case 'Interval': return `${t.kind}(${t.unit})`;
    case 'FixedSizeBinary': return `FixedSizeBinary(${t.size})`;
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': return `${t.kind}(${t.precision}, ${t.scale})`;
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': return `${t.kind}(${debugField(t.item)})`;
    case 'FixedSizeList': return `FixedSizeList(${debugField(t.item)}, ${t.size})`;
    case 'Struct': return `Struct([${t.fields.map(debugField).join(', ')}])`;
    case 'Map': return `Map(${debugField(t.entries)}, ${t.sorted})`;
    case 'Union': return `Union([${t.fields.map(([id, f]) => `(${id}, ${debugField(f)})`).join(', ')}], ${t.mode})`;
    case 'Dictionary': return `Dictionary(${debugType(t.key)}, ${debugType(t.value)})`;
    case 'RunEndEncoded': return `RunEndEncoded(${debugField(t.runEnds)}, ${debugField(t.values)})`;
    default: return t.kind;
  }
}

export const intWidth = (t: DataType): number => Number(/\d+$/.exec(t.kind)?.[0] ?? 0);
export const DECIMAL_MAX: Record<DecimalKind, number> = { Decimal32: 9, Decimal64: 18, Decimal128: 38, Decimal256: 76 };


export { NO_META, UNITS, asField };
