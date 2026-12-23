
export type TimeUnit = 'Second' | 'Millisecond' | 'Microsecond' | 'Nanosecond';
export type IntervalUnit = 'YearMonth' | 'DayTime' | 'MonthDayNano';
export type UnionMode = 'Sparse' | 'Dense';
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
export type TypeKind = DataType['kind'];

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
  equals(o: Schema): boolean {
    return this === o || (this.fields.length === o.fields.length && this.fields.every((f, i) => f.equals(o.fields[i]!)) && metaEquals(this.metadata, o.metadata));
  }
}

const simple = <K extends SimpleKind>(kind: K): Simple<K> => Object.freeze({ kind });
const asField = (t: DataType | Field): Field => (t instanceof Field ? t : new Field('item', t, true));
const UNITS: TimeUnit[] = ['Second', 'Millisecond', 'Microsecond', 'Nanosecond'];
const per = <K extends 'Time32' | 'Time64' | 'Duration'>(kind: K): Record<TimeUnit, { readonly kind: K; readonly unit: TimeUnit }> =>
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
  FixedSizeBinary: (size: number): DataType => ({ kind: 'FixedSizeBinary', size }),
  Decimal32: (precision: number, scale: number): DecimalType => ({ kind: 'Decimal32', precision, scale }),
  Decimal64: (precision: number, scale: number): DecimalType => ({ kind: 'Decimal64', precision, scale }),
  Decimal128: (precision: number, scale: number): DecimalType => ({ kind: 'Decimal128', precision, scale }),
  Decimal256: (precision: number, scale: number): DecimalType => ({ kind: 'Decimal256', precision, scale }),
  Time32: (unit: TimeUnit): DataType => TIME32[unit],
  Time64: (unit: TimeUnit): DataType => TIME64[unit],
  Duration: (unit: TimeUnit): DataType => DURATION[unit],
  Timestamp: (unit: TimeUnit, tz: string | null = null): TimestampType => (tz === null ? TS[unit] : { kind: 'Timestamp', unit, tz }),
  Interval: (unit: IntervalUnit): DataType => ({ kind: 'Interval', unit }),
  List: (item: DataType | Field): ListType => ({ kind: 'List', item: asField(item) }),
  LargeList: (item: DataType | Field): ListType => ({ kind: 'LargeList', item: asField(item) }),
  ListView: (item: DataType | Field): ListType => ({ kind: 'ListView', item: asField(item) }),
  LargeListView: (item: DataType | Field): ListType => ({ kind: 'LargeListView', item: asField(item) }),
  FixedSizeList: (item: DataType | Field, size: number): FixedSizeListType => ({ kind: 'FixedSizeList', item: asField(item), size }),
  Struct: (fields: readonly Field[] | Readonly<Record<string, DataType>>): StructType =>
    ({ kind: 'Struct', fields: Array.isArray(fields) ? fields : Object.entries(fields).map(([n, t]) => new Field(n, t as DataType)) }),
  Map: (key: DataType, value: DataType, sorted = false): MapType => ({
    kind: 'Map', sorted,
    entries: new Field('entries', { kind: 'Struct', fields: [new Field('key', key, false), new Field('value', value, true)] }, false),
  }),
  Union: (fields: readonly (readonly [number, Field])[], mode: UnionMode): UnionType => ({ kind: 'Union', fields, mode }),
  Dictionary: (key: DataType, value: DataType): DictionaryType => ({ kind: 'Dictionary', key, value }),
  RunEndEncoded: (runEnds: DataType, values: DataType): RunEndEncodedType =>
    ({ kind: 'RunEndEncoded', runEnds: new Field('run_ends', runEnds, false), values: new Field('values', values, true) }),
});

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

/** Same type, ignoring nested field names, nullability and metadata. */
export function typeEquivalent(a: DataType, b: DataType): boolean {
  if (a === b) return true;
  if (a.kind !== b.kind) return false;
  switch (a.kind) {
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': return typeEquivalent(a.item.type, (b as ListType).item.type);
    case 'FixedSizeList': return a.size === (b as FixedSizeListType).size && typeEquivalent(a.item.type, (b as FixedSizeListType).item.type);
    case 'Struct': { const o = b as StructType; return a.fields.length === o.fields.length && a.fields.every((f, i) => f.name === o.fields[i]!.name && typeEquivalent(f.type, o.fields[i]!.type)); }
    case 'Map': return typeEquivalent(mapKeyType(a), mapKeyType(b as MapType)) && typeEquivalent(mapValueType(a), mapValueType(b as MapType));
    case 'Dictionary': return typeEquivalent(a.key, (b as DictionaryType).key) && typeEquivalent(a.value, (b as DictionaryType).value);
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

function formatMeta(m: Metadata): string {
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
export const isInteger = (t: DataType): boolean => SIGNED.has(t.kind) || UNSIGNED.has(t.kind);
export const isFloat = (t: DataType): boolean => FLOATS.has(t.kind);
export const isDecimal = (t: DataType): t is DecimalType => DECIMALS.has(t.kind);
export const isNumeric = (t: DataType): boolean => isInteger(t) || isFloat(t) || isDecimal(t);
export const isString = (t: DataType): boolean => STRINGS.has(t.kind);
export const isBinary = (t: DataType): boolean => BINARIES.has(t.kind);
export const isList = (t: DataType): t is ListType | FixedSizeListType => LISTS.has(t.kind);
export const isTemporal = (t: DataType): boolean => TEMPORAL.has(t.kind);
export const isNested = (t: DataType): boolean => isList(t) || t.kind === 'Struct' || t.kind === 'Map' || t.kind === 'Union';
export const isNull = (t: DataType): boolean => t.kind === 'Null';
/** The type values have once any dictionary or run-end encoding is removed. */
export const valueType = (t: DataType): DataType => (t.kind === 'Dictionary' ? valueType(t.value) : t.kind === 'RunEndEncoded' ? valueType(t.values.type) : t);

export const intWidth = (t: DataType): number => Number(/\d+$/.exec(t.kind)?.[0] ?? 0);
export const DECIMAL_MAX: Record<DecimalKind, number> = { Decimal32: 9, Decimal64: 18, Decimal128: 38, Decimal256: 76 };

/** Parses the text form used by `arrow_cast`, both old (`Timestamp(Nanosecond, None)`) and new (`Timestamp(ns)`) spellings. */
export function parseDataType(text: string): DataType {
  let pos = 0;
  const fail = (why: string): never => {
    throw new Error(`Unsupported type '${text}'. Must be a supported arrow type name such as 'Int32' or 'Timestamp(ns)'. Error ${why}`);
  };
  const tokens: { t: string; v: string }[] = [];
  const re = /\s+|"((?:[^"\\]|\\.)*)"|'((?:[^'\\]|\\.)*)'|(-?\d+)|([A-Za-zµ_-][A-Za-z0-9µ_-]*)|([(),:;])/gy;
  let last = 0;
  while (last < text.length) {
    re.lastIndex = last;
    const m = re.exec(text);
    if (!m) return fail(`unexpected character '${text[last]}'`);
    last = re.lastIndex;
    if (m[1] !== undefined) tokens.push({ t: 'str', v: m[1].replace(/\\(.)/g, '$1') });
    else if (m[2] !== undefined) tokens.push({ t: 'str', v: m[2].replace(/\\(.)/g, '$1') });
    else if (m[3] !== undefined) tokens.push({ t: 'num', v: m[3] });
    else if (m[4] !== undefined) tokens.push({ t: 'word', v: m[4] });
    else if (m[5] !== undefined) tokens.push({ t: m[5], v: m[5] });
  }
  const peek = () => tokens[pos];
  const next = () => tokens[pos++] ?? fail('finding next token');
  const expect = (t: string) => { const n = next(); if (n.t !== t) fail(`expected '${t}' but found '${n.v}'`); return n; };
  const accept = (t: string) => (peek()?.t === t ? (pos++, true) : false);
  const acceptWord = (w: string) => (peek()?.t === 'word' && peek()!.v === w ? (pos++, true) : false);
  const num = () => Number(expect('num').v);
  const unit = (): TimeUnit => {
    const w = expect('word').v;
    const u = ({ s: 'Second', ms: 'Millisecond', us: 'Microsecond', 'µs': 'Microsecond', ns: 'Nanosecond' } as Record<string, TimeUnit>)[w] ?? (UNITS.includes(w as TimeUnit) ? (w as TimeUnit) : undefined);
    return u ?? fail(`finding TimeUnit, got '${w}'`);
  };
  const metadata = (): Metadata => {
    // `, metadata: {...}` is accepted by arrow; braces never reach the tokenizer here, so there is nothing to do.
    return NO_META;
  };
  const nullability = (): boolean => {
    if (acceptWord('nullable')) return true;
    if (acceptWord('non-null')) return false;
    return true;
  };
  const field = (): Field => {
    const n = next();
    if (n.t !== 'str' && n.t !== 'word') fail(`expected a field name but found '${n.v}'`);
    expect(':');
    const nullable = nullability();
    return new Field(n.v, parse(), nullable, metadata());
  };
  const listItem = (): Field => {
    const nullable = nullability();
    if (peek()?.t === 'word' && peek()!.v === 'Field') fail('Field is not supported');
    const type = parse();
    let name = 'item';
    if (peek()?.t === ',' && tokens[pos + 1]?.v === 'field') { pos += 2; expect(':'); name = expect('str').v; }
    return new Field(name, type, nullable);
  };
  const parse = (): DataType => {
    const w = expect('word').v;
    switch (w) {
      case 'Timestamp': {
        expect('(');
        const u = unit();
        let tz: string | null = null;
        if (accept(',')) {
          if (acceptWord('None')) tz = null;
          else if (acceptWord('Some')) { expect('('); tz = expect('str').v; expect(')'); } else tz = expect('str').v;
        }
        expect(')');
        return DataType.Timestamp(u, tz);
      }
      case 'Time32': case 'Time64': case 'Duration': {
        expect('('); const u = unit(); expect(')');
        if (w === 'Time32' && u !== 'Second' && u !== 'Millisecond') fail(`invalid unit for Time32`);
        if (w === 'Time64' && u !== 'Microsecond' && u !== 'Nanosecond') fail(`invalid unit for Time64`);
        return DataType[w](u);
      }
      case 'Interval': { expect('('); const u = expect('word').v as IntervalUnit; expect(')'); if (!['YearMonth', 'DayTime', 'MonthDayNano'].includes(u)) fail('finding IntervalUnit'); return DataType.Interval(u); }
      case 'FixedSizeBinary': { expect('('); const n = num(); expect(')'); return DataType.FixedSizeBinary(n); }
      case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': { expect('('); const p = num(); expect(','); const s = num(); expect(')'); return DataType[w](p, s); }
      case 'Dictionary': { expect('('); const k = parse(); expect(','); const v = parse(); expect(')'); return DataType.Dictionary(k, v); }
      case 'List': case 'LargeList': case 'ListView': case 'LargeListView': { expect('('); const f = listItem(); expect(')'); return DataType[w](f); }
      case 'FixedSizeList': {
        expect('(');
        if (peek()?.t === 'num') {
          const n = num(); if (!acceptWord('x')) fail(`expected 'x'`); const f = listItem(); expect(')'); return DataType.FixedSizeList(f, n);
        }
        const nullable = nullability(); const t = parse(); expect(','); const n = num(); expect(')');
        return DataType.FixedSizeList(new Field('item', t, nullable), n);
      }
      case 'Struct': { expect('('); const fs: Field[] = []; if (!accept(')')) { do fs.push(field()); while (accept(',')); expect(')'); } return DataType.Struct(fs); }
      case 'Map': { expect('('); const f = field(); expect(','); const s = expect('word').v === 'sorted'; expect(')'); return { kind: 'Map', entries: f, sorted: s }; }
      case 'Union': {
        expect('('); const mode = expect('word').v as UnionMode; const fs: [number, Field][] = [];
        while (accept(',')) { const id = num(); expect(':'); expect('('); fs.push([id, field()]); expect(')'); }
        expect(')'); return DataType.Union(fs, mode);
      }
      case 'RunEndEncoded': {
        expect('(');
        if (peek()?.t === 'str') { const r = field(); expect(','); const v = field(); expect(')'); return { kind: 'RunEndEncoded', runEnds: r, values: v }; }
        const rn = nullability(); const r = parse(); expect(','); const vn = nullability(); const v = parse(); expect(')');
        void rn;
        return { kind: 'RunEndEncoded', runEnds: new Field('run_ends', r, false), values: new Field('values', v, vn) };
      }
      default: {
        const t = (DataType as Record<string, unknown>)[w];
        if (t === undefined || typeof t === 'function') return fail(`unrecognized word: ${w}`);
        return t as DataType;
      }
    }
  };
  const out = parse();
  if (pos < tokens.length) fail(`unexpected trailing content '${tokens[pos]!.v}' after type`);
  return out;
}

export { NO_META, UNITS, asField };
