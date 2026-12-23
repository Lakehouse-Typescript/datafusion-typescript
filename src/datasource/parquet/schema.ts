/* Ported from Apache Arrow parquet-rs (Apache-2.0). Maps Parquet schemas to Arrow schemas and back. */
import {
  DataType, Field, Schema, isList, typeEquals, typeToString, valueType, type DataType as DT, type ListType, type Metadata, type StructType, type TimeUnit,
} from '../../arrow/datatype.ts';
import { promotes } from './dictionaries.ts';
import { decodeArrowSchema } from './flatbuf.ts';
import {
  arrowSchemaErr, convertedOf, nyiErr, parquetErr, type ConvertedType, type FileMeta, type LeafColumn, type LogicalType, type PhysicalType, type Repetition, type SchemaNode, type TimeUnitName,
} from './format.ts';

export const FIELD_ID_KEY = 'PARQUET:field_id';
export const ARROW_SCHEMA_KEY = 'ARROW:schema';

/**
 * One Arrow field together with the levels that describe it.
 * A leaf or struct is present when the definition level reaches `def`. A list or map has an element when it reaches
 * `def`, is empty one below that, and null below that; `rep` is the largest repetition level that starts a new element.
 */
export interface ArrowNode {
  readonly field: Field;
  readonly def: number;
  readonly rep: number;
  readonly leaf: LeafColumn | null;
  /** Fields of a struct, the item of a list, or key and value of a map. */
  readonly children: readonly ArrowNode[];
}
type Node = { type: DT; nullable: boolean; def: number; rep: number; leaf: LeafColumn | null; children: ArrowNode[] };
type Ctx = { readonly def: number; readonly rep: number; readonly hint: DT | null; readonly asList: boolean };

const itemHint = (t: DT | null, views: boolean, what: string): Field | null => {
  switch (t?.kind) {
    case undefined: return null;
    case 'List': case 'LargeList': case 'FixedSizeList': return t.item;
    case 'ListView': case 'LargeListView': if (views) return t.item;
  }
  throw arrowSchemaErr(`incompatible arrow schema, expected list got ${typeToString(t!)}${what}`);
};
/** A list of `item` in the same container the hint uses. */
function listLike(hint: DT | null, item: Field, views: boolean): DT {
  switch (hint?.kind) {
    case 'LargeList': return DataType.LargeList(item);
    case 'FixedSizeList': return DataType.FixedSizeList(item, hint.size);
    case 'ListView': case 'LargeListView': if (views) return DataType[hint.kind](item);
  }
  return DataType.List(item);
}
function toField(p: SchemaNode, n: Node, hint: Field | null, fieldId: boolean): Field {
  const meta: Metadata | undefined = hint !== null ? hint.metadata : fieldId && p.fieldId !== null ? { [FIELD_ID_KEY]: String(p.fieldId) } : undefined;
  return new Field(p.name, n.type, n.nullable, meta);
}
const attach = (n: Node, field: Field): ArrowNode => ({ field, def: n.def, rep: n.rep, leaf: n.leaf, children: n.children });

/** Builds the tree of Arrow fields for a Parquet schema, following `hint`, the Arrow schema the writer embedded. */
function buildNodes(root: SchemaNode, leaves: readonly LeafColumn[], hint: Schema | null): ArrowNode[] {
  let next = 0;
  const levels = (c: Ctx, r: Repetition): [number, number, boolean] =>
    r === 'OPTIONAL' ? [c.def + 1, c.rep, true] : r === 'REQUIRED' ? [c.def, c.rep, false] : [c.def + 1, c.rep + 1, false];
  /** Wraps a repeated field that no LIST annotation surrounds. */
  const intoList = (p: SchemaNode, n: Node, c: Ctx): Node => {
    const item = c.asList ? toField(p, n, itemHint(c.hint, false, ''), false).withNullable(false) : new Field(p.name, n.type, false);
    return { type: c.asList ? listLike(c.hint, item, false) : DataType.List(item), nullable: false, def: n.def, rep: n.rep, leaf: null, children: [attach(n, item)] };
  };
  const primitive = (p: SchemaNode, c: Ctx): Node => {
    const leaf = leaves[next++]!, [def, rep, nullable] = levels(c, p.repetition), repeated = p.repetition === 'REPEATED';
    const hinted = repeated && c.asList ? itemHint(c.hint, false, ' for repeated primitive field')?.type ?? null : c.hint;
    const n: Node = { type: leafType(p, hinted), nullable, def, rep, leaf, children: [] };
    return repeated ? intoList(p, n, c) : n;
  };
  const struct = (p: SchemaNode, c: Ctx): Node | null => {
    const [def, rep, nullable] = levels(c, p.repetition), repeated = p.repetition === 'REPEATED';
    const h = repeated && c.asList ? itemHint(c.hint, false, ' for repeated struct field')?.type ?? null : c.hint;
    if (h !== null && h.kind !== 'Struct') throw arrowSchemaErr(`incompatible arrow schema, expected struct got ${typeToString(h)}`);
    if (h !== null && h.fields.length !== p.children!.length) throw arrowSchemaErr(`incompatible arrow schema, expected ${p.children!.length} struct fields got ${h.fields.length}`);
    const children: ArrowNode[] = [];
    p.children!.forEach((child, i) => {
      const f = h?.fields[i] ?? null;
      if (f !== null && f.name !== child.name) throw arrowSchemaErr(`incompatible arrow schema, expected field named ${child.name} got ${f.name}`);
      const n = visit(child, { def, rep, hint: f?.type ?? null, asList: true });
      if (n !== null) children.push(attach(n, toField(child, n, f, true)));
    });
    if (children.length === 0) return null;
    const n: Node = { type: DataType.Struct(children.map((x) => x.field)), nullable, def, rep, leaf: null, children };
    return repeated ? intoList(p, n, c) : n;
  };
  const map = (p: SchemaNode, c: Ctx): Node | null => {
    if (p.repetition === 'REPEATED') throw arrowSchemaErr('Map cannot be repeated');
    if (p.children!.length !== 1) throw arrowSchemaErr(`Map field must have exactly one key_value child, found ${p.children!.length}`);
    const kv = p.children![0]!;
    if (kv.repetition !== 'REPEATED') throw arrowSchemaErr('Child of map field must be repeated');
    const kvFields = kv.children ?? [];
    if (kvFields.length === 1) return list(p, c);
    if (kvFields.length !== 2) throw arrowSchemaErr(`Child of map field must have two children, found ${kvFields.length}`);
    const [k, v] = kvFields as [SchemaNode, SchemaNode];
    if (k.repetition === 'REPEATED') throw arrowSchemaErr('Map keys cannot be repeated');
    if (v.repetition === 'REPEATED') throw arrowSchemaErr('Map values cannot be repeated');
    const h = c.hint;
    if (h !== null && h.kind !== 'Map') throw arrowSchemaErr(`incompatible arrow schema, expected map got ${typeToString(h)}`);
    const hf = h === null ? null : h.entries.type.kind === 'Struct' ? h.entries.type.fields : undefined;
    if (hf === undefined) throw arrowSchemaErr(`Map data type should contain struct got ${typeToString(h!.entries.type)}`);
    if (hf !== null && hf.length !== 2) throw arrowSchemaErr(`Map data type should contain struct with two children, got ${hf.length}`);
    const nullable = p.repetition === 'OPTIONAL', def = c.def + (nullable ? 2 : 1), rep = c.rep + 1;
    const kn = visit(k, { def, rep, hint: hf?.[0]!.type ?? null, asList: false }), vn = visit(v, { def, rep, hint: hf?.[1]!.type ?? null, asList: true });
    if (kn === null || vn === null) return null;
    const children = [attach(kn, toField(k, kn, hf?.[0] ?? null, true).withNullable(false)), attach(vn, toField(v, vn, hf?.[1] ?? null, true))];
    const entries = new Field(kv.name, DataType.Struct(children.map((x) => x.field)), false, h?.entries.metadata);
    return { type: { kind: 'Map', entries, sorted: h?.sorted ?? false }, nullable, def, rep, leaf: null, children };
  };
  const list = (p: SchemaNode, c: Ctx): Node | null => {
    if (p.children!.length !== 1) throw arrowSchemaErr(`list type must have a single child, found ${p.children!.length}`);
    const inner = p.children![0]!;
    if (inner.repetition !== 'REPEATED') throw arrowSchemaErr('List child must be repeated');
    if (p.repetition === 'REPEATED') throw arrowSchemaErr('List type cannot be repeated');
    const nullable = p.repetition === 'OPTIONAL', def = c.def + (nullable ? 1 : 0), h = itemHint(c.hint, true, ''), items = inner.children;
    // Older writers leave out the middle level: the repeated field is then the element itself.
    const isElement = items === null || items.length !== 1 || (inner.converted !== 'LIST' && items[0]!.repetition !== 'REPEATED' && (inner.name === 'array' || inner.name === `${p.name}_tuple`));
    if (isElement) {
      const n = (items === null ? primitive : struct)(inner, { def, rep: c.rep, hint: h?.type ?? null, asList: false });
      if (n !== null) n.nullable = nullable;
      return n;
    }
    const item = items[0]!, n = visit(item, { def: def + 1, rep: c.rep + 1, hint: h?.type ?? null, asList: true });
    if (n === null) return null;
    const f = toField(item, n, h, true);
    return { type: listLike(c.hint, f, true), nullable, def: def + 1, rep: c.rep + 1, leaf: null, children: [attach(n, f)] };
  };
  const visit = (p: SchemaNode, c: Ctx): Node | null => {
    if (p.children === null) return primitive(p, c);
    return p.converted === 'LIST' ? list(p, c) : p.converted === 'MAP' || p.converted === 'MAP_KEY_VALUE' ? map(p, c) : struct(p, c);
  };
  return struct({ ...root, repetition: 'REQUIRED' }, { def: 0, rep: 0, hint: hint === null ? null : DataType.Struct(hint.fields), asList: true })?.children.slice() ?? [];
}

const leafType = (p: SchemaNode, hint: DT | null): DT => { const t = baseType(p); return hint === null ? t : applyHint(t, hint); };

/** The type to read as, given what the file holds and what the writer said it was. */
function applyHint(t: DT, h: DT): DT {
  const isTs = (x: DT): x is Extract<DT, { kind: 'Timestamp' }> => x.kind === 'Timestamp';
  switch (h.kind) {
    case 'Timestamp':
      if (t.kind === 'Int32' || t.kind === 'Int64') return h;
      return isTs(t) && ((t.unit === h.unit && h.tz !== null) || (t.unit === 'Nanosecond' && t.tz === null && h.unit !== 'Nanosecond')) ? h : t;
    case 'Time32': return t.kind === 'Int32' ? h : t;
    case 'Time64': case 'Duration': return t.kind === 'Int64' ? h : t;
    case 'Date64': return t.kind === 'Int64' || t.kind === 'Date32' ? h : t;
    case 'LargeUtf8': case 'Utf8View': return t.kind === 'Utf8' || t.kind === 'Binary' ? h : t;
    case 'Utf8': case 'LargeBinary': case 'BinaryView': return t.kind === 'Binary' ? h : t;
    case 'Interval': return t.kind === 'Interval' ? h : t;
    case 'Decimal32': case 'Decimal64': case 'Decimal256': return t.kind === 'Decimal128' ? h : t;
    case 'Dictionary': { const v = applyHint(t, h.value); return typeEquals(v, h.value) ? h : v; }
    default: return t;
  }
}
const UNIT: Record<TimeUnitName, TimeUnit> = { MILLIS: 'Millisecond', MICROS: 'Microsecond', NANOS: 'Nanosecond' };

function baseType(p: SchemaNode): DT {
  const l = p.logical, c = l === null ? p.converted : 'NONE';
  const decimal = (max: number): DT => {
    const { precision, scale } = l?.kind === 'Decimal' ? l : p;
    return precision <= max ? DataType.Decimal128(precision, scale) : DataType.Decimal256(precision, scale);
  };
  const bad = (): DT => { throw arrowSchemaErr(`Unable to convert parquet ${p.physical} logical type ${l === null ? 'None' : l.kind} or converted type ${p.converted}`); };
  const isDecimal = l?.kind === 'Decimal' || c === 'DECIMAL';
  if (l?.kind === 'Unknown') return DataType.Null;
  switch (p.physical!) {
    case 'BOOLEAN': return DataType.Boolean;
    case 'FLOAT': return DataType.Float32;
    case 'DOUBLE': return DataType.Float64;
    case 'INT96': return DataType.Timestamp('Nanosecond');
    case 'INT32':
      if (isDecimal) return decimal(38);
      if (l?.kind === 'Integer' && l.bitWidth <= 32) return DataType[`${l.signed ? 'Int' : 'UInt'}${l.bitWidth}` as 'Int8'] ?? bad();
      if (l?.kind === 'Date' || c === 'DATE') return DataType.Date32;
      if ((l?.kind === 'Time' && l.unit === 'MILLIS') || c === 'TIME_MILLIS') return DataType.Time32('Millisecond');
      switch (c) {
        case 'NONE': case 'INT_32': return l === null ? DataType.Int32 : bad();
        case 'INT_8': return DataType.Int8;
        case 'INT_16': return DataType.Int16;
        case 'UINT_8': return DataType.UInt8;
        case 'UINT_16': return DataType.UInt16;
        case 'UINT_32': return DataType.UInt32;
        default: return bad();
      }
    case 'INT64':
      if (isDecimal) return decimal(38);
      if (l?.kind === 'Integer' && l.bitWidth === 64) return l.signed ? DataType.Int64 : DataType.UInt64;
      if (l?.kind === 'Time') return l.unit === 'MILLIS' ? bad() : DataType.Time64(UNIT[l.unit]);
      if (l?.kind === 'Timestamp') return DataType.Timestamp(UNIT[l.unit], l.utc ? 'UTC' : null);
      switch (c) {
        case 'NONE': case 'INT_64': return l === null ? DataType.Int64 : bad();
        case 'UINT_64': return DataType.UInt64;
        case 'TIME_MICROS': return DataType.Time64('Microsecond');
        case 'TIMESTAMP_MILLIS': return DataType.Timestamp('Millisecond', 'UTC');
        case 'TIMESTAMP_MICROS': return DataType.Timestamp('Microsecond', 'UTC');
        default: return bad();
      }
    case 'BYTE_ARRAY':
      if (isDecimal) return decimal(38);
      switch (l?.kind) {
        case 'String': case 'Json': return DataType.Utf8;
        case 'Bson': case 'Enum': case 'Geometry': case 'Geography': case 'Unrecognized': return DataType.Binary;
        case undefined: return c === 'UTF8' || c === 'JSON' ? DataType.Utf8 : c === 'NONE' || c === 'BSON' || c === 'ENUM' ? DataType.Binary : bad();
        default: return bad();
      }
    case 'FIXED_LEN_BYTE_ARRAY':
      if (isDecimal) {
        if (p.typeLength < 1 || p.typeLength > 32) throw parquetErr(`DECIMAL must be a Fixed Length Byte Array with length 1 to 32, got ${p.typeLength}`);
        return decimal(p.typeLength <= 16 ? 99 : -1);
      }
      if (c === 'INTERVAL') return DataType.Interval('DayTime');
      return l?.kind === 'Float16' ? DataType.Float16 : DataType.FixedSizeBinary(p.typeLength);
  }
}

/** Options that change the Arrow types a file is read as. Defaults are DataFusion's. */
export interface SchemaOptions {
  /** Read top-level strings and binaries as their view types. */
  readonly forceViewTypes?: boolean;
  /** Read top-level binary columns that have no string annotation as strings. */
  readonly binaryAsString?: boolean;
  /** Unit for INT96 timestamps, e.g. `us`. Without it they are nanoseconds, which only reach from 1677 to 2262. */
  readonly coerceInt96?: 's' | 'ms' | 'us' | 'ns' | null;
  readonly coerceInt96Tz?: string | null;
  /** Drop the metadata of the file's schema and top-level fields. */
  readonly skipMetadata?: boolean;
  /** Ignore the Arrow schema the writer embedded. */
  readonly skipArrowSchema?: boolean;
  /** A table the file belongs to. Its strings and binaries are read with the types the table has for them. */
  readonly table?: Schema | null;
}
const INT96_UNIT: Record<string, TimeUnit> = { s: 'Second', ms: 'Millisecond', us: 'Microsecond', ns: 'Nanosecond' };

/** Rebuilds the type of a node from its children's fields. */
export function withChildren(n: ArrowNode, children: readonly ArrowNode[]): ArrowNode {
  const t = n.field.type, fields = children.map((c) => c.field);
  let type: DT;
  switch (t.kind) {
    case 'Struct': type = DataType.Struct(fields); break;
    case 'Map': type = { kind: 'Map', sorted: t.sorted, entries: t.entries.withType(DataType.Struct(fields)) }; break;
    default: type = { ...(t as ListType), item: fields[0]! };
  }
  return { ...n, field: n.field.withType(type), children };
}
function mapLeaves(n: ArrowNode, f: (n: ArrowNode) => DT): ArrowNode {
  if (n.leaf === null) { const kids = n.children.map((c) => mapLeaves(c, f)); return kids.every((k, i) => k === n.children[i]) ? n : withChildren(n, kids); }
  const t = f(n);
  return t === n.field.type ? n : { ...n, field: n.field.withType(t) };
}
/** Keeps the leaf columns in `keep`. A map needs both its key and its value. Null when nothing is left. */
export function prune(n: ArrowNode, keep: ReadonlySet<number>): ArrowNode | null {
  if (n.leaf !== null) return keep.has(n.leaf.index) ? n : null;
  const kids = n.children.map((c) => prune(c, keep)).filter((c) => c !== null);
  if (kids.length === 0 || (n.field.type.kind === 'Map' && kids.length < 2)) return null;
  return kids.length === n.children.length && kids.every((k, i) => k === n.children[i]) ? n : withChildren(n, kids);
}

/** The Arrow schema of a file and, per top-level field, the tree that describes how to read it. */
export function arrowSchemaOf(meta: FileMeta, o: SchemaOptions = {}): { schema: Schema; nodes: readonly ArrowNode[] } {
  const metadata: Record<string, string> = {};
  let embedded: Schema | null = null;
  for (const [k, v] of meta.keyValue) {
    if (v === null) continue;
    if (k === ARROW_SCHEMA_KEY) { if (o.skipArrowSchema !== true) embedded = decodeArrowSchema(v); } else metadata[k] = v;
  }
  if (embedded !== null) for (const [k, v] of Object.entries(embedded.metadata)) metadata[k] ??= v;
  let nodes = buildNodes(meta.schema, meta.leaves, embedded);
  const unit = o.coerceInt96 ? INT96_UNIT[o.coerceInt96] : undefined;
  if (unit !== undefined) {
    const to = DataType.Timestamp(unit, o.coerceInt96Tz ?? null);
    nodes = nodes.map((n) => mapLeaves(n, (l) => { const t = l.field.type; return l.leaf!.physical === 'INT96' && t.kind === 'Timestamp' && t.unit === 'Nanosecond' && t.tz === null ? to : t; }));
  }
  const { table } = o;
  if (table) nodes = nodes.map((n) => { const f = table.field(n.field.name); return f === undefined ? n : likeTable(n, f.type); });
  nodes = nodes.map((n) => {
    let f = n.field;
    if (o.skipMetadata !== false) f = f.withMetadata(Object.fromEntries(Object.entries(f.metadata).filter(([k]) => k === 'ARROW:extension:name' || k === 'ARROW:extension:metadata')));
    if (o.binaryAsString === true) f = f.withType(asString(f.type));
    if (o.forceViewTypes !== false) f = f.withType(f.type.kind === 'Utf8' || f.type.kind === 'LargeUtf8' ? DataType.Utf8View : f.type.kind === 'Binary' || f.type.kind === 'LargeBinary' ? DataType.BinaryView : f.type);
    return f === n.field ? n : { ...n, field: f };
  });
  return { schema: new Schema(nodes.map((n) => n.field), o.skipMetadata !== false ? undefined : metadata), nodes };
}
const isBinary = (t: DT): boolean => t.kind === 'Binary' || t.kind === 'LargeBinary' || t.kind === 'BinaryView';
/** How to read values of a type for a table that has another type for them. Only what takes no conversion. */
function textLike(want: DT, t: DT, binaryAsString: boolean): DT {
  switch (want.kind) {
    case 'Utf8': case 'LargeUtf8': return binaryAsString && isBinary(t) ? want : t;
    case 'Utf8View': return t.kind === 'Utf8' || t.kind === 'LargeUtf8' || (binaryAsString && isBinary(t)) ? want : t;
    case 'BinaryView': return isBinary(t) ? want : t;
    case 'Dictionary': return promotes(t, want) ? want : t;
    default: return t;
  }
}
function likeTable(n: ArrowNode, want: DT, binaryAsString = true): ArrowNode {
  if (n.leaf !== null) { const t = textLike(want, n.field.type, binaryAsString); return t === n.field.type ? n : { ...n, field: n.field.withType(t) }; }
  const t = n.field.type;
  let kids: readonly ArrowNode[];
  if (t.kind === 'Struct' && want.kind === 'Struct') kids = n.children.map((c) => { const f = want.fields.find((x) => x.name === c.field.name); return f === undefined ? c : likeTable(c, f.type, binaryAsString); });
  else if (t.kind === 'Map' && want.kind === 'Map' && want.entries.type.kind === 'Struct') { const { fields } = want.entries.type; kids = n.children.map((c, i) => likeTable(c, fields[i]!.type, false)); }
  else if (isList(t) && isList(want) && t.kind === want.kind) kids = n.children.map((c) => likeTable(c, want.item.type, binaryAsString));
  else return n;
  return kids.every((k, i) => k === n.children[i]) ? n : withChildren(n, kids);
}
const asString = (t: DT): DT =>
  t.kind === 'Binary' ? DataType.Utf8 : t.kind === 'LargeBinary' ? DataType.LargeUtf8 : t.kind === 'BinaryView' ? DataType.Utf8View : t.kind === 'Dictionary' ? DataType.Dictionary(t.key, asString(t.value)) : t;

// ---- Arrow to Parquet ----

/** Bytes needed for a decimal of the given precision as a big-endian two's complement number. */
export const decimalBytes = (precision: number): number => Math.ceil((Math.log2(10 ** precision + 1) + 1) / 8);

function group(name: string, repetition: Repetition, children: readonly SchemaNode[], logical: LogicalType | null, fieldId: number | null): SchemaNode {
  return { name, repetition, children, physical: null, typeLength: -1, precision: -1, scale: -1, converted: convertedOf(logical), logical, fieldId };
}
/** The Parquet form of an Arrow field. */
export function toParquetNode(f: Field): SchemaNode {
  const repetition: Repetition = f.nullable ? 'OPTIONAL' : 'REQUIRED', t = f.type;
  const id = f.metadata[FIELD_ID_KEY], fieldId = id !== undefined && /^-?\d+$/.test(id) ? Number(id) : null;
  const leaf = (physical: PhysicalType, logical: LogicalType | null = null, typeLength = -1, converted?: ConvertedType): SchemaNode => ({
    name: f.name, repetition, children: null, physical, typeLength, logical, fieldId, converted: converted ?? convertedOf(logical),
    precision: logical?.kind === 'Decimal' ? logical.precision : -1, scale: logical?.kind === 'Decimal' ? logical.scale : -1,
  });
  const time = (unit: TimeUnit): TimeUnitName => (unit === 'Nanosecond' ? 'NANOS' : unit === 'Microsecond' ? 'MICROS' : 'MILLIS');
  switch (t.kind) {
    case 'Null': return { ...leaf('INT32', { kind: 'Unknown' }), repetition: 'OPTIONAL' };
    case 'Boolean': return leaf('BOOLEAN');
    case 'Int8': case 'Int16': case 'UInt8': case 'UInt16': case 'UInt32': return leaf('INT32', { kind: 'Integer', bitWidth: Number(/\d+/.exec(t.kind)![0]), signed: t.kind[0] === 'I' });
    case 'Int32': return leaf('INT32');
    case 'Int64': return leaf('INT64');
    case 'UInt64': return leaf('INT64', { kind: 'Integer', bitWidth: 64, signed: false });
    case 'Float16': return leaf('FIXED_LEN_BYTE_ARRAY', { kind: 'Float16' }, 2);
    case 'Float32': return leaf('FLOAT');
    case 'Float64': return leaf('DOUBLE');
    case 'Timestamp': return t.unit === 'Second' ? leaf('INT64') : leaf('INT64', { kind: 'Timestamp', utc: t.tz !== null && t.tz !== '', unit: time(t.unit) });
    case 'Date32': return leaf('INT32', { kind: 'Date' });
    case 'Date64': case 'Duration': return leaf('INT64');
    case 'Time32': return t.unit === 'Second' ? leaf('INT32') : leaf('INT32', { kind: 'Time', utc: 'adjusted_to_utc' in f.metadata, unit: 'MILLIS' });
    case 'Time64': return leaf('INT64', { kind: 'Time', utc: 'adjusted_to_utc' in f.metadata, unit: time(t.unit) });
    case 'Interval': return leaf('FIXED_LEN_BYTE_ARRAY', null, 12, 'INTERVAL');
    case 'Binary': case 'LargeBinary': case 'BinaryView': return leaf('BYTE_ARRAY');
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': return leaf('BYTE_ARRAY', { kind: 'String' });
    case 'FixedSizeBinary': return leaf('FIXED_LEN_BYTE_ARRAY', null, t.size);
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': {
      const l: LogicalType = { kind: 'Decimal', scale: t.scale, precision: t.precision };
      return t.precision <= 9 ? leaf('INT32', l) : t.precision <= 18 ? leaf('INT64', l) : leaf('FIXED_LEN_BYTE_ARRAY', l, decimalBytes(t.precision));
    }
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': case 'FixedSizeList':
      return group(f.name, repetition, [group('list', 'REPEATED', [toParquetNode(t.item)], null, null)], { kind: 'List' }, fieldId);
    case 'Struct':
      if (t.fields.length === 0) throw arrowSchemaErr('Parquet does not support writing empty structs');
      return group(f.name, repetition, t.fields.map(toParquetNode), null, fieldId);
    case 'Map': {
      const [k, v] = (t.entries.type as StructType).fields;
      return group(f.name, repetition, [group(t.entries.name, 'REPEATED', [toParquetNode(k!.withNullable(false)), toParquetNode(v!)], null, null)], { kind: 'Map' }, fieldId);
    }
    case 'Dictionary': return toParquetNode(f.withType(t.value));
    case 'RunEndEncoded': return toParquetNode(new Field(f.name, t.values.type, f.nullable || t.values.nullable, f.metadata));
    case 'Union': throw nyiErr('See ARROW-8817.');
  }
}
/** The Parquet schema that columns of an Arrow schema are written with. */
export function toParquetSchema(s: Schema, name = 'arrow_schema'): SchemaNode { return group(name, 'REQUIRED', s.fields.map(toParquetNode), null, null); }

/** The schema to embed: run-end encoded and nested dictionary types are not read back as such, so they are written as plain. */
export function embeddableSchema(s: Schema): Schema {
  const norm = (t: DT): DT => {
    switch (t.kind) {
      case 'RunEndEncoded': return norm(t.values.type);
      case 'Dictionary': return t.value.kind === 'Dictionary' || t.value.kind === 'RunEndEncoded' ? norm(valueType(t)) : t;
      case 'Struct': return DataType.Struct(t.fields.map(field));
      case 'List': case 'LargeList': case 'ListView': case 'LargeListView': return { kind: t.kind, item: field(t.item) };
      case 'FixedSizeList': return DataType.FixedSizeList(field(t.item), t.size);
      case 'Map': return { ...t, entries: field(t.entries) };
      default: return t;
    }
  };
  const field = (f: Field): Field => { const t = norm(f.type); return f.type.kind === 'RunEndEncoded' && f.type.values.nullable ? new Field(f.name, t, true, f.metadata) : f.withType(t); };
  return new Schema(s.fields.map(field), s.metadata);
}
