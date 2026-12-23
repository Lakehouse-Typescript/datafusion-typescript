/* Ported from Apache Arrow parquet-rs (Apache-2.0). The file format's own structures: footer, page headers and page indexes. */
import { DataFusionError } from '../../util/errors.ts';
import { ThriftReader, ThriftWriter, TType } from '../../util/thrift.ts';
import type { FileDecryptor } from './crypto.ts';

export const parquetErr = (m: string): DataFusionError => new DataFusionError('PARQUET', `Parquet error: ${m}`);
export const eofErr = (m: string): DataFusionError => new DataFusionError('PARQUET', `EOF: ${m}`);
export const nyiErr = (m: string): DataFusionError => new DataFusionError('PARQUET', `NYI: ${m}`);
export const arrowSchemaErr = (m: string): DataFusionError => new DataFusionError('PARQUET', `Arrow: ${m}`);

const PHYSICAL = ['BOOLEAN', 'INT32', 'INT64', 'INT96', 'FLOAT', 'DOUBLE', 'BYTE_ARRAY', 'FIXED_LEN_BYTE_ARRAY'] as const;
/** How Parquet stores single values. */
export type PhysicalType = (typeof PHYSICAL)[number];
const CONVERTED = ['UTF8', 'MAP', 'MAP_KEY_VALUE', 'LIST', 'ENUM', 'DECIMAL', 'DATE', 'TIME_MILLIS', 'TIME_MICROS', 'TIMESTAMP_MILLIS', 'TIMESTAMP_MICROS',
  'UINT_8', 'UINT_16', 'UINT_32', 'UINT_64', 'INT_8', 'INT_16', 'INT_32', 'INT_64', 'JSON', 'BSON', 'INTERVAL'] as const;
export type ConvertedType = (typeof CONVERTED)[number] | 'NONE';
const REPETITION = ['REQUIRED', 'OPTIONAL', 'REPEATED'] as const;
export type Repetition = (typeof REPETITION)[number];
const ENCODING = ['PLAIN', 'GROUP_VAR_INT', 'PLAIN_DICTIONARY', 'RLE', 'BIT_PACKED', 'DELTA_BINARY_PACKED', 'DELTA_LENGTH_BYTE_ARRAY', 'DELTA_BYTE_ARRAY',
  'RLE_DICTIONARY', 'BYTE_STREAM_SPLIT', 'ALP'] as const;
/** How the values of a page are written. */
export type Encoding = (typeof ENCODING)[number];
export const ENCODING_ORDER: readonly Encoding[] = ENCODING;
const CODEC = ['UNCOMPRESSED', 'SNAPPY', 'GZIP', 'LZO', 'BROTLI', 'LZ4', 'ZSTD', 'LZ4_RAW'] as const;
/** How the pages of a column chunk are compressed. */
export type Codec = (typeof CODEC)[number];
const PAGE_TYPE = ['DATA_PAGE', 'INDEX_PAGE', 'DICTIONARY_PAGE', 'DATA_PAGE_V2'] as const;
export type PageType = (typeof PAGE_TYPE)[number];
const BOUNDARY = ['UNORDERED', 'ASCENDING', 'DESCENDING'] as const;
export type BoundaryOrder = (typeof BOUNDARY)[number];
const EDGES = ['SPHERICAL', 'VINCENTY', 'THOMAS', 'ANDOYER', 'KARNEY'] as const;

export type TimeUnitName = 'MILLIS' | 'MICROS' | 'NANOS';
/** What the stored values of a column mean. */
export type LogicalType =
  | { readonly kind: 'String' | 'Map' | 'List' | 'Enum' | 'Date' | 'Unknown' | 'Json' | 'Bson' | 'Uuid' | 'Float16' | 'Variant' | 'File' | 'Unrecognized' }
  | { readonly kind: 'Decimal'; readonly scale: number; readonly precision: number }
  | { readonly kind: 'Time' | 'Timestamp'; readonly utc: boolean; readonly unit: TimeUnitName }
  | { readonly kind: 'Integer'; readonly bitWidth: number; readonly signed: boolean }
  | { readonly kind: 'Geometry'; readonly crs: string | null }
  | { readonly kind: 'Geography'; readonly crs: string | null; readonly algorithm: string | null };

/** One element of the Parquet schema. `children` is null for a column that holds values. */
export interface SchemaNode {
  readonly name: string;
  readonly repetition: Repetition;
  readonly children: readonly SchemaNode[] | null;
  readonly physical: PhysicalType | null;
  /** Bytes per value of a FIXED_LEN_BYTE_ARRAY, otherwise -1. */
  readonly typeLength: number;
  readonly precision: number;
  readonly scale: number;
  readonly converted: ConvertedType;
  readonly logical: LogicalType | null;
  readonly fieldId: number | null;
}
export type SortOrder = 'SIGNED' | 'UNSIGNED' | 'UNDEFINED' | 'TOTAL_ORDER' | 'INT96_TIMESTAMP';
/** A column that holds values, with its largest definition and repetition level. */
export interface LeafColumn {
  readonly index: number;
  readonly path: readonly string[];
  readonly node: SchemaNode;
  readonly physical: PhysicalType;
  readonly maxDef: number;
  readonly maxRep: number;
}
/** How a column's min and max compare: `TYPE_DEFINED` follows the logical type, `UNKNOWN` was written by a newer format version. */
export type ColumnOrder = 'TYPE_DEFINED' | 'IEEE_754_TOTAL_ORDER' | 'INT96_TIMESTAMP' | 'UNKNOWN';

/** Statistics as stored: min and max are PLAIN-encoded values without a length prefix. */
export interface RawStatistics {
  readonly min: Uint8Array | null;
  readonly max: Uint8Array | null;
  readonly minExact: boolean;
  readonly maxExact: boolean;
  readonly nullCount: number | null;
  readonly distinctCount: number | null;
  readonly nanCount: number | null;
  /** Min and max come from the deprecated fields, whose sort order is unreliable for strings. */
  readonly deprecated: boolean;
}
export type EncryptionAlgorithm = 'AES_GCM_V1' | 'AES_GCM_CTR_V1';
/** How a file is encrypted. Its parts are bound to a prefix, which may be stored in the file, and to a value of its own. */
export interface FileCrypto {
  readonly algorithm: EncryptionAlgorithm;
  readonly aadPrefix: Uint8Array | null;
  readonly aadUnique: Uint8Array | null;
  /** The reader must know the prefix, because it is not stored. */
  readonly needsPrefix: boolean | null;
}
/** The key a column chunk is encrypted with: that of the column with this path, or without a path that of the footer. */
export interface ColumnKey { readonly path: readonly string[] | null; readonly metadata: Uint8Array | null }
export interface PageEncodingStats { readonly pageType: PageType; readonly encoding: Encoding; readonly count: number }
/** What the footer says about one column of one row group. */
export interface ColumnChunkMeta {
  readonly filePath: string | null;
  readonly codec: Codec;
  readonly encodings: readonly Encoding[];
  readonly numValues: number;
  readonly uncompressedSize: number;
  readonly compressedSize: number;
  readonly dataPageOffset: number;
  readonly dictionaryPageOffset: number | null;
  readonly statistics: RawStatistics | null;
  readonly encodingStats: readonly PageEncodingStats[];
  readonly bloomFilterOffset: number | null;
  readonly bloomFilterLength: number | null;
  readonly unencodedBytes: number | null;
  readonly repHistogram: readonly number[] | null;
  readonly defHistogram: readonly number[] | null;
  readonly keyValue: readonly KeyValue[];
  readonly offsetIndexOffset: number | null;
  readonly offsetIndexLength: number | null;
  readonly columnIndexOffset: number | null;
  readonly columnIndexLength: number | null;
  /** Null when the chunk is not encrypted. */
  readonly crypto: ColumnKey | null;
  /** The metadata in encrypted form, if it could not be read. The fields above say nothing then, or not all. */
  readonly sealed: Uint8Array | null;
}
export interface SortingColumn { readonly column: number; readonly descending: boolean; readonly nullsFirst: boolean }
/** What the footer says about one row group. */
export interface RowGroupMeta {
  readonly columns: readonly ColumnChunkMeta[];
  readonly totalByteSize: number;
  readonly numRows: number;
  readonly sortingColumns: readonly SortingColumn[] | null;
  readonly fileOffset: number | null;
  readonly ordinal: number | null;
}
export type KeyValue = readonly [key: string, value: string | null];
/** The footer of a Parquet file. */
export interface FileMeta {
  readonly version: number;
  readonly schema: SchemaNode;
  readonly leaves: readonly LeafColumn[];
  readonly numRows: number;
  readonly rowGroups: readonly RowGroupMeta[];
  readonly keyValue: readonly KeyValue[];
  readonly createdBy: string | null;
  /** Null when the file does not say how its statistics compare. */
  readonly columnOrders: readonly ColumnOrder[] | null;
  /** For a readable footer of a file with encrypted columns: how they are encrypted, and the metadata of the key that signs the footer. */
  readonly crypto: FileCrypto | null;
  readonly signingKey: Uint8Array | null;
  /** Opens the encrypted parts of the file. Null if there are none, or no keys were given. */
  readonly decryptor: FileDecryptor | null;
}

function named<T>(names: readonly T[], v: number, what: string): T {
  const n = names[v];
  if (n === undefined) throw parquetErr(`Unexpected ${what} ${v}`);
  return n;
}
function need<T>(v: T | null | undefined, field: string): T {
  if (v === null || v === undefined) throw parquetErr(`Required field ${field} is missing`);
  return v;
}
/** Reads an i64 that is a size, count or offset. */
function count(r: ThriftReader, field: string): number {
  const v = r.int();
  if (v < 0 || v > Number.MAX_SAFE_INTEGER) throw parquetErr(`Invalid ${field} ${v}`);
  return v;
}

// ---- schema ----

const LOGICAL_BY_ID: Record<number, LogicalType['kind']> = {
  1: 'String', 2: 'Map', 3: 'List', 4: 'Enum', 5: 'Decimal', 6: 'Date', 7: 'Time', 8: 'Timestamp', 10: 'Integer', 11: 'Unknown', 12: 'Json', 13: 'Bson', 14: 'Uuid',
  15: 'Float16', 16: 'Variant', 17: 'Geometry', 18: 'Geography', 19: 'File',
};
const LOGICAL_ID = Object.fromEntries(Object.entries(LOGICAL_BY_ID).map(([id, k]) => [k, Number(id)]));

function readLogical(r: ThriftReader): LogicalType {
  let out: LogicalType | null = null, id = 0;
  while ((id = r.field(id)) >= 0) {
    if (r.type !== TType.Struct) { r.skip(); continue; }
    const kind = LOGICAL_BY_ID[id];
    let f = 0;
    if (kind === 'Decimal') {
      let scale: number | null = null, precision: number | null = null;
      while ((f = r.field(f)) >= 0) { if (f === 1) scale = r.int(); else if (f === 2) precision = r.int(); else r.skip(); }
      out = { kind, scale: need(scale, 'scale'), precision: need(precision, 'precision') };
    } else if (kind === 'Time' || kind === 'Timestamp') {
      let utc = false, unit: TimeUnitName | null = null;
      while ((f = r.field(f)) >= 0) {
        if (f === 1) utc = r.bool();
        else if (f === 2 && r.type === TType.Struct) { let u = 0; while ((u = r.field(u)) >= 0) { unit = u === 1 ? 'MILLIS' : u === 2 ? 'MICROS' : u === 3 ? 'NANOS' : null; r.skip(); } } else r.skip();
      }
      out = { kind, utc, unit: need(unit, 'unit') };
    } else if (kind === 'Integer') {
      let bitWidth: number | null = null, signed = false;
      while ((f = r.field(f)) >= 0) { if (f === 1) bitWidth = r.i8(); else if (f === 2) signed = r.bool(); else r.skip(); }
      out = { kind, bitWidth: need(bitWidth, 'bit_width'), signed };
    } else if (kind === 'Geometry' || kind === 'Geography') {
      let crs: string | null = null, algorithm: string | null = null;
      while ((f = r.field(f)) >= 0) { if (f === 1) crs = r.string(); else if (f === 2) { const a = r.int(); algorithm = EDGES[a] ?? `_Unknown(${a})`; } else r.skip(); }
      out = kind === 'Geometry' ? { kind, crs } : { kind, crs, algorithm };
    } else { out = { kind: (kind ?? 'Unrecognized') as 'String' }; r.skip(); }
  }
  if (out === null) throw parquetErr('Received empty union from remote LogicalType');
  return out;
}
function writeLogical(w: ThriftWriter, l: LogicalType): void {
  const id = LOGICAL_ID[l.kind];
  if (id === undefined) throw parquetErr(`Cannot write logical type ${l.kind}`);
  w.struct(id, () => {
    switch (l.kind) {
      case 'Decimal': w.i32(1, l.scale); w.i32(2, l.precision); break;
      case 'Time': case 'Timestamp': w.bool(1, l.utc); w.struct(2, () => w.struct(l.unit === 'MILLIS' ? 1 : l.unit === 'MICROS' ? 2 : 3, () => {})); break;
      case 'Integer': w.i8(1, l.bitWidth); w.bool(2, l.signed); break;
      case 'Geometry': w.string(1, l.crs); break;
      case 'Geography': w.string(1, l.crs); if (l.algorithm !== null) w.i32(2, EDGES.indexOf(l.algorithm as 'KARNEY')); break;
      default:
    }
  });
}
/** The converted type older readers understand for a logical type. */
export function convertedOf(l: LogicalType | null): ConvertedType {
  switch (l?.kind) {
    case 'String': return 'UTF8';
    case 'Map': return 'MAP';
    case 'List': return 'LIST';
    case 'Enum': return 'ENUM';
    case 'Decimal': return 'DECIMAL';
    case 'Date': return 'DATE';
    case 'Json': return 'JSON';
    case 'Bson': return 'BSON';
    case 'Time': return l.unit === 'MILLIS' ? 'TIME_MILLIS' : l.unit === 'MICROS' ? 'TIME_MICROS' : 'NONE';
    case 'Timestamp': return l.unit === 'MILLIS' ? 'TIMESTAMP_MILLIS' : l.unit === 'MICROS' ? 'TIMESTAMP_MICROS' : 'NONE';
    case 'Integer': return `${l.signed ? 'INT' : 'UINT'}_${l.bitWidth}` as ConvertedType;
    default: return 'NONE';
  }
}

interface SchemaElement {
  physical: PhysicalType | null; typeLength: number; repetition: Repetition | null; name: string; numChildren: number; converted: ConvertedType;
  scale: number; precision: number; fieldId: number | null; logical: LogicalType | null;
}
function readSchemaElement(r: ThriftReader): SchemaElement {
  const e: SchemaElement = { physical: null, typeLength: -1, repetition: null, name: '', numChildren: 0, converted: 'NONE', scale: -1, precision: -1, fieldId: null, logical: null };
  let id = 0, hasName = false;
  while ((id = r.field(id)) >= 0) {
    switch (id) {
      case 1: e.physical = named(PHYSICAL, r.int(), 'Type'); break;
      case 2: e.typeLength = r.int(); break;
      case 3: e.repetition = named(REPETITION, r.int(), 'FieldRepetitionType'); break;
      case 4: e.name = r.string(); hasName = true; break;
      case 5: e.numChildren = r.int(); break;
      case 6: e.converted = named(CONVERTED, r.int(), 'ConvertedType'); break;
      case 7: e.scale = r.int(); break;
      case 8: e.precision = r.int(); break;
      case 9: e.fieldId = r.int(); break;
      case 10: e.logical = readLogical(r); break;
      default: r.skip();
    }
  }
  if (!hasName) throw parquetErr('Required field name is missing');
  return e;
}

const MAX_LEVEL = 200;
function buildSchema(elements: readonly SchemaElement[]): SchemaNode {
  let next = 0;
  const build = (depth: number): SchemaNode => {
    if (depth > MAX_LEVEL) throw parquetErr(`Schemas nested more than ${MAX_LEVEL} levels deep are not supported`);
    const e = elements[next++];
    if (e === undefined) throw parquetErr(`Index out of bound, index = ${next - 1}, len = ${elements.length}`);
    const root = depth === 0;
    if (!root && e.repetition === null) throw parquetErr(e.physical !== null ? 'Repetition level must be defined for a primitive type' : 'Repetition level must be defined for non-root types');
    let children: SchemaNode[] | null = null;
    if (root || e.numChildren !== 0 || e.physical === null) {
      if (e.numChildren < 0 || e.numChildren > elements.length - next) throw parquetErr(`Schema element '${e.name}' has an invalid number of children: ${e.numChildren}`);
      children = [];
      for (let i = 0; i < e.numChildren; i++) children.push(build(depth + 1));
    }
    const node: SchemaNode = {
      name: e.name, repetition: root ? 'REQUIRED' : e.repetition!, children, physical: children === null ? e.physical : null, typeLength: e.typeLength,
      precision: e.precision, scale: e.scale, converted: e.converted === 'NONE' ? convertedOf(e.logical) : e.converted, logical: e.logical, fieldId: e.fieldId,
    };
    if (children === null) checkPrimitive(node);
    return node;
  };
  const root = build(0);
  if (next !== elements.length) throw parquetErr(`Expected ${next} schema elements but found ${elements.length}`);
  return root;
}
/** Checks that a column's annotations fit its physical type. */
function checkPrimitive(n: SchemaNode): void {
  const p = n.physical, l = n.logical, bad = (): never => { throw parquetErr(`Cannot annotate ${l?.kind ?? n.converted} from ${p} for field '${n.name}'`); };
  const kind = l?.kind;
  if (p === 'FIXED_LEN_BYTE_ARRAY' && n.typeLength < 0) throw parquetErr(`Invalid FIXED_LEN_BYTE_ARRAY length: ${n.typeLength} for field '${n.name}'`);
  if (kind === 'Map' || kind === 'List' || kind === 'File') throw parquetErr(`${kind} cannot be applied to a primitive type for field '${n.name}'`);
  if (kind === 'Uuid' && (p !== 'FIXED_LEN_BYTE_ARRAY' || n.typeLength !== 16)) throw parquetErr(`UUID cannot annotate field '${n.name}' because it is not a FIXED_LEN_BYTE_ARRAY(16) field`);
  if (kind === 'Float16' && (p !== 'FIXED_LEN_BYTE_ARRAY' || n.typeLength !== 2)) throw parquetErr(`FLOAT16 cannot annotate field '${n.name}' because it is not a FIXED_LEN_BYTE_ARRAY(2) field`);
  switch (kind === 'Unknown' ? 'NONE' : n.converted) {
    case 'UTF8': case 'JSON': case 'BSON': case 'ENUM': if (p !== 'BYTE_ARRAY') bad(); break;
    case 'DATE': case 'TIME_MILLIS': case 'UINT_8': case 'UINT_16': case 'UINT_32': case 'INT_8': case 'INT_16': case 'INT_32': if (p !== 'INT32') bad(); break;
    case 'TIME_MICROS': case 'TIMESTAMP_MILLIS': case 'TIMESTAMP_MICROS': case 'UINT_64': case 'INT_64': if (p !== 'INT64') bad(); break;
    case 'INTERVAL': if (p !== 'FIXED_LEN_BYTE_ARRAY' || n.typeLength !== 12) throw parquetErr(`INTERVAL cannot annotate field '${n.name}' because it is not a FIXED_LEN_BYTE_ARRAY(12) field`); break;
    case 'MAP': case 'MAP_KEY_VALUE': case 'LIST': throw parquetErr(`${n.converted} cannot be applied to primitive field '${n.name}'`);
    case 'DECIMAL': {
      const { precision, scale } = l?.kind === 'Decimal' ? l : n;
      if (precision < 1) throw parquetErr(`Invalid DECIMAL precision: ${precision}`);
      if (scale < 0) throw parquetErr(`Invalid DECIMAL scale: ${scale}`);
      if (scale > precision) throw parquetErr(`Invalid DECIMAL: scale (${scale}) cannot be greater than precision (${precision})`);
      const max = p === 'INT32' ? 9 : p === 'INT64' ? 18 : p === 'FIXED_LEN_BYTE_ARRAY' ? Math.floor(Math.log10(2) * (8 * n.typeLength - 1)) : p === 'BYTE_ARRAY' ? 76 : -1;
      if (max < 0) throw parquetErr('DECIMAL can only annotate INT32, INT64, BYTE_ARRAY and FIXED');
      if (precision > max) throw parquetErr(`Cannot represent ${p}${p === 'FIXED_LEN_BYTE_ARRAY' ? ` as DECIMAL with length ${n.typeLength} and` : ' as DECIMAL with'} precision ${precision}`);
      break;
    }
    default:
  }
  if (kind === 'Time' && l?.kind === 'Time' && p !== (l.unit === 'MILLIS' ? 'INT32' : 'INT64')) bad();
  if (kind === 'Timestamp' && p !== 'INT64') bad();
  if ((kind === 'Geometry' || kind === 'Geography') && p !== 'BYTE_ARRAY') bad();
}

export function leavesOf(root: SchemaNode): LeafColumn[] {
  const out: LeafColumn[] = [];
  const walk = (n: SchemaNode, path: string[], def: number, rep: number): void => {
    if (n.children === null) { out.push({ index: out.length, path, node: n, physical: n.physical!, maxDef: def, maxRep: rep }); return; }
    for (const c of n.children) walk(c, [...path, c.name], def + (c.repetition === 'REQUIRED' ? 0 : 1), rep + (c.repetition === 'REPEATED' ? 1 : 0));
  };
  walk(root, [], 0, 0);
  return out;
}
/** How values of a column compare. `typeDefined` is false when the writer follows the newer total orders for floats and INT96. */
export function sortOrderOf(n: SchemaNode, typeDefined: boolean): SortOrder {
  switch (n.logical?.kind) {
    case 'String': case 'Enum': case 'Json': case 'Bson': case 'Uuid': return 'UNSIGNED';
    case 'Integer': return n.logical.signed ? 'SIGNED' : 'UNSIGNED';
    case 'Decimal': case 'Date': case 'Time': case 'Timestamp': return 'SIGNED';
    case 'Float16': return typeDefined ? 'SIGNED' : 'TOTAL_ORDER';
    case undefined: break;
    default: return 'UNDEFINED';
  }
  switch (n.converted) {
    case 'UTF8': case 'JSON': case 'BSON': case 'ENUM': case 'UINT_8': case 'UINT_16': case 'UINT_32': case 'UINT_64': return 'UNSIGNED';
    case 'INTERVAL': case 'LIST': case 'MAP': case 'MAP_KEY_VALUE': return 'UNDEFINED';
    case 'NONE': break;
    default: return 'SIGNED';
  }
  switch (n.physical) {
    case 'BOOLEAN': case 'BYTE_ARRAY': case 'FIXED_LEN_BYTE_ARRAY': return 'UNSIGNED';
    case 'INT96': return typeDefined ? 'UNDEFINED' : 'INT96_TIMESTAMP';
    case 'FLOAT': case 'DOUBLE': return typeDefined ? 'SIGNED' : 'TOTAL_ORDER';
    default: return 'SIGNED';
  }
}

function writeSchema(w: ThriftWriter, id: number, root: SchemaNode): void {
  const all: [SchemaNode, boolean][] = [];
  const walk = (n: SchemaNode, isRoot: boolean): void => { all.push([n, isRoot]); if (n.children !== null) for (const c of n.children) walk(c, false); };
  walk(root, true);
  w.list(id, TType.Struct, all.length);
  for (const [n, isRoot] of all) {
    w.element(() => {
      if (n.children === null) {
        w.i32(1, PHYSICAL.indexOf(n.physical!));
        if (n.typeLength >= 0) w.i32(2, n.typeLength);
      }
      if (!isRoot) w.i32(3, REPETITION.indexOf(n.repetition));
      w.string(4, n.name);
      if (n.children !== null) w.i32(5, n.children.length);
      if (n.converted !== 'NONE') w.i32(6, CONVERTED.indexOf(n.converted));
      if (n.children === null && n.converted === 'DECIMAL') { w.i32(7, n.scale); w.i32(8, n.precision); }
      w.i32(9, n.fieldId);
      const l = n.logical;
      if (l !== null) w.struct(10, () => writeLogical(w, l));
    });
  }
}

// ---- statistics, column chunks and the footer ----

function readStatistics(r: ThriftReader): RawStatistics {
  let oldMax: Uint8Array | null = null, oldMin: Uint8Array | null = null, max: Uint8Array | null = null, min: Uint8Array | null = null;
  let nullCount: number | null = null, distinctCount: number | null = null, nanCount: number | null = null, maxExact = false, minExact = false, id = 0;
  while ((id = r.field(id)) >= 0) {
    switch (id) {
      case 1: oldMax = r.binary(); break;
      case 2: oldMin = r.binary(); break;
      case 3: nullCount = count(r, 'null_count'); break;
      case 4: distinctCount = r.int(); if (distinctCount < 0) distinctCount = null; break;
      case 5: max = r.binary(); break;
      case 6: min = r.binary(); break;
      case 7: maxExact = r.bool(); break;
      case 8: minExact = r.bool(); break;
      case 9: nanCount = count(r, 'nan_count'); break;
      default: r.skip();
    }
  }
  const deprecated = max === null && min === null;
  return { min: deprecated ? oldMin : min, max: deprecated ? oldMax : max, minExact, maxExact, nullCount, distinctCount, nanCount, deprecated };
}
/** Writes statistics. `signed` also fills the deprecated fields, which older readers compare as signed values. */
export function writeStatistics(w: ThriftWriter, id: number, s: RawStatistics, signed: boolean): void {
  w.struct(id, () => {
    if (signed) { w.binary(1, s.max); w.binary(2, s.min); }
    w.i64(3, s.nullCount);
    w.i64(4, s.distinctCount);
    w.binary(5, s.max);
    w.binary(6, s.min);
    w.bool(7, s.maxExact);
    w.bool(8, s.minExact);
    w.i64(9, s.nanCount);
  });
}
function readKeyValue(r: ThriftReader): KeyValue {
  let key: string | null = null, value: string | null = null, id = 0;
  while ((id = r.field(id)) >= 0) { if (id === 1) key = r.string(); else if (id === 2) value = r.string(); else r.skip(); }
  return [need(key, 'key'), value];
}
function writeKeyValues(w: ThriftWriter, id: number, kvs: readonly KeyValue[]): void {
  w.list(id, TType.Struct, kvs.length);
  for (const [k, v] of kvs) w.element(() => { w.string(1, k); w.string(2, v); });
}
const readEncoding = (r: ThriftReader): Encoding => named(ENCODING, r.int(), 'Encoding');

function readEncodingStats(r: ThriftReader): PageEncodingStats {
  let pageType: PageType | null = null, encoding: Encoding | null = null, n = 0, id = 0;
  while ((id = r.field(id)) >= 0) { if (id === 1) pageType = named(PAGE_TYPE, r.int(), 'PageType'); else if (id === 2) encoding = readEncoding(r); else if (id === 3) n = r.int(); else r.skip(); }
  return { pageType: need(pageType, 'page_type'), encoding: need(encoding, 'encoding'), count: n };
}

type Mutable<T> = { -readonly [K in keyof T]: T[K] };
function readColumnFields(r: ThriftReader, c: Mutable<ColumnChunkMeta>): number {
  let seen = 0, f = 0;
  while ((f = r.field(f)) >= 0) {
    if (f < 32) seen |= 1 << f;
    switch (f) {
      case 1: r.int(); break;
      case 2: { const e = new Set<Encoding>(), n = r.list(); for (let i = 0; i < n; i++) e.add(readEncoding(r)); c.encodings = [...e]; break; }
      case 4: c.codec = named(CODEC, r.int(), 'CompressionCodec'); break;
      case 5: c.numValues = count(r, 'num_values'); break;
      case 6: c.uncompressedSize = count(r, 'total_uncompressed_size'); break;
      case 7: c.compressedSize = count(r, 'total_compressed_size'); break;
      case 8: c.keyValue = r.structList(readKeyValue); break;
      case 9: c.dataPageOffset = count(r, 'data_page_offset'); break;
      case 11: { const o = r.int(); c.dictionaryPageOffset = o; break; }
      case 12: c.statistics = readStatistics(r); break;
      case 13: c.encodingStats = r.structList(readEncodingStats); break;
      case 14: c.bloomFilterOffset = r.int(); break;
      // Dremio used this id for something else before the format did.
      case 15: if (r.type === TType.I32) c.bloomFilterLength = r.int(); else r.skip(); break;
      case 16: {
        let s = 0;
        while ((s = r.field(s)) >= 0) { if (s === 1) c.unencodedBytes = r.int(); else if (s === 2) c.repHistogram = r.intList(); else if (s === 3) c.defHistogram = r.intList(); else r.skip(); }
        break;
      }
      default: r.skip();
    }
  }
  return seen;
}
const REQUIRED = [[2, 'encodings'], [4, 'codec'], [5, 'num_values'], [6, 'total_uncompressed_size'], [7, 'total_compressed_size'], [9, 'data_page_offset']] as const;
function checkColumnFields(seen: number): void { for (const [bit, name] of REQUIRED) if ((seen & (1 << bit)) === 0) throw parquetErr(`Required field ${name} is missing`); }
/** Reads the metadata of a column chunk that stands by itself. `c` has the rest of what is known about the chunk. */
export function readColumnMeta(buf: Uint8Array, c: ColumnChunkMeta): ColumnChunkMeta { const out = { ...c }; checkColumnFields(readColumnFields(new ThriftReader(buf), out)); return out; }
function readColumnKey(r: ThriftReader): ColumnKey {
  let key: ColumnKey | null = null, id = 0;
  while ((id = r.field(id)) >= 0) {
    let path: string[] | null = null, metadata: Uint8Array | null = null, f = 0;
    while ((f = r.field(f)) >= 0) { if (id === 2 && f === 1) { const n = r.list(); path = []; for (let i = 0; i < n; i++) path.push(r.string()); } else if (id === 2 && f === 2) metadata = r.binary(); else r.skip(); }
    key = { path: id === 2 ? need(path, 'path_in_schema') : null, metadata };
  }
  return need(key, 'crypto_metadata');
}
function readColumnChunk(r: ThriftReader): ColumnChunkMeta {
  const c: Mutable<ColumnChunkMeta> = {
    filePath: null, codec: 'UNCOMPRESSED', encodings: [], numValues: 0, uncompressedSize: 0, compressedSize: 0, dataPageOffset: 0, dictionaryPageOffset: null, statistics: null,
    encodingStats: [], bloomFilterOffset: null, bloomFilterLength: null, unencodedBytes: null, repHistogram: null, defHistogram: null, keyValue: [], offsetIndexOffset: null,
    offsetIndexLength: null, columnIndexOffset: null, columnIndexLength: null, crypto: null, sealed: null,
  };
  let id = 0, seen = 0;
  while ((id = r.field(id)) >= 0) {
    switch (id) {
      case 1: c.filePath = r.string(); break;
      case 3: seen = readColumnFields(r, c); break;
      case 4: c.offsetIndexOffset = r.int(); break;
      case 5: c.offsetIndexLength = r.int(); break;
      case 6: c.columnIndexOffset = r.int(); break;
      case 7: c.columnIndexLength = r.int(); break;
      case 8: c.crypto = readColumnKey(r); break;
      case 9: c.sealed = r.binary(); break;
      default: r.skip();
    }
  }
  if (c.sealed === null) checkColumnFields(seen);
  return c;
}
/** Writes the fields of a column's metadata. `stripped` leaves out what tells about the values. */
function writeColumnFields(w: ThriftWriter, c: ColumnChunkMeta, leaf: LeafColumn, stripped: boolean): void {
  w.i32(1, PHYSICAL.indexOf(leaf.physical));
  const enc = c.encodings.map((e) => ENCODING.indexOf(e)).sort((a, b) => a - b);
  w.list(2, TType.I32, enc.length);
  for (const e of enc) w.int(e);
  w.list(3, TType.Binary, leaf.path.length);
  for (const p of leaf.path) w.bytes(Buffer.from(p, 'utf8'));
  w.i32(4, CODEC.indexOf(c.codec));
  w.i64(5, c.numValues);
  w.i64(6, c.uncompressedSize);
  w.i64(7, c.compressedSize);
  if (c.keyValue.length > 0) writeKeyValues(w, 8, c.keyValue);
  w.i64(9, c.dataPageOffset);
  w.i64(11, c.dictionaryPageOffset);
  if (stripped) return;
  if (c.statistics !== null) writeStatistics(w, 12, c.statistics, sortOrderOf(leaf.node, false) === 'SIGNED');
  if (c.encodingStats.length > 0) {
    w.list(13, TType.Struct, c.encodingStats.length);
    for (const s of c.encodingStats) w.element(() => { w.i32(1, PAGE_TYPE.indexOf(s.pageType)); w.i32(2, ENCODING.indexOf(s.encoding)); w.i32(3, s.count); });
  }
  w.i64(14, c.bloomFilterOffset);
  w.i32(15, c.bloomFilterLength);
  if (c.unencodedBytes !== null || c.repHistogram !== null || c.defHistogram !== null) {
    w.struct(16, () => { w.i64(1, c.unencodedBytes); if (c.repHistogram !== null) w.i64List(2, c.repHistogram); if (c.defHistogram !== null) w.i64List(3, c.defHistogram); });
  }
}
export function writeColumnMeta(c: ColumnChunkMeta, leaf: LeafColumn): Uint8Array { const w = new ThriftWriter(); w.element(() => writeColumnFields(w, c, leaf, false)); return w.finish(); }
function writeColumnChunk(w: ThriftWriter, c: ColumnChunkMeta, leaf: LeafColumn, readable: boolean): void {
  const { crypto, sealed } = c;
  w.i64(2, 0);
  if (sealed === null || readable) w.struct(3, () => writeColumnFields(w, c, leaf, sealed !== null));
  w.i64(4, c.offsetIndexOffset);
  w.i32(5, c.offsetIndexLength);
  w.i64(6, c.columnIndexOffset);
  w.i32(7, c.columnIndexLength);
  if (crypto === null) return;
  w.struct(8, () => w.struct(crypto.path === null ? 1 : 2, () => { if (crypto.path !== null) { w.list(1, TType.Binary, crypto.path.length); for (const p of crypto.path) w.bytes(Buffer.from(p, 'utf8')); w.binary(2, crypto.metadata); } }));
  w.binary(9, sealed);
}

function readRowGroup(r: ThriftReader): RowGroupMeta {
  let columns: ColumnChunkMeta[] | null = null, totalByteSize = 0, numRows: number | null = null, sortingColumns: SortingColumn[] | null = null, fileOffset: number | null = null, ordinal: number | null = null, id = 0;
  while ((id = r.field(id)) >= 0) {
    switch (id) {
      case 1: columns = r.structList(readColumnChunk); break;
      case 2: totalByteSize = r.int(); break;
      case 3: numRows = count(r, 'num_rows'); break;
      case 4: sortingColumns = r.structList((x) => {
        let column = 0, descending = false, nullsFirst = false, f = 0;
        while ((f = x.field(f)) >= 0) { if (f === 1) column = x.int(); else if (f === 2) descending = x.bool(); else if (f === 3) nullsFirst = x.bool(); else x.skip(); }
        return { column, descending, nullsFirst };
      }); break;
      case 5: fileOffset = r.int(); break;
      case 7: ordinal = r.int(); break;
      default: r.skip();
    }
  }
  return { columns: need(columns, 'columns'), totalByteSize, numRows: need(numRows, 'num_rows'), sortingColumns, fileOffset, ordinal };
}

function readAlgorithm(r: ThriftReader): FileCrypto {
  let out: FileCrypto | null = null, id = 0;
  while ((id = r.field(id)) >= 0) {
    let aadPrefix: Uint8Array | null = null, aadUnique: Uint8Array | null = null, needsPrefix: boolean | null = null, f = 0;
    if (id > 2) { r.skip(); continue; }
    while ((f = r.field(f)) >= 0) { if (f === 1) aadPrefix = r.binary(); else if (f === 2) aadUnique = r.binary(); else if (f === 3) needsPrefix = r.bool(); else r.skip(); }
    out = { algorithm: id === 1 ? 'AES_GCM_V1' : 'AES_GCM_CTR_V1', aadPrefix, aadUnique, needsPrefix };
  }
  return need(out, 'encryption_algorithm');
}
function writeAlgorithm(w: ThriftWriter, id: number, c: FileCrypto): void { w.struct(id, () => w.struct(c.algorithm === 'AES_GCM_V1' ? 1 : 2, () => { w.binary(1, c.aadPrefix); w.binary(2, c.aadUnique); if (c.needsPrefix !== null) w.bool(3, c.needsPrefix); })); }
/** Reads what stands in front of an encrypted footer. */
export function readFileCrypto(r: ThriftReader): FileCrypto {
  let out: FileCrypto | null = null, id = 0;
  try { while ((id = r.field(id)) >= 0) if (id === 1) out = readAlgorithm(r); else r.skip(); return need(out, 'encryption_algorithm'); }
  catch (e) { throw parquetErr(`Could not parse crypto metadata: ${(e as Error).message}`); }
}
export function writeFileCrypto(c: FileCrypto, keyMetadata: Uint8Array | null): Uint8Array { const w = new ThriftWriter(); w.element(() => { writeAlgorithm(w, 1, c); w.binary(2, keyMetadata); }); return w.finish(); }

export function readFileMeta(buf: Uint8Array): FileMeta {
  const r = new ThriftReader(buf);
  let version: number | null = null, elements: SchemaElement[] | null = null, numRows: number | null = null, rowGroups: RowGroupMeta[] | null = null, keyValue: KeyValue[] = [];
  let createdBy: string | null = null, columnOrders: ColumnOrder[] | null = null, crypto: FileCrypto | null = null, signingKey: Uint8Array | null = null, id = 0;
  while ((id = r.field(id)) >= 0) {
    switch (id) {
      case 1: version = r.int(); break;
      case 2: elements = r.structList(readSchemaElement); break;
      case 3: numRows = count(r, 'num_rows'); break;
      case 4: rowGroups = r.structList(readRowGroup); break;
      case 5: keyValue = r.structList(readKeyValue); break;
      case 6: createdBy = r.string(); break;
      case 7: columnOrders = r.structList((x) => {
        let o: ColumnOrder | null = null, f = 0;
        while ((f = x.field(f)) >= 0) { o = f === 1 ? 'TYPE_DEFINED' : f === 2 ? 'IEEE_754_TOTAL_ORDER' : f === 3 ? 'INT96_TIMESTAMP' : 'UNKNOWN'; x.skip(); }
        return need(o, 'ColumnOrder');
      }); break;
      case 8: crypto = readAlgorithm(r); break;
      case 9: signingKey = r.binary(); break;
      default: r.skip();
    }
  }
  if (elements === null || elements.length === 0) throw parquetErr('Required field schema is missing');
  const schema = buildSchema(elements), leaves = leavesOf(schema);
  const groups = need(rowGroups, 'row_groups');
  for (const g of groups) if (g.columns.length !== leaves.length) throw parquetErr(`Column count mismatch. Schema has ${leaves.length} columns while Row Group has ${g.columns.length}`);
  if (columnOrders !== null && columnOrders.length !== leaves.length) throw parquetErr('Column order length mismatch');
  return { version: need(version, 'version'), schema, leaves, numRows: need(numRows, 'num_rows'), rowGroups: groups, keyValue, createdBy, columnOrders, crypto, signingKey, decryptor: null };
}
export function writeFileMeta(m: FileMeta): Uint8Array {
  const w = new ThriftWriter();
  w.element(() => {
    w.i32(1, m.version);
    writeSchema(w, 2, m.schema);
    w.i64(3, m.numRows);
    w.list(4, TType.Struct, m.rowGroups.length);
    for (const g of m.rowGroups) {
      w.element(() => {
        w.list(1, TType.Struct, g.columns.length);
        g.columns.forEach((c, i) => w.element(() => writeColumnChunk(w, c, m.leaves[i]!, m.crypto !== null)));
        w.i64(2, g.totalByteSize);
        w.i64(3, g.numRows);
        if (g.sortingColumns !== null) {
          w.list(4, TType.Struct, g.sortingColumns.length);
          for (const s of g.sortingColumns) w.element(() => { w.i32(1, s.column); w.bool(2, s.descending); w.bool(3, s.nullsFirst); });
        }
        w.i64(5, g.fileOffset);
        w.i64(6, g.columns.reduce((n, c) => n + c.compressedSize, 0));
        if (g.ordinal !== null && g.ordinal < 32768) w.i16(7, g.ordinal);
      });
    }
    if (m.keyValue.length > 0) writeKeyValues(w, 5, m.keyValue);
    w.string(6, m.createdBy);
    if (m.columnOrders !== null) {
      w.list(7, TType.Struct, m.columnOrders.length);
      for (const o of m.columnOrders) w.element(() => w.struct(o === 'IEEE_754_TOTAL_ORDER' ? 2 : o === 'INT96_TIMESTAMP' ? 3 : 1, () => {}));
    }
    if (m.crypto !== null) writeAlgorithm(w, 8, m.crypto);
    w.binary(9, m.signingKey);
  });
  return w.finish();
}

// ---- pages ----

export interface PageHeader {
  readonly type: PageType;
  readonly uncompressedSize: number;
  readonly compressedSize: number;
  readonly crc: number | null;
  /** Values in the page, nulls included; for a dictionary page, its entries. */
  readonly numValues: number;
  readonly encoding: Encoding;
  readonly defEncoding: Encoding;
  readonly repEncoding: Encoding;
  /** Version 2 only: rows in the page, bytes of levels and whether the values are compressed. */
  readonly numRows: number;
  readonly defBytes: number;
  readonly repBytes: number;
  readonly compressed: boolean;
}
export function readPageHeader(r: ThriftReader): PageHeader {
  let type: PageType | null = null, uncompressedSize: number | null = null, compressedSize: number | null = null, crc: number | null = null, id = 0;
  let numValues = -1, encoding: Encoding | null = null, defEncoding: Encoding = 'RLE', repEncoding: Encoding = 'RLE', numRows = -1, defBytes = 0, repBytes = 0, compressed = true, body = 0;
  while ((id = r.field(id)) >= 0) {
    let f = 0;
    switch (id) {
      case 1: type = named(PAGE_TYPE, r.int(), 'PageType'); break;
      case 2: uncompressedSize = r.int(); break;
      case 3: compressedSize = r.int(); break;
      case 4: crc = r.int() | 0; break;
      case 5:
        body = 5;
        while ((f = r.field(f)) >= 0) { if (f === 1) numValues = r.int(); else if (f === 2) encoding = readEncoding(r); else if (f === 3) defEncoding = readEncoding(r); else if (f === 4) repEncoding = readEncoding(r); else r.skip(); }
        break;
      case 7:
        body = 7;
        while ((f = r.field(f)) >= 0) { if (f === 1) numValues = r.int(); else if (f === 2) encoding = readEncoding(r); else r.skip(); }
        break;
      case 8:
        body = 8;
        while ((f = r.field(f)) >= 0) {
          switch (f) {
            case 1: numValues = r.int(); break;
            case 3: numRows = r.int(); break;
            case 4: encoding = readEncoding(r); break;
            case 5: defBytes = r.int(); break;
            case 6: repBytes = r.int(); break;
            case 7: compressed = r.bool(); break;
            default: r.skip();
          }
        }
        break;
      default: r.skip();
    }
  }
  const t = need(type, 'type_'), u = need(uncompressedSize, 'uncompressed_page_size'), c = need(compressedSize, 'compressed_page_size');
  if (u < 0 || c < 0) throw eofErr('Invalid page header');
  if (t !== 'INDEX_PAGE') {
    if (body !== (t === 'DATA_PAGE' ? 5 : t === 'DICTIONARY_PAGE' ? 7 : 8)) throw parquetErr(t === 'DICTIONARY_PAGE' ? 'Missing dictionary page header' : `Missing ${t === 'DATA_PAGE' ? 'V1' : 'V2'} data page header`);
    if (numValues < 0 || encoding === null) throw parquetErr('Invalid page header');
  }
  if (t === 'DATA_PAGE_V2' && (defBytes < 0 || repBytes < 0 || defBytes + repBytes > u || defBytes + repBytes > c)) {
    throw parquetErr(`DataPage v2 header contains implausible values for definition_levels_byte_length (${defBytes}) and repetition_levels_byte_length (${repBytes}) given DataPage header provides uncompressed_page_size (${u})`);
  }
  return { type: t, uncompressedSize: u, compressedSize: c, crc, numValues, encoding: encoding ?? 'PLAIN', defEncoding, repEncoding, numRows, defBytes, repBytes, compressed };
}
export function writePageHeader(h: PageHeader, stats: ((w: ThriftWriter, id: number) => void) | null, numNulls: number): Uint8Array {
  const w = new ThriftWriter();
  w.element(() => {
    w.i32(1, PAGE_TYPE.indexOf(h.type));
    w.i32(2, h.uncompressedSize);
    w.i32(3, h.compressedSize);
    w.i32(4, h.crc);
    if (h.type === 'DATA_PAGE') w.struct(5, () => { w.i32(1, h.numValues); w.i32(2, ENCODING.indexOf(h.encoding)); w.i32(3, 3); w.i32(4, 3); stats?.(w, 5); });
    else if (h.type === 'DICTIONARY_PAGE') w.struct(7, () => { w.i32(1, h.numValues); w.i32(2, ENCODING.indexOf(h.encoding)); w.bool(3, false); });
    else w.struct(8, () => { w.i32(1, h.numValues); w.i32(2, numNulls); w.i32(3, h.numRows); w.i32(4, ENCODING.indexOf(h.encoding)); w.i32(5, h.defBytes); w.i32(6, h.repBytes); w.bool(7, h.compressed); stats?.(w, 8); });
  });
  return w.finish();
}

/** Min, max and null count of each data page of a column chunk. */
export interface ColumnIndex {
  readonly nullPages: readonly boolean[];
  readonly min: readonly Uint8Array[];
  readonly max: readonly Uint8Array[];
  readonly boundaryOrder: BoundaryOrder;
  readonly nullCounts: readonly number[] | null;
  readonly repHistograms: readonly number[] | null;
  readonly defHistograms: readonly number[] | null;
  readonly nanCounts: readonly number[] | null;
}
export function readColumnIndex(buf: Uint8Array): ColumnIndex {
  const r = new ThriftReader(buf);
  let nullPages: boolean[] | null = null, min: Uint8Array[] | null = null, max: Uint8Array[] | null = null, order: BoundaryOrder = 'UNORDERED', id = 0;
  let nullCounts: number[] | null = null, repHistograms: number[] | null = null, defHistograms: number[] | null = null, nanCounts: number[] | null = null;
  const binaries = (): Uint8Array[] => { const n = r.list(), out: Uint8Array[] = []; for (let i = 0; i < n; i++) out.push(r.binary()); return out; };
  while ((id = r.field(id)) >= 0) {
    switch (id) {
      case 1: { const n = r.list(); nullPages = []; for (let i = 0; i < n; i++) nullPages.push(r.byte() === 1); break; }
      case 2: min = binaries(); break;
      case 3: max = binaries(); break;
      case 4: order = named(BOUNDARY, r.int(), 'BoundaryOrder'); break;
      case 5: nullCounts = r.intList(); break;
      case 6: repHistograms = r.intList(); break;
      case 7: defHistograms = r.intList(); break;
      case 8: nanCounts = r.intList(); break;
      default: r.skip();
    }
  }
  const np = need(nullPages, 'null_pages'), n = np.length, lo = need(min, 'min_values'), hi = need(max, 'max_values');
  if (lo.length !== n || hi.length !== n || (nullCounts !== null && nullCounts.length !== n) || (nanCounts !== null && nanCounts.length !== n)) throw parquetErr('Column index lists have different lengths');
  return { nullPages: np, min: lo, max: hi, boundaryOrder: order, nullCounts, repHistograms, defHistograms, nanCounts };
}
export function writeColumnIndex(x: ColumnIndex): Uint8Array {
  const w = new ThriftWriter();
  w.element(() => {
    w.list(1, TType.False, x.nullPages.length);
    for (const b of x.nullPages) w.byte(b ? 1 : 2);
    w.list(2, TType.Binary, x.min.length);
    for (const b of x.min) w.bytes(b);
    w.list(3, TType.Binary, x.max.length);
    for (const b of x.max) w.bytes(b);
    w.i32(4, BOUNDARY.indexOf(x.boundaryOrder));
    if (x.nullCounts !== null) w.i64List(5, x.nullCounts);
    if (x.repHistograms !== null) w.i64List(6, x.repHistograms);
    if (x.defHistograms !== null) w.i64List(7, x.defHistograms);
    if (x.nanCounts !== null) w.i64List(8, x.nanCounts);
  });
  return w.finish();
}
export interface PageLocation { readonly offset: number; readonly compressedSize: number; readonly firstRow: number }
export interface OffsetIndex { readonly pages: readonly PageLocation[]; readonly unencodedBytes: readonly number[] | null }
export function readOffsetIndex(buf: Uint8Array): OffsetIndex {
  const r = new ThriftReader(buf);
  let pages: PageLocation[] | null = null, unencodedBytes: number[] | null = null, id = 0;
  while ((id = r.field(id)) >= 0) {
    if (id === 1) {
      pages = r.structList((x) => {
        let offset = 0, compressedSize = 0, firstRow = 0, f = 0;
        while ((f = x.field(f)) >= 0) { if (f === 1) offset = count(x, 'offset'); else if (f === 2) compressedSize = count(x, 'compressed_page_size'); else if (f === 3) firstRow = count(x, 'first_row_index'); else x.skip(); }
        return { offset, compressedSize, firstRow };
      });
    } else if (id === 2) unencodedBytes = r.intList();
    else r.skip();
  }
  return { pages: need(pages, 'page_locations'), unencodedBytes };
}
export function writeOffsetIndex(x: OffsetIndex): Uint8Array {
  const w = new ThriftWriter();
  w.element(() => {
    w.list(1, TType.Struct, x.pages.length);
    for (const p of x.pages) w.element(() => { w.i64(1, p.offset); w.i32(2, p.compressedSize); w.i64(3, p.firstRow); });
    if (x.unencodedBytes !== null) w.i64List(2, x.unencodedBytes);
  });
  return w.finish();
}
