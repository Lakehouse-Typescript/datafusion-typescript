/* Ported from Apache Arrow parquet-rs and DataFusion (Apache-2.0). Statistics as engine values, and which of them to trust. */
import type { DataType as DT } from '../../arrow/datatype.ts';
import { valueType } from '../../arrow/datatype.ts';
import { Scalar, Vector, type Raw } from '../../arrow/vector.ts';
import { sortOrderOf, type ColumnIndex, type ColumnOrder, type LeafColumn, type OffsetIndex, type RawStatistics } from './format.ts';
import { decodeValues } from './values.ts';

/** What is known about the values of a column chunk. Null means unknown. */
export interface ColumnStatistics {
  /** No value is smaller. Equal to the smallest value when `minExact`. */
  readonly min: Scalar | null;
  readonly max: Scalar | null;
  readonly minExact: boolean;
  readonly maxExact: boolean;
  readonly nullCount: number | null;
  readonly distinctCount: number | null;
  /** Float columns only. NaNs are not part of `min` and `max`. */
  readonly nanCount: number | null;
}
/** The same per data page, as one vector slot per page. */
export interface PageStatistics {
  /** First row of each page in its row group, plus the number of rows. */
  readonly firstRows: readonly number[];
  readonly min: Vector;
  readonly max: Vector;
  readonly nullCounts: readonly (number | null)[];
}
const WIDTH: Record<string, number> = { BOOLEAN: 1, INT32: 4, INT64: 8, INT96: 12, FLOAT: 4, DOUBLE: 8 };

/** Types for which DataFusion does not look at min and max. */
const UNREAD: ReadonlySet<string> = new Set(['Null', 'Float16', 'Duration']);
/** Decodes one min or max. Null when it is malformed, or not used for the type. NaN counts if the writer says that it has a place in the order: then all values are NaN. */
export function decodeStat(leaf: LeafColumn, type: DT, b: Uint8Array, order: ColumnOrder | undefined): Raw {
  const p = leaf.physical, width = p === 'FIXED_LEN_BYTE_ARRAY' ? leaf.node.typeLength : WIDTH[p];
  if (UNREAD.has(type.kind) || (width !== undefined && b.length !== width)) return null;
  try {
    if (p === 'BOOLEAN') return b[0] !== 0;
    let src = b;
    if (p === 'BYTE_ARRAY') { src = new Uint8Array(b.length + 4); new DataView(src.buffer).setUint32(0, b.length, true); src.set(b, 4); }
    const v = new Vector(type, 1, decodeValues(leaf, type, 'PLAIN', src, 0, 1, 1, true)).get(0);
    return typeof v === 'number' && Number.isNaN(v) && order !== 'IEEE_754_TOTAL_ORDER' ? null : v;
  } catch { return null; }
}
/** Whether the engine's order of values is the one the writer used for min and max. */
export function trusted(leaf: LeafColumn, order: ColumnOrder | undefined, deprecated: boolean): boolean {
  if (order === 'UNKNOWN') return false;
  const o = sortOrderOf(leaf.node, order !== 'IEEE_754_TOTAL_ORDER' && order !== 'INT96_TIMESTAMP');
  if (o === 'UNDEFINED' || leaf.physical === 'INT96') return false;
  // Old writers compared bytes as signed numbers, which is wrong for strings and decimals alike. DataFusion trusts such decimals and loses rows.
  return (leaf.physical !== 'BYTE_ARRAY' && leaf.physical !== 'FIXED_LEN_BYTE_ARRAY') || (order !== undefined && !deprecated);
}
/** Some writers store -1 for a count they do not know. */
const count = (n: number | null | undefined): number | null => (n === null || n === undefined || n < 0 ? null : n);
/** Older files leave open whether a zero stands for -0 or +0, so take the one that includes both. */
function widen(v: Raw, order: ColumnOrder | undefined, min: boolean): [Raw, boolean] { return v === 0 && order !== 'IEEE_754_TOTAL_ORDER' ? [min ? -0 : 0, false] : [v, true]; }

export function columnStatistics(leaf: LeafColumn, arrow: DT, s: RawStatistics | null, order: ColumnOrder | undefined): ColumnStatistics {
  if (s === null) return { min: null, max: null, minExact: false, maxExact: false, nullCount: null, distinctCount: null, nanCount: null };
  const type = valueType(arrow), ok = trusted(leaf, order, s.deprecated), bytes = leaf.physical === 'BYTE_ARRAY' || leaf.physical === 'FIXED_LEN_BYTE_ARRAY';
  const float = type.kind === 'Float16' || type.kind === 'Float32' || type.kind === 'Float64';
  const one = (b: Uint8Array | null, flag: boolean, min: boolean): [Scalar | null, boolean] => {
    let v = ok && b !== null ? decodeStat(leaf, type, b, order) : null, exact = !bytes || flag;
    if (float) { const [w, same] = widen(v, order, min); v = w; exact &&= same; }
    return v === null ? [null, false] : [new Scalar(type, v), exact];
  };
  const [min, minExact] = one(s.min, s.minExact, true), [max, maxExact] = one(s.max, s.maxExact, false);
  return { min, max, minExact, maxExact, nullCount: count(s.nullCount), distinctCount: count(s.distinctCount), nanCount: count(s.nanCount) };
}
export function pageStatistics(leaf: LeafColumn, arrow: DT, ci: ColumnIndex, oi: OffsetIndex, numRows: number, order: ColumnOrder | undefined): PageStatistics | null {
  const n = oi.pages.length, type = valueType(arrow), ok = trusted(leaf, order, false);
  if (ci.nullPages.length !== n) return null;
  const col = (vals: readonly Uint8Array[], min: boolean): Vector => Vector.from(type, vals.map((b, i) => (ok && !ci.nullPages[i] ? widenFloat(decodeStat(leaf, type, b, order), type, order, min) : null)));
  return { firstRows: [...oi.pages.map((p) => p.firstRow), numRows], min: col(ci.min, true), max: col(ci.max, false), nullCounts: ci.nullPages.map((_, i) => count(ci.nullCounts?.[i])) };
}
const widenFloat = (v: Raw, t: DT, order: ColumnOrder | undefined, min: boolean): Raw => (t.kind === 'Float16' || t.kind === 'Float32' || t.kind === 'Float64' ? widen(v, order, min)[0] : v);
