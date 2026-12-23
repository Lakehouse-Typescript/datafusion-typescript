// Ported from Apache DataFusion's datasource-parquet/{metadata,schema_coercion}.rs (Apache-2.0).
/* Tables that show strings which files store with dictionaries as dictionary columns. */
import { type DataType, DataType as D, type Field, Schema, typeEquals } from '../../arrow/datatype.ts';
import type { FileMeta } from './format.ts';

const BITS: Readonly<Record<string, number>> = { Int8: 7, UInt8: 8, Int16: 15, UInt16: 16, Int32: 31, UInt32: 32, Int64: 63, UInt64: 64 };
/** The smallest type for the keys of both. */
function commonKey(a: DataType, b: DataType): DataType | null {
  const m = BITS[a.kind], n = BITS[b.kind];
  if (m === undefined || n === undefined) return null;
  if (m % 8 === n % 8) return m >= n ? a : b;
  const max = Math.max(m, n);
  return max <= 7 ? D.Int8 : max <= 15 ? D.Int16 : max <= 31 ? D.Int32 : max <= 63 ? D.Int64 : D.UInt64;
}
/** The type for the values of a column and of a dictionary, if they are of one kind. */
function commonValue(t: DataType, dict: DataType): DataType | null {
  const v = t.kind === 'Dictionary' ? t.value : t, text = [D.Utf8, D.LargeUtf8], bytes = [D.Binary, D.LargeBinary];
  for (const [small, large] of [text, bytes]) {
    const fits = (x: DataType): boolean => typeEquals(x, small!) || typeEquals(x, large!);
    if (fits(v) && fits(dict)) return typeEquals(v, small!) && typeEquals(dict, small!) ? small! : large!;
  }
  return null;
}
/** Whether a file's column can be read as the dictionary type a table has for it. */
export function promotes(file: DataType, table: DataType): boolean {
  if (table.kind !== 'Dictionary') return false;
  const value = commonValue(file, table.value), key = commonKey(file.kind === 'Dictionary' ? file.key : D.Int32, table.key);
  return value !== null && key !== null && typeEquals(value, table.value) && typeEquals(key, table.key);
}
const retyped = (s: Schema, type: (f: Field) => DataType): Schema => new Schema(s.fields.map((f) => { const t = type(f); return t === f.type ? f : f.withType(t); }), s.metadata);
/** The schema of a file, with dictionary types for the strings and binaries that have a dictionary page. */
export function withDictionaries(s: Schema, meta: FileMeta): Schema {
  const names = new Set(meta.rowGroups.flatMap((g) => g.columns.flatMap((c, i) => { const { path } = meta.leaves[i]!; return c.dictionaryPageOffset !== null && path.length === 1 ? path : []; })));
  return retyped(s, (f) => (names.has(f.name) && commonValue(f.type, f.type) !== null && f.type.kind !== 'Dictionary' ? D.Dictionary(D.Int32, f.type) : f.type));
}
/** Gives columns that are dictionaries in some of the files the same dictionary type in all of them. */
export function uniformDictionaries(schemas: readonly Schema[]): readonly Schema[] {
  const types = new Map<string, DataType>();
  for (const s of schemas) for (const f of s.fields) if (f.type.kind === 'Dictionary' && !types.has(f.name)) types.set(f.name, f.type);
  if (types.size === 0) return schemas;
  for (const s of schemas) for (const f of s.fields) {
    const t = types.get(f.name);
    if (t?.kind !== 'Dictionary') continue;
    const value = commonValue(f.type, t.value), key = commonKey(t.key, f.type.kind === 'Dictionary' ? f.type.key : D.Int32);
    if (value !== null) types.set(f.name, D.Dictionary(key ?? (f.type.kind === 'Dictionary' ? t.key : D.Int32), value));
  }
  return schemas.map((s) => retyped(s, (f) => { const t = types.get(f.name); return t !== undefined && promotes(f.type, t) ? t : f.type; }));
}
