// Ported from Apache DataFusion's datasource-parquet/metadata.rs (Apache-2.0).
/* Parquet files of tables: their metadata, which a session keeps, and what it tells about the rows. */
import type { DataType, Schema } from '../../arrow/datatype.ts';
import { typeEquals, valueType } from '../../arrow/datatype.ts';
import { cmpScalar } from '../../arrow/scalar.ts';
import { Scalar } from '../../arrow/vector.ts';
import { type Ordering, ordering } from '../../physical/equivalence.ts';
import { Column, PhysicalSortKey } from '../../physical/expr.ts';
import type { SessionState } from '../../physical/plan.ts';
import { type ColumnStatistics, type Precision, type Statistics, UNKNOWN_COLUMN, exactly, primitiveWidth, roughly } from '../../physical/statistics.ts';
import type { Config } from '../../session/config.ts';
import { parseSize } from '../../session/config.ts';
import { DataFusionError } from '../../util/errors.ts';
import type { ByteSource } from '../source.ts';
import type { FileInfo, FileStore } from '../store.ts';
import type { FileDecryption } from './crypto.ts';
import type { FileMeta } from './format.ts';
import { ParquetFile, readMetadata } from './reader.ts';
import type { SchemaOptions } from './schema.ts';

interface Kept { readonly size: number; readonly modified: number; readonly meta: FileMeta; readonly bytes: number }
/** Metadata in memory is about this many times larger than in the file. */
const GROWTH = 8;
/** Metadata of the files last read, as much as the session's setting allows. */
class MetadataCache {
  private readonly files = new Map<string, Kept>();
  // Keep one LRU budget for the session without retaining stores or their open sources.
  private readonly ids = new WeakMap<FileStore, number>();
  private nextId = 0;
  private used = 0;
  private key(store: FileStore, path: string): string {
    let id = this.ids.get(store);
    if (id === undefined) { this.ids.set(store, (id = this.nextId++)); }
    return `${id}:${path}`;
  }
  get(store: FileStore, { path, size, modified }: FileInfo): Kept | null {
    const key = this.key(store, path), k = this.files.get(key);
    if (k === undefined || k.size !== size || k.modified !== modified) return null;
    this.files.delete(key);
    this.files.set(key, k);
    return k;
  }
  put(store: FileStore, { path, size, modified }: FileInfo, meta: FileMeta, length: number, limit: number): void {
    const key = this.key(store, path), bytes = length * GROWTH;
    this.drop(key);
    if (bytes > limit) return;
    this.files.set(key, { size, modified, meta, bytes });
    this.used += bytes;
    for (const p of this.files.keys()) { if (this.used <= limit) break; this.drop(p); }
  }
  private drop(key: string): void { const k = this.files.get(key); if (k !== undefined) { this.used -= k.bytes; this.files.delete(key); } }
}
const caches = new WeakMap<SessionState, MetadataCache>();
function cacheOf(state: SessionState): MetadataCache { let c = caches.get(state); if (c === undefined) caches.set(state, (c = new MetadataCache())); return c; }

/** How a table's settings say to read its files. */
export function readerOptions(o: Config, table: Schema | null): SchemaOptions {
  return { forceViewTypes: false, binaryAsString: false, coerceInt96: o.get('execution.parquet.coerce_int96') as SchemaOptions['coerceInt96'] & string | null, coerceInt96Tz: o.get('execution.parquet.coerce_int96_tz'), skipMetadata: false, table };
}
/** Opens a file with metadata the session may have already, unless it takes keys to read. The caller closes it. */
export async function openTableFile(state: SessionState, store: FileStore, file: FileInfo, options: Config, table: Schema | null, keys: FileDecryption | null = null, signal?: AbortSignal | null): Promise<ParquetFile> {
  const source: ByteSource = await store.open(file.path, signal ?? undefined), cache = cacheOf(state);
  try {
    let meta = keys === null ? cache.get(store, file)?.meta : undefined;
    if (meta === undefined) {
      const hint = options.get('execution.parquet.metadata_size_hint'), read = await readMetadata(source, hint === null ? undefined : Number(hint), keys), limit = state.config.get('runtime.metadata_cache_limit');
      meta = read.meta;
      if (keys === null) { cache.put(store, file, meta, read.length, limit === null ? Infinity : parseSize('runtime.metadata_cache_limit', limit)); }
    }
    return new ParquetFile(source, meta, readerOptions(options, table));
  } catch (e) {
    await source.close?.();
    throw (e instanceof DataFusionError ? e : new DataFusionError('PARQUET', `Invalid Parquet file. ${(e as Error).message}`)).context(`Error when processing Parquet file ${file.path}`);
  }
}

/** The best bound of all row groups: a null value if there are only nulls, and null if a row group that has values does not say. */
function bound(f: ParquetFile, leaf: number, max: boolean): Precision<Scalar> {
  let best: Scalar | null = null, exact = 0, exactBest = false;
  for (const rg of f.rowGroups) {
    const s = rg.statistics(leaf), v = max ? s.max : s.min, sure = max ? s.maxExact : s.minExact;
    if (sure) exact++;
    if (v === null) { if (rg.numRows > 0 && s.nullCount !== rg.meta.columns[leaf]!.numValues) return null; continue; }
    const c = best === null ? 1 : (cmpScalar(v, best) ?? 0) * (max ? 1 : -1);
    if (c > 0) { best = v; exactBest = sure; } else if (c === 0) exactBest ||= sure;
  }
  return best === null ? noBound(f.leafType(leaf), false) : { value: best, exact: exact === f.rowGroups.length || exactBest };
}
/** The bound of a column without values: a null, for types that DataFusion keeps bounds of. */
function noBound(t: DataType, exact: boolean): Precision<Scalar> {
  const type = valueType(t);
  return type.kind === 'Null' || type.kind === 'Float16' ? null : { value: Scalar.null(type), exact };
}
/** Row groups that must know a column's distinct values for the largest number to count. */
const ENOUGH = 0.75;
function distinct(f: ParquetFile, leaf: number): Precision<number> {
  const known = f.rowGroups.flatMap((rg) => rg.statistics(leaf).distinctCount ?? []);
  return known.length === 0 || known.length < Math.ceil(f.rowGroups.length * ENOUGH) ? null : roughly(Math.max(...known));
}
function nulls(f: ParquetFile, leaf: number): Precision<number> {
  if (f.rowGroups.length === 0) return exactly(0);
  const known = f.rowGroups.flatMap((rg) => rg.statistics(leaf).nullCount ?? []), sum = known.reduce((a, b) => a + b, 0);
  return known.length === 0 ? null : known.length < f.rowGroups.length ? roughly(sum) : exactly(sum);
}
/** What a file's metadata says about the columns of a table. */
export function parquetStatistics(f: ParquetFile, table: Schema): Statistics {
  const rows = exactly(f.numRows), some = f.metadata.rowGroups.some((g) => g.columns.some((c) => c.statistics !== null));
  const columns = table.fields.map((want): ColumnStatistics => {
    const i = f.schema.indexOf(want.name), leaf = i < 0 ? -1 : f.leafOf(i), width = primitiveWidth(want.type);
    if (some && i < 0) { const none = noBound(want.type, true); return { ...UNKNOWN_COLUMN, nulls: rows, min: none, max: none }; }
    const bytes = width !== null ? exactly(width * f.numRows) : leaf < 0 ? null : roughly(f.rowGroups.reduce((n, g) => n + g.uncompressedSize([leaf]), 0));
    if (!some) return { ...UNKNOWN_COLUMN, bytes };
    // Nothing is known of nested columns, which the original writes as nulls too. It calls them exact if it cannot compare the type.
    if (leaf < 0) { const none = noBound(want.type, want.type.kind === 'Map'); return { ...UNKNOWN_COLUMN, bytes, min: none, max: none }; }
    if (!typeEquals(valueType(f.leafType(leaf)), valueType(want.type))) return UNKNOWN_COLUMN;
    return { ...UNKNOWN_COLUMN, nulls: nulls(f, leaf), min: bound(f, leaf, false), max: bound(f, leaf, true), distinct: distinct(f, leaf), bytes };
  });
  return { rows, bytes: null, columns };
}
/** The order in which the writer says the rows are. */
export function parquetOrdering(f: ParquetFile, table: Schema): Ordering | null {
  return ordering((f.rowGroups[0]?.meta.sortingColumns ?? []).flatMap((c) => {
    const name = f.leaf(c.column).node.name, i = table.indexOf(name);
    return i < 0 ? [] : [new PhysicalSortKey(new Column(name, i), c.descending, c.nullsFirst)];
  }));
}
