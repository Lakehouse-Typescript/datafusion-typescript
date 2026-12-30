// Ported from Apache DataFusion's catalog-listing/{table,options,helpers}.rs (Apache-2.0).
/* Tables whose rows are in files of one format, in one or more directories. */
import { RecordBatch } from '../arrow/batch.ts';
import { cast } from '../arrow/cast.ts';
import { DataType as D, Field, Schema, debugStr } from '../arrow/datatype.ts';
import { Scalar, Vector, maskToIndices } from '../arrow/vector.ts';
import type { FileFacts, FileFormat } from '../datasource/format.ts';
import type { FileInfo, FileStore } from '../datasource/store.ts';
import { EmptyExec } from '../exec/basic.ts';
import { FileGroup, PartitionedFile, groupByOrder, groupStatistics, splitByPartition, splitFiles } from '../exec/file-group.ts';
import { FileScan, TableSchema } from '../exec/file-scan.ts';
import { GlobalLimitExec } from '../exec/limit.ts';
import { checkInsert } from '../exec/sink.ts';
import { DataSourceExec } from '../exec/source.ts';
import type { Constraint } from '../logical/deps.ts';
import { type Expr, type SortKey, walk } from '../logical/expr.ts';
import { DFSchema } from '../logical/schema.ts';
import { type Ordering, ordering } from '../physical/equivalence.ts';
import { Column, PhysicalSortKey, conjoin } from '../physical/expr.ts';
import { planExpr, planSortKey } from '../physical/expr-planner.ts';
import { type Partitioning, RangePartitioning } from '../physical/partitioning.ts';
import type { ExecutionPlan, SessionState } from '../physical/plan.ts';
import { type Statistics, isKnownEmpty, unknownStatistics } from '../physical/statistics.ts';
import { planErr } from '../util/errors.ts';
import type { FilterSupport, ScanRequest, TableProvider } from './provider.ts';
import { type TableUrl, storeOf } from './url.ts';

export interface ListingOptions {
  readonly format: FileFormat;
  /** Ending that the names of the table's files have. */
  readonly extension?: string;
  /** Columns whose values are part of the files' paths, as in `year=2024/data.csv`. */
  readonly partitionColumns?: readonly Field[];
  /** Orders in which the rows of every file are. */
  readonly sortOrder?: readonly (readonly SortKey[])[];
  /** How the rows are spread over groups of files, each of which becomes a partition of its own. In terms of the table's columns. */
  readonly partitioning?: Partitioning | null;
}
/** Where the files of a table are and how to read them. */
export interface ListingTableOptions extends ListingOptions {
  readonly urls: readonly TableUrl[];
  /** Columns that the files hold. */
  readonly schema: Schema;
  readonly constraints?: readonly Constraint[];
  readonly defaults?: Readonly<Record<string, Expr>>;
  readonly definition?: string | null;
}

// ---- partition columns ----
/** Whether a filter can be decided from the values of these columns alone. */
function decidedBy(names: ReadonlySet<string>, e: Expr): boolean {
  let ok = names.size > 0;
  walk(e, (x) => {
    switch (x.kind) {
      case 'column': ok &&= names.has(x.name); break;
      case 'scalarFn': ok &&= x.func.signature.volatility === 'immutable'; break;
      case 'higherOrder': ok &&= x.func.volatility === 'immutable'; break;
      case 'aggregate': case 'window': case 'wildcard': case 'unnest': case 'placeholder': ok = false; break;
      default:
    }
    return ok;
  });
  return ok;
}
/** The directory in which all files must be that pass the filters, or null if that is not clear. */
export function partitionPrefix(columns: readonly Field[], filters: readonly Expr[]): string | null {
  const values = new Map<string, string | null>();
  const look = (e: Expr): void => {
    if (e.kind !== 'binary') return;
    if (e.op === 'AND') { look(e.left); look(e.right); return; }
    const [c, v] = e.left.kind === 'column' ? [e.left, e.right] : [e.right, e.left];
    if (e.op === '=' && c.kind === 'column' && v.kind === 'literal') values.set(c.name, values.has(c.name) ? null : v.value.toString());
  };
  filters.forEach(look);
  const parts: string[] = [];
  for (const { name } of columns) {
    const v = values.get(name);
    if (v === undefined || v === null || /[\x00-\x20\x7f-\uffff%/?#]/.test(v)) break;
    parts.push(`${name}=${v}`);
  }
  return parts.length === 0 ? null : parts.join('/');
}
const percentDecoded = (s: string): string => { try { return decodeURIComponent(s); } catch { return s; } };
/** The values that a file's path has for the partition columns, or null if it is not in the directories of a partition. */
export function partitionValues(url: TableUrl, path: string, names: readonly string[]): string[] | null {
  const parts = url.segments(path), out: string[] = [];
  if (parts === null) return null;
  for (const [i, name] of names.entries()) {
    const part = parts[i];
    if (part === undefined) break;
    const at = part.indexOf('=');
    if (at < 0 || part.slice(0, at) !== name) return null;
    out.push(percentDecoded(part.slice(at + 1)));
  }
  return out;
}
/** Files of a location that may hold rows which pass the filters; those must be decided by the partition columns. */
async function partitionedFiles(state: SessionState, url: TableUrl, filters: readonly Expr[], extension: string, columns: readonly Field[]): Promise<PartitionedFile[]> {
  const found = (await url.files(state, extension, columns.length === 0 ? null : partitionPrefix(columns, filters))).filter((f) => f.size > 0);
  if (columns.length === 0) return found.map((f) => new PartitionedFile(f));
  const names = columns.map((c) => c.name), missing = state.config.get('execution.listing_table_hive_default_partition_name'), files: PartitionedFile[] = [], known = new Map<string, Scalar>();
  const valueOf = (text: string, i: number): Scalar => {
    const key = `${i}/${text}`, { type } = columns[i]!;
    let v = known.get(key);
    if (v === undefined) known.set(key, (v = text === missing && missing !== '' ? new Scalar(type, null) : (cast(Scalar.utf8(text), type) as Scalar)));
    return v;
  };
  for (const f of found) { const values = partitionValues(url, f.path, names); if (values !== null) files.push(new PartitionedFile({ ...f, partition: values.map(valueOf) })); }
  if (filters.length === 0 || files.length === 0) return files;
  const s = new Schema(columns), ctx = { session: state.functionSession() }, dfs = DFSchema.fromSchema(s), keep = conjoin(filters.map((e) => planExpr(e, dfs, ctx)))!;
  const b = new RecordBatch(s, columns.map((c, i) => Vector.from(c.type, files.map((f) => f.partition[i]!.value))), files.length);
  return Array.from(maskToIndices(keep.column(b)), (i) => files[i]!);
}
/** Names of the partition columns that the directories show. */
export async function inferPartitions(state: SessionState, url: TableUrl, extension: string): Promise<string[]> {
  const files = (await url.files(state, extension)).slice(0, 10), names = files.map((f) => url.segments(f.path)!.slice(0, -1).filter((s) => s.includes('=')).map((s) => s.split('=')[0]!));
  const first = names[0] ?? [], other = names.find((n) => n.join('/') !== first.join('/'));
  if (other !== undefined) throw planErr(`Found mixed partition values on disk [${[first, other].map(namesText).sort().join(', ')}]`);
  return first;
}
const namesText = (names: readonly string[]): string => `[${names.map(debugStr).join(', ')}]`;
/** Fails if the directories do not fit the partition columns. */
export async function checkPartitions(state: SessionState, url: TableUrl, { partitionColumns = [], extension = '' }: ListingOptions): Promise<void> {
  if (partitionColumns.length === 0) return;
  if (!url.isCollection) throw planErr("Can't create a partitioned table backed by a single file, perhaps the URL is missing a trailing slash?");
  const found = await inferPartitions(state, url, extension), names = partitionColumns.map((c) => c.name);
  if (found.length > 0 && names.some((n, i) => found[i] !== n)) throw planErr(`Inferred partitions to be ${namesText(found)}, but got ${namesText(names)}`);
}
/** Finds the columns of the files at a location. */
export async function inferSchema(state: SessionState, url: TableUrl, { format, extension = format.extension }: ListingOptions): Promise<Schema> {
  const store = storeOf(state, url), files = await url.files(state, extension);
  if (files.length === 0) throw planErr(`No files found at ${url}. Cannot infer schema from an empty location; either add data files or declare an explicit schema for the table.`);
  return format.inferSchema(files.filter((f) => f.size > 0), store, state);
}
/** Type of partition columns that no schema names. */
export const PARTITION_TYPE = D.Dictionary(D.UInt16, D.Utf8);

// ---- statistics ----
interface KeptFacts extends FileFacts { readonly size: number; readonly modified: number; readonly schema: Schema }
const caches = new WeakMap<SessionState, WeakMap<FileStore, Map<string, KeptFacts>>>();
/** What is known of a file. A session remembers it until the file changes. */
async function factsOf(state: SessionState, store: FileStore, f: FileInfo, format: FileFormat, schema: Schema): Promise<FileFacts> {
  let stores = caches.get(state);
  if (stores === undefined) { caches.set(state, (stores = new WeakMap())); }
  let cache = stores.get(store);
  if (cache === undefined) { stores.set(store, (cache = new Map())); }
  const key = `${format.extension}:${f.path}`, k = cache.get(key);
  if (k !== undefined && k.size === f.size && k.modified === f.modified && k.schema.equals(schema)) return k;
  const facts = await format.facts(f, store, schema, state);
  cache.set(key, { ...facts, size: f.size, modified: f.modified, schema });
  return facts;
}
/** Files looked at together. */
const AT_ONCE = 16;
/** The first files whose rows surely exceed `limit`, or all of them. */
async function enoughFiles(files: readonly PartitionedFile[], limit: number | null, facts: (f: PartitionedFile) => Promise<FileFacts>): Promise<{ readonly files: PartitionedFile[]; readonly all: boolean }> {
  const out: PartitionedFile[] = [];
  let rows: number | null = 0;
  for (let i = 0; i < files.length; i += AT_ONCE) {
    for (const [k, { statistics: s, ordering: o }] of (await Promise.all(files.slice(i, i + AT_ONCE).map(facts))).entries()) {
      out.push(files[i + k]!.withStatistics(s).with({ ordering: o }));
      rows = rows === null || s.rows === null || !s.rows.exact ? null : rows + s.rows.value;
      if (limit !== null && rows !== null && rows > limit) return { files: out, all: out.length === files.length };
    }
  }
  return { files: out, all: true };
}
/** The longest order that all files with rows share. */
function commonOrder(groups: readonly FileGroup[]): Ordering | null {
  let common: readonly PhysicalSortKey[] | null = null;
  for (const { files } of groups) for (const { statistics: s, ordering: o } of files) {
    if (s !== null && isKnownEmpty(s)) continue;
    if (o === null) return null;
    const known: readonly PhysicalSortKey[] = common ?? o;
    let n = 0;
    while (n < known.length && n < o.length && known[n]!.equals(o[n]!)) n++;
    if (n === 0) return null;
    common = known.slice(0, n);
  }
  return common === null ? null : ordering(common);
}

/** A table made of files in one format. Its folders are listed again for every query. */
export class ListingTable implements TableProvider {
  readonly type = 'base';
  readonly schema: Schema;
  readonly urls: readonly TableUrl[];
  readonly constraints: readonly Constraint[];
  readonly definition: string | null;
  readonly supportsSkip = true;
  readonly format: FileFormat;
  readonly partitionColumns: readonly Field[];
  readonly fileSchema: Schema;
  private readonly extension: string;
  private readonly sortOrder: readonly (readonly SortKey[])[];
  private readonly partitioning: Partitioning | null;
  private readonly defaults: Readonly<Record<string, Expr>>;
  private readonly columns: TableSchema;
  constructor(o: ListingTableOptions) {
    this.urls = o.urls; this.format = o.format; this.extension = o.extension ?? o.format.extension; this.partitionColumns = o.partitionColumns ?? []; this.sortOrder = o.sortOrder ?? [];
    this.partitioning = o.partitioning ?? null; this.constraints = o.constraints ?? []; this.defaults = o.defaults ?? {}; this.definition = o.definition ?? null;
    const names = new Set(this.partitionColumns.map((c) => c.name));
    this.fileSchema = o.schema.fields.some((f) => names.has(f.name)) ? new Schema(o.schema.fields.filter((f) => !names.has(f.name)), o.schema.metadata) : o.schema;
    this.columns = new TableSchema(this.fileSchema, this.partitionColumns.map((c) => new Field(c.name, c.type)));
    this.schema = this.columns.all;
  }
  columnDefault(column: string): Expr | null { return Object.hasOwn(this.defaults, column) ? this.defaults[column]! : null; }
  private get names(): ReadonlySet<string> { return new Set(this.partitionColumns.map((c) => c.name)); }
  supportsFilters(filters: readonly Expr[]): FilterSupport[] { const { names } = this; return filters.map((f) => (decidedBy(names, f) ? 'exact' : 'inexact')); }
  /** The orders the files are declared or known to have. */
  orderings(state: SessionState, groups: readonly FileGroup[]): Ordering[] {
    if (this.sortOrder.length === 0) { const o = commonOrder(groups); return o === null ? [] : [o]; }
    const s = DFSchema.fromSchema(this.schema), ctx = { session: state.functionSession() };
    return this.sortOrder.flatMap((o) => ordering(o.map((k) => planSortKey(k, s, ctx))) === null ? [] : [ordering(o.map((k) => planSortKey(k, s, ctx)))!]);
  }
  /** Reads what the files' metadata says before the first query asks for it. */
  async prepare(state: SessionState): Promise<void> { if (state.config.bool('execution.collect_statistics')) await this.list(state, [], null); }
  /** Files with rows that may pass the filters, or enough of them to have more than `limit` rows. */
  private async list(state: SessionState, filters: readonly Expr[], limit: number | null): Promise<{ readonly files: PartitionedFile[]; readonly all: boolean }> {
    if (this.urls.length === 0) return { files: [], all: true };
    const store = storeOf(state, this.urls[0]!), seen = new Set<string>(), files: PartitionedFile[] = [];
    for (const url of this.urls) for (const f of await partitionedFiles(state, url, filters, this.extension, this.partitionColumns)) if (!seen.has(f.path)) { seen.add(f.path); files.push(f); }
    const unknown: FileFacts = { statistics: unknownStatistics(this.fileSchema), ordering: null }, collect = state.config.bool('execution.collect_statistics');
    return enoughFiles(files, collect ? limit : null, collect ? (f) => factsOf(state, store, f, this.format, this.fileSchema) : async () => unknown);
  }
  /** Divides the files into groups, one for each partition. */
  private group(files: readonly PartitionedFile[], state: SessionState): { readonly groups: FileGroup[]; readonly partitioning: Partitioning | null } {
    const n = state.config.num('execution.target_partitions'), threshold = state.config.num('optimizer.preserve_file_partitions'), first = this.fileSchema.fields.length;
    if (threshold === 0 || this.partitionColumns.length === 0) return { groups: splitFiles(files, n), partitioning: null };
    const { groups, splits } = splitByPartition(files, n);
    if (groups.length < threshold) return { groups: splitFiles(groups.flatMap((g) => g.files), n), partitioning: null };
    const keys = ordering(this.partitionColumns.map((c, i) => new PhysicalSortKey(new Column(c.name, first + i), false, true)));
    return { groups, partitioning: keys === null ? null : RangePartitioning.of(keys, splits) };
  }
  /** The groups of a declared partitioning. They stay the same whatever the filters leave of them. */
  private async declared(state: SessionState, filters: readonly Expr[], { count }: Partitioning): Promise<FileGroup[]> {
    if (count === 0) throw planErr('ListingTable output_partitioning requires at least one partition');
    const { files } = await this.list(state, [], null);
    if (files.length === 0) return [];
    const kept = filters.length === 0 ? null : new Set((await this.list(state, filters, null)).files.map((f) => f.path)), groups = splitFiles(files, count);
    return Array.from({ length: count }, (_, i) => new FileGroup((groups[i]?.files ?? []).filter((f) => kept === null || kept.has(f.path))));
  }
  async scan(state: SessionState, { projection, filters, limit, skip }: ScanRequest): Promise<ExecutionPlan> {
    const { names, partitioning: fixed } = this, own = filters.filter((f) => decidedBy(names, f)), wanted = limit === null ? null : limit + (skip ?? 0), store = this.urls.length === 0 ? null : storeOf(state, this.urls[0]!);
    let listed: readonly FileGroup[], partitioning = fixed, inexact = false;
    if (fixed !== null) listed = await this.declared(state, own, fixed);
    else { const { files, all } = await this.list(state, own, own.length === filters.length ? wanted : null); ({ groups: listed, partitioning } = this.group(files, state)); inexact = !all; }
    const { groups: counted, total } = groupStatistics(listed, this.schema, state.config.bool('execution.collect_statistics'), inexact);
    if (counted.length === 0 || store === null) return new EmptyExec(projection === null ? this.schema : this.schema.project(projection));
    const orders = this.orderings(state, counted);
    let groups: readonly FileGroup[] = counted;
    if (fixed === null && state.config.bool('execution.split_file_groups_by_statistics') && orders.length > 0) {
      const target = state.config.num('execution.target_partitions'), regrouped = groupByOrder(this.schema, groups, orders[0]!, target);
      if (regrouped !== null && regrouped.length <= target) { groups = regrouped; partitioning = null; }
    }
    if (partitioning !== null && groups.length !== partitioning.count) throw planErr(`ListingTable output_partitioning has ${partitioning.count} partitions, but the scan has ${groups.length} file groups`);
    const plan = await this.plan(state, store, { groups, known: total, limit: wanted, orderings: orders, outputPartitioning: partitioning, constraints: this.constraints }, projection);
    return skip === undefined ? plan : new GlobalLimitExec(plan, skip, limit);
  }
  private async plan(state: SessionState, store: FileStore, o: { readonly groups: readonly FileGroup[]; readonly known: Statistics; readonly limit: number | null; readonly orderings: readonly Ordering[]; readonly outputPartitioning: Partitioning | null; readonly constraints: readonly Constraint[] }, projection: readonly number[] | null): Promise<ExecutionPlan> {
    const first = o.groups.find((g) => g.files.length > 0)?.files[0];
    if (first === undefined) return new EmptyExec(projection === null ? this.schema : this.schema.project(projection));
    const all = await this.format.source(this.columns, state, first, store), source = projection === null ? all : all.withProjection(projection.map((i) => ({ expr: new Column(this.schema.fields[i]!.name, i), name: this.schema.fields[i]!.name })));
    return new DataSourceExec(new FileScan({ ...o, source, store, compression: this.format.compression ?? 'uncompressed' }));
  }
  async insertInto(state: SessionState, input: ExecutionPlan, op: 'append' | 'overwrite' | 'replace'): Promise<ExecutionPlan> {
    checkInsert(this.schema, input.schema);
    const target = this.urls[0]!;
    if (!target.isCollection) throw planErr('Inserting into a ListingTable backed by a single file is not supported, URL is possibly missing a trailing `/`. To append to an existing file use StreamTable, e.g. by using CREATE UNBOUNDED EXTERNAL TABLE');
    const existing = new FileGroup(await partitionedFiles(state, target, [], this.extension, this.partitionColumns));
    return this.format.planWrite(input, state, op, {
      existing, target, store: () => storeOf(state, target), schema: this.schema, partitionBy: this.partitionColumns.map((c) => c.name), keepPartitionColumns: state.config.bool('execution.keep_partition_by_columns'), extension: this.format.extension, single: false,
    }, this.orderings(state, [])[0] ?? null);
  }
}
