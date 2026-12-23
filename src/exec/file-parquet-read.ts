// Ported from Apache DataFusion's datasource-parquet/{opener/mod,opener/early_stop,push_decoder,row_filter}.rs (Apache-2.0).
/* Reading the Parquet files of one partition: only the columns, row groups, pages and rows that the scan needs. */
import { RecordBatch } from '../arrow/batch.ts';
import { DataType as D, Schema } from '../arrow/datatype.ts';
import { cast } from '../arrow/cast.ts';
import { cmpScalar } from '../arrow/scalar.ts';
import { Scalar, Vector, concat } from '../arrow/vector.ts';
import { openTableFile } from '../datasource/parquet/files.ts';
import { parquetErr } from '../datasource/parquet/format.ts';
import type { ParquetFile, ReadOptions, RowGroup, RowRange } from '../datasource/parquet/index.ts';
import { Column, type PhysicalExpr, columnsOf, conjunctsOf, mapUp } from '../physical/expr.ts';
import { type ProjectionExpr, projectBatch, projectSchema } from '../physical/projection.ts';
import { FilePruner, FilterWatch, PruningPredicate, hasDynamicFilter } from '../physical/pruning.ts';
import { adaptExpr, replaceColumns } from '../physical/schema-adapter.ts';
import { simplifyExpr } from '../physical/simplify.ts';
import type { Statistics } from '../physical/statistics.ts';
import { DataFusionError } from '../util/errors.ts';
import type { PartitionedFile } from './file-group.ts';
import { type ReadPlan, filterPlanOf, leavesOf, readPlanOf } from './file-parquet-columns.ts';
import { ParquetMetrics } from './file-parquet-metrics.ts';
import { type GroupAccess, PagePredicate, pruneByBloomFilters, pruneByLimit, pruneByStatistics, ruledOut, sortByStatistics } from './file-parquet-prune.ts';
import type { ParquetSource } from './file-parquet.ts';
import { type FileRun, forFile } from './file-scan.ts';
import { passing } from './join-utils.ts';

export function parquetReader(source: ParquetSource, run: FileRun): (file: PartitionedFile) => AsyncGenerator<RecordBatch, void, undefined> {
  const out = projectSchema(source.projection, source.table.all);
  return (file) => readFile(source, run, file, out);
}

async function* readFile(source: ParquetSource, run: FileRun, file: PartitionedFile, out: Schema): AsyncGenerator<RecordBatch, void, undefined> {
  const { table, options } = source, { scan, ctx } = run, m = new ParquetMetrics(run.metrics, run.partition, file.path);
  const known = file.statistics === null ? NONE : constantsOf(file.statistics, table.file), fixed = (e: PhysicalExpr): PhysicalExpr => replaceColumns(forFile(e, table, file), known, table.all);
  let predicate = source.predicate === null ? null : fixed(source.predicate), progress = 0, bytesRead = 0;
  const done = (bytes: number): void => { const n = Math.min(bytes, file.bytes - progress); progress += n; m.processed.add(n); };
  try {
    const pruner = predicate === null || file.statistics === null || !(file.hasColumnStatistics || hasDynamicFilter(predicate)) ? null : new FilePruner(predicate, table.file, file.statistics, m.creationErrors);
    if (pruner?.shouldPrune() === true) { m.files.addPruned(1, 0); return; }
    m.files.addPruned(0, 1);
    const f = await open(source, run, file, m);
    try {
      const [from, to] = [table.file, f.schema].map((s) => (table.virtual.length === 0 ? s : new Schema([...s.fields, ...table.virtual], s.metadata))) as [Schema, Schema];
      const adapt = (e: PhysicalExpr): PhysicalExpr => simplifyExpr(adaptExpr(e, from, to), to);
      predicate = predicate === null ? null : adapt(predicate);
      const impossible = ruledOutBy(source.predicate, known, table.all, f.schema), groups = await choose(source, scan.limit, scan.preserveOrder, file, f, predicate, impossible, m);
      done(inRange(f, file, options.get('execution.parquet.row_group_range_assignment')).reduce((n, g) => n + g.compressedSize(), 0) - groups.reduce((n, g) => n + g.group.compressedSize(), 0));
      if (groups.length === 0) return;
      const reader = new GroupReader(f, source.projection.map((p) => ({ expr: adapt(fixed(p.expr)), name: p.name })), out, source.pushdown ? predicate : null, options.bool('execution.parquet.reorder_filters'), options.get('execution.parquet.max_predicate_cache_size') !== '0', options.bool('execution.parquet.force_filter_selections'), ctx.batchSize, m);
      const watch = new FilterWatch(predicate), dynamic = watch.isWatching && groups.length > 1 && groups.every((g) => g.ranges === null), stops = pruner?.isWatching === true;
      let left = scan.limit ?? Infinity, wait: readonly GroupAccess[] = groups, first = true;
      while (wait.length > 0 && left > 0) {
        if (dynamic && (watch.changed() || first)) {
          const drop = ruledOut(f, wait.map((g) => g.group), predicate!, source.maxInList, m);
          wait.forEach((g, i) => { if (drop[i]) { m.dynamic.add(1); done(g.group.compressedSize()); } });
          wait = wait.filter((_, i) => !drop[i]);
          if (wait.length === 0) return;
        }
        first = false;
        const next = wait[0]!;
        wait = wait.slice(1);
        done(next.group.compressedSize());
        for await (const b of reader.read(next, left)) {
          if (stops && pruner!.shouldPrune()) { m.files.addPruned(1, -1); return; }
          left -= b.numRows;
          yield b;
        }
      }
    } finally { bytesRead = f.bytesRead; await f.close(); }
  } finally { done(Infinity); m.scanned.add(bytesRead); m.efficiency.addRatio(bytesRead, file.size); }
}
async function open(source: ParquetSource, { scan, ctx }: FileRun, file: PartitionedFile, m: ParquetMetrics): Promise<ParquetFile> {
  const stop = m.metadataTime.time();
  try { return await openTableFile(ctx.state, scan.store, file, source.options, source.table.file); }
  catch (e) { throw e instanceof DataFusionError ? parquetErr(`Failed to fetch metadata for file ${file.path}: ${e.message}`) : e; }
  finally { stop(); }
}

// ---- constants ----
const NONE: ReadonlyMap<string, Scalar> = new Map();
/** Columns that have the same value in all rows of a file, as its statistics show. */
function constantsOf({ rows, columns }: Statistics, s: Schema): ReadonlyMap<string, Scalar> {
  const out = new Map<string, Scalar>();
  s.fields.forEach((f, i) => {
    const { min, max, nulls } = columns[i]!;
    if (min?.exact === true && max?.exact === true && nulls?.exact === true && nulls.value === 0 && !min.value.isNull && cmpScalar(min.value, max.value) === 0) {
      try { out.set(f.name, cast(min.value, f.type) as Scalar); } catch (e) { if (!(e instanceof DataFusionError)) throw e; }
    } else if (rows?.exact === true && nulls?.exact === true && nulls.value === rows.value) out.set(f.name, Scalar.null(f.type));
  });
  return out;
}
/** Whether such constants alone show that no row passes. They tell nothing about columns the file does not have. */
function ruledOutBy(predicate: PhysicalExpr | null, known: ReadonlyMap<string, Scalar>, table: Schema, file: Schema): boolean {
  if (predicate === null || known.size === 0) return false;
  const used = columnsOf(predicate).filter((c) => known.has(c.name));
  if (used.length === 0 || used.some((c) => file.indexOf(c.name) < 0)) return false;
  try { const e = simplifyExpr(replaceColumns(predicate, known), table); return e.kind === 'literal' && e.value.value !== true; } catch (e) { if (!(e instanceof DataFusionError)) throw e; return false; }
}

// ---- what to read ----
/** The row groups that belong to the file's range of bytes. */
function inRange(f: ParquetFile, { range }: PartitionedFile, by: string | null): readonly RowGroup[] {
  if (range === null) return f.rowGroups;
  return f.rowGroups.filter((g) => {
    const c = g.meta.columns[0]!, first = c.dictionaryPageOffset ?? c.dataPageOffset, at = by === 'midpoint' ? Math.min(first, c.dataPageOffset) + Math.floor(g.compressedSize() / 2) : first;
    return at >= range.start && at < range.end;
  });
}
async function choose(source: ParquetSource, limit: number | null, inOrder: boolean, file: PartitionedFile, f: ParquetFile, predicate: PhysicalExpr | null, impossible: boolean, m: ParquetMetrics): Promise<readonly GroupAccess[]> {
  const o = source.options, on = (name: 'pruning' | 'enable_page_index' | 'bloom_filter_on_read'): boolean => o.bool(`execution.parquet.${name}`), all = inRange(f, file, o.get('execution.parquet.row_group_range_assignment')), { maxInList } = source;
  if (impossible && on('pruning')) { m.groups.addPruned(all.length, 0); return []; }
  const p = predicate === null ? null : PruningPredicate.build(predicate, f.schema, m.creationErrors, maxInList), pages = predicate !== null && on('enable_page_index') ? new PagePredicate(predicate, f.schema, maxInList) : null;
  let groups: readonly GroupAccess[] = pruneByStatistics(f, all, on('pruning') ? p : null, maxInList, m);
  if (groups.length === 0) return groups;
  const paged = pages !== null && !pages.isEmpty;
  if (paged && (groups.every((g) => g.full) || !pages.helps(f, groups))) m.noPageIndex();
  if (p !== null && on('bloom_filter_on_read')) groups = await pruneByBloomFilters(f, groups, p, m);
  const enough = inOrder ? null : limit;
  if (enough !== null) groups = pruneByLimit(groups, enough, m);
  if (paged && groups.length > 0) groups = await pages.prune(f, groups, enough, m);
  if (source.startWith !== null && groups.every((g) => g.ranges === null)) groups = sortByStatistics(f, groups, source.startWith);
  return source.reversed ? [...groups].reverse() : groups;
}

// ---- rows ----
/** Rows of a row group in ascending order, or null for all. */
type Rows = Int32Array | null;
/** Fewer rows than this between two that are wanted are decoded as well: skipping them takes longer. */
const SHORT = 32;
function runsOf(rows: Int32Array): RowRange[] {
  const out: RowRange[] = [], n = rows.length;
  for (let i = 0; i < n; ) {
    const start = rows[i]!;
    let last = start;
    for (i++; i < n && rows[i]! - last <= SHORT; i++) last = rows[i]!;
    out.push([start, last + 1]);
  }
  return out;
}
function rowsIn(ranges: readonly RowRange[]): Int32Array {
  const out = new Int32Array(ranges.reduce((n, [a, b]) => n + b - a, 0));
  let k = 0;
  for (const [a, b] of ranges) for (let i = a; i < b; i++) out[k++] = i;
  return out;
}
const pick = (from: Int32Array, idx: Int32Array): Int32Array => { const n = idx.length, out = new Int32Array(n); for (let i = 0; i < n; i++) out[i] = from[idx[i]!]!; return out; };

/** One conjunct of the predicate, over the columns read for it. */
interface RowFilter { readonly expr: PhysicalExpr; readonly plan: ReadPlan; readonly bytes: number; /** Columns that the output needs too: where the filter has them, and in the file. */ readonly shared: readonly (readonly [number, number])[] }
const over = (e: PhysicalExpr, at: ReadonlyMap<number, number>): PhysicalExpr => mapUp(e, (x) => (x.kind === 'column' ? new Column(x.name, at.get(x.index)!) : x));
const positions = (columns: readonly number[]): Map<number, number> => new Map(columns.map((c, i) => [c, i]));

/** Reads row groups of one file: first the columns of the filters, then the others for the rows that pass. */
class GroupReader {
  private readonly file: ParquetFile;
  private readonly plan: ReadPlan;
  private readonly projection: readonly ProjectionExpr[];
  private readonly input: Schema;
  private readonly out: Schema;
  private readonly filters: readonly RowFilter[];
  private readonly batchSize: number;
  private readonly m: ParquetMetrics;
  /** Position of each row group's first row in the file, if the rows' positions are asked for. */
  private readonly starts: readonly number[] | null;
  /** Whether to count the values that filters keep for the output. */
  private readonly counts: boolean;
  private readonly exactRuns: boolean;
  private filtering: boolean | null = null;
  constructor(file: ParquetFile, projection: readonly ProjectionExpr[], out: Schema, predicate: PhysicalExpr | null, cheapFirst: boolean, counts: boolean, exactRuns: boolean, batchSize: number, m: ParquetMetrics) {
    this.file = file; this.out = out; this.batchSize = batchSize; this.m = m; this.counts = counts; this.exactRuns = exactRuns;
    const es = projection.map((p) => p.expr), plan = (this.plan = readPlanOf(es, file)), at = positions(plan.columns), numbered = file.schema.fields.length, wanted = es.flatMap(columnsOf).find((c) => c.index >= numbered);
    if (wanted !== undefined) at.set(wanted.index, plan.columns.length);
    this.projection = projection.map((p) => ({ expr: over(p.expr, at), name: p.name }));
    this.input = file.projectedSchema(options(plan));
    let row = 0;
    this.starts = wanted === undefined ? null : file.rowGroups.map((g) => { const start = row; row += g.numRows; return start; });
    const filters = (predicate === null ? [] : conjunctsOf(predicate)).flatMap((e): RowFilter[] => {
      const p = filterPlanOf(e, file);
      if (p === null) return [];
      const from = positions(p.columns), leaves = p.leaves ?? p.columns.flatMap((c) => leavesOf(file.nodes[c]!));
      return [{ expr: over(e, from), plan: p, bytes: file.rowGroups.reduce((n, g) => n + g.compressedSize(leaves), 0), shared: p.columns.flatMap((c, i) => (file.leafOf(c) >= 0 && at.has(c) ? [[i, c] as const] : [])) }];
    });
    this.filters = cheapFirst ? filters.sort((a, b) => a.bytes - b.bytes) : filters;
  }
  /** Gives at most `limit` rows. */
  async *read({ group, ranges, full }: GroupAccess, limit: number): AsyncGenerator<RecordBatch, void, undefined> {
    const filter = this.filters.length > 0 && !full, fetched: ReadOptions['fetched'] = new Map(), { plan, starts } = this;
    if (this.filters.length > 0 && filter !== this.filtering) { this.filtering = filter; if (!filter) this.m.filterSkipped(1); }
    if (!filter && starts === null) { for await (const b of this.file.read({ ...options(plan), rowGroups: [group.index], batchSize: this.batchSize, limit, ...(ranges !== null && { rowRanges: () => ranges }) })) yield this.project(b); return; }
    let rows: Rows = ranges === null ? null : rowsIn(ranges), held: ReadonlyMap<number, Vector> = new Map();
    if (filter) ({ rows, held } = await this.filter(group, rows, limit, fetched));
    if (rows !== null && rows.length > limit) rows = rows.subarray(0, limit);
    const total = Math.min(limit, rows?.length ?? group.numRows), rest = { ...plan, columns: plan.columns.filter((c) => !held.has(c)) };
    let at = 0;
    for await (const b of this.batches(group, rest, rows, fetched, total)) {
      const n = b.numRows;
      let k = 0;
      const columns = plan.columns.map((c) => { const h = held.get(c); return h === undefined ? b.columns[k++]! : h.slice(at, n); });
      if (starts !== null) columns.push(this.numbers(starts[group.index]!, rows, at, n));
      yield this.project(new RecordBatch(this.input, columns, n));
      at += n;
    }
  }
  private project(b: RecordBatch): RecordBatch { return projectBatch(this.projection, this.out, b); }
  /** Positions of rows in the file. */
  private numbers(start: number, rows: Rows, at: number, n: number): Vector {
    const out = new Float64Array(n);
    for (let i = 0; i < n; i++) out[i] = start + (rows === null ? at + i : rows[at + i]!);
    return new Vector(D.Int64, n, out);
  }
  /** Reads some columns of just the given rows. */
  private async *batches({ index }: RowGroup, plan: ReadPlan, rows: Rows, fetched: ReadOptions['fetched'], limit = Infinity): AsyncGenerator<RecordBatch, void, undefined> {
    const { file, batchSize } = this, common = { ...options(plan), rowGroups: [index], batchSize, ...(fetched !== undefined && { fetched }) };
    if (rows === null) { yield* file.read({ ...common, limit }); return; }
    if (rows.length === 0) return;
    const runs = runsOf(rows);
    let run = 0, row = runs[0]![0], k = 0;
    for await (const b of file.read({ ...common, rowRanges: () => runs })) {
      const n = b.numRows, idx = new Int32Array(n);
      let hits = 0;
      for (let i = 0; i < n; ) {
        const end = runs[run]![1], stop = Math.min(n, i + end - row);
        for (; i < stop; i++, row++) if (rows[k] === row) { idx[hits++] = i; k++; }
        if (row === end && ++run < runs.length) row = runs[run]![0];
      }
      if (hits > 0) yield hits === n ? b : b.take(idx.subarray(0, hits));
    }
  }
  /** Finds the rows that pass, at most `limit`, and keeps the values that were read for that and are part of the output. */
  private async filter(group: RowGroup, rows: Rows, limit: number, fetched: ReadOptions['fetched']): Promise<{ readonly rows: Rows; readonly held: ReadonlyMap<number, Vector> }> {
    const { m, filters } = this, held = new Map<number, Vector>(), reads = !this.counts ? null : new CachedReads(group.numRows, this.batchSize, this.exactRuns);
    for (const [i, { expr, plan, shared }] of filters.entries()) {
      const last = i === filters.length - 1, found: Int32Array[] = [], parts = shared.map((): Vector[] => []);
      let at = 0, hits = 0;
      if (reads !== null) for (const [, c] of shared) reads.read(c, rows);
      for await (const b of this.batches(group, plan, rows, fetched)) {
        const n = b.numRows, stop = m.filterTime.time();
        let idx: Int32Array | null;
        try { idx = passing(expr.evaluate(b)); } catch (e) { throw e instanceof DataFusionError ? e.context('Error evaluating filter predicate') : e; } finally { stop(); }
        const kept = idx?.length ?? n;
        m.rowsPruned.add(n - kept);
        if (last) m.rowsMatched.add(kept);
        if (idx !== null && kept === n) idx = null;
        shared.forEach(([from], j) => { const v = b.columns[from]!; if (kept > 0) parts[j]!.push(idx === null ? v : v.take(idx)); });
        found.push(shifted(idx, n, at));
        at += n;
        hits += kept;
        if (last && hits >= limit) break;
      }
      const all = hits === (rows?.length ?? group.numRows), idx = all ? null : joined(found, hits);
      if (idx !== null) { for (const [c, v] of held) held.set(c, v.take(idx)); rows = rows === null ? idx : pick(rows, idx); }
      shared.forEach(([, c], j) => { held.set(c, concat(parts[j]!, this.file.schema.fields[c]!.type)); });
      if (hits === 0) return { rows: new Int32Array(0), held };
    }
    if (reads !== null) { for (const c of held.keys()) reads.read(c, rows !== null && rows.length > limit ? rows.subarray(0, limit) : rows); m.kept.add(reads.decoded); m.reused.add(reads.served); }
    return { rows, held };
  }
}
const options = ({ columns, leaves }: ReadPlan): Pick<ReadOptions, 'columns' | 'leaves'> => ({ columns, ...(leaves !== null && { leaves }) });
function shifted(idx: Int32Array | null, n: number, by: number): Int32Array {
  const out = new Int32Array(idx?.length ?? n);
  for (let i = 0; i < out.length; i++) out[i] = by + (idx === null ? i : idx[i]!);
  return out;
}
function joined(parts: readonly Int32Array[], n: number): Int32Array {
  if (parts.length === 1) return parts[0]!;
  const out = new Int32Array(n);
  let at = 0;
  for (const p of parts) { out.set(p, at); at += p.length; }
  return out;
}

/**
 * Counts the values that filters decode for the output and how many of them are used again, for the metrics. The
 * numbers are those of a reader that decodes and keeps such columns in batches of fixed size.
 */
class CachedReads {
  decoded = 0;
  served = 0;
  private readonly kept = new Set<string>();
  private readonly total: number;
  private readonly batchSize: number;
  private readonly exactRuns: boolean;
  constructor(total: number, batchSize: number, exactRuns: boolean) { this.total = total; this.batchSize = batchSize; this.exactRuns = exactRuns; }
  read(column: number, rows: Rows): void {
    const { total, batchSize } = this;
    let got = 0;
    for (const [start, end] of rows === null ? [[0, total] as const] : this.runs(rows)) {
      for (let at = start; at < end; ) {
        const batch = Math.floor(at / batchSize), stop = Math.min(end, (batch + 1) * batchSize, at + batchSize - got), key = `${column}/${batch}`;
        if (this.kept.has(key)) this.served += stop - at; else { this.kept.add(key); this.decoded += Math.min(batchSize, total - batch * batchSize); }
        got = (got + stop - at) % batchSize;
        at = stop;
      }
    }
  }
  /** Runs of rows that are read together: single runs, or whole stretches when there are many short ones. */
  private runs(rows: Int32Array): readonly RowRange[] {
    const out: [number, number][] = [], { total, batchSize } = this;
    let last = -1, count = 0;
    for (const r of rows) { if (last >= 0 && r === out.at(-1)![1]) out.at(-1)![1]++; else { count += r === 0 ? 1 : 2; out.push([r, r + 1]); } last = r; }
    if (rows.length > 0 && last !== total - 1) count++;
    const enough = Math.floor(total / 32) + 1;
    if (this.exactRuns || enough > total || count < enough) return out;
    const spans: RowRange[] = [];
    for (let i = 0; i < rows.length; i += batchSize) spans.push([rows[i]!, rows[Math.min(rows.length, i + batchSize) - 1]! + 1]);
    return spans;
  }
}
