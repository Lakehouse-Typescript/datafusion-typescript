// Ported from Apache DataFusion's datasource/{file_scan_config,file_stream,file,projection,table_schema}.rs (Apache-2.0).
/* Scans of files: what all formats have in common. */
import type { RecordBatch } from '../arrow/batch.ts';
import { type Field, Schema } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import type { Compression } from '../datasource/compression.ts';
import { type FileStore, LOCAL } from '../datasource/store.ts';
import type { Constraint } from '../logical/deps.ts';
import { constraintsText } from '../logical/plan.ts';
import { EquivalenceProperties, type Ordering, isReverse, ordering, orderingEquals, outputOrderText } from '../physical/equivalence.ts';
import { Column, Literal, type PhysicalExpr, type PhysicalSortKey, conjunctsOf, isVolatile, mapUp, placementOf, walk } from '../physical/expr.ts';
import type { Metric, MetricSet } from '../physical/metrics.ts';
import { type Partitioning, UnknownPartitioning, projectPartitioning } from '../physical/partitioning.ts';
import type { DisplayFormat, ExecutionPlan, TaskContext } from '../physical/plan.ts';
import { type ProjectionExpr, ProjectionMapping, columnProjection, columnsRead, projectBatch, projectOrdering, projectSchema, projectedStatistics, throughProjection } from '../physical/projection.ts';
import { type Statistics, exactly, inexactStatistics, isKnownEmpty, minus, roughly, unknownStatistics } from '../physical/statistics.ts';
import type { Config } from '../session/config.ts';
import { FileGroup, type PartitionedFile, groupsText, mayHoldNulls, ordersGroups, repartitionGroups, sortWithinGroups } from './file-group.ts';
import { DataSource, type SourceState } from './source.ts';

/** Columns stored in the files, followed by those whose values come from the files' paths and by those the reader makes up. */
export class TableSchema {
  readonly file: Schema;
  readonly partition: readonly Field[];
  readonly virtual: readonly Field[];
  readonly all: Schema;
  /** Without the columns that the reader makes up. */
  readonly stored: Schema;
  constructor(file: Schema, partition: readonly Field[] = [], virtual: readonly Field[] = []) {
    this.file = file; this.partition = partition; this.virtual = virtual;
    this.stored = partition.length === 0 ? file : new Schema([...file.fields, ...partition], file.metadata);
    this.all = virtual.length === 0 ? this.stored : new Schema([...this.stored.fields, ...virtual], file.metadata);
  }
}

export interface PushedFilters { readonly handled: readonly boolean[]; readonly source: FormatSource | null }
/** Reads the files of a scan in one format. Formats never change; they are rebuilt with other options. */
export abstract class FormatSource {
  abstract readonly type: string;
  readonly table: TableSchema;
  /** What to compute from the table's columns. */
  readonly projection: readonly ProjectionExpr[];
  constructor(table: TableSchema, projection: readonly ProjectionExpr[] | null) { this.table = table; this.projection = projection ?? columnProjection(table.all.fields.map((_, i) => i), table.all); }
  /** Rows this rules out may or may not be left out. */
  get filter(): PhysicalExpr | null { return null; }
  /** The part of the filter that every row passes. */
  get exactFilter(): PhysicalExpr | null { return null; }
  /** Whether a range of bytes of a file can be read by itself. */
  get splits(): boolean { return true; }
  /** What plans show about the format's options. */
  detail(_format: DisplayFormat): string { return ''; }
  abstract withProjection(ps: readonly ProjectionExpr[]): FormatSource;
  withFilters(filters: readonly PhysicalExpr[], _config: Config): PushedFilters { return { handled: filters.map(() => false), source: null }; }
  /** Reads rows in the given order, or at least so that those that come first in it are likely to be read first. */
  sortedBy(_keys: readonly PhysicalSortKey[], _eq: EquivalenceProperties): { readonly source: FormatSource; readonly exact: boolean } | null { return null; }
  /** The order in which partitions take files that any of them may read. */
  arrange(files: readonly PartitionedFile[]): readonly PartitionedFile[] { return files; }
  /** Prepares one partition's reading. The function returned reads a file, giving the projected columns. */
  abstract reader(run: FileRun): (file: PartitionedFile) => AsyncGenerator<RecordBatch, void, undefined>;
}
/** What a format needs to know to read the files of one partition. */
export interface FileRun { readonly scan: FileScan; readonly partition: number; readonly ctx: TaskContext; readonly metrics: MetricSet }

export interface FileScanOptions {
  readonly groups: readonly FileGroup[];
  readonly source: FormatSource;
  readonly known?: Statistics | null;
  readonly limit?: number | null;
  /** Keeps each partition's files in their order even if no order of the rows is known. */
  readonly preserveOrder?: boolean;
  /** Orders the rows of each group are said to have, in terms of the table. */
  readonly orderings?: readonly Ordering[];
  readonly outputPartitioning?: Partitioning | null;
  readonly compression?: Compression;
  readonly constraints?: readonly Constraint[];
  /** Where the files are. */
  readonly store?: FileStore;
}
export class FileScan extends DataSource {
  readonly groups: readonly FileGroup[];
  readonly source: FormatSource;
  /** Statistics of the whole table, before filters and projection. */
  readonly known: Statistics;
  readonly limit: number | null;
  readonly preserveOrder: boolean;
  readonly orderings: readonly Ordering[];
  readonly outputPartitioning: Partitioning | null;
  readonly compression: Compression;
  readonly constraints: readonly Constraint[];
  readonly store: FileStore;
  readonly schema: Schema;
  override readonly fetch: number | null;
  override readonly cooperative = true;
  override readonly measured = true;
  private eq: EquivalenceProperties | null = null;
  private valid_: readonly Ordering[] | null = null;
  constructor({ groups, source, known = null, limit = null, preserveOrder = false, orderings = [], outputPartitioning = null, compression = 'uncompressed', constraints = [], store = LOCAL }: FileScanOptions) {
    super();
    this.store = store;
    this.groups = groups; this.source = source; this.limit = limit; this.fetch = limit; this.orderings = orderings; this.outputPartitioning = outputPartitioning; this.compression = compression; this.constraints = constraints;
    this.preserveOrder = preserveOrder || orderings.length > 0;
    this.known = withKeyCounts(known ?? unknownStatistics(source.table.all), constraints);
    this.schema = projectSchema(source.projection, source.table.all);
  }
  with(o: Partial<FileScanOptions>): FileScan { return new FileScan({ ...this, ...o }); }
  private get table(): Schema { return this.source.table.all; }
  /** The orders that the files' statistics do not contradict. */
  private get valid(): readonly Ordering[] { return (this.valid_ ??= this.orderings.filter((o) => ordersGroups(this.groups, o, this.table, null))); }
  get equivalence(): EquivalenceProperties {
    if (this.eq !== null) return this.eq;
    const eq = new EquivalenceProperties(this.table, this.valid, this.constraints), { exactFilter: f, projection } = this.source;
    if (f !== null) for (const c of conjunctsOf(f)) if (c.kind === 'binary' && c.op === '=') eq.addEqual(c.left, c.right);
    return (this.eq = eq.project(ProjectionMapping.of(projection, this.table), this.schema));
  }
  get partitioning(): Partitioning {
    const n = this.groups.length, p = this.outputPartitioning;
    return p === null || p.count !== n ? new UnknownPartitioning(n) : projectPartitioning(p, ProjectionMapping.of(this.source.projection, this.table), new EquivalenceProperties(this.table));
  }
  override expressions(): readonly PhysicalExpr[] { const { filter, projection } = this.source; return [...(filter === null ? [] : [filter]), ...projection.map((p) => p.expr)]; }
  /** Positions in the table of the output's columns, or null if some are computed. */
  private get indices(): number[] | null {
    const out: number[] = [];
    for (const { expr } of this.source.projection) { if (expr.kind !== 'column') return null; out.push(expr.index); }
    return out;
  }
  private get outputOrderings(): Ordering[] {
    const at = this.indices, all = projectOrderings(this.orderings, this.schema);
    if (at === null) return this.groups.every((g) => g.files.length <= 1) ? all : [];
    return all.filter((o) => ordersGroups(this.groups, o, this.schema, at));
  }
  display(format: DisplayFormat): string {
    const { source: s, limit, schema, constraints } = this;
    if (format === 'tree') return `format=${s.type}\n${s.detail(format)}files=${this.groups.reduce((n, g) => n + g.files.length, 0)}\n`;
    return `file_groups=${groupsText(this.groups, format === 'verbose')}${schema.fields.length === 0 ? '' : `, projection=[${s.projection.map(shown).join(', ')}]`}${limit === null ? '' : `, limit=${limit}`}`
      + `${outputOrderText(this.outputOrderings)}${this.outputPartitioning === null ? '' : `, output_partitioning=${this.partitioning}`}${constraints.length === 0 ? '' : `, ${constraintsText(constraints)}`}, file_type=${s.type}${s.detail(format)}`;
  }
  statistics(partition: number | null): Statistics {
    const filtered = this.source.filter !== null && !isKnownEmpty(this.known);
    const s = partition !== null ? this.groups[partition]?.statistics ?? null : filtered ? inexactStatistics(this.known) : this.known;
    return s === null ? unknownStatistics(this.schema) : projectedStatistics(this.source.projection, s, this.table, this.schema);
  }
  override withFetch(limit: number | null): DataSource { return this.with({ limit }); }
  override withProjection(ps: readonly ProjectionExpr[]): DataSource | null {
    const inner = this.source.projection;
    return repeatsWork(inner, ps) ? null : this.with({ source: this.source.withProjection(ps.map((p) => ({ expr: throughProjection(p.expr, inner, true)!, name: p.name }))) });
  }
  override withFilters(filters: readonly PhysicalExpr[], config: Config): { readonly handled: readonly boolean[]; readonly source: DataSource | null } {
    const { handled, source } = this.source.withFilters(filters.map((f) => throughProjection(f, this.source.projection, true)!), config);
    return { handled, source: source === null ? null : this.with({ source }) };
  }
  override repartitioned(target: number, minSize: number, order: Ordering | null): DataSource | null {
    if (this.outputPartitioning !== null || this.compression !== 'uncompressed' || !this.source.splits) return null;
    const cut = (keep: boolean): FileScan | null => { const groups = repartitionGroups(this.groups, target, minSize, keep); return groups === null ? null : this.with({ groups }); };
    if (order === null) return cut(false);
    const even = cut(false);
    return even !== null && even.valid.length === this.valid.length && even.valid.every((o, i) => orderingEquals(o, this.valid[i]!)) ? even : cut(true);
  }

  // ---- order ----
  override sortedBy(keys: readonly PhysicalSortKey[]): { readonly source: DataSource; readonly exact: boolean } | null {
    const r = this.source.sortedBy(keys, this.equivalence);
    if (r === null) return this.sortedByStatistics(keys);
    const scan = this.rebuiltFor(r.source, r.exact, keys), exact = scan.orderings.length > 0;
    return { source: exact && !r.exact ? scan.with({ source: this.source }) : scan, exact };
  }
  /** Sorts the files too, and keeps the known orders only if they still hold. */
  private rebuiltFor(source: FormatSource, exact: boolean, keys: readonly PhysicalSortKey[]): FileScan {
    const wanted = ordering(keys), { preserveOrder } = this;
    if (wanted !== null && projectOrderings(this.orderings, this.schema).some((o) => isReverse(o, wanted))) {
      return this.with({ source, preserveOrder, groups: this.groups.map((g) => new FileGroup([...g.files].reverse())), orderings: [] });
    }
    const next = this.with({ source });
    if (wanted === null) return next.with({ orderings: [] });
    const { groups, disjoint } = sortWithinGroups(this.groups, wanted, next.schema, next.indices), sorted = next.with({ groups });
    const keep = disjoint && (exact || (!mayHoldNulls(groups, wanted, next.indices) && sorted.equivalence.satisfies(wanted)));
    return keep ? sorted : sorted.with({ orderings: [] });
  }
  private sortedByStatistics(keys: readonly PhysicalSortKey[]): { readonly source: DataSource; readonly exact: boolean } | null {
    const wanted = ordering(keys);
    if (wanted === null) return null;
    const { groups, changed, disjoint } = sortWithinGroups(this.groups, wanted, this.schema, this.indices);
    if (!changed) return null;
    const next = this.with({ groups });
    if (disjoint && this.orderings.length > 0 && !mayHoldNulls(groups, wanted, this.indices) && next.equivalence.satisfies(wanted)) return { source: next, exact: true };
    return { source: next.with({ orderings: [] }), exact: false };
  }

  // ---- reading ----
  /** The files that whichever partition is free takes next, unless each partition has to keep to its own. */
  override share(config: Config): SourceState {
    if (this.preserveOrder || this.outputPartitioning !== null || !config.bool('execution.enable_file_stream_work_stealing')) return null;
    return this.source.arrange(this.groups.flatMap((g) => g.files)).slice();
  }
  async *open(partition: number, ctx: TaskContext, plan: ExecutionPlan, shared: SourceState): AsyncGenerator<RecordBatch, void, undefined> {
    const metrics = ctx.metrics(plan), m = new StreamMetrics(metrics, partition), files = (shared as PartitionedFile[] | null) ?? this.groups[partition]!.files.slice();
    const read = this.source.reader({ scan: this, partition, ctx, metrics });
    let left = this.limit ?? Infinity;
    for (let f = files.shift(); f !== undefined; f = files.shift()) {
      m.open();
      try {
        for await (const b of read(f)) {
          m.data();
          if (b.numRows >= left) { if (shared === null) m.processed.add(files.length); yield b.numRows === left ? b : b.slice(0, left); return; }
          left -= b.numRows;
          yield b;
          m.resume();
        }
      } catch (e) { m.failed(); throw e; } finally { m.close(); }
    }
  }
}
/** How far a partition got with its files, and where its time went. */
class StreamMetrics {
  readonly processed: Metric;
  private readonly opening: Metric; private readonly untilData: Metric; private readonly scanning: Metric; private readonly processing: Metric;
  private readonly openErrors: Metric; private readonly scanErrors: Metric; private readonly opened: Metric;
  private since = 0; private started = false; private waiting = false;
  constructor(m: MetricSet, p: number) {
    this.opening = m.time('time_elapsed_opening', p); this.untilData = m.time('time_elapsed_scanning_until_data', p); this.scanning = m.time('time_elapsed_scanning_total', p); this.processing = m.time('time_elapsed_processing', p);
    const rows = { category: 'rows' } as const;
    this.openErrors = m.count('file_open_errors', p, rows); this.scanErrors = m.count('file_scan_errors', p, rows); this.opened = m.count('files_opened', p, rows); this.processed = m.count('files_processed', p, rows);
  }
  private lap(...to: Metric[]): void { const now = performance.now(), ns = (now - this.since) * 1e6; this.since = now; for (const t of to) t.add(ns); this.processing.add(ns); }
  open(): void { this.opened.add(1); this.since = performance.now(); this.started = false; this.waiting = true; }
  data(): void { if (this.started) this.lap(this.scanning); else this.lap(this.opening, this.untilData, this.scanning); this.started = true; this.waiting = false; }
  resume(): void { this.since = performance.now(); this.waiting = true; }
  failed(): void { (this.started ? this.scanErrors : this.openErrors).add(1); }
  close(): void { if (this.waiting) this.lap(this.started ? this.scanning : this.opening); this.processed.add(1); }
}
const shown = ({ expr, name }: ProjectionExpr): string => (expr.kind === 'column' && expr.name === name ? name : `${expr} as ${name}`);
const projectOrderings = (all: readonly Ordering[], s: Schema): Ordering[] => all.flatMap((o) => { const x = ordering(projectOrdering(o, s)); return x === null ? [] : [x]; });
/** A primary key or unique column has as many distinct values as it has values. */
function withKeyCounts(s: Statistics, constraints: readonly Constraint[]): Statistics {
  const columns = s.columns.slice();
  for (const { kind, columns: at } of constraints) {
    const c = at.length === 1 ? columns[at[0]!] : undefined;
    if (c !== undefined && c.distinct === null) columns[at[0]!] = { ...c, distinct: minus(s.rows, c.nulls ?? (kind === 'unique' ? roughly(0) : exactly(0))) };
  }
  return { ...s, columns };
}
/** Whether merging two projections would compute something expensive more than once. */
function repeatsWork(inner: readonly ProjectionExpr[], outer: readonly ProjectionExpr[]): boolean {
  const uses = inner.map(() => 0);
  for (const { expr } of outer) walk(expr, (e) => { if (e.kind === 'column') uses[e.index]!++; });
  return inner.some(({ expr }, i) => { const p = placementOf(expr); return uses[i]! > 1 && (isVolatile(expr) || (p !== 'column' && p !== 'leaf')); });
}

/** Puts the values that all rows of a file share into an expression: its partition columns and its name. */
export function forFile(e: PhysicalExpr, table: TableSchema, f: PartitionedFile): PhysicalExpr {
  const first = table.file.fields.length;
  return mapUp(e, (x) => {
    if (x.kind === 'column' && x.index >= first && x.index < first + table.partition.length) return new Literal(f.partition[x.index - first]!);
    return x.kind === 'call' && x.name === 'input_file_name' ? new Literal(Scalar.utf8(f.path)) : x;
  });
}
/** For formats that read whole columns: which of them a projection needs, and how to finish a file's batches. */
export class SplitProjection {
  /** Positions in the file's schema, ascending. */
  readonly columns: readonly number[];
  private readonly projection: readonly ProjectionExpr[];
  private readonly table: TableSchema;
  private readonly out: Schema;
  constructor(projection: readonly ProjectionExpr[], table: TableSchema) {
    this.projection = projection; this.table = table; this.out = projectSchema(projection, table.all);
    this.columns = columnsRead(projection.map((p) => p.expr)).filter((i) => i < table.file.fields.length);
  }
  /** What turns batches of just the columns read into the projected ones. */
  finisher(f: PartitionedFile): (b: RecordBatch) => RecordBatch {
    const at = new Map(this.columns.map((c, i) => [c, i])), ps = this.projection.map(({ expr, name }) => ({ expr: mapUp(forFile(expr, this.table, f), (x) => (x.kind === 'column' ? new Column(x.name, at.get(x.index)!) : x)), name }));
    if (ps.length === this.columns.length && ps.every((p, i) => p.expr.kind === 'column' && p.expr.index === i)) return (b) => b.withSchema(this.out);
    return (b) => projectBatch(ps, this.out, b);
  }
}
