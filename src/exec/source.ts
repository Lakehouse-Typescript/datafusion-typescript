// Ported from Apache DataFusion's datasource/{source,memory}.rs (Apache-2.0).
/* Scans: the operator all of them share, and the one over batches in memory. */
import type { RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import type { Constraint } from '../logical/deps.ts';
import type { Config } from '../session/config.ts';
import { EquivalenceProperties, type Ordering, ordering, orderingText } from '../physical/equivalence.ts';
import type { PhysicalExpr, PhysicalSortKey } from '../physical/expr.ts';
import { type Partitioning, UnknownPartitioning } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, type FilterAnswer, type FilterOutcome, type FilterPhase, PlanProperties, type SortPushdown, type TaskContext } from '../physical/plan.ts';
import { type ProjectionExpr, projectOrdering } from '../physical/projection.ts';
import { arrowSize } from '../arrow/size.ts';
import { type Statistics, UNKNOWN_COLUMN, exactly, unknownStatistics } from '../physical/statistics.ts';
import { splitBatch } from './batches.ts';
import type { ProjectionExec } from './project.ts';

/** What the partitions of one run of a scan share, such as the files still to be read. */
export type SourceState = unknown;
/** An immutable source of rows for `DataSourceExec`. It declares the operations it can perform for the plan. */
export abstract class DataSource {
  abstract readonly equivalence: EquivalenceProperties;
  abstract readonly partitioning: Partitioning;
  /** Gives other work a turn by itself. */
  readonly cooperative: boolean = false;
  /** Whether EXPLAIN ANALYZE shows the rows and the time of the scan. */
  readonly measured: boolean = false;
  readonly fetch: number | null = null;
  abstract display(format: DisplayFormat): string;
  abstract statistics(partition: number | null): Statistics;
  abstract open(partition: number, ctx: TaskContext, plan: ExecutionPlan, shared: SourceState): AsyncGenerator<RecordBatch, void, undefined>;
  withFetch(_limit: number | null): DataSource | null { return null; }
  /** This source computing the projection itself. */
  withProjection(_p: readonly ProjectionExpr[]): DataSource | null { return null; }
  /** Which filters the source applies completely, and the source that does so. */
  withFilters(filters: readonly PhysicalExpr[], _config: Config): { readonly handled: readonly boolean[]; readonly source: DataSource | null } { return { handled: filters.map(() => false), source: null }; }
  sortedBy(_keys: readonly PhysicalSortKey[]): { readonly source: DataSource; readonly exact: boolean } | null { return null; }
  repartitioned(_target: number, _minSize: number, _order: Ordering | null): DataSource | null { return null; }
  expressions(): readonly PhysicalExpr[] { return []; }
  share(_config: Config): SourceState { return null; }
}
/** Reads the rows of a `DataSource`: files or batches in memory. */
export class DataSourceExec extends ExecutionPlan {
  readonly name = 'DataSourceExec';
  readonly source: DataSource;
  override readonly fetch: number | null;
  private readonly constraints: readonly Constraint[] | null;
  constructor(source: DataSource, constraints: readonly Constraint[] | null = null) { super(); this.source = source; this.fetch = source.fetch; this.constraints = constraints; }
  get children(): readonly ExecutionPlan[] { return []; }
  withChildren(): ExecutionPlan { return this; }
  protected override get measured(): boolean { return this.source.measured; }
  private over(source: DataSource): DataSourceExec { return new DataSourceExec(source); }
  protected computeProperties(): PlanProperties {
    const { source: s, constraints } = this;
    let eq = s.equivalence;
    if (constraints !== null) { eq = eq.clone(); eq.constraints = constraints; }
    return new PlanProperties(eq, s.partitioning, { cooperative: s.cooperative });
  }
  display(format: DisplayFormat): string { return (format === 'tree' ? '' : 'DataSourceExec: ') + this.source.display(format); }
  override expressions(): readonly PhysicalExpr[] { return this.source.expressions(); }
  override repartitioned(target: number, config: Config): ExecutionPlan | null {
    const s = this.source.repartitioned(target, config.num('optimizer.repartition_file_min_size'), this.ordering);
    return s === null ? null : this.over(s);
  }
  override statistics(partition: number | null): Statistics { return this.source.statistics(partition); }
  override withFetch(limit: number | null): ExecutionPlan | null { const s = this.source.withFetch(limit); return s === null ? null : new DataSourceExec(s, this.constraints); }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null { const s = this.source.withProjection(p.exprs); return s === null ? null : this.over(s); }
  override acceptFilters(_phase: FilterPhase, o: FilterOutcome, config: Config): FilterAnswer {
    const { handled, source } = this.source.withFilters(o.parent.map((p) => p.filter), config);
    return { handled, plan: source === null ? null : this.over(source) };
  }
  override sortedBy(keys: readonly PhysicalSortKey[]): SortPushdown | null { const r = this.source.sortedBy(keys); return r === null ? null : { plan: this.over(r.source), exact: r.exact }; }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const shared = ctx.shared(this, () => this.source.share(ctx.config), 'source');
    const size = ctx.batchSize, split = this.source.measured ? ctx.metrics(this).count('batches_split', partition, { category: 'rows' }) : null;
    for await (const b of this.source.open(partition, ctx, this, shared)) {
      if (b.numRows > size) split?.add(Math.ceil(b.numRows / size));
      yield* splitBatch(b, size);
    }
  }
}

export interface MemoryOptions { readonly projection?: readonly number[] | null; readonly orderings?: readonly Ordering[]; readonly showSizes?: boolean; readonly fetch?: number | null }
/** Batches in memory, as lists of batches per partition. */
export class MemorySource extends DataSource {
  readonly partitions: readonly (readonly RecordBatch[])[];
  readonly schema: Schema;
  readonly projection: readonly number[] | null;
  /** Orders that hold within each partition, in terms of the output. */
  readonly orderings: readonly Ordering[];
  readonly showSizes: boolean;
  override readonly fetch: number | null;
  override readonly cooperative = true;
  private readonly out: Schema;
  constructor(partitions: readonly (readonly RecordBatch[])[], schema: Schema, { projection = null, orderings = [], showSizes = true, fetch = null }: MemoryOptions = {}) {
    super();
    this.partitions = partitions;
    this.schema = schema;
    this.projection = projection;
    this.orderings = orderings;
    this.showSizes = showSizes;
    this.fetch = fetch;
    this.out = projection === null ? schema : schema.project(projection);
  }
  private with(o: MemoryOptions): MemorySource { return new MemorySource(this.partitions, this.schema, { ...this, ...o }); }
  /** With orders given in terms of the whole table. */
  withOrderings(list: readonly Ordering[]): MemorySource { return this.with({ orderings: this.projection === null ? list : reorder(list, this.out) }); }
  get equivalence(): EquivalenceProperties { return new EquivalenceProperties(this.out, this.orderings); }
  get partitioning(): Partitioning { return new UnknownPartitioning(this.partitions.length); }
  display(format: DisplayFormat): string {
    const { partitions: ps, orderings: [o], fetch } = this;
    if (format === 'tree') { let rows = 0, bytes = 0; for (const b of ps.flat()) { rows += b.numRows; bytes += b.columns.reduce((n, c) => n + arrowSize(c), 0); } return `format=memory\nrows=${rows}\nbytes=${bytes}\n`; }
    return `partitions=${ps.length}${this.showSizes ? `, partition_sizes=[${ps.map((p) => p.length).join(', ')}]` : ''}${fetch === null ? '' : `, fetch=${fetch}`}${o === undefined ? '' : `, output_ordering=${orderingText(o)}`}`;
  }
  statistics(partition: number | null): Statistics {
    const all = partition === null ? this.partitions.flat() : this.partitions[partition];
    if (all === undefined) return unknownStatistics(this.out);
    const columns = this.projection ?? this.schema.fields.map((_, i) => i), nulls = columns.map(() => 0);
    let rows = 0, bytes = 0;
    for (const b of all) { rows += b.numRows; columns.forEach((c, i) => { const v = b.columns[c]!; bytes += arrowSize(v); nulls[i]! += v.nullCount; }); }
    return { rows: exactly(rows), bytes: exactly(bytes), columns: nulls.map((n) => ({ ...UNKNOWN_COLUMN, nulls: exactly(n) })) };
  }
  override withFetch(fetch: number | null): DataSource { return this.with({ fetch }); }
  override withProjection(ps: readonly ProjectionExpr[]): DataSource | null {
    const indices: number[] = [];
    for (const { expr, name } of ps) { if (expr.kind !== 'column' || expr.name !== name) return null; indices.push(this.projection === null ? expr.index : this.projection[expr.index]!); }
    return this.with({ projection: indices, orderings: reorder(this.orderings, this.schema.project(indices)) });
  }
  override repartitioned(target: number, _minSize: number, order: Ordering | null): DataSource | null {
    const { partitions: ps } = this;
    if (ps.length === 0 || ps.length >= target || ps.reduce((n, p) => n + p.length, 0) < target) return null;
    if (order !== null && !this.equivalence.satisfies(order)) return null;
    return new MemorySource(order === null ? spread(ps.flat(), target) : cut(ps, target), this.schema, { projection: this.projection });
  }
  async *open(partition: number): AsyncGenerator<RecordBatch, void, undefined> {
    const { projection, out } = this;
    let left = this.fetch ?? Infinity;
    for (const b of this.partitions[partition]!) {
      if (left <= 0) return;
      const p = projection === null ? b : b.project(projection);
      yield (p.numRows > left ? p.slice(0, left) : p).withSchema(out);
      left -= p.numRows;
    }
  }
}
const reorder = (list: readonly Ordering[], s: Schema): Ordering[] => list.flatMap((o) => { const x = ordering(projectOrdering(o, s)); return x === null ? [] : [x]; });
const rowsOf = (bs: readonly RecordBatch[]): number => bs.reduce((n, b) => n + b.numRows, 0);
/** Largest batches first, filling one partition after the other. */
function spread(batches: readonly RecordBatch[], target: number): RecordBatch[][] {
  const total = rowsOf(batches), out: RecordBatch[][] = Array.from({ length: target }, () => []);
  let goal = Math.ceil(total / target), seen = 0, here = 0, i = 0;
  for (const b of batches.slice().sort((x, y) => y.numRows - x.numRows)) {
    i = Math.min(i, target - 1);
    out[i]!.push(b);
    here += b.numRows;
    seen += b.numRows;
    if (here >= goal) { i++; here = 0; if (seen < total) goal = Math.ceil((total - seen) / (target - i)); }
  }
  return out;
}
/** Cuts the partitions with most rows in two until there are enough, so that each stays sorted. */
function cut(ps: readonly (readonly RecordBatch[])[], target: number): (readonly RecordBatch[])[] {
  const more = target - ps.length, parts = ps.map((batches, i) => ({ at: i + more * i, batches, whole: false }));
  for (let k = 0; k < more; k++) {
    for (;;) {
      const open = parts.filter((p) => !p.whole);
      if (open.length === 0) break;
      const p = open.reduce((a, b) => (rowsOf(b.batches) > rowsOf(a.batches) ? b : a));
      if (p.batches.length <= 1) { p.whole = true; continue; }
      const half = Math.trunc(rowsOf(p.batches) / 2), a: RecordBatch[] = [], b: RecordBatch[] = [];
      let n = 0;
      for (const x of p.batches) if (n < half) { a.push(x); n += x.numRows; } else b.push(x);
      parts.splice(parts.indexOf(p), 1, { at: p.at, batches: a, whole: false }, { at: p.at + 1, batches: b, whole: false });
      break;
    }
  }
  return parts.sort((a, b) => a.at - b.at).map((p) => p.batches);
}
