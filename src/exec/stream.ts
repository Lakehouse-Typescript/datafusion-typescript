// Ported from Apache DataFusion's physical-plan/{streaming,memory}.rs (Apache-2.0).
/* Scans of rows that are made while they are read, possibly without end. */
import type { RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import { EquivalenceProperties, type Ordering, outputOrderText } from '../physical/equivalence.ts';
import type { PhysicalSortKey } from '../physical/expr.ts';
import { type Partitioning, RoundRobin, UnknownPartitioning, projectPartitioning } from '../physical/partitioning.ts';
import { type Boundedness, type DisplayFormat, ExecutionPlan, PlanProperties, type TaskContext } from '../physical/plan.ts';
import { ProjectionMapping, throughProjection } from '../physical/projection.ts';
import { internalErr, planErr } from '../util/errors.ts';
import { limited } from './limit.ts';
import { type ProjectionExec, asColumns, keepsNames } from './project.ts';

abstract class Source extends ExecutionPlan {
  get children(): readonly ExecutionPlan[] { return []; }
  withChildren(): ExecutionPlan { return this; }
}
/** One partition of a `StreamingTableExec`. */
export interface PartitionStream { readonly schema: Schema; open(ctx: TaskContext, fetch?: number | null): AsyncGenerator<RecordBatch, void, undefined> }
/** What is known about the rows of a `StreamingTableExec`. */
export interface StreamingOptions {
  readonly projection?: readonly number[] | null;
  /** Orders of the projected rows. */
  readonly orderings?: readonly Ordering[];
  readonly infinite?: boolean;
  readonly fetch?: number | null;
  readonly partitioning?: Partitioning | null;
}
/** Reads rows from code, one stream for each partition. */
export class StreamingTableExec extends Source {
  readonly name = 'StreamingTableExec';
  readonly tableSchema: Schema;
  readonly partitions: readonly PartitionStream[];
  readonly projection: readonly number[] | null;
  readonly orderings: readonly Ordering[];
  readonly infinite: boolean;
  override readonly fetch: number | null;
  private readonly spread: Partitioning;
  constructor(schema: Schema, partitions: readonly PartitionStream[], { projection = null, orderings = [], infinite = false, fetch = null, partitioning = null }: StreamingOptions = {}) {
    super();
    if (partitions.some((p) => !p.schema.equals(schema))) throw planErr('Mismatch between schema and batches');
    if (partitioning !== null && partitioning.count !== partitions.length) throw planErr(`Output partitioning has ${partitioning.count} partitions but stream has ${partitions.length} partitions`);
    this.tableSchema = schema;
    this.partitions = partitions;
    this.projection = projection;
    this.orderings = orderings;
    this.infinite = infinite;
    this.fetch = fetch;
    this.spread = partitioning ?? new UnknownPartitioning(partitions.length);
  }
  private with(o: StreamingOptions): StreamingTableExec { return new StreamingTableExec(this.tableSchema, this.partitions, { ...this, partitioning: this.spread, ...o }); }
  protected computeProperties(): PlanProperties {
    const s = this.projection === null ? this.tableSchema : this.tableSchema.project(this.projection);
    return new PlanProperties(new EquivalenceProperties(s, this.orderings), this.spread, { cooperative: true, boundedness: this.infinite ? 'unbounded' : 'bounded' });
  }
  display(format: DisplayFormat): string {
    const { infinite, fetch, spread } = this, names = this.schema.names();
    if (format === 'tree') return `${infinite ? 'infinite=true\n' : ''}limit=${fetch ?? 'None'}`;
    return `StreamingTableExec: partition_sizes=${this.partitions.length}${names.length === 0 ? '' : `, projection=[${names.join(', ')}]`}${infinite ? ', infinite_source=true' : ''}`
      + `${fetch === null ? '' : `, fetch=${fetch}`}${spread instanceof UnknownPartitioning ? '' : `, output_partitioning=${spread}`}${outputOrderText(this.orderings)}`;
  }
  override withFetch(fetch: number | null): ExecutionPlan { return this.with({ fetch }); }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null {
    const columns = keepsNames(p) ? asColumns(p) : null;
    if (columns === null) return null;
    const orderings: Ordering[] = [];
    for (const o of this.orderings) {
      const keys: PhysicalSortKey[] = [];
      for (const k of o) { const e = throughProjection(k.expr, p.exprs, false); if (e === null) return null; keys.push(k.withExpr(e)); }
      orderings.push(keys);
    }
    const projection = columns.map(({ column }) => (this.projection === null ? column.index : this.projection[column.index]!));
    return this.with({ projection, orderings, partitioning: projectPartitioning(this.spread, ProjectionMapping.of(p.exprs, this.schema), this.equivalence) });
  }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { return limited(this.projected(partition, ctx), 0, this.fetch); }
  private async *projected(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { projection } = this;
    for await (const b of this.partitions[partition]!.open(ctx, this.fetch)) yield projection === null ? b : b.project(projection);
  }
}

/** Makes batches on demand. Every call of `batches` starts from the beginning. */
export interface BatchGenerator { readonly boundedness?: Boundedness; batches(): Iterable<RecordBatch>; toString(): string }
export interface LazyOptions { readonly projection?: readonly number[] | null; readonly orderings?: readonly Ordering[]; readonly partitioning?: Partitioning | null }
/** One partition per generator. */
export class LazyMemoryExec extends Source {
  readonly name = 'LazyMemoryExec';
  readonly generators: readonly BatchGenerator[];
  private readonly out: Schema;
  private readonly options: LazyOptions;
  /** `orderings` are those of the projected rows. */
  constructor(schema: Schema, generators: readonly BatchGenerator[], options: LazyOptions = {}) {
    super();
    const { projection = null, partitioning = null } = options;
    if (partitioning !== null && partitioning.count !== generators.length) throw internalErr(`Assertion failed: partition_count == generator_count: Partition count must match generator count: ${partitioning.count} != ${generators.length}`);
    this.generators = generators;
    this.options = options;
    this.out = projection === null ? schema : schema.project(projection);
  }
  protected computeProperties(): PlanProperties {
    const { orderings = [], partitioning = null } = this.options;
    return new PlanProperties(new EquivalenceProperties(this.out, orderings), partitioning ?? new RoundRobin(this.generators.length), { cooperative: true, hidesOrdering: true, boundedness: worst(this.generators.map((g) => g.boundedness ?? 'bounded')) });
  }
  display(format: DisplayFormat): string { const g = this.generators.join(', '); return format === 'tree' ? `batch_generators=${g}\n` : `LazyMemoryExec: partitions=${this.generators.length}, batch_generators=[${g}]`; }
  protected async *run(partition: number): AsyncGenerator<RecordBatch, void, undefined> {
    const { projection = null } = this.options;
    for (const b of this.generators[partition]!.batches()) yield projection === null ? b : b.project(projection);
  }
}
const worst = (bs: readonly Boundedness[]): Boundedness => (bs.includes('unboundedMemory') ? 'unboundedMemory' : bs.includes('unbounded') ? 'unbounded' : 'bounded');
