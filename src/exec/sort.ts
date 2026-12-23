// Ported from Apache DataFusion's physical-plan/sorts/sort.rs and partial_sort.rs (Apache-2.0).
/* Sorting rows, all of them or just the first few. */
import { type RecordBatch, concatBatches } from '../arrow/batch.ts';
import { DataType as D } from '../arrow/datatype.ts';
import { runMarks, runStarts } from '../arrow/runs.ts';
import { type SortColumn, sortIndices } from '../arrow/sort.ts';
import { Vector } from '../arrow/vector.ts';
import type { Config } from '../session/config.ts';
import { type Ordering, orderingText } from '../physical/equivalence.ts';
import { DynamicFilter, type PhysicalExpr, type PhysicalSortKey, conjoin } from '../physical/expr.ts';
import { type InputDistributions, UnknownPartitioning } from '../physical/partitioning.ts';
import { type Cardinality, type ChildFilters, type DisplayFormat, ExecutionPlan, type FilterAnswer, type FilterOutcome, type FilterPhase, PlanProperties, type TaskContext, answerIfAll, passFilters, refuseFilters } from '../physical/plan.ts';
import { throughProjection } from '../physical/projection.ts';
import { type Statistics, type StatisticsOf, limitEach } from '../physical/statistics.ts';
import { FilterExec } from './filter.ts';
import { limited } from './limit.ts';
import { type ProjectionExec, projectionOver } from './project.ts';
import { type SharedThreshold, sharedThreshold, topK } from './topk.ts';

/** `prefix` is the part of the order that the input already has. */
interface PrefixInfo { readonly prefix: Ordering; readonly whole: boolean }
export interface SortOptions { readonly preserve?: boolean; readonly fetch?: number | null; readonly filter?: DynamicFilter | null }

/** Sort keys in terms of the input of a projection's output, or null where the projection drops what they need. */
export function keysThroughProjection(keys: Ordering, p: ProjectionExec): PhysicalSortKey[] | null {
  if (p.exprs.length >= p.input.schema.fields.length) return null;
  const out: PhysicalSortKey[] = [];
  for (const k of keys) { const e = throughProjection(k.expr, p.exprs, false); if (e === null) return null; out.push(k.withExpr(e)); }
  return out;
}
const sortTree = (keys: Ordering, fetch: number | null): string => `${orderingText(keys)}\n${fetch === null ? '' : `limit=${fetch}\n`}`;
/** Sort columns of a batch. */
export const sortColumns = (keys: Ordering, b: RecordBatch): SortColumn[] => keys.map((k) => ({ values: k.expr.column(b), descending: k.descending, nullsFirst: k.nullsFirst }));

/** Sorts its input, or with `fetch` finds its first rows. */
export class SortExec extends ExecutionPlan {
  readonly name = 'SortExec';
  readonly keys: Ordering;
  readonly input: ExecutionPlan;
  /** Sorts each partition by itself instead of all rows together. */
  readonly preserve: boolean;
  override readonly fetch: number | null;
  /** Tells plans below which rows can no longer be among the first ones. */
  readonly filter: DynamicFilter | null;
  private info: PrefixInfo | null = null;
  constructor(keys: Ordering, input: ExecutionPlan, { preserve = false, fetch = null, filter = null }: SortOptions = {}) {
    super();
    this.keys = keys;
    this.input = input;
    this.preserve = preserve;
    this.fetch = fetch;
    this.filter = fetch === null ? null : filter ?? new DynamicFilter(keys.map((k) => k.expr));
  }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new SortExec(this.keys, c[0]!, this); }
  withPreserve(preserve: boolean): SortExec { return new SortExec(this.keys, this.input, { ...this, preserve }); }
  override withFetch(fetch: number | null): SortExec { return new SortExec(this.keys, this.input, { ...this, fetch }); }
  get presorted(): PrefixInfo { return (this.info ??= this.input.equivalence.commonPrefix(this.keys)); }
  protected computeProperties(): PlanProperties {
    const { input, preserve, fetch } = this, { whole } = this.presorted, { properties: p } = input, eq = input.equivalence.clone();
    eq.reorder(this.keys);
    const emission = whole ? p.emission : 'final';
    const boundedness = fetch !== null && emission !== 'final' ? 'bounded' : whole || !input.isUnbounded ? p.boundedness : 'unboundedMemory';
    return new PlanProperties(eq, preserve ? p.partitioning : new UnknownPartitioning(1), { emission, boundedness });
  }
  display(format: DisplayFormat): string {
    const { keys, fetch, filter, preserve } = this;
    if (format === 'tree') return sortTree(keys, fetch);
    if (fetch === null) return `SortExec: expr=[${orderingText(keys)}], preserve_partitioning=[${preserve}]`;
    const now = filter!.current, { prefix } = this.presorted;
    return `SortExec: TopK(fetch=${fetch}), expr=[${orderingText(keys)}], preserve_partitioning=[${preserve}]${now.toString() === 'true' ? '' : `, filter=[${now}]`}${prefix.length === 0 ? '' : `, sort_prefix=[${orderingText(prefix)}]`}`;
  }
  override inputDistribution(): InputDistributions { return { each: [this.preserve ? 'unspecified' : 'single'] }; }
  override benefitsFromPartitioning(): readonly boolean[] { return [false]; }
  override expressions(): readonly PhysicalExpr[] { const e = this.keys.map((k) => k.expr); return this.filter === null ? e : [...e, this.filter]; }
  override dynamicFilters(): readonly DynamicFilter[] { return this.filter === null ? [] : [this.filter]; }
  override get cardinality(): Cardinality { return this.fetch === null ? 'equal' : 'lowerEqual'; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics { return limitEach(of(this.input, this.preserve ? partition : null), this.fetch, this.partitioning.count, partition); }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null {
    const keys = keysThroughProjection(this.keys, p);
    return keys === null ? null : new SortExec(keys, projectionOver(p, this.input), { preserve: this.preserve, fetch: this.fetch });
  }
  override filtersForChildren(phase: FilterPhase, parent: readonly PhysicalExpr[], config: Config): readonly ChildFilters[] {
    const f = this.fetch === null ? passFilters(parent, this.input) : refuseFilters(parent);
    return [phase === 'post' && this.filter !== null && config.bool('optimizer.enable_topk_dynamic_filter_pushdown') ? { ...f, own: [this.filter] } : f];
  }
  override acceptFilters(_phase: FilterPhase, o: FilterOutcome, _config: Config): FilterAnswer {
    if (this.fetch !== null) return answerIfAll(o);
    const left = conjoin(o.parent.filter((f) => !f.by.some(Boolean)).map((f) => f.filter));
    return left === null ? answerIfAll(o) : { handled: o.parent.map(() => true), plan: new SortExec(this.keys, new FilterExec(left, this.input), this) };
  }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { input, keys, fetch, filter } = this, { whole, prefix } = this.presorted, rows = input.execute(partition, ctx);
    if (whole) { yield* fetch === null ? rows : limited(rows, 0, fetch); return; }
    if (fetch !== null) {
      const shared = ctx.shared(this, (): SharedThreshold => sharedThreshold(filter!, this.partitioning.count));
      yield* topK(rows, { keys, prefix: prefix.length, fetch, schema: this.schema, shared, counter: ctx.analyze ? ctx.metrics(this).count('row_replacements', partition) : null }, ctx);
      return;
    }
    if (ctx.analyze) ctx.metrics(this).spills(partition);
    const all: RecordBatch[] = [];
    for await (const b of rows) if (b.numRows > 0) all.push(b);
    if (all.length > 0) yield* sorted(concatBatches(this.schema, all.splice(0)), keys, ctx);
  }
}
/** A sorted copy of the rows, a batch at a time. */
async function* sorted(b: RecordBatch, keys: Ordering, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  const order = sortIndices(sortColumns(keys, b), b.numRows);
  for (let i = 0; i < order.length; i += ctx.batchSize) yield b.take(order.subarray(i, i + ctx.batchSize));
}

/** Sorts input that already has the first keys in order, one group of equal prefixes after another. */
export class PartialSortExec extends ExecutionPlan {
  readonly name = 'PartialSortExec';
  readonly keys: Ordering;
  readonly input: ExecutionPlan;
  /** How many of the keys the input is sorted by. */
  readonly commonPrefix: number;
  readonly preserve: boolean;
  override readonly fetch: number | null;
  constructor(keys: Ordering, input: ExecutionPlan, commonPrefix: number, { preserve = false, fetch = null }: { readonly preserve?: boolean; readonly fetch?: number | null } = {}) {
    super();
    this.keys = keys;
    this.input = input;
    this.commonPrefix = commonPrefix;
    this.preserve = preserve;
    this.fetch = fetch;
  }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new PartialSortExec(this.keys, c[0]!, this.commonPrefix, this); }
  protected computeProperties(): PlanProperties {
    const { input } = this, { properties: p } = input, eq = input.equivalence.clone();
    eq.reorder(this.keys);
    return new PlanProperties(eq, this.preserve ? p.partitioning : new UnknownPartitioning(1), { emission: p.emission, boundedness: p.boundedness });
  }
  display(format: DisplayFormat): string {
    const { keys, fetch } = this;
    return format === 'tree' ? sortTree(keys, fetch) : `PartialSortExec: ${fetch === null ? '' : `TopK(fetch=${fetch}), `}expr=[${orderingText(keys)}], common_prefix_length=[${this.commonPrefix}]`;
  }
  override inputDistribution(): InputDistributions { return { each: [this.preserve ? 'unspecified' : 'single'] }; }
  override benefitsFromPartitioning(): readonly boolean[] { return [false]; }
  override expressions(): readonly PhysicalExpr[] { return this.keys.map((k) => k.expr); }
  override statistics(partition: number | null, of: StatisticsOf): Statistics { return of(this.input, partition); }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { input, keys, commonPrefix } = this, prefix = keys.slice(0, commonPrefix), suffix = keys.slice(commonPrefix);
    let left = this.fetch ?? Infinity, waiting: RecordBatch[] = [];
    const finish = (batches: readonly RecordBatch[]): RecordBatch => {
      const all = concatBatches(this.schema, batches), n = all.numRows, marks = runMarks(columnsFor(prefix, all), n), group = new Uint32Array(n);
      for (let i = 1; i < n; i++) group[i] = group[i - 1]! + marks[i]!;
      const order = sortIndices([{ values: new Vector(D.UInt32, n, group), descending: false, nullsFirst: false }, ...sortColumns(suffix, all)], n);
      const out = all.take(order.subarray(0, Math.min(n, left)));
      left -= out.numRows;
      return out;
    };
    if (left > 0) {
      for await (const b of input.execute(partition, ctx)) {
        if (b.numRows === 0) continue;
        // Rows of the last prefix may go on in the next batch; those before it are complete.
        const starts = runStarts(columnsFor(prefix, b), b.numRows), last = starts[starts.length - 2]!, before = waiting[waiting.length - 1];
        const changed = before !== undefined && runStarts(columnsFor(prefix, concatBatches(this.schema, [before.slice(before.numRows - 1), b.slice(0, 1)])), 2).length > 2;
        if (last === 0 && !changed) { waiting.push(b); continue; }
        const done = last > 0 ? [...waiting, b.slice(0, last)] : waiting;
        waiting = [last > 0 ? b.slice(last) : b];
        yield finish(done);
        if (left === 0) return;
      }
      if (waiting.length > 0) yield finish(waiting);
    }
  }
}
const columnsFor = (keys: Ordering, b: RecordBatch): Vector[] => keys.map((k) => k.expr.column(b));
