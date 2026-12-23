// Ported from Apache DataFusion's physical-plan/aggregates (Apache-2.0).
/* Computing aggregates, for one partition or, where that is the same, for all of them at once. */
import { RecordBatch } from '../arrow/batch.ts';
import { cmpRaw } from '../arrow/compare.ts';
import { valueType } from '../arrow/datatype.ts';
import { hashRows } from '../arrow/intern.ts';
import { Scalar, type Vector } from '../arrow/vector.ts';
import type { Accumulator } from '../functions/types.ts';
import type { AggregateFunctionExpr } from '../physical/aggregate.ts';
import { Binary, Literal, type PhysicalExpr, TRUE, pickRows } from '../physical/expr.ts';
import type { ExecutionPlan, TaskContext } from '../physical/plan.ts';
import { internalErr } from '../util/errors.ts';
import { type GroupKeys, RunKeys, RunTracker, SetKeys, TableKeys, WholeInput } from './aggregate-keys.ts';
import { Timers } from './aggregate-metrics.ts';
import { topGroups } from './aggregate-topk.ts';
import { type AggregateExec, readsState, returnsState } from './aggregate.ts';
import { mergePartitions, splitBatch } from './batches.ts';
import { CoalescePartitionsExec, RepartitionExec } from './partition.ts';

type Batches = AsyncGenerator<RecordBatch, void, undefined>;
export function runAggregate(plan: AggregateExec, partition: number, ctx: TaskContext): Batches {
  const { mode, groupBy, clustering, limit } = plan;
  if (limit?.kind === 'top') return topGroups(plan, limit, partition, ctx);
  if (readsState(mode) && groupBy.hasGroupingSet) throw internalErr(`Grouping sets must be expanded before ${mode} aggregation, which consumes partial state`);
  const partial = partialBelow(plan, ctx);
  if (partial !== null) return bothSteps(plan, partial, partition, ctx);
  return clustering === 'none' ? hashed(plan, partition, ctx) : clustered(plan, partition, ctx);
}

/** One aggregate of a plan, with the columns it reads. */
interface Call {
  readonly expr: AggregateFunctionExpr;
  readonly filter: PhysicalExpr | null;
  readonly args: readonly PhysicalExpr[];
  readonly orderBy: readonly PhysicalExpr[];
  /** Columns of the input that `args` and `orderBy` use. */
  readonly used: readonly number[];
}
function callsOf(plan: AggregateExec): Call[] {
  return plan.aggregates.map((expr, i) => {
    const args = expr.countsRows ? [] : expr.args, orderBy = expr.orderBy.map((k) => k.expr);
    return { expr, filter: plan.filters[i]!, args, orderBy, used: [...new Set([...args, ...orderBy].flatMap((e) => e.columns))] };
  });
}
/** Rows where a condition is true, or null if it is true for all. */
function rowsWhere(filter: PhysicalExpr, b: RecordBatch): Int32Array | null {
  const v = filter.column(b).plain(), n = b.numRows, valid = v.nullCount === 0 ? null : v.validBytes(), d = v.data as Uint8Array, out = new Int32Array(n);
  let k = 0;
  if (v.type.kind === 'Null') return out.subarray(0, 0);
  for (let i = 0; i < n; i++) { out[k] = i; k += valid === null ? d[i]! : d[i]! & valid[i]!; }
  return k === n ? null : out.slice(0, k);
}
function pick(groups: Int32Array, rows: Int32Array): Int32Array {
  const out = new Int32Array(rows.length);
  for (let i = 0; i < out.length; i++) out[i] = groups[rows[i]!]!;
  return out;
}

/** The groups found so far, and what has been computed for them. */
class Groups {
  readonly keys: GroupKeys;
  private readonly plan: AggregateExec;
  private readonly calls: readonly Call[];
  private readonly accumulators: readonly Accumulator[];
  private readonly timers: Timers | null;
  constructor(plan: AggregateExec, calls: readonly Call[], keys: GroupKeys, ctx: TaskContext, asState: boolean, timers: Timers | null) {
    this.plan = plan;
    this.calls = calls;
    this.keys = keys;
    this.timers = timers;
    this.accumulators = calls.map((c) => c.expr.createAccumulator(ctx.session, asState, !plan.groupBy.isGlobal));
  }
  get size(): number { return this.keys.size; }
  add(b: RecordBatch): void {
    if (readsState(this.plan.mode)) this.addState(b); else this.addRows(b);
    this.timers?.memory?.max(this.keys.byteSize() + this.accumulators.reduce((n, a) => n + (a.byteSize?.() ?? 0), 0));
  }
  private addRows(b: RecordBatch): void {
    const { calls, accumulators, timers: t } = this, sets = this.group(b), ready: { readonly args: readonly Vector[]; readonly orderBy: readonly Vector[]; readonly rows: Int32Array | null }[] = [];
    const all = t?.arguments?.time(), selections = new Map<string, Int32Array | null>();
    for (let i = 0; i < calls.length; i++) {
      const { filter, args, orderBy, used } = calls[i]!, stop = t?.calls[i]!.arguments.time();
      let rows: Int32Array | null = null;
      if (filter !== null) { const k = filter.key; if (!selections.has(k)) selections.set(k, rowsWhere(filter, b)); rows = selections.get(k)!; }
      const from = rows === null ? b : pickRows(b, rows, used);
      ready.push({ args: args.map((e) => e.column(from)), orderBy: orderBy.map((e) => e.column(from)), rows });
      stop?.();
    }
    all?.();
    const stop = t?.aggregation?.time();
    for (const groups of sets) {
      for (let i = 0; i < calls.length; i++) {
        const { args, orderBy, rows } = ready[i]!, one = t?.calls[i]!.update?.time();
        accumulators[i]!.update(args, rows === null ? groups : pick(groups, rows), this.size, orderBy);
        one?.();
      }
    }
    stop?.();
  }
  private addState(b: RecordBatch): void {
    const { calls, accumulators, timers: t } = this, [groups] = this.group(b), stop = t?.aggregation?.time();
    let at = this.plan.groupBy.exprs.length;
    for (let i = 0; i < calls.length; i++) {
      const width = calls[i]!.expr.stateFields.length, one = t?.calls[i]!.merge?.time();
      accumulators[i]!.merge!(b.columns.slice(at, at + width), groups!, this.size);
      at += width;
      one?.();
    }
    stop?.();
  }
  private group(b: RecordBatch): readonly Int32Array[] {
    const stop = this.timers?.groupIds?.time(), ids = this.keys.add(b);
    stop?.();
    return ids;
  }
  /** Adds the groups that exist without any rows. */
  addEmpty(): void { if (this.size === 0) this.keys.addEmpty?.(); }
  /** A row per group, with results or state. */
  result(asState: boolean): RecordBatch {
    const { size, timers: t } = this, stop = t?.emitting?.time(), columns = this.keys.columns().slice();
    this.accumulators.forEach((a, i) => {
      const one = t?.calls[i]![asState ? 'state' : 'evaluate']?.time();
      if (asState) columns.push(...a.state!(size)); else columns.push(a.evaluate(size));
      one?.();
    });
    stop?.();
    return new RecordBatch(this.plan.schema, columns, size);
  }
  /** The result so far of the only group. */
  current(i: number): Scalar { return Scalar.fromVector(this.accumulators[i]!.evaluate(1), 0); }
}
const keysFor = (plan: AggregateExec): GroupKeys => { const { groupBy, input } = plan; return groupBy.isGlobal ? new WholeInput() : groupBy.hasGroupingSet ? new SetKeys(groupBy, input.schema) : new TableKeys(groupBy.inputs, input.schema); };

/** Keeps all groups until the input ends. */
async function* hashed(plan: AggregateExec, partition: number, ctx: TaskContext): Batches {
  const { mode, groupBy, limit } = plan, asState = returnsState(mode), timers = ctx.analyze ? new Timers(plan, partition, ctx) : null, calls = callsOf(plan);
  const groups = new Groups(plan, calls, keysFor(plan), ctx, asState, timers), probe = mode === 'Partial' && !groupBy.isGlobal && !groupBy.hasGroupingSet ? new Probe(ctx) : null, bounds = boundsFor(plan, ctx);
  const input = plan.input.execute(partition, ctx);
  try {
    let skipping = false;
    for (let r = await input.next(); r.done !== true; r = await input.next()) {
      const b = r.value;
      if (b.numRows === 0) continue;
      timers?.reduction?.addRatio(0, b.numRows);
      groups.add(b);
      bounds?.tighten(groups);
      if (limit !== null && groups.size >= limit.limit) break;
      if (probe?.isPointless(b.numRows, groups.size) === true) { skipping = true; break; }
      await ctx.breathe();
    }
    if (!skipping) await input.return();
    if (!readsState(mode)) groups.addEmpty();
    for (const out of splitBatch(groups.result(asState), ctx.batchSize)) { timers?.reduction?.addRatio(out.numRows, 0); yield out; }
    if (!skipping) return;
    // Hardly any rows share a group, so the rest goes on as it is. The final step brings groups together.
    for await (const b of input) { if (b.numRows > 0) { timers?.skipped?.add(b.numRows); yield asGroups(plan, calls, b, ctx, timers); } }
  } finally { await input.return(); }
}
/** State with a group for every row. */
function asGroups(plan: AggregateExec, calls: readonly Call[], b: RecordBatch, ctx: TaskContext, timers: Timers | null): RecordBatch {
  const n = b.numRows, stopIds = timers?.groupIds?.time(), ids = new Int32Array(n), columns = plan.groupBy.inputs.map((e) => e.column(b));
  for (let i = 0; i < n; i++) ids[i] = i;
  stopIds?.();
  calls.forEach(({ expr, filter, args, orderBy, used }, i) => {
    const t = timers?.calls[i], stop = t?.arguments?.time(), rows = filter === null ? null : rowsWhere(filter, b), from = rows === null ? b : pickRows(b, rows, used), values = args.map((e) => e.column(from)), keys = orderBy.map((e) => e.column(from));
    stop?.();
    const one = t?.convert?.time(), a = expr.createAccumulator(ctx.session, true, true);
    a.update(values, rows ?? ids, n, keys);
    columns.push(...a.state!(n));
    one?.();
  });
  return new RecordBatch(plan.schema, columns, n);
}
/** Watches whether grouping before the final step is worth it. */
class Probe {
  private readonly minRows: number;
  private readonly maxRatio: number;
  private rows = 0;
  constructor({ config }: TaskContext) { this.minRows = config.num('execution.skip_partial_aggregation_probe_rows_threshold'); this.maxRatio = config.num('execution.skip_partial_aggregation_probe_ratio_threshold'); }
  isPointless(rows: number, groups: number): boolean { this.rows += rows; return this.maxRatio < 1 && this.rows >= this.minRows && groups / this.rows > this.maxRatio; }
}

/** For MIN and MAX of everything: lets plans below skip rows that cannot change the results any more. */
class Bounds {
  private readonly plan: AggregateExec;
  private readonly values: Scalar[];
  constructor(plan: AggregateExec) { this.plan = plan; this.values = plan.aggregates.map((a) => new Scalar(a.field.type, null)); }
  tighten(groups: Groups): void {
    const { values, plan: { aggregates } } = this;
    let changed = false;
    aggregates.forEach((a, i) => {
      const now = groups.current(i), old = values[i]!;
      if (now.isNull || (!old.isNull && !(cmpRaw(valueType(now.type), now.value, old.value) * (a.descending! ? 1 : -1) > 0))) return;
      values[i] = now;
      changed = true;
    });
    if (changed) this.plan.dynamicFilters()[0]!.update(values.some((v) => v.isNull) ? TRUE : aggregates.map((a, i): PhysicalExpr => new Binary(a.args[0]!, a.descending! ? '>' : '<', new Literal(values[i]!))).reduce((a, b) => new Binary(a, 'OR', b)));
  }
}
const boundsFor = (plan: AggregateExec, ctx: TaskContext): Bounds | null => (plan.dynamicFilters().length > 0 && ctx.config.bool('optimizer.enable_aggregate_dynamic_filter_pushdown') ? ctx.shared(plan, () => new Bounds(plan)) : null);

/** Returns groups as soon as the input has moved on to others. */
async function* clustered(plan: AggregateExec, partition: number, ctx: TaskContext): Batches {
  const { mode, groupBy, clustering, limit, input } = plan, asState = returnsState(mode), timers = ctx.analyze ? new Timers(plan, partition, ctx) : null, calls = callsOf(plan);
  if (mode === 'PartialReduce') throw internalErr('PartialReduce aggregation must use GroupClusteringMode::None');
  const prefix = clustering === 'full' ? groupBy.inputs : (clustering as readonly number[]).map((i) => groupBy.inputs[i]!), runs = new RunTracker(prefix);
  const fresh = (): Groups => new Groups(plan, calls, clustering === 'full' ? new RunKeys(groupBy.inputs) : keysFor(plan), ctx, asState, timers);
  let open = fresh(), found = 0;
  const finish = function* (): Generator<RecordBatch, void, undefined> {
    if (open.size === 0) return;
    found += open.size;
    for (const out of splitBatch(open.result(asState), ctx.batchSize)) { timers?.reduction?.addRatio(out.numRows, 0); yield out; }
    open = fresh();
  };
  for await (const b of input.execute(partition, ctx)) {
    if (b.numRows === 0) continue;
    timers?.reduction?.addRatio(0, b.numRows);
    const stop = timers?.groupIds?.time(), cut = runs.lastStart(b);
    stop?.();
    if (cut > 0) open.add(b.slice(0, cut));
    if (cut >= 0) { yield* finish(); open.add(b.slice(cut)); } else open.add(b);
    if (limit !== null && found + open.size >= limit.limit) break;
    await ctx.breathe();
  }
  yield* finish();
}

/**
 * The partial aggregate that a final one gets its state from, if both can be computed in one go for all partitions. In a
 * single thread that saves making and merging state. It must not matter that rows of several partitions are mixed.
 */
function partialBelow(plan: AggregateExec, ctx: TaskContext): AggregateExec | null {
  const { mode, groupBy, input, limit, clustering } = plan;
  if ((mode !== 'Final' && mode !== 'FinalPartitioned') || ctx.analyze || clustering !== 'none') return null;
  const partial = mode === 'Final' ? (input instanceof CoalescePartitionsExec && input.fetch === null ? input.input : null) : input instanceof RepartitionExec && input.to.kind === 'hash' && sameKeys(input.to.exprs, groupBy.inputs) ? input.input : null;
  if (!isStep(partial) || !plan.completes(partial) || partial.limit?.kind === 'top' || (partial.limit !== null) !== (limit !== null) || partial.aggregates.length !== plan.aggregates.length || partial.aggregates.some((a) => a.roundsWhenMerged || (a.preordered && partial.input.partitioning.count > 1))) return null;
  return groupBy.isGlobal && !partial.aggregates.some((a) => a.hasLargeState) ? null : partial;
}
const isStep = (p: ExecutionPlan | null): p is AggregateExec => p?.name === 'AggregateExec';
const sameKeys = (a: readonly PhysicalExpr[], b: readonly PhysicalExpr[]): boolean => a.length === b.length && a.every((e, i) => e.equals(b[i]!));
async function* bothSteps(plan: AggregateExec, partial: AggregateExec, partition: number, ctx: TaskContext): Batches {
  const parts = await ctx.shared(plan, () => computeAll(plan, partial, ctx));
  yield* parts(partition);
}
/** Groups the rows of all partitions. Returns a function that gives each partition the groups that belong there. */
async function computeAll(plan: AggregateExec, partial: AggregateExec, ctx: TaskContext): Promise<(partition: number) => Iterable<RecordBatch>> {
  const groups = new Groups(partial, callsOf(partial), keysFor(partial), ctx, false, null), limit = plan.limit?.limit ?? Infinity, count = plan.partitioning.count;
  let over = false;
  ctx.atEnd(() => { over = true; });
  for await (const b of mergePartitions(partial.input, ctx)) {
    if (b.numRows > 0) groups.add(b);
    if (over || groups.size >= limit) break;
    await ctx.breathe();
  }
  groups.addEmpty();
  const all = groups.result(false).withSchema(plan.schema);
  if (count === 1) return () => splitBatch(all, ctx.batchSize);
  if (ctx.shared(plan, () => false, 'mixed')) {
    // Whole batches for each partition, which takes no copying.
    const n = all.numRows, part = Math.ceil(n / ctx.batchSize / count) * ctx.batchSize, start = (p: number): number => Math.min(p * part, n);
    return (p) => splitBatch(all.slice(start(p), start(p + 1) - start(p)), ctx.batchSize);
  }
  const { rows, offsets } = byPartition(hashRows(all.columns.slice(0, plan.groupBy.exprs.length), all.numRows), count);
  return function* (p) { for (let at = offsets[p]!; at < offsets[p + 1]!; at += ctx.batchSize) yield all.take(rows.subarray(at, Math.min(at + ctx.batchSize, offsets[p + 1]!))); };
}
/** Rows arranged by the partition that their hash sends them to, as repartitioning does it. */
function byPartition(hashes: Uint32Array, count: number): { readonly rows: Int32Array; readonly offsets: Int32Array } {
  const n = hashes.length, offsets = new Int32Array(count + 1), rows = new Int32Array(n);
  for (let i = 0; i < n; i++) offsets[(hashes[i]! % count) + 1]!++;
  for (let p = 0; p < count; p++) offsets[p + 1]! += offsets[p]!;
  const next = offsets.slice(0, count);
  for (let i = 0; i < n; i++) rows[next[hashes[i]! % count]!++] = i;
  return { rows, offsets };
}
