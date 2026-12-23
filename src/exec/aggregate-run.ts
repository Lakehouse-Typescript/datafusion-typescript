// Ported from Apache DataFusion's physical-plan/aggregates (Apache-2.0).
/* Computing aggregates, for one partition or, where that is the same, for all of them at once. */
import { RecordBatch, concatBatches } from '../arrow/batch.ts';
import { cmpRaw } from '../arrow/compare.ts';
import { Schema, hasFloat, isFloat, valueType } from '../arrow/datatype.ts';
import { hashRows } from '../arrow/intern.ts';
import { batchSize, room, sizeExact, sizeFor, widthOf } from '../arrow/size.ts';
import { Scalar, type Vector } from '../arrow/vector.ts';
import type { Accumulator } from '../functions/types.ts';
import type { AggregateFunctionExpr } from '../physical/aggregate.ts';
import { Binary, Literal, type PhysicalExpr, PhysicalSortKey, TRUE, pickRows } from '../physical/expr.ts';
import type { ExecutionPlan, TaskContext } from '../physical/plan.ts';
import { internalErr } from '../util/errors.ts';
import { type GroupKeys, RunKeys, RunTracker, SetKeys, TableKeys, WholeInput } from './aggregate-keys.ts';
import { Timers } from './aggregate-metrics.ts';
import { SpilledGroups } from './aggregate-spill.ts';
import { topGroups } from './aggregate-topk.ts';
import { type AggregateExec, readsState, returnsState } from './aggregate.ts';
import { mergePartitions, splitBatch } from './batches.ts';
import type { MemoryReservation } from './memory.ts';
import { CoalescePartitionsExec, RepartitionExec } from './partition.ts';

type Batches = AsyncGenerator<RecordBatch, void, undefined>;
export function runAggregate(plan: AggregateExec, partition: number, ctx: TaskContext): Batches {
  const { mode, groupBy, clustering, limit } = plan;
  if (limit?.kind === 'top') return topGroups(plan, limit, partition, ctx);
  if (readsState(mode) && groupBy.hasGroupingSet) throw internalErr(`Grouping sets must be expanded before ${mode} aggregation, which consumes partial state`);
  const partial = partialBelow(plan, ctx);
  if (partial !== null) return bothSteps(plan, partial, partition, ctx);
  // All of this happens before any partition runs: then there is room for the empty tables of all. Without it, the first to run says so.
  const step = stepOf(plan), input = plan.input.execute(partition, ctx), memory = memoryFor(plan, partition, ctx);
  if (memory.limited) memory.tryGrow(new Groups(step, callsOf(plan), tableFor(step), ctx, true, null).byteSize(false));
  return clustering === 'none' ? hashed(plan, input, partition, ctx, memory) : clustered(plan, input, partition, ctx, memory);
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

/** What to compute: that of a plan, or just the last part of it if the state of its groups went to disk. */
interface Step extends Pick<AggregateExec, 'mode' | 'groupBy' | 'clustering' | 'limit' | 'schema'> {
  /** Schema of the rows to read. */
  readonly from: Schema;
}
const stepOf = ({ mode, groupBy, clustering, limit, schema, input }: AggregateExec): Step => ({ mode, groupBy, clustering, limit, schema, from: input.schema });

/** Functions that return the very lists in which they collect their results, with the room these have. */
const AS_KEPT = new Set(['count', 'sum', 'avg', 'min', 'max', 'bit_and', 'bit_or', 'bit_xor', 'stddev', 'stddev_pop', 'var', 'var_pop', 'first_value', 'last_value']);
/** The groups found so far, and what has been computed for them. */
class Groups {
  readonly keys: GroupKeys;
  private readonly plan: Step;
  private readonly calls: readonly Call[];
  private readonly accumulators: readonly Accumulator[];
  private readonly timers: Timers | null;
  private readonly older: boolean;
  /** Rows of the longest batch. */
  private longest = 0;
  /** Groups that lists with a value per group have room for. They at least double when they are full. */
  private space = 0;
  private readonly measures: boolean;
  constructor(plan: Step, calls: readonly Call[], keys: GroupKeys, ctx: TaskContext, asState: boolean, timers: Timers | null) {
    this.plan = plan;
    this.calls = calls;
    this.keys = keys;
    this.timers = timers;
    this.measures = ctx.measures;
    this.older = !ctx.config.bool('execution.enable_migration_aggregate');
    this.accumulators = calls.map((c) => c.expr.createAccumulator(ctx.session, asState, !plan.groupBy.isGlobal));
  }
  get size(): number { return this.keys.size; }
  add(b: RecordBatch): void {
    if (b.numRows > this.longest) this.longest = b.numRows;
    if (readsState(this.plan.mode)) this.addState(b); else this.addRows(b);
    if (this.size > this.space) this.space = Math.max(4, 2 * this.space, this.size);
    if (this.timers?.memory != null) this.timers.memory.max(this.oldSize());
  }
  /** Bytes that DataFusion takes for the same groups, and for sorting them if they may have to go to disk. */
  byteSize(sorted: boolean): number { return this.older ? this.oldSize() : this.dataSize() + (this.plan.groupBy.isGlobal ? 0 : 8 * this.longest) + (sorted ? 4 * this.size : 0); }
  private dataSize(): number { return Math.ceil(this.accumulators.reduce((n, a) => n + (a.byteSize?.() ?? 0), this.keys.byteSize())); }
  /** DataFusion's older implementation takes as much again for sorting. */
  private oldSize(): number { const n = this.dataSize(); return (this.plan.mode === 'Partial' || this.plan.clustering === 'full' ? n : 2 * n) + 8 * this.longest; }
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
  result(asState: boolean, schema: Schema = this.plan.schema): RecordBatch {
    const { size, timers: t } = this, stop = t?.emitting?.time(), columns = this.keys.columns().slice();
    if (this.measures && !this.plan.groupBy.isGlobal) for (const c of columns) sizeFor(c, Math.max(128, room(size)));
    this.accumulators.forEach((a, i) => {
      const one = t?.calls[i]![asState ? 'state' : 'evaluate']?.time(), own = asState ? a.state!(size) : [a.evaluate(size)];
      if (this.measures) for (const c of own) if (widthOf(c.type) !== null && (asState || AS_KEPT.has(this.calls[i]!.expr.func.name))) sizeFor(c, this.space); else sizeExact([c]);
      columns.push(...own);
      one?.();
    });
    stop?.();
    return new RecordBatch(schema, columns, size);
  }
  /** The result so far of the only group. */
  current(i: number): Scalar { return Scalar.fromVector(this.accumulators[i]!.evaluate(1), 0); }
}
const keysFor = ({ groupBy, from }: Step): GroupKeys => (groupBy.isGlobal ? new WholeInput() : groupBy.hasGroupingSet ? new SetKeys(groupBy, from) : new TableKeys(groupBy.inputs, from));
const tableFor = (step: Step): GroupKeys => (step.clustering === 'full' ? new RunKeys(step.groupBy.inputs, step.from) : keysFor(step));

/** Schema of the state of a plan's groups. */
const stateSchema = ({ mode, groupBy, input, aggregates, inputSchema }: AggregateExec): Schema => (readsState(mode) ? input.schema : new Schema([...groupBy.fields(input.schema), ...aggregates.flatMap((a) => a.stateFields)], inputSchema.metadata));
/** Memory for the groups of one partition, under the name of the operator that has them in DataFusion. */
function memoryFor(plan: AggregateExec, partition: number, ctx: TaskContext): MemoryReservation {
  const { mode, clustering, groupBy, aggregates } = plan, step = mode === 'FinalPartitioned' ? 'Final' : mode === 'SinglePartitioned' ? 'Single' : mode, hash = clustering === 'none', at = `[${partition}]`;
  if (groupBy.isGlobal) return ctx.reserve(`AggregateStream${at}`);
  if (!ctx.config.bool('execution.enable_migration_aggregate')) return ctx.reserve(`GroupedHashAggregateStream${at} (${aggregates.map((a) => a.name).join(', ')})`, clustering !== 'full');
  return ctx.reserve(hash ? `${step}HashAggregateStream${at}` : `Clustered${step}AggregateStream${at}`, clustering !== 'full' || step === 'Final');
}
/** Where the state of a plan's groups goes when memory runs out. */
function spillsFor(plan: AggregateExec, partition: number, ctx: TaskContext, timers: Timers | null): SpilledGroups {
  const { groupBy, mode, clustering } = plan, groups = groupBy.outputs(), first = typeof clustering === 'string' ? [] : clustering, order = plan.equivalence.outputOrdering ?? [];
  const keys = [...first, ...groups.map((_, i) => i).filter((i) => !first.includes(i))].map((i) => { const e = groups[i]!; return order.find((k) => k.expr.equals(e)) ?? new PhysicalSortKey(e, false, true); });
  return new SpilledGroups(timers?.spiller ?? ctx.spiller(plan, stateSchema(plan), partition), keys, `${clustering === 'none' ? (readsState(mode) ? 'FinalHash' : 'SingleHash') : readsState(mode) ? 'ClusteredFinal' : 'ClusteredSingle'}AggregateSpill`, ctx);
}
/** Returns a batch in pieces and pays for it as long as it is needed, next to `held` bytes. Without the memory for that it goes as a whole. */
function* handOver(b: RecordBatch, held: number, memory: MemoryReservation, ctx: TaskContext, timers: Timers | null): Generator<RecordBatch, void, undefined> {
  const n = b.numRows, bytes = memory.limited ? batchSize(b.columns) : 0;
  if (memory.limited && !memory.tryResize(held + bytes)) { memory.mustResize(held); timers?.reduction?.addRatio(n, 0); yield b; return; }
  let left = n;
  for (const out of splitBatch(b, ctx.batchSize)) {
    left -= out.numRows;
    if (left === 0) memory.shrink(bytes);
    timers?.reduction?.addRatio(out.numRows, 0);
    yield out;
  }
}

/** Keeps all groups until the input ends. If memory runs out, state is returned early or goes to disk. */
async function* hashed(plan: AggregateExec, input: Batches, partition: number, ctx: TaskContext, memory: MemoryReservation): Batches {
  const { mode, groupBy, limit } = plan, step = stepOf(plan), asState = returnsState(mode), timers = ctx.analyze ? new Timers(plan, partition, ctx, stateSchema(plan)) : null, calls = callsOf(plan);
  const probe = mode === 'Partial' && !groupBy.isGlobal && !groupBy.hasGroupingSet ? new Probe(ctx) : null, bounds = boundsFor(plan, ctx);
  const { limited } = memory, spills = limited && !asState && !groupBy.isGlobal ? spillsFor(plan, partition, ctx, timers) : null;
  const fresh = (): Groups => new Groups(step, calls, keysFor(step), ctx, asState || limited, timers), size = (g: Groups): number => g.byteSize(spills !== null);
  try {
    let groups = fresh(), skipping = false;
    if (limited) memory.mustResize(size(groups));
    for (let r = await input.next(); r.done !== true; r = await input.next()) {
      const b = r.value;
      if (b.numRows === 0) continue;
      timers?.reduction?.addRatio(0, b.numRows);
      groups.add(b);
      bounds?.tighten(groups);
      if (limit !== null && groups.size >= limit.limit && spills?.any !== true) break;
      if (probe?.isPointless(b.numRows, groups.size) === true) { skipping = true; break; }
      // A single group cannot go anywhere, so without memory for it the query fails.
      if (limited && groupBy.isGlobal) memory.mustResize(size(groups));
      else if (limited && !memory.tryResize(size(groups))) {
        const state = groups.result(true, spills?.schema);
        groups = fresh();
        groups.keys.most = 0;
        if (spills === null) { timers?.early?.add(1); yield* handOver(state, size(groups), memory, ctx, timers); } else { await spills.add(state); memory.mustResize(size(groups)); }
      }
      await ctx.breathe();
    }
    if (!skipping) await input.return();
    if (spills?.any === true) {
      await spills.add(groups.result(true, spills.schema));
      groups = fresh();
      memory.free();
      yield* replay(plan, spills, partition, ctx, timers);
      return;
    }
    if (!readsState(mode)) groups.addEmpty();
    const all = groups.result(asState);
    if (limited && !groupBy.isGlobal && !memory.tryResize(batchSize(all.columns))) {
      if (!asState) memory.free();
      if (spills !== null && readsState(mode)) { yield* spills.throughDisk(splitBatch(all, ctx.batchSize), all.schema); return; }
    }
    for (const out of splitBatch(all, ctx.batchSize)) { timers?.reduction?.addRatio(out.numRows, 0); yield out; }
    memory.free();
    if (!skipping) return;
    // Hardly any rows share a group, so the rest goes on as it is. The final step brings groups together.
    for await (const b of input) { if (b.numRows > 0) { timers?.skipped?.add(b.numRows); yield asGroups(plan, calls, b, ctx, timers); } }
  } finally { memory.close(); await spills?.remove(); await input.return(); }
}
/** Merges state that went to disk. It is in order there, so that groups can be finished one after the other. */
async function* replay(plan: AggregateExec, spills: SpilledGroups, partition: number, ctx: TaskContext, timers: Timers | null): Batches {
  const merging = memoryFor(plan, partition, ctx), memory = memoryFor(plan, partition, ctx);
  try { yield* inRuns({ mode: 'Final', groupBy: plan.groupBy.asFinal(), clustering: 'full', limit: null, schema: plan.schema, from: spills.schema }, spills.merged(merging), callsOf(plan), ctx, timers, memory, null); } finally { merging.close(); memory.close(); }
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
  /** The first bounds count as new even if there are none yet. */
  private fresh = true;
  constructor(plan: AggregateExec) { this.plan = plan; this.values = plan.aggregates.map((a) => new Scalar(a.field.type, null)); }
  tighten(groups: Groups): void {
    const { values, plan: { aggregates } } = this;
    let changed = this.fresh;
    this.fresh = false;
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

/**
 * What a plan does with sorted rows. Sorting puts -0.0 before 0.0, but they are one group: rows that are equal in a float and
 * in what the input is sorted by after it need not be next to each other, so only the keys up to the first float tell runs apart.
 */
function sortedStep(plan: AggregateExec): Step {
  const step = stepOf(plan), { clustering, groupBy, from } = step, types = groupBy.inputs.map((e) => e.typeOf(from));
  if (!types.some(hasFloat)) return step;
  const order = typeof clustering === 'string' ? plan.input.equivalence.longestPermutation(groupBy.inputs).indices : clustering, i = order.findIndex((k) => hasFloat(types[k]!)), end = i < 0 ? -1 : isFloat(valueType(types[order[i]!]!)) ? i + 1 : i;
  return i < 0 || end === order.length ? step : { ...step, clustering: order.slice(0, end) };
}
/** For input in which rows of a group are next to each other, or at least those that agree on some of the keys. */
async function* clustered(plan: AggregateExec, input: Batches, partition: number, ctx: TaskContext, memory: MemoryReservation): Batches {
  const { mode, clustering } = plan, timers = ctx.analyze ? new Timers(plan, partition, ctx, stateSchema(plan)) : null;
  if (mode === 'PartialReduce') throw internalErr('PartialReduce aggregation must use GroupClusteringMode::None');
  const spills = memory.limited && !returnsState(mode) && clustering !== 'full' ? spillsFor(plan, partition, ctx, timers) : null;
  try {
    yield* inRuns(sortedStep(plan), input, callsOf(plan), ctx, timers, memory, spills);
    if (spills?.any === true) yield* replay(plan, spills, partition, ctx, timers);
  } finally { memory.close(); await spills?.remove(); }
}
/** Returns groups as soon as the input has moved on to others. If any had to go to disk, all groups after them do so, too. */
async function* inRuns(step: Step, input: Batches, calls: readonly Call[], ctx: TaskContext, timers: Timers | null, memory: MemoryReservation, spills: SpilledGroups | null): Batches {
  const { mode, groupBy, clustering, limit, from } = step, asState = returnsState(mode), { limited } = memory, prefix = typeof clustering === 'string' ? groupBy.inputs : clustering.map((i) => groupBy.inputs[i]!), runs = new RunTracker(prefix);
  const fresh = (): Groups => new Groups(step, calls, tableFor(step), ctx, asState || limited, timers), size = (g: Groups): number => g.byteSize(spills !== null);
  let open = fresh(), done: Groups | null = null, found = 0;
  const empty = limited ? size(open) : 0;
  if (limited) memory.mustResize(empty);
  for await (const b of input) {
    if (b.numRows === 0) continue;
    timers?.reduction?.addRatio(0, b.numRows);
    if (spills?.any === true) open.add(b);
    else {
      const stop = timers?.groupIds?.time(), cut = runs.lastStart(b);
      stop?.();
      if (cut > 0) open.add(b.slice(0, cut));
      if (cut >= 0 && open.size > 0) { done = open; open = fresh(); }
      open.add(cut > 0 ? b.slice(cut) : b);
    }
    if (limited) {
      const bytes = size(open) + (done === null ? 0 : size(done) - empty);
      if (!memory.tryResize(bytes)) {
        if (spills !== null) {
          const state: RecordBatch[] = [...(done === null ? [] : [done]), open].map((g) => g.result(true, spills.schema));
          done = null;
          open = fresh();
          open.keys.most = 0;
          await spills.add(concatBatches(spills.schema, state));
          memory.mustResize(size(open));
        } else if (asState && clustering !== 'full') {
          // State of a group may come in several parts, so everything can go.
          if (done !== null) { found += done.size; yield* handOver(done.result(true), size(open), memory, ctx, timers); }
          done = open;
          open = fresh();
          open.keys.most = 0;
        } else if (done === null) memory.mustResize(bytes);
      }
    }
    if (done !== null) {
      const out: RecordBatch = done.result(asState);
      found += done.size;
      if (open.keys.most !== 0) open.keys.most = Math.max(done.keys.most ?? 0, done.size + open.size);
      done = null;
      yield* handOver(out, limited ? size(open) : 0, memory, ctx, timers);
    }
    if (limit !== null && found + open.size >= limit.limit && spills?.any !== true) break;
    await ctx.breathe();
  }
  if (spills?.any === true) { await spills.add(open.result(true, spills.schema)); memory.free(); return; }
  if (open.size > 0) yield* handOver(open.result(asState), 0, memory, ctx, timers);
}

/**
 * The partial aggregate that a final one gets its state from, if both can be computed in one go for all partitions. In a
 * single thread that saves making and merging state. It must not matter that rows of several partitions are mixed.
 */
function partialBelow(plan: AggregateExec, ctx: TaskContext): AggregateExec | null {
  const { mode, groupBy, input, limit, clustering } = plan;
  if ((mode !== 'Final' && mode !== 'FinalPartitioned') || ctx.measures || clustering !== 'none') return null;
  const partial = mode === 'Final' ? (input instanceof CoalescePartitionsExec && input.fetch === null ? input.input : null) : input instanceof RepartitionExec && input.to.kind === 'hash' && sameKeys(input.to.exprs, groupBy.inputs) ? input.input : null;
  if (!isStep(partial) || !plan.completes(partial) || partial.limit?.kind === 'top' || (partial.limit !== null) !== (limit !== null) || partial.aggregates.length !== plan.aggregates.length || partial.aggregates.some((a) => a.roundsWhenMerged || (a.trustsOrder && partial.input.partitioning.count > 1))) return null;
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
  const step = stepOf(partial), groups = new Groups(step, callsOf(partial), keysFor(step), ctx, false, null), limit = plan.limit?.limit ?? Infinity, count = plan.partitioning.count;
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
