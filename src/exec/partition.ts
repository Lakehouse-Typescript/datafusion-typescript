// Ported from Apache DataFusion's physical-plan/repartition, coalesce_partitions.rs (Apache-2.0).
/* Spreading rows over partitions and bringing them back together. */
import { RecordBatch } from '../arrow/batch.ts';
import { hashRows } from '../arrow/intern.ts';
import { batchSize } from '../arrow/size.ts';
import { rowComparator } from '../arrow/sort.ts';
import { Vector, concat, toVector } from '../arrow/vector.ts';
import type { Config } from '../session/config.ts';
import { Fifo } from '../util/fifo.ts';
import { internalErr, notImpl } from '../util/errors.ts';
import type { PhysicalExpr, PhysicalSortKey } from '../physical/expr.ts';
import type { Metric, MetricSet } from '../physical/metrics.ts';
import { HashPartitioning, type Partitioning, type RangePartitioning, RoundRobin, UnknownPartitioning } from '../physical/partitioning.ts';
import { type Cardinality, type ChildFilters, type DisplayFormat, ExecutionPlan, type FilterPhase, type LimitBehavior, PlanProperties, type SortPushdown, type TaskContext, passFilters } from '../physical/plan.ts';
import { throughProjection } from '../physical/projection.ts';
import { type Statistics, type StatisticsOf, limitStatistics, mapPrecision, roughly, unknownColumns } from '../physical/statistics.ts';
import { Coalescer, mergePartitions, mixPartitions } from './batches.ts';
import type { MemoryReservation } from './memory.ts';
import { mergeSorted } from './merge.ts';
import { type ProjectionExec, projectionOver } from './project.ts';
import { SpillQueue } from './spill-pool.ts';
import { type Spiller, queryOver } from './spill.ts';

/** Reads all partitions into one, in no particular order. */
export class CoalescePartitionsExec extends ExecutionPlan {
  readonly name = 'CoalescePartitionsExec';
  readonly input: ExecutionPlan;
  override readonly fetch: number | null;
  constructor(input: ExecutionPlan, fetch: number | null = null) { super(); this.input = input; this.fetch = fetch; }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new CoalescePartitionsExec(c[0]!, this.fetch); }
  override withFetch(fetch: number | null): ExecutionPlan { return new CoalescePartitionsExec(this.input, fetch); }
  protected computeProperties(): PlanProperties {
    const { properties: p, partitioning } = this.input, eq = this.input.equivalence.clone(), several = partitioning.count > 1;
    eq.clearOrderings();
    eq.clearPerPartitionConstants();
    return new PlanProperties(eq, new UnknownPartitioning(1), { emission: p.emission, boundedness: p.boundedness, eager: several || p.eager, cooperative: several || p.cooperative });
  }
  display(format: DisplayFormat): string { return format === 'tree' ? (this.fetch === null ? '' : `limit: ${this.fetch}`) : `CoalescePartitionsExec${this.fetch === null ? '' : `: fetch=${this.fetch}`}`; }
  override benefitsFromPartitioning(): readonly boolean[] { return [false]; }
  override get limitBehavior(): LimitBehavior { return 'merge'; }
  override get cardinality(): Cardinality { return this.fetch === null ? 'equal' : 'lowerEqual'; }
  override statistics(_partition: number | null, of: StatisticsOf): Statistics { return limitStatistics(of(this.input), this.fetch); }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null { return p.exprs.length >= p.input.schema.fields.length ? null : new CoalescePartitionsExec(projectionOver(p, this.input), this.fetch); }
  override filtersForChildren(_phase: FilterPhase, parent: readonly PhysicalExpr[], _config: Config): readonly ChildFilters[] { return [passFilters(parent, this.input)]; }
  override sortedBy(keys: readonly PhysicalSortKey[]): SortPushdown | null {
    const r = this.input.sortedBy(keys);
    return r === null ? null : { plan: new CoalescePartitionsExec(r.plan, this.fetch), exact: r.exact && this.input.partitioning.count <= 1 };
  }
  protected async *run(_partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    if (this.input.partitioning.count === 0) throw internalErr('CoalescePartitionsExec requires at least one input partition');
    let left = this.fetch ?? Infinity;
    if (left <= 0) return;
    for await (const b of mergePartitions(this.input, ctx)) {
      yield b.numRows > left ? b.slice(0, left) : b;
      left -= b.numRows;
      if (left <= 0) return;
    }
  }
}

/** Finds the output partition of each row from the columns that rows are split by. */
export function keyRouter(p: HashPartitioning | RangePartitioning): (keys: readonly Vector[], n: number) => Int32Array {
  if (p.kind === 'hash') {
    if (p.count === 0) throw internalErr('Hash repartition requires at least one partition');
    return (keys, n) => {
      const h = hashRows(keys, n), to = new Int32Array(n);
      for (let i = 0; i < n; i++) to[i] = h[i]! % p.count;
      return to;
    };
  }
  const { splits, ordering } = p, count = splits.length;
  if (count === 0) return (_, n) => new Int32Array(n);
  const points = ordering.map((_, k) => Vector.from(splits[0]![k]!.type, splits.map((s) => s[k]!.value)));
  return (keys, n) => {
    const cmp = rowComparator(ordering.map((k, i) => ({ values: concat([points[i]!, keys[i]!], points[i]!.type), descending: k.descending, nullsFirst: k.nullsFirst })));
    const to = new Int32Array(n);
    for (let i = 0; i < n; i++) { let lo = 0, hi = count; while (lo < hi) { const m = (lo + hi) >> 1; if (cmp(m, count + i) <= 0) lo = m + 1; else hi = m; } to[i] = lo; }
    return to;
  };
}
/** Splits batches into one part per output partition; parts without rows are left out. */
export function partitioner(p: Partitioning, input: number, inputs: number): (b: RecordBatch) => readonly { readonly to: number; readonly rows: RecordBatch }[] {
  const split = (b: RecordBatch, to: Int32Array): { to: number; rows: RecordBatch }[] => {
    const sizes = new Int32Array(p.count + 1), order = new Int32Array(to.length);
    for (let i = 0; i < to.length; i++) sizes[to[i]! + 1]!++;
    if (sizes[to[0]! + 1] === to.length) return [{ to: to[0]!, rows: b }];
    for (let k = 1; k <= p.count; k++) sizes[k]! += sizes[k - 1]!;
    const at = sizes.slice();
    for (let i = 0; i < to.length; i++) order[at[to[i]!]!++] = i;
    const out: { to: number; rows: RecordBatch }[] = [];
    for (let k = 0; k < p.count; k++) if (sizes[k + 1]! > sizes[k]!) out.push({ to: k, rows: b.take(order.subarray(sizes[k]!, sizes[k + 1]!)) });
    return out;
  };
  switch (p.kind) {
    case 'roundRobin': {
      let next = Math.floor((input * p.count) / inputs);
      return (b) => { const to = next; next = (next + 1) % p.count; return [{ to, rows: b }]; };
    }
    case 'hash': case 'range': {
      const route = keyRouter(p), keys = p.kind === 'hash' ? p.exprs : p.ordering.map((k) => k.expr);
      return (b) => split(b, route(keys.map((e) => toVector(e.evaluate(b), b.numRows)), b.numRows));
    }
    case 'unknown': throw notImpl(`Unsupported repartitioning scheme UnknownPartitioning(${p.count})`);
  }
}

interface Lane {
  /** What waits to be read. Null stands for a batch that is on disk. */
  readonly queue: Fifo<RecordBatch | null>;
  open: boolean;
  done: boolean;
  failure: { readonly error: unknown } | null;
  wake: (() => void) | null;
  readonly store: Store | null;
}
/** Keeps account of the batches of a lane if memory is limited. */
class Store {
  readonly memory: MemoryReservation;
  readonly disk: SpillQueue;
  /** Bytes of each batch in memory, as they were when the batch came. */
  private readonly sizes = new Fifo<number>();
  private held = 0;
  constructor(memory: MemoryReservation, spiller: Spiller) { this.memory = memory; this.disk = new SpillQueue(spiller); }
  /** False if there is no memory left for the batch. */
  pay(b: RecordBatch): boolean {
    const n = batchSize(b.columns);
    if (!this.memory.tryGrow(n)) return false;
    this.sizes.push(n);
    this.held += n;
    return true;
  }
  /** The oldest batch in memory has been taken. */
  taken(): void { const n = this.sizes.shift()!; this.held -= n; this.memory.shrink(n); }
  async close(): Promise<void> { this.memory.shrink(this.held); this.held = 0; this.sizes.clear(); await this.disk.close(); }
}
/**
 * Carries batches from input partitions to output partitions. An input only waits while every output still has something
 * to read from it: a slow output can then never keep the others, which it may depend on, from getting their rows.
 */
class Exchange {
  /** One lane per output, or one per output and input where the order within each input matters. */
  readonly lanes: readonly Lane[];
  /** The lanes that each input fills. */
  private readonly gates: readonly (readonly Lane[])[];
  private readonly waiting: (() => void)[] = [];
  private started = false;
  private readonly start: (x: Exchange) => void;
  constructor(stores: readonly (Store | null)[], perInput: number, start: (x: Exchange) => void) {
    this.lanes = stores.map((store) => ({ queue: new Fifo(), open: true, done: false, failure: null, wake: null, store }));
    this.gates = Array.from({ length: perInput }, (_, i) => this.lanes.filter((_, k) => k % perInput === i));
    this.start = start;
  }
  /** Whether batches are paid for. */
  get limited(): boolean { return this.lanes.length > 0 && this.lanes[0]!.store !== null; }
  private gate(input: number): readonly Lane[] { return this.gates[input % this.gates.length]!; }
  /** Whether nobody waits for rows of this input any longer. */
  abandoned(input: number): boolean { return this.gate(input).every((l) => !l.open || l.done); }
  private notify(l: Lane): void { const w = l.wake; l.wake = null; w?.(); }
  private release(): void { for (const w of this.waiting.splice(0)) w(); }
  put(lane: number, b: RecordBatch): void { const l = this.lanes[lane]!; if (l.open) { l.queue.push(b); this.notify(l); } }
  /** Like `put`, for limited memory: the batch goes to disk if there is none left. Then waits for room. */
  async pay(lane: number, input: number, b: RecordBatch): Promise<void> {
    const l = this.lanes[lane]!, store = l.store!;
    if (!l.open) return;
    const kept = store.pay(b);
    if (!kept) await store.disk.push(b);
    await this.room(input);
    if (l.open) { l.queue.push(kept ? b : null); this.notify(l); }
  }
  /** Resolves once some output has run out of rows from this input. */
  async room(input: number): Promise<void> { const g = this.gate(input); while (g.every((l) => !l.open || l.done || l.queue.length > 0) && !this.abandoned(input)) await new Promise<void>((r) => this.waiting.push(r)); }
  private close(l: Lane): Promise<void> | undefined { l.open = false; l.queue.clear(); return l.store?.close(); }
  /** Ends everything. Readers that still wait get an error, so that they can close what they have open. */
  abandon(): void { for (const l of this.lanes) this.close(l)?.catch(() => {}); this.fail(queryOver()); }
  finish(lane: number): void { const l = this.lanes[lane]!; l.done = true; this.notify(l); this.release(); }
  fail(error: unknown): void { for (const l of this.lanes) { l.failure ??= { error }; l.done = true; this.notify(l); } this.release(); }
  async *read(lane: number): AsyncGenerator<RecordBatch, void, undefined> {
    const l = this.lanes[lane]!, { store } = l;
    if (!this.started) { this.started = true; this.start(this); }
    try {
      for (;;) {
        const b = l.queue.shift();
        if (b !== undefined) {
          if (l.queue.length === 0) this.release();
          if (b !== null) { store?.taken(); yield b; continue; }
          // Query cleanup can remove the file while the read is in flight.
          let batch: RecordBatch;
          try { batch = await store!.disk.take(); }
          catch (e) { if (!l.open && l.failure !== null) throw l.failure.error; throw e; }
          if (!l.open && l.failure !== null) throw l.failure.error;
          yield batch;
          continue;
        }
        if (l.failure !== null) throw l.failure.error;
        if (l.done) return;
        await new Promise<void>((r) => { l.wake = r; });
      }
    } finally { const closed = this.close(l); this.release(); await closed; }
  }
}
/** How long the steps for one input take, for EXPLAIN ANALYZE. */
export class Clock {
  private readonly fetch: Metric;
  private readonly split: Metric;
  private readonly sends: readonly Metric[];
  private at = performance.now();
  constructor(m: MetricSet, input: number, outputs: number) {
    this.fetch = m.time('fetch_time', input);
    this.split = m.time('repartition_time', input);
    this.sends = Array.from({ length: outputs }, (_, o) => m.time('send_time', input, { labels: { outputPartition: String(o) } }));
  }
  /** Counts the time since the last call for this step. */
  private count(m: Metric): void { const now = performance.now(); m.value += Math.round((now - this.at) * 1e6); this.at = now; }
  fetched(): void { this.count(this.fetch); }
  divided(): void { this.count(this.split); }
  sent(output: number): void { this.count(this.sends[output]!); }
}

export class RepartitionExec extends ExecutionPlan {
  readonly name = 'RepartitionExec';
  readonly input: ExecutionPlan;
  readonly to: Partitioning;
  /** Merges the rows of the input partitions so that each output partition is sorted like they are. */
  readonly keepsOrder: boolean;
  constructor(input: ExecutionPlan, to: Partitioning, keepOrder = false) { super(); this.input = input; this.to = to; this.keepsOrder = keepOrder && input.ordering !== null && input.partitioning.count > 1; }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new RepartitionExec(c[0]!, this.to, this.keepsOrder); }
  withKeepsOrder(): RepartitionExec { return new RepartitionExec(this.input, this.to, true); }
  protected computeProperties(): PlanProperties {
    const { input } = this, { properties: p } = input, eq = input.equivalence.clone();
    if (input.partitioning.count > 1) {
      eq.clearOrderings();
      eq.clearPerPartitionConstants();
      if (this.keepsOrder) eq.addOrdering(input.ordering!);
    }
    return new PlanProperties(eq, this.to, { emission: p.emission, boundedness: p.boundedness, eager: true, cooperative: true });
  }
  display(format: DisplayFormat): string {
    const { input, to, keepsOrder } = this, n = input.partitioning.count;
    if (format === 'tree') return `partitioning_scheme=${to}\npartition_count(in->out)=${n} -> ${to.count}\n${keepsOrder ? 'preserve_order=true\n' : ''}`;
    return `RepartitionExec: partitioning=${to}, input_partitions=${n}${keepsOrder ? `, preserve_order=true, sort_exprs=${input.ordering!.join(', ')}` : n <= 1 && input.ordering !== null ? ', maintains_sort_order=true' : ''}`;
  }
  override benefitsFromPartitioning(): readonly boolean[] { return [this.to.kind === 'hash']; }
  override maintainsOrder(): readonly boolean[] { return [this.keepsOrder || this.input.partitioning.count <= 1]; }
  override expressions(): readonly PhysicalExpr[] { return this.to.kind === 'hash' ? this.to.exprs : this.to.kind === 'range' ? this.to.ordering.map((k) => k.expr) : []; }
  override get cardinality(): Cardinality { return 'equal'; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics {
    const s = of(this.input), n = this.to.count;
    if (partition === null) return s;
    const part = (x: number): number => Math.trunc(x / n), rows = mapPrecision(s.rows, part), bytes = mapPrecision(s.bytes, part);
    return { rows: rows === null ? null : roughly(rows.value), bytes: bytes === null ? null : roughly(bytes.value), columns: unknownColumns(this.schema) };
  }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null {
    if (p.exprs.length >= p.input.schema.fields.length || p.benefitsFromPartitioning()[0]! || p.exprs.some((e) => e.expr.kind !== 'column')) return null;
    const { to } = this, moved = (es: readonly PhysicalExpr[]): PhysicalExpr[] | null => { const r = es.map((e) => throughProjection(e, p.exprs, false)); return r.some((e) => e === null) ? null : (r as PhysicalExpr[]); };
    let next: Partitioning | null = to;
    if (to.kind === 'hash') { const es = moved(to.exprs); next = es === null ? null : new HashPartitioning(es, to.count); } else if (to.kind === 'range') { const es = moved(to.ordering.map((k) => k.expr)); next = es === null ? null : to.withExprs(es); }
    return next === null ? null : new RepartitionExec(projectionOver(p, this.input), next);
  }
  override filtersForChildren(_phase: FilterPhase, parent: readonly PhysicalExpr[], _config: Config): readonly ChildFilters[] { return [passFilters(parent, this.input)]; }
  override sortedBy(keys: readonly PhysicalSortKey[]): SortPushdown | null {
    if (!this.maintainsOrder()[0]!) return null;
    const r = this.input.sortedBy(keys);
    return r === null ? null : { plan: new RepartitionExec(r.plan, this.to, this.keepsOrder), exact: r.exact };
  }
  override repartitioned(target: number, _config: Config): ExecutionPlan | null {
    const { to } = this;
    const next = to.kind === 'roundRobin' ? new RoundRobin(target) : to.kind === 'hash' ? new HashPartitioning(to.exprs, target) : to.kind === 'range' ? to.scale(target) : new UnknownPartitioning(target);
    return next === null ? null : new RepartitionExec(this.input, next, this.keepsOrder);
  }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { input, keepsOrder, schema } = this, inputs = input.partitioning.count, perInput = keepsOrder ? inputs : 1, spiller = ctx.spiller(this, schema, partition);
    const x = ctx.shared(this, () => this.exchange(perInput, spiller, ctx)), lanes = Array.from({ length: perInput }, (_, i) => x.read(partition * perInput + i)), store = x.lanes[partition * perInput]?.store ?? null;
    try {
      if (keepsOrder) { yield* mergeSorted(lanes, input.ordering!, schema, ctx, { memory: store === null ? null : ctx.reserve(`RepartitionExec[Merge ${partition}]`) }); return; }
      // Under a limit, batches are put together before they are paid for.
      if (store !== null) { yield* lanes[0]!; return; }
      const ready = new Coalescer(schema, ctx.batchSize);
      for await (const b of lanes[0]!) { ready.push(b); if (input.isUnbounded) ready.finish(); yield* ready.drain(); }
      ready.finish();
      yield* ready.drain();
    } finally { store?.memory.close(); }
  }
  private exchange(perInput: number, spiller: Spiller, ctx: TaskContext): Exchange {
    const stores: (Store | null)[] = [], outputs = this.to.count, metrics = ctx.analyze ? ctx.metrics(this) : null;
    // Must come before the reservations: at the end of the query, batches give back their memory first.
    ctx.atEnd(() => { x.abandon(); });
    for (let o = 0; o < outputs; o++) {
      const memory = ctx.reserve(`RepartitionExec[${o}]`, true);
      for (let i = 0; i < perInput; i++) stores.push(memory.limited ? new Store(memory, spiller) : null);
    }
    const clocks = metrics === null ? null : Array.from({ length: this.input.partitioning.count }, (_, i) => new Clock(metrics, i, outputs));
    const x = new Exchange(stores, perInput, (e) => this.pump(e, clocks, ctx));
    return x;
  }
  /** Reads all input partitions at once. */
  private pump(x: Exchange, clocks: readonly Clock[] | null, ctx: TaskContext): void {
    const { input, to, keepsOrder, schema } = this, inputs = input.partitioning.count, all = Array.from({ length: to.count }, (_, i) => i), { limited } = x;
    const joined = limited && !keepsOrder ? all.map(() => new Coalescer(schema, ctx.batchSize)) : null;
    let open = inputs;
    mixPartitions(input, ctx);
    if (inputs === 0) for (const o of all) x.finish(o);
    // All inputs get what they reserve before the first one runs.
    let rows: AsyncGenerator<RecordBatch, void, undefined>[];
    try { rows = Array.from({ length: inputs }, (_, i) => input.execute(i, ctx)); } catch (e) { x.fail(e); return; }
    for (let i = 0; i < inputs; i++) {
      const lane = (o: number): number => (keepsOrder ? o * inputs + i : o), clock = clocks?.[i];
      const send = async (o: number, b: RecordBatch): Promise<void> => {
        if (joined === null) { await x.pay(lane(o), i, b); return; }
        joined[o]!.push(b);
        if (input.isUnbounded) joined[o]!.finish();
        for (const full of joined[o]!.drain()) await x.pay(o, i, full);
      };
      void (async () => {
        try {
          const split = partitioner(to, i, inputs);
          for await (const b of rows[i]!) {
            clock?.fetched();
            const parts = b.numRows > 0 ? split(b) : [];
            clock?.divided();
            for (const p of parts) { if (limited) await send(p.to, p.rows); else x.put(lane(p.to), p.rows); clock?.sent(p.to); }
            if (!limited) { await x.room(i); clock?.sent(parts.at(-1)?.to ?? 0); }
            if (x.abandoned(i)) break;
            await ctx.breathe();
          }
          clock?.fetched();
          open--;
          if (joined !== null && open === 0) for (const o of all) { joined[o]!.finish(); for (const b of joined[o]!.drain()) await x.pay(o, i, b); x.finish(o); }
        } catch (e) { x.fail(e); return; }
        if (keepsOrder) for (const o of all) x.finish(lane(o)); else if (open === 0) for (const o of all) x.finish(o);
      })();
    }
  }
}
