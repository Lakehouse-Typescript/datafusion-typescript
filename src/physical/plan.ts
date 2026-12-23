/* The base of all operators: what a plan says about its output, and how it runs. */
import { type MemoryPool, MemoryReservation } from '../exec/memory.ts';
import { SpillFolder, Spiller, queryOver } from '../exec/spill.ts';
import type { Peers } from '../exec/parallel/peers.ts';
import type { RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import type { FunctionSession } from '../functions/types.ts';
import type { Config } from '../session/config.ts';
import type { SessionState } from '../session/state.ts';
import { execErr, internalErr } from '../util/errors.ts';
import { type EquivalenceProperties, type Ordering, type OrderingRequirements } from './equivalence.ts';
import { type DynamicFilter, type PhysicalExpr, type PhysicalSortKey, columnsOf, mapUp, Column } from './expr.ts';
import { type Baseline, MetricSet } from './metrics.ts';
import type { Distribution, InputDistributions, Partitioning } from './partitioning.ts';
import type { ProjectionExec } from '../exec/project.ts';
import { type Statistics, type StatisticsOf, unknownStatistics } from './statistics.ts';

export type { SessionState } from '../session/state.ts';
/** `default` is a line of EXPLAIN, `verbose` one with more detail, `tree` one `key=value` per line for the boxes. */
export type DisplayFormat = 'default' | 'verbose' | 'tree';
/** When output appears: as input arrives, only at the end, or both. */
export type Emission = 'incremental' | 'final' | 'both';
/** Whether input ends, and if not, whether memory use stays limited. */
export type Boundedness = 'bounded' | 'unbounded' | 'unboundedMemory';

export interface PropertyOptions { readonly emission?: Emission; readonly boundedness?: Boundedness; readonly eager?: boolean; readonly cooperative?: boolean; /** The rows are in an order that the operator does not mention, though it can be relied on. */ readonly hidesOrdering?: boolean }
/** What holds for the output of a plan. */
export class PlanProperties {
  readonly equivalence: EquivalenceProperties;
  readonly partitioning: Partitioning;
  readonly emission: Emission;
  readonly boundedness: Boundedness;
  /** Work starts before anyone asks for output, as in a repartition with its own tasks. */
  readonly eager: boolean;
  /** Gives other work a turn by itself. */
  readonly cooperative: boolean;
  readonly hidesOrdering: boolean;
  readonly ordering: Ordering | null;
  constructor(equivalence: EquivalenceProperties, partitioning: Partitioning, o: PropertyOptions = {}) {
    this.equivalence = equivalence;
    this.partitioning = partitioning;
    this.emission = o.emission ?? 'incremental';
    this.boundedness = o.boundedness ?? 'bounded';
    this.eager = o.eager ?? false;
    this.cooperative = o.cooperative ?? false;
    this.hidesOrdering = o.hidesOrdering ?? false;
    this.ordering = o.hidesOrdering ? null : equivalence.outputOrdering;
  }
  /** The same, except for what is given. */
  with(o: PropertyOptions & { readonly equivalence?: EquivalenceProperties; readonly partitioning?: Partitioning }): PlanProperties { return new PlanProperties(o.equivalence ?? this.equivalence, o.partitioning ?? this.partitioning, { ...this, ...o }); }
}
/** Emission of a plan that passes rows on as they come. */
export const emissionOf = (plans: readonly ExecutionPlan[]): Emission => (plans.find((p) => p.properties.emission !== 'incremental')?.properties.emission ?? 'incremental');
export const boundednessOf = (plans: readonly ExecutionPlan[]): Boundedness => { const b = plans.map((p) => p.properties.boundedness); return b.includes('unboundedMemory') ? 'unboundedMemory' : b.includes('unbounded') ? 'unbounded' : 'bounded'; };

/** What a LIMIT above a plan may do. */
export type LimitBehavior =
  /** It stays above. */ | 'stops'
  /** It can move below: one output row for each input row. */ | 'move'
  /** Each child can have a copy, and one stays above. */ | 'copy'
  /** This plan merges partitions, so it can take the limit itself and give each partition a copy. */ | 'merge'
  /** This plan is a limit. */ | { readonly limit: { readonly skip: number; readonly fetch: number | null } }
  /** This plan computes windows, which may look at rows after the limit. */ | { readonly window: WindowLookahead | null };
export interface WindowLookahead { readonly minRows: number | null; readonly frameEnd: number; readonly relative: number }
/** How many rows come out for those that go in. */
export type Cardinality = 'unknown' | 'equal' | 'lowerEqual' | 'greaterEqual';

/** Filters go down twice: `pre` before partitions and orders are arranged, `post` for filters that only appear while the plan runs. */
export type FilterPhase = 'pre' | 'post';
export interface PushedFilter { readonly filter: PhysicalExpr; readonly supported: boolean }
/** What a plan wants one of its inputs to filter by: its parent's filters, in terms of that input, and its own. */
export interface ChildFilters { readonly parent: readonly PushedFilter[]; readonly own: readonly PhysicalExpr[] }
/** What the inputs did with the filters. `parent[i].by[c]` tells whether input `c` applies filter `i` completely. */
export interface FilterOutcome { readonly parent: readonly { readonly filter: PhysicalExpr; readonly by: readonly boolean[] }[]; readonly own: readonly (readonly PushedFilter[])[] }
/** Which of the parent's filters are taken care of, and the plan that does so if this one had to change. */
export interface FilterAnswer { readonly handled: readonly boolean[]; readonly plan: ExecutionPlan | null }
export const refuseFilters = (parent: readonly PhysicalExpr[]): ChildFilters => ({ parent: parent.map((filter) => ({ filter, supported: false })), own: [] });
/** A filter in terms of another plan's columns. `mapping` gives their positions; without it both plans have the same columns. Null if a column is missing. */
export function remapFilter(filter: PhysicalExpr, to: Schema, mapping: ReadonlyMap<number, number> | null = null): PhysicalExpr | null {
  const { fields } = to;
  const at = (c: Column): number | null => { const i = mapping === null ? (fields[c.index]?.name === c.name ? c.index : undefined) : mapping.get(c.index); return i === undefined || fields[i] === undefined ? null : i; };
  if (columnsOf(filter).some((c) => at(c) === null)) return null;
  return mapUp(filter, (x) => { if (x.kind !== 'column') return x; const i = at(x)!; return i === x.index && fields[i]!.name === x.name ? x : new Column(fields[i]!.name, i); });
}
/** Passes the parent's filters to an input. */
export function passFilters(parent: readonly PhysicalExpr[], child: ExecutionPlan, mapping: ReadonlyMap<number, number> | null = null, own: readonly PhysicalExpr[] = []): ChildFilters {
  return { parent: parent.map((filter) => { const f = remapFilter(filter, child.schema, mapping); return f === null ? { filter, supported: false } : { filter: f, supported: true }; }), own };
}
const allOf = (by: readonly boolean[]): boolean => by.length > 0 && by.every(Boolean);
const anyOf = (by: readonly boolean[]): boolean => by.some(Boolean);
export const answerIfAll = (o: FilterOutcome, plan: ExecutionPlan | null = null): FilterAnswer => ({ handled: o.parent.map((p) => allOf(p.by)), plan });
export const answerIfAny = (o: FilterOutcome, plan: ExecutionPlan | null = null): FilterAnswer => ({ handled: o.parent.map((p) => anyOf(p.by)), plan });
/** A plan that produces a wanted order, or one that only comes close. */
export interface SortPushdown { readonly plan: ExecutionPlan; readonly exact: boolean }

/** An operator of a physical plan. Plans never change: rules make new ones with other inputs or settings. */
export abstract class ExecutionPlan {
  abstract readonly name: string;
  abstract readonly children: readonly ExecutionPlan[];
  /** The same operator over other inputs. Use `rebuild` where the inputs may be the same. */
  abstract withChildren(children: readonly ExecutionPlan[]): ExecutionPlan;
  protected abstract computeProperties(): PlanProperties;
  /** The operator as one line of EXPLAIN, or as `key=value` lines. */
  abstract display(format: DisplayFormat): string;
  /** Rows of one partition. Return early to stop: inputs are closed for you. */
  protected abstract run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined>;

  private known: PlanProperties | null = null;
  get properties(): PlanProperties { return (this.known ??= this.computeProperties()); }
  get schema(): Schema { return this.properties.equivalence.schema; }
  get equivalence(): EquivalenceProperties { return this.properties.equivalence; }
  get partitioning(): Partitioning { return this.properties.partitioning; }
  get ordering(): Ordering | null { return this.properties.ordering; }
  get isUnbounded(): boolean { return this.properties.boundedness !== 'bounded'; }

  /** What each input must provide. */
  inputDistribution(): InputDistributions { return { each: this.children.map((): Distribution => 'unspecified') }; }
  inputOrdering(): readonly (OrderingRequirements | null)[] { return this.children.map(() => null); }
  /** Whether rows of each input come out in the order they went in. */
  maintainsOrder(): readonly boolean[] { return this.children.map(() => false); }
  /** Whether spreading each input over more partitions could make this faster. */
  benefitsFromPartitioning(): readonly boolean[] { return this.inputDistribution().each.map((d) => d !== 'single'); }
  /** All expressions the operator evaluates. */
  expressions(): readonly PhysicalExpr[] { return []; }
  /** Filters this operator sharpens while it runs. */
  dynamicFilters(): readonly DynamicFilter[] { return []; }
  /** The same rows spread over up to `target` partitions, if the operator can do that itself. */
  repartitioned(_target: number, _config: Config): ExecutionPlan | null { return null; }
  /** What is known about the output, of one partition or (null) of all. Ask `of` about inputs. */
  statistics(_partition: number | null, _of: StatisticsOf): Statistics { return unknownStatistics(this.schema); }

  get limitBehavior(): LimitBehavior { return 'stops'; }
  /** The most rows this operator returns, if it stops by itself. */
  readonly fetch: number | null = null;
  /** The same operator returning at most so many rows, or null if it cannot do that. */
  withFetch(_limit: number | null): ExecutionPlan | null { return null; }
  get cardinality(): Cardinality { return 'unknown'; }
  /** This operator with the projection below it or inside it, if that is better. */
  swapWithProjection(_projection: ProjectionExec): ExecutionPlan | null { return null; }
  filtersForChildren(_phase: FilterPhase, parent: readonly PhysicalExpr[], _config: Config): readonly ChildFilters[] { return this.children.map(() => refuseFilters(parent)); }
  acceptFilters(_phase: FilterPhase, outcome: FilterOutcome, _config: Config): FilterAnswer { return answerIfAll(outcome); }
  /** A version of this plan that reads its data in the given order. */
  sortedBy(_keys: readonly PhysicalSortKey[]): SortPushdown | null { return null; }

  /** Whether rows, bytes and time of the output are recorded for EXPLAIN ANALYZE. */
  protected get measured(): boolean { return true; }
  rebuild(children: readonly ExecutionPlan[]): ExecutionPlan {
    if (children.length !== this.children.length) throw internalErr('Assertion failed: children.len() == old_children.len(): Wrong number of children');
    return children.every((c, i) => c === this.children[i]) ? this : this.withChildren(children);
  }
  /** Runs one partition. Reading stops when the generator is closed or the query is cancelled. */
  execute(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const n = this.partitioning.count;
    if (partition >= n) throw internalErr(`${this.name} invalid partition ${partition} (expected less than ${n})`);
    return new Running(this.run(partition, ctx), ctx, ctx.analyze && this.measured ? ctx.metrics(this).baseline(partition) : null);
  }
  toString(): string { return planText(this); }
}
/** One line per operator, as EXPLAIN shows them. */
export function planText(p: ExecutionPlan, verbose = false, depth = 0): string { return `${'  '.repeat(depth)}${p.display(verbose ? 'verbose' : 'default')}\n${p.children.map((c) => planText(c, verbose, depth + 1)).join('')}`; }

/** Rebuilds a plan from the bottom up. */
export function transformUp(p: ExecutionPlan, f: (p: ExecutionPlan) => ExecutionPlan): ExecutionPlan { return f(p.rebuild(p.children.map((c) => transformUp(c, f)))); }
/** Rebuilds a plan from the top down. `f` gets each operator before its inputs have changed. */
export function transformDown(p: ExecutionPlan, f: (p: ExecutionPlan) => ExecutionPlan): ExecutionPlan { const n = f(p); return n.rebuild(n.children.map((c) => transformDown(c, f))); }
export function* everyPlan(p: ExecutionPlan): Iterable<ExecutionPlan> { yield p; for (const c of p.children) yield* everyPlan(c); }

const SLICE_MS = 12;
let turn = 0;
const pause = (): Promise<void> => new Promise((r) => { setImmediate(() => { turn = performance.now(); r(); }); });

/** Gives the rows of a materialized CTE, one item per partition. */
export type CteRows = () => Promise<readonly { replay(): AsyncIterable<RecordBatch> }[]>;
/** What a query needs while it runs. Every run of a plan has its own, which also holds the operators' working state. */
export class TaskContext {
  readonly state: SessionState;
  readonly config: Config;
  readonly session: FunctionSession;
  readonly batchSize: number;
  readonly signal: AbortSignal | null;
  /** Set for EXPLAIN ANALYZE: operators then count and time their work. */
  readonly analyze: boolean;
  /** Rows of the previous round of each recursive query being computed. */
  readonly workTables: ReadonlyMap<string, readonly RecordBatch[]>;
  /** The other threads that work on the query, if there are any. */
  peers: Peers | null;
  private readonly parent: TaskContext | null;
  private readonly held = new Map<ExecutionPlan, Map<string, unknown>>();
  private readonly ctes = new Map<number, CteRows>();
  private readonly recorded: Map<ExecutionPlan, MetricSet>;
  /** Metrics of scans. Those of other plans that run again and again are not shown. */
  private readonly lasting: Map<ExecutionPlan, MetricSet>;
  private readonly clock: Clock;
  private readonly cleanups: (() => void)[];
  private readonly memory: MemoryPool;
  private readonly folder: SpillFolder;
  constructor(state: SessionState, session: FunctionSession, o: { readonly signal?: AbortSignal | null; readonly analyze?: boolean; readonly parent?: TaskContext; readonly workTables?: ReadonlyMap<string, readonly RecordBatch[]> } = {}) {
    this.state = state;
    this.config = state.config;
    this.session = session;
    this.batchSize = state.config.num('execution.batch_size');
    this.parent = o.parent ?? null;
    this.peers = this.parent?.peers ?? null;
    this.signal = o.signal ?? this.parent?.signal ?? null;
    this.analyze = o.analyze ?? this.parent?.analyze ?? false;
    this.workTables = o.workTables ?? this.parent?.workTables ?? new Map();
    this.recorded = o.workTables !== undefined ? new Map() : this.parent?.recorded ?? new Map();
    this.lasting = this.parent?.lasting ?? this.recorded;
    this.clock = this.parent?.clock ?? new Clock();
    this.cleanups = this.parent?.cleanups ?? [];
    this.memory = this.parent?.memory ?? state.memory;
    this.folder = this.parent?.folder ?? new SpillFolder(state.config, state.disk);
  }
  /** Has `f` called when the query is over, however it ends. Work that goes on by itself must stop then. */
  atEnd(f: () => void): void { if (this.folder.over) f(); else this.cleanups.push(f); }
  end(): void { for (const f of this.cleanups.splice(0)) f(); this.folder.remove(); }
  /** Memory for what an operator keeps. `name` is what errors call the operator. It is given back when the query ends, if not before. */
  reserve(name: string, canSpill = false): MemoryReservation {
    const r = new MemoryReservation(this.memory, name, canSpill);
    if (r.limited) this.atEnd(() => { r.close(); });
    return r;
  }
  /** Whether asking for memory can fail. */
  get isLimited(): boolean { return this.memory.limit !== null; }
  /** Whether anyone asks how many bytes a batch has. */
  get measures(): boolean { return this.analyze || this.isLimited; }
  /** Lets an operator write batches of this schema to disk. */
  spiller(plan: ExecutionPlan, schema: Schema, partition: number | null, metrics: MetricSet | null = null): Spiller {
    return new Spiller(schema, this.folder, this.analyze ? (metrics ?? this.metrics(plan)).spills(partition) : null);
  }
  /** A context for running the same plans again, as each round of a recursive query does. */
  again(name: string, rows: readonly RecordBatch[]): TaskContext { return new TaskContext(this.state, this.session, { parent: this, workTables: new Map(this.workTables).set(name, rows) }); }
  /** State that the partitions of an operator have in common, made on first use. */
  shared<T>(plan: ExecutionPlan, make: () => T, key = ''): T {
    let m = this.held.get(plan);
    if (m === undefined) this.held.set(plan, (m = new Map()));
    if (!m.has(key)) m.set(key, make());
    return m.get(key) as T;
  }
  /** Rows of a materialized CTE, per partition. They are computed when first asked for. */
  defineCte(id: number, rows: CteRows): void { this.ctes.set(id, rows); }
  cte(id: number): CteRows | null { return this.ctes.get(id) ?? this.parent?.cte(id) ?? null; }
  metrics(plan: ExecutionPlan): MetricSet {
    const all = plan.name === 'DataSourceExec' ? this.lasting : this.recorded;
    let m = all.get(plan);
    if (m === undefined) all.set(plan, (m = new MetricSet()));
    return m;
  }
  recordedFor(plan: ExecutionPlan): MetricSet | null { return this.recorded.get(plan) ?? null; }
  /** Await this in long loops: it lets timers and other work run once enough time has passed, and stops queries that were cancelled or have ended. */
  breathe(): Promise<void> | undefined {
    this.signal?.throwIfAborted();
    if (this.folder.over) throw queryOver();
    return performance.now() - turn > SLICE_MS ? pause() : undefined;
  }
  /** Makes time count for `to` from now on. Returns what it counted for before. */
  timeFor(to: Baseline | null): Baseline | null { return this.clock.switch(to); }
}
class Clock {
  private active: Baseline | null = null;
  private since = 0;
  switch(to: Baseline | null): Baseline | null {
    const now = performance.now(), was = this.active;
    if (was !== null) was.elapsed.value += (now - this.since) * 1e6;
    this.active = to;
    this.since = now;
    return was;
  }
}
/** An operator's output while it runs: gives other work a turn, notices cancellation and records metrics. */
class Running implements AsyncGenerator<RecordBatch, void, undefined> {
  private readonly inner: AsyncGenerator<RecordBatch, void, undefined>;
  private readonly ctx: TaskContext;
  private readonly base: Baseline | null;
  constructor(inner: AsyncGenerator<RecordBatch, void, undefined>, ctx: TaskContext, base: Baseline | null) { this.inner = inner; this.ctx = ctx; this.base = base; }
  next(): Promise<IteratorResult<RecordBatch, void>> {
    const { signal } = this.ctx;
    if (signal?.aborted) return this.inner.return().then(() => { throw signal.reason; });
    if (performance.now() - turn > SLICE_MS) return pause().then(() => this.step());
    return this.step();
  }
  private step(): Promise<IteratorResult<RecordBatch, void>> {
    const b = this.base;
    if (b === null) return this.inner.next();
    const caller = this.ctx.timeFor(b);
    return this.inner.next().then((r) => { this.ctx.timeFor(caller); if (r.done) b.done(); else b.record(r.value); return r; }, (e: unknown) => { this.ctx.timeFor(caller); b.done(); throw e; });
  }
  return(): Promise<IteratorResult<RecordBatch, void>> { this.base?.done(); return this.inner.return(); }
  throw(e: unknown): Promise<IteratorResult<RecordBatch, void>> { this.base?.done(); return this.inner.throw(e); }
  [Symbol.asyncIterator](): this { return this; }
  [Symbol.asyncDispose](): Promise<void> { return this.return().then(() => undefined); }
}

/** Records rows that an operator measures before it is done with them. Its own output must not be `measured` then. */
export const observe = (rows: AsyncGenerator<RecordBatch, void, undefined>, ctx: TaskContext, base: Baseline): AsyncGenerator<RecordBatch, void, undefined> => new Running(rows, ctx, base);

/** Runs an input whose output must meet a stricter schema, checking that NOT NULL columns have no nulls. */
export async function* executeInput(input: ExecutionPlan, sink: Schema, partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  const risky = sink.fields.flatMap((f, i) => (!f.nullable && input.schema.fields[i]!.nullable ? [i] : []));
  for await (const b of input.execute(partition, ctx)) {
    for (const i of risky) if (b.columns[i]!.nullCount > 0) throw execErr(`Invalid batch column at '${i}' has null but schema specifies non-nullable`);
    yield b;
  }
}
