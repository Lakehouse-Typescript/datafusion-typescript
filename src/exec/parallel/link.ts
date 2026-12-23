/*
 * One query on one of its threads: what goes to the other threads and what comes from them.
 *
 * Every thread has the same plan, and an `ExchangeExec` in it is where rows change threads. The first reader on a thread
 * tells the threads which run the input to begin. They send batches ahead, up to a limit for each reader, and wait once
 * every reader has got enough: a slow one never keeps the others, which it may depend on, from getting their rows.
 */
import type { RecordBatch } from '../../arrow/batch.ts';
import { batchSize } from '../../arrow/size.ts';
import type { Metric, MetricSet } from '../../physical/metrics.ts';
import type { ExecutionPlan, TaskContext } from '../../physical/plan.ts';
import { Coalescer, mixPartitions } from '../batches.ts';
import type { SubqueryResults } from '../../physical/expr.ts';
import { type MaterializedCteExec, onlyValue } from '../cte.ts';
import { HashJoinExec } from '../join-hash.ts';
import { prepareHashJoin } from '../join-hash-run.ts';
import type { MemoryReservation } from '../memory.ts';
import { mergeSorted } from '../merge.ts';
import { partitioner } from '../partition.ts';
import { queryOver } from '../spill.ts';
import { SpillQueue } from '../spill-pool.ts';
import type { Known } from './classes.ts';
import { type Arrived, Decoder, Encoder, type Parcel } from './codec.ts';
import type { ExchangeExec } from './exchange.ts';
import type { Peers } from './peers.ts';
import { type PackedError, pack, packError, unpack, unpackError } from './ship.ts';

/** What threads tell each other about a query. `x` is the number of an exchange and `l` that of a lane. */
export type Message =
  /** Somebody wants rows. */ | { readonly k: 'open'; readonly x: number }
  | { readonly k: 'rows'; readonly x: number; readonly l: number; readonly p: Parcel }
  /** Batches have been read, so there is room for more. */ | { readonly k: 'took'; readonly x: number; readonly l: number; readonly n: number }
  /** There are no more rows. */ | { readonly k: 'done'; readonly x: number; readonly l: number }
  /** Nobody wants more rows. */ | { readonly k: 'close'; readonly x: number; readonly l: number }
  | { readonly k: 'fail'; readonly x: number; readonly e: PackedError }
  | { readonly k: 'gather'; readonly g: string; readonly v: unknown }
  /** Something went wrong, so that not everyone may take part in what is gathered. */ | { readonly k: 'broken'; readonly e: PackedError };

/** Things that a part of the plan needs before it can start. */
export interface Scope { readonly outer: number; readonly results: SubqueryResults; readonly subqueries: readonly ExecutionPlan[] }
/** What the threads have to know about a plan besides the plan. */
export interface Layout {
  readonly exchanges: readonly ExchangeExec[];
  readonly scopes: readonly Scope[];
  readonly ctes: readonly MaterializedCteExec[];
  /** Operators whose partitions need to know of each other, and the thread of each partition. */
  readonly crews: ReadonlyMap<ExecutionPlan, Crew>;
  /** For exchanges whose input makes use of filters from joins further up: those joins. */
  readonly waits: ReadonlyMap<number, readonly HashJoinExec[]>;
}
export interface Crew { readonly id: number; readonly threads: readonly number[]; readonly scope: number }

/** Batches that a reader may have waiting from each sender. */
const WINDOW = 4;

/** Where rows go: a lane of one reader, or of several that all get the same rows. */
class Outlet {
  readonly lane: number;
  /** Each reader that still wants rows, with how many batches it has read. */
  readonly readers: Map<number, number>;
  private sent = 0;
  /** Batches that have to wait. Null stands for one that is on disk. */
  readonly waiting: (RecordBatch | null)[] = [];
  /** Set once there are no more rows, and once the readers know. */
  finished = false;
  settled = false;
  draining = false;
  /** Puts the parts of divided batches together. */
  readonly small: Coalescer | null;
  readonly store: Store | null;
  private readonly window: number;
  constructor(lane: number, readers: readonly number[], small: Coalescer | null, store: Store | null, window: number) { this.lane = lane; this.readers = new Map(readers.map((t) => [t, 0])); this.small = small; this.store = store; this.window = window; }
  get isOpen(): boolean { return this.readers.size > 0; }
  /** Batches that the slowest reader has not read yet. */
  get ahead(): number { let least = Infinity; for (const n of this.readers.values()) least = Math.min(least, n); return least === Infinity ? 0 : this.sent - least; }
  get hasRoom(): boolean { return this.isOpen && this.ahead < this.window; }
  /** Whether a reader could do with more. */
  get isHungry(): boolean { return this.waiting.length === 0 && !this.finished && this.hasRoom; }
  posted(): void { this.sent++; }
  close(reader: number): void { this.readers.delete(reader); if (!this.isOpen) { this.waiting.length = 0; void this.store?.close().catch(() => {}); } }
}
/** Keeps account of the batches of a lane if memory is limited. They count until they have been read. */
class Store {
  readonly memory: MemoryReservation;
  readonly disk: SpillQueue;
  /** Bytes paid for each batch that has not been read. */
  private readonly sizes: number[] = [];
  constructor(memory: MemoryReservation, disk: SpillQueue) { this.memory = memory; this.disk = disk; }
  /** False if there is no memory left for the batch. */
  pay(b: RecordBatch): boolean {
    const n = batchSize(b.columns), paid = this.memory.tryGrow(n);
    this.sizes.push(paid ? n : 0);
    return paid;
  }
  taken(n: number): void { for (; n > 0; n--) this.memory.shrink(this.sizes.shift() ?? 0); }
  async close(): Promise<void> { this.sizes.length = 0; this.memory.free(); await this.disk.close(); }
}
interface Item { readonly from: number; readonly batch: RecordBatch | null; readonly arrived: Arrived | null }
/** What has come for a reader on this thread. */
class Inlet {
  readonly queue: Item[] = [];
  /** How many threads may still send something. */
  senders: number;
  isOpen = true;
  wake: (() => void) | null = null;
  /** Batches read of which their sender does not know yet, by thread. */
  readonly taken: number[];
  constructor(senders: number, threads: number) { this.senders = senders; this.taken = new Array<number>(threads).fill(0); }
  notify(): void { const w = this.wake; this.wake = null; w?.(); }
}

/** One exchange on one thread, which may send, receive or both. */
class Exchange {
  private readonly plan: ExchangeExec;
  private readonly link: QueryLink;
  /** Readers of this thread by lane. */
  private readonly inlets = new Map<number, Inlet>();
  private readonly decoders = new Map<number, Decoder>();
  /** For each thread that gets rows, or one for all if they get the same. */
  private readonly encoders = new Map<number, Encoder>();
  private readonly outlets = new Map<number, Outlet>();
  /** The input partitions of this thread, and the lanes that each of them fills. */
  private readonly inputs: readonly number[];
  private readonly gates = new Map<number, readonly Outlet[]>();
  private readonly pausing: (() => void)[] = [];
  private failure: { readonly error: unknown } | null = null;
  private asked = false;
  private started = false;
  constructor(plan: ExchangeExec, link: QueryLink) {
    this.plan = plan;
    this.link = link;
    this.inputs = plan.from.flatMap((t, i) => (t === link.me ? [i] : []));
    this.outputs().forEach((l) => { this.inlets.set(l, new Inlet(this.sendersOf(l).length, link.threads)); });
  }
  private get perInput(): boolean { const { route } = this.plan; return typeof route === 'string' || route.ordered; }
  /** The lanes that are read on this thread. */
  private outputs(): number[] {
    const { from, to, route } = this.plan, { me } = this.link;
    if (route === 'copy') return to.includes(me) ? from.map((_, i) => i) : [];
    const mine = to.flatMap((t, o) => (t === me ? [o] : []));
    return route !== 'forward' && route.ordered ? mine.flatMap((o) => from.map((_, i) => o * from.length + i)) : mine;
  }
  private sendersOf(lane: number): readonly number[] { const { from, route } = this.plan; return route === 'forward' || route === 'copy' ? [from[lane]!] : route.ordered ? [from[lane % from.length]!] : [...new Set(from)]; }
  private readersOf(lane: number): readonly number[] { const { from, to, route } = this.plan; return route === 'copy' ? to : [route === 'forward' || !route.ordered ? to[lane]! : to[Math.floor(lane / from.length)]!]; }

  // ---- reading ----
  async *read(partition: number): AsyncGenerator<RecordBatch, void, undefined> {
    const { plan, link } = this, { route, from, input, schema } = plan, { ctx } = link;
    if (route === 'forward') { yield* this.lane(partition); return; }
    if (route === 'copy') { for (let i = 0; i < from.length; i++) yield* this.lane(i); return; }
    if (route.ordered) {
      const memory = ctx.reserve(`RepartitionExec[Merge ${partition}]`);
      try { yield* mergeSorted(from.map((_, i) => this.lane(partition * from.length + i)), input.ordering!, schema, ctx, { memory: memory.limited ? memory : null }); } finally { memory.close(); }
      return;
    }
    const ready = new Coalescer(schema, ctx.batchSize);
    for await (const b of this.lane(partition)) { ready.push(b); yield* ready.drain(); }
    ready.finish();
    yield* ready.drain();
  }
  /** Has the input started, on every thread that runs a part of it. */
  private ask(): void {
    if (this.asked) return;
    this.asked = true;
    for (const t of new Set(this.plan.from)) if (t === this.link.me) this.start(); else this.link.send(t, { k: 'open', x: this.plan.id });
  }
  private async *lane(lane: number): AsyncGenerator<RecordBatch, void, undefined> {
    const l = this.inlets.get(lane)!, { me } = this.link;
    this.ask();
    try {
      for (;;) {
        const item = l.queue.shift();
        if (item !== undefined) {
          const b = item.batch ?? this.decoders.get(item.from)!.decode(item.arrived!), { from } = item;
          // Senders hear of it at once if nothing else is here, and otherwise only now and then.
          if (from === me) this.took(lane, me, 1); else if (++l.taken[from]! >= WINDOW >> 1 || l.queue.length === 0) { this.link.send(from, { k: 'took', x: this.plan.id, l: lane, n: l.taken[from]! }); l.taken[from] = 0; }
          yield b;
          continue;
        }
        if (this.failure !== null) throw this.failure.error;
        if (l.senders === 0) return;
        await new Promise<void>((r) => { l.wake = r; });
      }
    } finally {
      if (l.isOpen) {
        l.isOpen = false;
        l.queue.length = 0;
        if (l.senders > 0) for (const t of this.sendersOf(lane)) if (t === me) this.closed(lane, me); else this.link.send(t, { k: 'close', x: this.plan.id, l: lane });
      }
    }
  }
  private arrive(lane: number, item: Item): void { const l = this.inlets.get(lane)!; if (l.isOpen) { l.queue.push(item); l.notify(); } }
  private ended(lane: number): void { const l = this.inlets.get(lane)!; l.senders--; l.notify(); }
  /** Has all readers of this thread fail once they have read what is there. */
  private failed(error: unknown): void { this.failure ??= { error }; for (const l of this.inlets.values()) l.notify(); }

  // ---- sending ----
  start(): void {
    if (this.started) return;
    this.started = true;
    const { plan, link, inputs } = this, { route, input, from } = plan, { ctx } = link, outputs = typeof route === 'string' ? 1 : plan.to.length;
    if (from.every((t) => t === link.me)) mixPartitions(input, ctx);
    const outlet = (lane: number, output: number): Outlet => {
      let o = this.outlets.get(lane);
      if (o === undefined) {
        const readers = this.readersOf(lane), whole = typeof route === 'string' || (readers.length === 1 && readers[0] === link.me);
        // Rows for all threads are kept there in any case, so nothing has to wait for room.
        this.outlets.set(lane, (o = new Outlet(lane, readers, whole ? null : new Coalescer(plan.schema, ctx.batchSize), route === 'copy' ? null : link.storeFor(plan, output), route === 'copy' ? Infinity : WINDOW)));
      }
      return o;
    };
    for (const i of inputs) this.gates.set(i, typeof route === 'string' ? [outlet(i, i)] : Array.from({ length: outputs }, (_, o) => outlet(route.ordered ? o * from.length + i : o, o)));
    let open = inputs.length;
    for (const i of inputs) {
      void (async () => {
        await this.pump(i);
        if (--open === 0 && !this.perInput) for (const o of this.outlets.values()) await this.finish(o);
      })().catch((e: unknown) => { this.broke(e); });
    }
  }
  /** Reads one input partition and sends its rows where they belong. */
  private async pump(i: number): Promise<void> {
    const { plan, link } = this, { input, route, from } = plan, { ctx } = link, gate = this.gates.get(i)!, clock = link.clockFor(plan, i);
    const split = typeof route === 'string' ? null : partitioner(route.split, i, from.length);
    await link.enter(plan.scope);
    await link.filtersFor(plan.id);
    for await (const b of input.execute(i, ctx)) {
      clock?.fetched();
      if (b.numRows > 0) {
        const parts = split === null ? [{ to: 0, rows: b }] : split(b);
        clock?.divided();
        for (const p of parts) { const wait = this.put(gate[p.to]!, p.rows); if (wait !== undefined) await wait; clock?.sent(p.to); }
      }
      while (gate.some((o) => o.isOpen) && !gate.some((o) => o.isHungry)) { await new Promise<void>((r) => this.pausing.push(r)); await ctx.breathe(); }
      clock?.sent(0);
      if (!gate.some((o) => o.isOpen)) break;
      await ctx.breathe();
    }
    clock?.fetched();
    if (this.perInput) for (const o of gate) await this.finish(o);
  }
  /** Returns a promise only if memory is limited, for the time it takes to write to disk. */
  private put(o: Outlet, b: RecordBatch): Promise<void> | undefined {
    if (!o.isOpen) return undefined;
    if (o.small === null) return this.pass(o, b);
    o.small.push(b);
    return this.passAll(o);
  }
  private passAll(o: Outlet): Promise<void> | undefined {
    const { small, store } = o;
    if (small === null) return undefined;
    if (store !== null) return (async () => { for (const r of small.drain()) await this.pass(o, r); })();
    for (const r of small.drain()) void this.pass(o, r);
    return undefined;
  }
  /** Sends a batch, or has it wait. */
  private pass(o: Outlet, b: RecordBatch): Promise<void> | undefined {
    const { store, waiting } = o, first = waiting.length === 0 && o.hasRoom;
    if (store === null) { if (first) this.post(o, b); else waiting.push(b); return undefined; }
    const paid = store.pay(b);
    // One batch has to be on its way in any case.
    if (first && (paid || o.ahead === 0)) { this.post(o, b); return undefined; }
    if (paid) { waiting.push(b); return undefined; }
    return store.disk.push(b).then(() => { if (o.isOpen) waiting.push(null); void this.drain(o); });
  }
  private post(o: Outlet, b: RecordBatch): void {
    const { link, plan: { id, schema } } = this, { me } = link, others = [...o.readers.keys()].filter((t) => t !== me), several = this.plan.route === 'copy';
    o.posted();
    if (others.length > 0) {
      const to = several ? -1 : others[0]!;
      let e = this.encoders.get(to);
      if (e === undefined) this.encoders.set(to, (e = new Encoder(schema, several, link.ctx.measures || link.keepsSizes)));
      const p = e.encode(b);
      for (const t of others) link.send(t, { k: 'rows', x: id, l: o.lane, p }, several ? null : p.block);
    }
    if (o.readers.has(me)) this.arrive(o.lane, { from: me, batch: b, arrived: null });
  }
  /** Sends what waits as long as there is room. */
  private async drain(o: Outlet): Promise<void> {
    if (o.draining) return;
    o.draining = true;
    try { while (o.waiting.length > 0 && o.hasRoom) { const b = o.waiting[0] ?? await o.store!.disk.take(); if (!o.isOpen) break; o.waiting.shift(); this.post(o, b); } } catch (e) { this.broke(e); } finally { o.draining = false; }
    this.settle(o);
    if (o.isHungry) this.resume();
  }
  /** There are no more rows for this lane. */
  private async finish(o: Outlet): Promise<void> {
    if (o.finished) return;
    if (o.isOpen) { o.small?.finish(); await this.passAll(o); }
    o.finished = true;
    this.settle(o);
  }
  /** Tells the readers that everything has come, once that is so. */
  private settle(o: Outlet): void {
    if (!o.finished || o.settled || o.waiting.length > 0 || o.draining) return;
    o.settled = true;
    for (const t of o.readers.keys()) if (t === this.link.me) this.ended(o.lane); else this.link.send(t, { k: 'done', x: this.plan.id, l: o.lane });
  }
  private resume(): void { for (const w of this.pausing.splice(0)) w(); }
  /** A reader has read `n` batches. */
  private took(lane: number, reader: number, n: number): void {
    const o = this.outlets.get(lane), had = o?.readers.get(reader);
    if (o === undefined || had === undefined) return;
    o.readers.set(reader, had + n);
    o.store?.taken(n);
    if (o.waiting.length > 0) void this.drain(o); else if (o.isHungry) this.resume();
  }
  private closed(lane: number, reader: number): void { this.outlets.get(lane)?.close(reader); this.resume(); }
  /** Reading the input failed. */
  private broke(error: unknown): void {
    const e = packError(error);
    for (const t of new Set(this.plan.to)) if (t === this.link.me) this.failed(error); else this.link.send(t, { k: 'fail', x: this.plan.id, e });
    this.link.broke(error);
  }

  handle(from: number, m: Message): void {
    switch (m.k) {
      case 'open': this.start(); return;
      case 'rows': {
        let d = this.decoders.get(from);
        if (d === undefined) this.decoders.set(from, (d = new Decoder(this.plan.schema)));
        this.arrive(m.l, { from, batch: null, arrived: d.receive(m.p) });
        return;
      }
      case 'took': this.took(m.l, from, m.n); return;
      case 'done': this.ended(m.l); return;
      case 'close': this.closed(m.l, from); return;
      case 'fail': this.failed(unpackError(m.e)); return;
      default:
    }
  }
  abort(error: unknown): void { for (const l of this.inlets.values()) l.queue.length = 0; this.failed(error); }
  /** The query is over: whoever still waits gets an error, so that it can close what it has open. */
  end(): void { this.failed(queryOver()); for (const o of this.outlets.values()) for (const t of [...o.readers.keys()]) o.close(t); this.resume(); }
}

/** How long the steps for one input take, for EXPLAIN ANALYZE. */
class Clock {
  private readonly fetch: Metric;
  private readonly split: Metric;
  private readonly sends: readonly Metric[];
  private at = performance.now();
  constructor(m: MetricSet, input: number, outputs: number) {
    this.fetch = m.time('fetch_time', input);
    this.split = m.time('repartition_time', input);
    this.sends = Array.from({ length: outputs }, (_, o) => m.time('send_time', input, { labels: { outputPartition: String(o) } }));
  }
  private count(m: Metric): void { const now = performance.now(); m.value += Math.round((now - this.at) * 1e6); this.at = now; }
  fetched(): void { this.count(this.fetch); }
  divided(): void { this.count(this.split); }
  sent(output: number): void { this.count(this.sends[output]!); }
}

const threadsOf = (c: Crew): readonly number[] => [...new Set(c.threads)].sort((a, b) => a - b);
/** Sends a message to another thread. What is in `block` belongs to the receiver from then on. */
export type Send = (to: number, m: Message, block: ArrayBuffer | SharedArrayBuffer | null) => void;
/** A query on one thread. */
export class QueryLink implements Peers {
  readonly me: number;
  /** How many threads there are, with the one that the session is on, which is the last. */
  readonly threads: number;
  readonly ctx: TaskContext;
  readonly isLimited: boolean;
  /** Whether the session wants to know the sizes of the columns that it gets. They depend on what those are computed from. */
  readonly keepsSizes: boolean;
  private readonly layout: Layout;
  private readonly known: Known;
  private readonly post: Send;
  private readonly exchanges = new Map<number, Exchange>();
  private readonly entered = new Map<number, Promise<void>>();
  private readonly gathers = new Map<string, { readonly values: Map<number, unknown>; wake: (() => void) | null }>();
  private failure: { readonly error: unknown } | null = null;
  private over = false;
  constructor(o: { readonly me: number; readonly threads: number; readonly ctx: TaskContext; readonly layout: Layout; readonly known: Known; readonly send: Send; readonly keepsSizes: boolean }) {
    this.me = o.me; this.threads = o.threads; this.ctx = o.ctx; this.layout = o.layout; this.known = o.known; this.post = o.send;
    this.isLimited = o.ctx.isLimited; this.keepsSizes = o.keepsSizes;
    for (const x of o.layout.exchanges) this.exchanges.set(x.id, new Exchange(x, this));
    for (const c of o.layout.ctes) c.define(o.ctx);
    o.ctx.peers = this;
    o.ctx.atEnd(() => { this.end(); });
  }
  send(to: number, m: Message, block: ArrayBuffer | SharedArrayBuffer | null = null): void { if (!this.over) this.post(to, m, block); }
  handle(from: number, m: Message): void {
    if (this.over) return;
    switch (m.k) {
      case 'gather': this.gathered(m.g).values.set(from, unpack(m.v, this.known)); this.awaken(m.g); this.join(m.g); return;
      case 'broken': this.fail(unpackError(m.e)); return;
      default: this.exchanges.get(m.x)!.handle(from, m);
    }
  }
  private end(): void {
    this.over = true;
    this.fail(queryOver());
    for (const x of this.exchanges.values()) x.end();
  }
  /** A part of the query has failed here. Whoever reads its rows will hear of it, but others may wait for it, too. */
  broke(error: unknown): void {
    if (this.over || this.failure !== null) return;
    const e = packError(error);
    for (let t = 0; t < this.threads; t++) if (t !== this.me) this.send(t, { k: 'broken', e });
    this.fail(error);
  }
  /** Ends all reading and waiting with an error. */
  abort(error: unknown): void { this.fail(error); for (const x of this.exchanges.values()) x.abort(error); }
  private fail(error: unknown): void { this.failure ??= { error }; for (const g of this.gathers.keys()) this.awaken(g); }

  read(x: ExchangeExec, partition: number): AsyncGenerator<RecordBatch, void, undefined> { return this.exchanges.get(x.id)!.read(partition); }
  partitionsOf(plan: ExecutionPlan): readonly number[] | null { const c = this.layout.crews.get(plan); return c === undefined ? null : c.threads.flatMap((t, i) => (t === this.me ? [i] : [])); }
  private gathered(g: string): { readonly values: Map<number, unknown>; wake: (() => void) | null } {
    let x = this.gathers.get(g);
    if (x === undefined) this.gathers.set(g, (x = { values: new Map(), wake: null }));
    return x;
  }
  private awaken(g: string): void { const x = this.gathers.get(g)!, w = x.wake; x.wake = null; w?.(); }
  async gather<T>(plan: ExecutionPlan, key: string, value: T): Promise<readonly T[]> {
    const crew = this.layout.crews.get(plan);
    if (crew === undefined) return [value];
    const all = threadsOf(crew), others = all.filter((t) => t !== this.me), g = `${crew.id}/${key}`;
    if (others.length > 0) { const v = pack(value, this.known, others.length > 1); for (const t of others) this.send(t, { k: 'gather', g, v }); }
    return this.complete(g, all, value);
  }
  async collect<T>(plan: ExecutionPlan, key: string, value: T): Promise<readonly T[] | null> {
    const crew = this.layout.crews.get(plan);
    if (crew === undefined) return [value];
    const all = threadsOf(crew), g = `${crew.id}/${key}`;
    if (all[0] === this.me) return this.complete(g, all, value);
    this.send(all[0]!, { k: 'gather', g, v: pack(value, this.known) });
    return null;
  }
  private async complete<T>(g: string, all: readonly number[], value: T): Promise<readonly T[]> {
    const x = this.gathered(g);
    x.values.set(this.me, value);
    while (x.values.size < all.length) { if (this.failure !== null) throw this.failure.error; await new Promise<void>((r) => { x.wake = r; }); }
    this.gathers.delete(g);
    return all.map((t) => x.values.get(t) as T);
  }
  /**
   * Others wait for what this thread knows about the left input of a join. It takes part even if nothing here has asked for
   * the join's rows yet, which may never happen.
   */
  private join(g: string): void {
    const [id, key] = g.split('/');
    if (key !== 'filter') return;
    for (const [p, c] of this.layout.crews) if (c.id === Number(id) && p instanceof HashJoinExec) this.prepare(p).catch((e: unknown) => { this.broke(e); });
  }
  private async prepare(p: HashJoinExec): Promise<void> { await this.enter(this.layout.crews.get(p)!.scope); await prepareHashJoin(p, this.ctx); }
  /** Waits for the filters that the input of an exchange can make use of. On one thread they would be there as well. */
  async filtersFor(exchange: number): Promise<void> {
    for (const p of this.layout.waits.get(exchange) ?? []) if (this.layout.crews.get(p)!.threads.includes(this.me)) await this.prepare(p);
  }
  /** Computes the subqueries that a part of the plan refers to. Every thread gets the results for itself. */
  enter(scope: number): Promise<void> {
    if (scope < 0) return Promise.resolve();
    let p = this.entered.get(scope);
    if (p === undefined) {
      this.entered.set(scope, (p = (async () => {
        const { outer, results, subqueries } = this.layout.scopes[scope]!;
        await this.enter(outer);
        results.clear();
        await Promise.all(subqueries.map(async (q, i) => { results.set(i, await onlyValue(q, this.ctx)); }));
      })()));
    }
    return p;
  }
  storeFor(plan: ExecutionPlan, output: number): Store | null {
    if (!this.isLimited) return null;
    return new Store(this.ctx.reserve(`RepartitionExec[${output}]`, true), new SpillQueue(this.ctx.spiller(plan, plan.schema, output)));
  }
  clockFor(plan: ExchangeExec, input: number): Clock | null { return this.ctx.analyze ? new Clock(this.ctx.metrics(plan), input, typeof plan.route === 'string' ? 1 : plan.to.length) : null; }
}
