/* The worker threads of this process. They start when a query first needs them and are kept for the next ones. */
import { MessageChannel, type MessagePort, type Transferable, Worker } from 'node:worker_threads';
import { DataFusionError } from '../../util/errors.ts';
import type { Message } from './link.ts';
import type { Report } from './metrics.ts';
import { type PackedError, unpackError } from './ship.ts';
import { RUN } from '../spill.ts';

/** What the thread of the session tells a worker, besides what all threads tell each other. */
export type Order =
  /** The way to another worker. */ | { readonly k: 'peer'; readonly peer: number; readonly port: MessagePort }
  | { readonly k: 'start'; readonly q: number; readonly job: unknown }
  | { readonly k: 'stop'; readonly q: number };
/** A message to another thread that works on query `q`. */
export interface Envelope { readonly k: 'tell'; readonly q: number; readonly m: Message }
/** A worker has done everything for a query, or could not start it. */
export interface Ended { readonly k: 'ended'; readonly q: number; readonly report: Report | null }
export interface Refused { readonly k: 'refused'; readonly q: number; readonly e: PackedError }

/** A query as the thread of its session sees it. */
export interface PoolQuery {
  tell(from: number, m: Message): void;
  /** A worker has given all it had. */
  ended(from: number, report: Report | null): void;
  /** `lost`: the workers are gone, and with them everything they had. */
  fail(e: Error, lost: boolean): void;
}

/** This very module, compiled or not, tells what the worker's is called. */
const SCRIPT = new URL(import.meta.url.endsWith('.ts') ? './worker.ts' : './worker.js', import.meta.url);
/** Whether the program is not a file but text on the command line. Workers must not get the options for that. */
const EVALUATED = process.execArgv.some((a) => /^(-e|-p|-pe|--eval|--print|--input-type)(=|$)/.test(a));
let pool: Pool | null = null;
let queries = 0;
/** Most worker threads that a session can have. */
export const MOST_THREADS = 128;

export class Pool {
  private readonly workers: Worker[] = [];
  private readonly running = new Map<number, { readonly query: PoolQuery; readonly workers: number; stopped: boolean }>();
  private dead = false;
  /** Set when no session needs the workers any more, with what to do once they are gone. */
  private retiring: (() => void) | null = null;
  /** Queries that workers took part in since the process has started. */
  static get count(): number { return queries; }
  /** Open sessions that use workers. */
  private static holders = 0;
  /** The pool with at least so many workers. */
  static get(workers: number): Pool { pool ??= new Pool(); pool.grow(workers); return pool; }
  /** A session wants to use the workers until it calls `release`. */
  static hold(): void { this.holders++; if (pool !== null) pool.retiring = null; }
  /** With the last session the workers end. Resolves when they have, unless queries of others are still running. */
  static async release(): Promise<void> {
    if (--this.holders > 0 || pool === null) return;
    const p = pool, ended = new Promise<void>((r) => { p.retiring = r; });
    if (p.running.size === 0) p.retire();
    if ([...p.running.values()].every((r) => r.stopped)) await ended;
  }
  private retire(): void {
    const done = this.retiring!;
    this.dead = true;
    if (pool === this) pool = null;
    void Promise.all(this.workers.map((w) => w.terminate())).then(done);
  }
  private grow(to: number): void {
    while (this.workers.length < to) {
      const me = this.workers.length, w = new Worker(SCRIPT, { workerData: { me, datafusionRun: RUN }, ...(EVALUATED && { execArgv: [] }), resourceLimits: { maxYoungGenerationSizeMb: YOUNG_MB } });
      this.workers.push(w);
      w.on('message', (m: Envelope | Ended | Refused) => { this.receive(me, m); });
      w.on('error', (e: Error) => { this.lost(e); });
      w.on('exit', () => { this.lost(new Error('it has stopped')); });
      if (this.running.size === 0) w.unref();
      for (let peer = 0; peer < me; peer++) {
        const { port1, port2 } = new MessageChannel();
        this.workers[peer]!.postMessage({ k: 'peer', peer: me, port: port1 } satisfies Order, [port1]);
        w.postMessage({ k: 'peer', peer, port: port2 } satisfies Order, [port2]);
      }
    }
  }
  private receive(from: number, m: Envelope | Ended | Refused): void {
    const r = this.running.get(m.q);
    if (r === undefined) return;
    switch (m.k) {
      case 'tell': r.query.tell(from, m.m); return;
      case 'ended': r.query.ended(from, m.report); return;
      case 'refused': r.query.fail(unpackError(m.e), false);
    }
  }
  /** Has the first `workers` workers begin with a query. Returns its number. */
  start(job: unknown, workers: number, query: PoolQuery): number {
    const q = ++queries;
    if (this.running.size === 0) for (const w of this.workers) w.ref();
    this.running.set(q, { query, workers, stopped: false });
    for (let t = 0; t < workers; t++) this.order(t, { k: 'start', q, job });
    return q;
  }
  tell(to: number, q: number, m: Message, block: Transferable | null): void { this.workers[to]!.postMessage({ k: 'tell', q, m } satisfies Envelope, block === null ? [] : [block]); }
  stop(q: number): void {
    const r = this.running.get(q);
    if (r === undefined || r.stopped) return;
    r.stopped = true;
    for (let t = 0; t < r.workers; t++) this.order(t, { k: 'stop', q });
  }
  private order(to: number, m: Order): void { this.workers[to]!.postMessage(m); }
  /** To be called once all workers have ended a query. */
  forget(q: number): void {
    this.running.delete(q);
    if (this.running.size > 0) return;
    // From now on the workers do not keep the process alive.
    for (const w of this.workers) w.unref();
    if (this.retiring !== null) this.retire();
  }
  /** One worker has died, which takes the queries with it that ran there. The others go as well, since they wait for it. */
  private lost(cause: Error): void {
    if (this.dead) return;
    this.dead = true;
    if (pool === this) pool = null;
    const memory = (cause as NodeJS.ErrnoException).code === 'ERR_WORKER_OUT_OF_MEMORY';
    const e = new DataFusionError(memory ? 'RESOURCES' : 'EXECUTION', memory ? 'A worker thread ran out of memory' : `A worker thread has died: ${cause.message}`, { cause });
    for (const w of this.workers) void w.terminate();
    for (const { query } of this.running.values()) query.fail(e, true);
    this.running.clear();
    this.retiring?.();
  }
}
/** Room for new objects in a worker. Batches live longer than the default allows for. */
const YOUNG_MB = 64;
