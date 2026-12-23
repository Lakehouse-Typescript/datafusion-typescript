/* Running a query on several threads, as seen by the thread that its session is on. */
import type { RecordBatch } from '../../arrow/batch.ts';
import type { DynamicFilter } from '../../physical/expr.ts';
import { type ExecutionPlan, type TaskContext, everyPlan } from '../../physical/plan.ts';
import { DataFusionError } from '../../util/errors.ts';
import { AnalyzeExec } from '../explain.ts';
import { FileScan } from '../file-scan.ts';
import { TrackingPool } from '../memory.ts';
import { DataSourceExec, MemorySource } from '../source.ts';
import { knownFor } from './classes.ts';
import { ElsewhereExec, ExchangeExec } from './exchange.ts';
import type { Job, JobPlan, SharedFiles } from './job.ts';
import { type Message, QueryLink } from './link.ts';
import { SharedMemoryPool } from './memory.ts';
import { type Report, addReport, filtersOf, moveMetrics } from './metrics.ts';
import { type Placed, Placer, Unfit, tiedLeaves } from './place.ts';
import { Pool, type PoolQuery } from './pool.ts';
import { Unshippable, pack } from './ship.ts';

/** How many values a source reads: one for each row and column, or for every few bytes of files that nothing else is known about. */
function valuesOf(s: FileScan | MemorySource): number {
  if (s instanceof MemorySource) return s.partitions.reduce((n, b) => n + b.reduce((m, c) => m + c.numRows * c.columns.length, 0), 0);
  const { rows } = s.known, { limit } = s, columns = Math.max(1, s.schema.fields.length);
  if (rows !== null) return (limit === null ? rows.value : Math.min(limit, rows.value)) * columns;
  const bytes = s.groups.reduce((n, g) => n + g.files.reduce((m, f) => m + f.bytes, 0), 0) / 4;
  return limit === null ? bytes : Math.min(limit * columns, bytes);
}
/** How many values a plan reads, which tells well enough how long it takes. */
function weightOf(p: ExecutionPlan): number {
  let sum = 0;
  for (const x of new Set(everyPlan(p))) if (x instanceof DataSourceExec && (x.source instanceof FileScan || x.source instanceof MemorySource)) sum += valuesOf(x.source);
  return sum;
}

/** A query whose parts run on workers. */
class MainQuery implements PoolQuery {
  readonly finished: Promise<void>;
  readonly origins: ReadonlyMap<ExecutionPlan, ExecutionPlan>;
  private readonly pool: Pool;
  private readonly plans: readonly ExecutionPlan[];
  private readonly ctx: TaskContext;
  private readonly link: QueryLink;
  private readonly q: number;
  private readonly workers: number;
  private readonly filters: readonly DynamicFilter[];
  /** What all threads share, if memory is limited. */
  private readonly memory: SharedMemoryPool | null;
  private open: number;
  private finish: () => void = () => {};
  constructor(pool: Pool, workers: number, job: Job, placed: Placed, plans: readonly ExecutionPlan[], filters: readonly DynamicFilter[], ctx: TaskContext, memory: SharedMemoryPool | null) {
    this.pool = pool; this.plans = plans; this.ctx = ctx; this.open = this.workers = workers; this.memory = memory; this.filters = filters; this.origins = placed.origins;
    this.finished = new Promise((r) => { this.finish = r; });
    this.q = pool.start(job, workers, this);
    this.link = new QueryLink({ me: workers, threads: workers + 1, ctx, layout: placed.layout, known: knownFor(job.zone), send: (to, m, block) => { pool.tell(to, this.q, m, block instanceof SharedArrayBuffer ? null : block); }, keepsSizes: job.sizes });
    const { signal } = ctx, abort = (): void => { this.fail(signal!.reason as Error, false); };
    signal?.addEventListener('abort', abort, { once: true });
    ctx.atEnd(() => { signal?.removeEventListener('abort', abort); pool.stop(this.q); });
  }
  tell(from: number, m: Message): void { this.link.handle(from, m); }
  ended(_from: number, report: Report | null): void {
    if (report !== null) addReport(report, this.plans, this.filters, knownFor(this.ctx.session.timeZone), this.ctx);
    if (--this.open === 0) { this.pool.forget(this.q); this.finish(); }
  }
  /** Ends the query with an error, whatever it is doing. */
  fail(e: Error, lost: boolean): void {
    this.link.abort(e);
    if (lost) this.memory?.forget(this.workers);
    this.pool.stop(this.q);
    this.finish();
  }
}
const running = new WeakMap<TaskContext, MainQuery>();

/**
 * The same plan with as much of it as possible on other threads, if that pays off. What is returned is the part for this
 * thread, to be run with the same context. The threads stop when the context ends. `sizes`: the rows are to be kept, so that
 * the sizes of their columns matter.
 */
export function distribute(p: ExecutionPlan, ctx: TaskContext, sizes = false): ExecutionPlan {
  const { threads, smallest, memory } = ctx.state.parallel;
  if (threads < 2 || ctx.peers !== null || p instanceof AnalyzeExec || p.isUnbounded || weightOf(p) < smallest) return p;
  const pool = ctx.isLimited ? ctx.state.memory : null, inner = pool instanceof TrackingPool ? pool.inner : pool, limit = inner instanceof SharedMemoryPool ? inner : null;
  // A pool that the user made knows nothing of other threads.
  if (ctx.isLimited && (limit === null || limit.limit < memory * threads)) return p;
  const zone = ctx.session.timeZone, known = knownFor(zone), tied = tiedLeaves(p), plans = [...new Set(everyPlan(p))], numbers = new Map(plans.map((x, i) => [x, i])), filters = ctx.analyze ? filtersOf(p) : [];
  for (;;) {
    try {
      const placed = new Placer(threads, tied).run(p), here = threads;
      const files = placed.scans.map((scan): SharedFiles => ({ scan, taken: new Int32Array(new SharedArrayBuffer(4)) })), instead = new Map<object, object>();
      for (const x of placed.layout.exchanges) if (x.from.every((t) => t === here)) instead.set(x, new ExchangeExec({ ...x, input: new ElsewhereExec(x.input.properties), properties: x.properties }));
      const plan: JobPlan = { layout: placed.layout, files, origins: ctx.analyze ? new Map([...placed.origins].map(([x, from]) => [x, numbers.get(from)!])) : new Map(), filters, config: ctx.config, session: ctx.session };
      const job: Job = { session: ctx.state.id, zone, threads: threads + 1, analyze: ctx.analyze, sizes, memory: limit === null ? null : { pool: limit.id, top: pool instanceof TrackingPool ? pool.top : 0, limit: limit.limit, used: limit.used }, plan: pack(plan, known, true, instead) };
      const q = new MainQuery(Pool.get(threads), threads, job, placed, plans, filters, ctx, limit);
      running.set(ctx, q);
      return placed.root;
    } catch (e) {
      if (e instanceof Unshippable && e.within !== null && e.within.children.length === 0 && !tied.has(e.within)) { tied.add(e.within); continue; }
      if (e instanceof Unshippable || e instanceof Unfit) return p;
      throw e;
    }
  }
}
/** Resolves once all threads have ended the context's query and their metrics are there. */
export async function settled(ctx: TaskContext): Promise<void> {
  const q = running.get(ctx);
  if (q === undefined) return;
  await q.finished;
  if (ctx.analyze) moveMetrics(q.origins, ctx);
}
