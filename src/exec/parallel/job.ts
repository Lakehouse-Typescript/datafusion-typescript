/* What a worker gets to know of a query, and what it does with it. */
import type { FunctionSession } from '../../functions/types.ts';
import type { DynamicFilter } from '../../physical/expr.ts';
import { type ExecutionPlan, TaskContext } from '../../physical/plan.ts';
import type { Config } from '../../session/config.ts';
import type { SessionState } from '../../session/state.ts';
import type { PartitionedFile } from '../file-group.ts';
import { type MemoryPool, TrackingPool, UnboundedMemoryPool } from '../memory.ts';
import type { DataSourceExec } from '../source.ts';
import { DiskUsage } from '../spill.ts';
import { type Known, knownFor } from './classes.ts';
import { type Layout, type Message, QueryLink, type Send } from './link.ts';
import { SharedMemoryPool } from './memory.ts';
import { type Report, report } from './metrics.ts';
import { unpack } from './ship.ts';

/** The files that threads still have to read. Each goes to whoever asks first. */
export interface SharedFiles { readonly scan: DataSourceExec; readonly taken: Int32Array }
export interface Job {
  /** The session's name, and the zone that its functions know. */
  readonly session: string;
  readonly zone: string | null;
  readonly threads: number;
  readonly analyze: boolean;
  /** Whether rows come with the sizes of their columns, as the session keeps them. */
  readonly sizes: boolean;
  /** What each thread uses of the session's memory, if that is limited. */
  readonly memory: { readonly pool: number; readonly top: number; readonly limit: number; readonly used: Int32Array<SharedArrayBuffer> } | null;
  /** The rest is packed. */
  readonly plan: unknown;
}
export interface JobPlan { readonly layout: Layout; readonly files: readonly SharedFiles[]; readonly origins: ReadonlyMap<ExecutionPlan, number>; readonly filters: readonly DynamicFilter[]; readonly config: Config; readonly session: FunctionSession }

/** Hands out files that several threads read. It looks like the list of files that a scan otherwise has. */
class FileQueue {
  private readonly files: readonly PartitionedFile[];
  private readonly taken: Int32Array;
  constructor(files: readonly PartitionedFile[], taken: Int32Array) { this.files = files; this.taken = taken; }
  shift(): PartitionedFile | undefined { return this.files[Atomics.add(this.taken, 0, 1)]; }
  get length(): number { return Math.max(0, this.files.length - Atomics.load(this.taken, 0)); }
}
export function shareFiles(all: readonly SharedFiles[], ctx: TaskContext): void {
  for (const { scan, taken } of all) {
    const files = scan.source.share(ctx.config);
    if (Array.isArray(files)) ctx.shared(scan, () => new FileQueue(files as PartitionedFile[], taken), 'source');
  }
}

/** As much of a session as running a plan takes. Caches belong to it, so it stays for the session's next query. */
class WorkerSession {
  config: Config;
  readonly disk = new DiskUsage();
  memory: MemoryPool = new UnboundedMemoryPool();
  /** The number of the pool on the session's own thread, if memory is limited. */
  pool: number | null = null;
  constructor(config: Config) { this.config = config; }
}
const sessions = new Map<string, WorkerSession>();
/** Sessions that a worker remembers. */
const KEPT = 8;
function sessionFor(job: Job, config: Config, me: number): WorkerSession {
  const s = sessions.get(job.session) ?? new WorkerSession(config);
  sessions.delete(job.session);
  sessions.set(job.session, s);
  while (sessions.size > KEPT) sessions.delete(sessions.keys().next().value!);
  s.config = config;
  const pool = job.memory?.pool ?? null;
  if (pool !== s.pool) { s.pool = pool; s.memory = job.memory === null ? new UnboundedMemoryPool() : new TrackingPool(new SharedMemoryPool(job.memory.limit, job.memory.used, me), job.memory.top); }
  return s;
}

/** A query on a worker. */
export class WorkerQuery {
  readonly link: QueryLink;
  private readonly ctx: TaskContext;
  private readonly origins: ReadonlyMap<ExecutionPlan, number>;
  private readonly filters: readonly DynamicFilter[];
  private readonly known: Known;
  private readonly analyze: boolean;
  constructor(job: Job, me: number, send: Send) {
    const known: Known = knownFor(job.zone), { layout, files, origins, filters, config, session } = unpack(job.plan, known) as JobPlan;
    this.origins = origins; this.filters = filters; this.known = known;
    this.analyze = job.analyze;
    this.ctx = new TaskContext(sessionFor(job, config, me) as unknown as SessionState, session, { analyze: job.analyze });
    shareFiles(files, this.ctx);
    this.link = new QueryLink({ me, threads: job.threads, ctx: this.ctx, layout, known, send, keepsSizes: job.sizes });
  }
  handle(from: number, m: Message): void { this.link.handle(from, m); }
  end(): Report | null {
    this.ctx.end();
    return this.analyze ? report(this.origins, this.filters, this.known, this.ctx) : null;
  }
}
