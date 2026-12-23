/*
 * Decides which thread runs which part of a plan. Partition `i` of a stage runs on worker `i`, and wherever rows are needed
 * on another thread than the one that makes them, an `ExchangeExec` takes the place of the operator that moves rows between
 * partitions in the plan, or is put in between. Everything else in the plan stays as it is.
 */
import { type SubqueryResults, some } from '../../physical/expr.ts';
import { type ExecutionPlan, everyPlan } from '../../physical/plan.ts';
import { AggregateExec } from '../aggregate.ts';
import { EmptyExec, CooperativeExec, PlaceholderRowExec } from '../basic.ts';
import { BufferExec } from '../buffer.ts';
import { MaterializedCteExec, MaterializedCteScanExec, ScalarSubqueryExec } from '../cte.ts';
import { FileScan } from '../file-scan.ts';
import { FilterExec } from '../filter.ts';
import { AsOfJoinExec } from '../join-asof.ts';
import { CrossJoinExec } from '../join-cross.ts';
import { HashJoinExec } from '../join-hash.ts';
import { SortMergeJoinExec } from '../join-merge.ts';
import { NestedLoopJoinExec } from '../join-nested.ts';
import { SymmetricHashJoinExec } from '../join-symmetric.ts';
import { GlobalLimitExec, LocalLimitExec } from '../limit.ts';
import { SortPreservingMergeExec } from '../merge.ts';
import { CoalescePartitionsExec, RepartitionExec } from '../partition.ts';
import { PartitionedTopKExec } from '../partitioned-topk.ts';
import { ProjectionExec } from '../project.ts';
import { RecursiveQueryExec } from '../recursive.ts';
import { OutputRequirementExec } from '../requirement.ts';
import { PartialSortExec, SortExec } from '../sort.ts';
import { DataSourceExec, MemorySource } from '../source.ts';
import { InterleaveExec, UnionExec } from '../union.ts';
import { UnnestExec } from '../unnest.ts';
import { BoundedWindowAggExec, WindowAggExec } from '../window.ts';
import { ExchangeExec, OwnPartitionsExec, type Route, ScopeExec } from './exchange.ts';
import type { Crew, Layout, Scope } from './link.ts';

/** A plan that several threads cannot share. */
export class Unfit extends Error {}
/** The thread of each partition. */
type Threads = readonly number[];

/** Operators that compute partition `i` from partition `i` of each input, and nothing else. */
const PARTITIONWISE = [ProjectionExec, FilterExec, SortExec, PartialSortExec, AggregateExec, WindowAggExec, BoundedWindowAggExec, UnnestExec, LocalLimitExec, GlobalLimitExec, CooperativeExec, BufferExec, OutputRequirementExec, PartitionedTopKExec, SortMergeJoinExec, SymmetricHashJoinExec, InterleaveExec] as const;
const isPartitionwise = (p: ExecutionPlan): boolean => PARTITIONWISE.some((c) => p instanceof c) || (p instanceof HashJoinExec && p.mode === 'Partitioned');
const same = (a: Threads, b: Threads): boolean => a.length === b.length && a.every((t, i) => t === b[i]);
const many = (t: number, n: number): Threads => new Array<number>(n).fill(t);
const partitions = (p: ExecutionPlan): number => p.partitioning.count;

export interface Placed {
  /** What runs on the thread of the session. */
  readonly root: ExecutionPlan;
  readonly layout: Layout;
  /** Scans whose files go to whichever thread is free. */
  readonly scans: readonly DataSourceExec[];
  /** The operator of the original plan for those of the new one, whose metrics it gets. */
  readonly origins: ReadonlyMap<ExecutionPlan, ExecutionPlan>;
}
export class Placer {
  private readonly workers: number;
  /** The thread of the session, which comes after the workers. */
  private readonly main: number;
  /** Leaves that only the thread of the session can run. */
  private readonly tied: ReadonlySet<ExecutionPlan>;
  private readonly exchanges: ExchangeExec[] = [];
  private readonly scopes: Scope[] = [];
  private readonly ctes = new Map<number, { readonly plan: MaterializedCteExec; readonly threads: Threads; readonly scans: ExecutionPlan[]; body: ExecutionPlan | null }>();
  private readonly crews = new Map<ExecutionPlan, Crew>();
  private readonly scans: DataSourceExec[] = [];
  private readonly origins = new Map<ExecutionPlan, ExecutionPlan>();
  private readonly used = new WeakMap<ExecutionPlan, Set<SubqueryResults>>();
  private scope = -1;
  private last = 0;
  constructor(workers: number, tied: ReadonlySet<ExecutionPlan>) { this.workers = workers; this.main = workers; this.tied = tied; }

  run(p: ExecutionPlan): Placed {
    this.findCtes(p);
    const root = this.top(p);
    const ctes = [...this.ctes.values()].map(({ plan, body, scans }) => this.keep(new MaterializedCteExec(plan.id, plan.cte, body!, scans.length === 0 ? new EmptyExec(plan.body.schema) : UnionExec.of(scans)), plan) as MaterializedCteExec);
    return { root, layout: { exchanges: this.exchanges, scopes: this.scopes, ctes, crews: this.crews, waits: this.waits() }, scans: this.scans, origins: this.origins };
  }
  private findCtes(p: ExecutionPlan): void {
    const all: MaterializedCteExec[] = [], counts = new Map<number, Set<number>>();
    const go = (x: ExecutionPlan, inside: boolean): void => {
      if (x instanceof MaterializedCteExec && !inside) all.push(x);
      if (x instanceof MaterializedCteScanExec) { const s = counts.get(x.id) ?? new Set(); counts.set(x.id, s.add(inside ? -1 : partitions(x))); }
      for (const c of x.children) go(c, inside || x instanceof RecursiveQueryExec);
    };
    go(p, false);
    for (const plan of all) {
      const n = partitions(plan.body), read = counts.get(plan.id) ?? new Set();
      // A recursive query runs on one thread and reads its inputs again and again.
      if (read.has(-1)) throw new Unfit('a recursive query reads a CTE from outside');
      const spread = [...read].every((c) => c === n);
      this.ctes.set(plan.id, { plan, threads: n === 1 ? [this.next()] : Array.from({ length: n }, (_, i) => (spread ? i % this.workers : 0)), scans: [], body: null });
    }
  }
  private next(): number { return this.last++ % this.workers; }
  /** The threads on which the partitions of a plan best run. */
  private home(p: ExecutionPlan): Threads {
    const n = partitions(p);
    if (this.tied.has(p)) return many(this.main, n);
    const near = this.nearCte(p);
    if (near !== null) return near;
    return n === 1 ? [this.next()] : Array.from({ length: n }, (_, i) => i % this.workers);
  }
  /** Where the rows of a CTE are that this plan reads directly. */
  private nearCte(p: ExecutionPlan): Threads | null {
    if (p instanceof MaterializedCteScanExec) { const c = this.ctes.get(p.id); return c === undefined ? null : Array.from({ length: partitions(p) }, (_, i) => c.threads[i] ?? c.threads[0]!); }
    return p.children.length === 1 && isPartitionwise(p) ? this.nearCte(p.children[0]!) : null;
  }
  private keep(p: ExecutionPlan, from: ExecutionPlan): ExecutionPlan { if (!this.origins.has(p)) this.origins.set(p, from); return p; }
  private exchange(input: ExecutionPlan, route: Route, from: Threads, to: Threads, properties: ExecutionPlan): ExecutionPlan {
    const x = new ExchangeExec({ id: this.exchanges.length, input, route, from, to, scope: this.scopeOf(input), properties: properties.properties });
    this.exchanges.push(x);
    return x;
  }
  /** Runs a plan where it does best and brings its partitions to the threads that want them. */
  private bring(p: ExecutionPlan, to: Threads): ExecutionPlan {
    if (p instanceof RepartitionExec) return this.place(p, to);
    const from = this.home(p);
    return same(from, to) ? this.place(p, to) : this.exchange(this.place(p, from), 'forward', from, to, p);
  }
  /** The part of a plan with its root. Operators that only pass rows on stay with the session. */
  private top(p: ExecutionPlan): ExecutionPlan {
    const n = partitions(p), here = many(this.main, n);
    if (p instanceof CoalescePartitionsExec || p instanceof SortPreservingMergeExec || p instanceof ScalarSubqueryExec || p instanceof MaterializedCteExec) return this.place(p, here);
    if (p.children.length === 1 && n === 1 && (p instanceof GlobalLimitExec || p instanceof LocalLimitExec || p instanceof CooperativeExec || p instanceof OutputRequirementExec || (p instanceof ProjectionExec && this.endsInMerge(p)))) return this.keep(p.rebuild([this.top(p.children[0]!)]), p);
    if (this.isSink(p)) return this.keep(p.rebuild(p.children.map((c) => this.top(c))), p);
    return this.bring(p, here);
  }
  private endsInMerge(p: ExecutionPlan): boolean { return p instanceof CoalescePartitionsExec || p instanceof SortPreservingMergeExec || (p.children.length === 1 && (p instanceof ProjectionExec || p instanceof GlobalLimitExec) && this.endsInMerge(p.children[0]!)); }
  /** Whether an operator does more than to compute rows, so that it stays with the session. */
  private isSink(p: ExecutionPlan): boolean { return p.children.length > 0 && !this.isKnown(p); }
  private isKnown(p: ExecutionPlan): boolean {
    return isPartitionwise(p) || [HashJoinExec, CrossJoinExec, NestedLoopJoinExec, AsOfJoinExec, UnionExec, CoalescePartitionsExec, SortPreservingMergeExec, RepartitionExec, ScalarSubqueryExec, MaterializedCteExec, RecursiveQueryExec].some((c) => p instanceof c) || p.name === 'PiecewiseMergeJoinExec';
  }

  /** The innermost scope around with a subquery whose result is used in `p`. Nothing else has to wait, and what subqueries read themselves must not. */
  private scopeOf(p: ExecutionPlan): number {
    let used = this.used.get(p);
    if (used === undefined) {
      this.used.set(p, (used = new Set()));
      const found = used;
      for (const x of everyPlan(p)) for (const e of x.expressions()) some(e, (y) => { if (y.kind === 'subquery') found.add(y.results); return false; });
    }
    let s = this.scope;
    while (s >= 0 && !used.has(this.scopes[s]!.results)) s = this.scopes[s]!.outer;
    return s;
  }
  /** The plan in the form in which partition `i` runs on thread `to[i]`. */
  private place(p: ExecutionPlan, to: Threads): ExecutionPlan {
    if (p.children.length === 0) return this.leaf(p, to);
    if (this.tied.has(p)) throw new Unfit(`${p.name} only runs on the thread of the session`);
    if (p instanceof RepartitionExec) { const from = this.home(p.input); return this.keep(this.exchange(this.place(p.input, from), { split: p.to, ordered: p.keepsOrder }, from, to, p), p); }
    if (p instanceof CoalescePartitionsExec || p instanceof SortPreservingMergeExec) return this.keep(p.rebuild([this.bring(p.input, many(to[0]!, partitions(p.input)))]), p);
    if (p instanceof ScalarSubqueryExec) {
      const every = Array.from({ length: this.workers + 1 }, (_, t) => t), subqueries = p.subqueries.map((q) => this.everywhere(partitions(q) === 1 ? q : new CoalescePartitionsExec(q), every)), outer = this.scope;
      const scope = this.scope = this.scopes.push({ outer, results: p.results, subqueries }) - 1;
      const input = this.place(p.input, to);
      this.scope = outer;
      return new ScopeExec(input, scope);
    }
    if (p instanceof MaterializedCteExec) {
      const c = this.ctes.get(p.id)!, body = new OwnPartitionsExec(this.place(p.body, c.threads));
      this.crew(body, c.threads);
      const scope = this.scopeOf(p.body);
      c.body = scope < 0 ? body : new ScopeExec(body, scope);
      return this.place(p.rest, to);
    }
    if (p instanceof UnionExec) { let at = 0; return this.keep(p.rebuild(p.children.map((c) => this.place(c, to.slice(at, (at += partitions(c)))))), p); }
    if (p instanceof HashJoinExec) {
      if (p.mode === 'Partitioned') {
        const j = this.keep(p.rebuild(p.children.map((c) => this.place(c, to))), p);
        if (p.dynamicFilter !== null) this.crew(j, to);
        return j;
      }
    }
    if (p instanceof HashJoinExec || p instanceof NestedLoopJoinExec) {
      const j = this.keep(p.rebuild([this.everywhere(p.left, to), this.place(p.right, to)]), p);
      this.crew(j, to);
      return j;
    }
    if (p instanceof CrossJoinExec) return this.keep(p.rebuild([this.everywhere(p.left, to), this.place(p.right, to)]), p);
    if (p instanceof AsOfJoinExec) return this.keep(p.rebuild([this.place(p.left, to), this.everywhere(p.right, to)]), p);
    if (isPartitionwise(p) && p.children.every((c) => partitions(c) === to.length)) return this.keep(p.rebuild(p.children.map((c) => this.place(c, to))), p);
    return this.alone(p, to);
  }
  private leaf(p: ExecutionPlan, to: Threads): ExecutionPlan {
    this.keep(p, p);
    if (this.tied.has(p) || p instanceof MaterializedCteScanExec) {
      const from = this.home(p), cte = p instanceof MaterializedCteScanExec ? this.ctes.get(p.id) : undefined;
      cte?.scans.push(p);
      return same(from, to) ? p : this.exchange(p, 'forward', from, to, p);
    }
    if (p instanceof DataSourceExec && p.source instanceof FileScan && new Set(to).size > 1) this.scans.push(p);
    return p;
  }
  /** Runs all partitions of an operator on one thread. Its inputs are still computed by all. */
  private alone(p: ExecutionPlan, to: Threads): ExecutionPlan {
    const recursive = p instanceof RecursiveQueryExec, tied = recursive && [...everyPlan(p)].some((x) => this.tied.has(x)), one = new Set(to).size === 1 && (!tied || to[0] === this.main), t = one ? to[0]! : tied ? this.main : this.next();
    // What a recursive query reads has to be on its thread, too, since it is read more than once.
    const here = recursive ? p : p.rebuild(p.children.map((c) => this.bring(c, many(t, partitions(c)))));
    this.keep(here, p);
    if (recursive) for (const x of everyPlan(p)) this.keep(x, x);
    return one ? here : this.exchange(here, 'forward', many(t, to.length), to, p);
  }
  /** Makes the rows of a plan with one partition available to each of the threads. */
  private everywhere(p: ExecutionPlan, to: Threads): ExecutionPlan {
    const all = [...new Set(to)].sort((a, b) => a - b);
    if (all.length === 1) return this.place(p, all);
    if (p instanceof EmptyExec || p instanceof PlaceholderRowExec) return this.keep(p, p);
    if (p instanceof CoalescePartitionsExec && p.fetch === null) { const from = this.home(p.input); return this.keep(this.exchange(this.place(p.input, from), 'copy', from, all, p), p); }
    const from = this.home(p);
    return this.exchange(this.place(p, from), 'copy', from, all, p);
  }
  private crew(p: ExecutionPlan, threads: Threads): void { this.crews.set(p, { id: this.crews.size, threads, scope: this.scopeOf(p) }); }
  /** The joins from whose left inputs the input of each exchange gets filters, unless they are part of it. */
  private waits(): Map<number, readonly HashJoinExec[]> {
    const joins = [...this.crews.keys()].flatMap((p) => (p instanceof HashJoinExec && p.dynamicFilter !== null ? [{ p, f: p.dynamicFilter }] : [])), out = new Map<number, readonly HashJoinExec[]>();
    if (joins.length === 0) return out;
    for (const x of this.exchanges) {
      const found = new Set<HashJoinExec>(), inside = new Set<ExecutionPlan>();
      const go = (p: ExecutionPlan): void => {
        if (p instanceof ExchangeExec) return;
        inside.add(p);
        for (const e of p.expressions()) if (some(e, (y) => y.kind === 'dynamic')) for (const { p: j, f } of joins) if (p !== j && some(e, (y) => y.kind === 'dynamic' && y.sharesStateWith(f))) found.add(j);
        for (const c of p.children) go(c);
      };
      go(x.input);
      const above = [...found].filter((j) => !inside.has(j));
      if (above.length > 0) out.set(x.id, above);
    }
    return out;
  }
}

/** Leaves whose rows only the thread of the session has. */
export function tiedLeaves(p: ExecutionPlan): Set<ExecutionPlan> {
  const out = new Set<ExecutionPlan>();
  for (const x of everyPlan(p)) if (x instanceof DataSourceExec && x.source instanceof MemorySource) out.add(x);
  return out;
}
