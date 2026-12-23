/* Operators that a plan gets when it runs on several threads. EXPLAIN does not show them. */
import type { RecordBatch } from '../../arrow/batch.ts';
import type { Partitioning } from '../../physical/partitioning.ts';
import { ExecutionPlan, type PlanProperties, type TaskContext } from '../../physical/plan.ts';
import { internalErr } from '../../util/errors.ts';
import type { Peers } from './peers.ts';

export function peersOf(ctx: TaskContext): Peers {
  if (ctx.peers === null) throw internalErr('This plan only runs on several threads');
  return ctx.peers;
}
/** How rows get from the threads that make them to those that need them. */
export type Route =
  /** Each partition stays as it is, but is read elsewhere. */ | 'forward'
  /** One partition, with the rows of all inputs one after the other, which every thread in `to` gets. */ | 'copy'
  /** Rows are divided again. With `ordered`, the rows from each input stay in their order. */ | { readonly split: Partitioning; readonly ordered: boolean };
export interface ExchangeOptions {
  readonly id: number;
  readonly input: ExecutionPlan;
  readonly route: Route;
  /** The thread of each input partition. */
  readonly from: readonly number[];
  /** The thread of each output partition, or for `copy` all threads that get the rows. */
  readonly to: readonly number[];
  readonly scope: number;
  readonly properties: PlanProperties;
}
/** Hands rows on to other threads. */
export class ExchangeExec extends ExecutionPlan {
  readonly name = 'ExchangeExec';
  readonly id: number;
  readonly input: ExecutionPlan;
  readonly route: Route;
  readonly from: readonly number[];
  readonly to: readonly number[];
  /** What must be there before the input can be read. */
  readonly scope: number;
  private readonly given: PlanProperties;
  constructor(o: ExchangeOptions) { super(); this.id = o.id; this.input = o.input; this.route = o.route; this.from = o.from; this.to = o.to; this.scope = o.scope; this.given = o.properties; }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new ExchangeExec({ id: this.id, input: c[0]!, route: this.route, from: this.from, to: this.to, scope: this.scope, properties: this.given }); }
  protected computeProperties(): PlanProperties { return this.given; }
  display(): string { return `ExchangeExec: ${this.id}, ${typeof this.route === 'string' ? this.route : `${this.route.split}${this.route.ordered ? ' in order' : ''}`}, from=[${this.from.join(', ')}], to=[${this.to.join(', ')}]${this.scope < 0 ? '' : `, scope=${this.scope}`}`; }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { return peersOf(ctx).read(this, partition); }
}
/** Waits for what the plan below depends on. */
export class ScopeExec extends ExecutionPlan {
  readonly name = 'ScopeExec';
  readonly input: ExecutionPlan;
  readonly scope: number;
  constructor(input: ExecutionPlan, scope: number) { super(); this.input = input; this.scope = scope; }
  protected override get measured(): boolean { return false; }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new ScopeExec(c[0]!, this.scope); }
  protected computeProperties(): PlanProperties { return this.input.properties; }
  display(): string { return `ScopeExec: ${this.scope}`; }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { await peersOf(ctx).enter(this.scope); yield* this.input.execute(partition, ctx); }
}
/** Leaves out partitions that run on other threads. */
export class OwnPartitionsExec extends ExecutionPlan {
  readonly name = 'OwnPartitionsExec';
  readonly input: ExecutionPlan;
  constructor(input: ExecutionPlan) { super(); this.input = input; }
  protected override get measured(): boolean { return false; }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new OwnPartitionsExec(c[0]!); }
  protected computeProperties(): PlanProperties { return this.input.properties; }
  display(): string { return 'OwnPartitionsExec'; }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    if (peersOf(ctx).partitionsOf(this)?.includes(partition) !== false) yield* this.input.execute(partition, ctx);
  }
}
/** Stands for a plan that only other threads have. */
export class ElsewhereExec extends ExecutionPlan {
  readonly name = 'ElsewhereExec';
  readonly children: readonly ExecutionPlan[] = [];
  private readonly given: PlanProperties;
  constructor(properties: PlanProperties) { super(); this.given = properties; }
  withChildren(): ExecutionPlan { return this; }
  protected computeProperties(): PlanProperties { return this.given; }
  display(): string { return 'ElsewhereExec'; }
  protected run(): AsyncGenerator<RecordBatch, void, undefined> { throw internalErr('This plan runs on another thread'); }
}
