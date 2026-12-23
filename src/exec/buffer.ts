// Ported from Apache DataFusion's physical-plan/buffer.rs (Apache-2.0).
/* Reading an input ahead of the one who asks for it. */
import type { RecordBatch } from '../arrow/batch.ts';
import { batchSize } from '../arrow/size.ts';
import type { Config } from '../session/config.ts';
import type { PhysicalExpr, PhysicalSortKey } from '../physical/expr.ts';
import { type Cardinality, type ChildFilters, type DisplayFormat, ExecutionPlan, type FilterPhase, type LimitBehavior, type PlanProperties, type SortPushdown, type TaskContext, passFilters } from '../physical/plan.ts';
import type { Statistics, StatisticsOf } from '../physical/statistics.ts';
import type { ProjectionExec } from './project.ts';

/** Starts its input at once and holds up to `capacity` bytes of rows that nobody has asked for yet. */
export class BufferExec extends ExecutionPlan {
  readonly name = 'BufferExec';
  readonly input: ExecutionPlan;
  readonly capacity: number;
  constructor(input: ExecutionPlan, capacity: number) { super(); this.input = input; this.capacity = capacity; }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new BufferExec(c[0]!, this.capacity); }
  protected computeProperties(): PlanProperties { return this.input.properties.with({ eager: true, cooperative: true }); }
  display(format: DisplayFormat): string { return format === 'tree' ? `target_batch_size=${this.capacity}\n` : `BufferExec: capacity=${this.capacity}`; }
  override maintainsOrder(): readonly boolean[] { return [true]; }
  override benefitsFromPartitioning(): readonly boolean[] { return [false]; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics { return of(this.input, partition); }
  override get limitBehavior(): LimitBehavior { const b = this.input.limitBehavior; return b === 'stops' || (typeof b === 'object' && 'window' in b) ? 'stops' : 'move'; }
  override get cardinality(): Cardinality { return 'equal'; }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null { const input = this.input.swapWithProjection(p); return input === null ? null : this.rebuild([input]); }
  override filtersForChildren(_phase: FilterPhase, parent: readonly PhysicalExpr[], _config: Config): readonly ChildFilters[] { return [passFilters(parent, this.input)]; }
  override sortedBy(keys: readonly PhysicalSortKey[]): SortPushdown | null { const r = this.input.sortedBy(keys); return r === null ? null : { plan: new BufferExec(r.plan, this.capacity), exact: r.exact }; }
  protected override get measured(): boolean { return false; }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { input, capacity } = this, m = ctx.analyze ? ctx.metrics(this) : null, memory = m?.peak('max_mem_used', partition), queued = m?.gauge('max_queued', partition, { category: 'rows' });
    const reservation = ctx.reserve(`BufferExec[${partition}]`), items: RecordBatch[] = [];
    // `held` counts what waits here, with no batch larger than `capacity`; `bytes` and `count` also have the batch that waits to get in.
    let held = 0, bytes = 0, count = 0, done = false, stopped = false, failure: { readonly error: unknown } | null = null;
    let reader: (() => void) | null = null, writer: (() => void) | null = null;
    const wake = (): void => { const r = reader; reader = null; r?.(); }, resume = (): void => { const w = writer; writer = null; w?.(); };
    const stop = (): void => { stopped = true; reservation.close(); resume(); };
    ctx.atEnd(stop);
    const reading = (async () => {
      try {
        for await (const b of input.execute(partition, ctx)) {
          if (stopped) return;
          const size = batchSize(b.columns), room = Math.min(size, capacity);
          memory?.max((bytes += size));
          queued?.max(++count);
          reservation.mustGrow(size);
          while (held + room > capacity && !stopped) await new Promise<void>((r) => { writer = r; });
          if (stopped) return;
          held += room;
          items.push(b);
          wake();
        }
      } catch (error) { failure = { error }; }
      done = true;
      wake();
    })();
    try {
      for (;;) {
        const b = items.shift();
        if (b !== undefined) {
          const size = batchSize(b.columns);
          held -= Math.min(size, capacity); bytes -= size; count--;
          reservation.shrink(size);
          resume();
          yield b;
          continue;
        }
        if (failure !== null) throw (failure as { readonly error: unknown }).error;
        if (done) return;
        await new Promise<void>((r) => { reader = r; });
      }
    } finally { stop(); await reading; }
  }
}
