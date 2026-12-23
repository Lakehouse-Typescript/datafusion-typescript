// Ported from Apache DataFusion's physical-plan/limit.rs (Apache-2.0).
/* LIMIT and OFFSET. */
import type { RecordBatch } from '../arrow/batch.ts';
import { UnknownPartitioning, type InputDistributions } from '../physical/partitioning.ts';
import { type Cardinality, type DisplayFormat, ExecutionPlan, type LimitBehavior, PlanProperties, type TaskContext } from '../physical/plan.ts';
import { type Statistics, type StatisticsOf, limitEach, limitStatistics } from '../physical/statistics.ts';

/** Skips `skip` rows, then returns up to `fetch`. */
export async function* limited(input: AsyncGenerator<RecordBatch, void, undefined>, skip: number, fetch: number | null): AsyncGenerator<RecordBatch, void, undefined> {
  let left = fetch ?? Infinity;
  if (left <= 0) { await input.return(); return; }
  for await (const b of input) {
    if (skip >= b.numRows) { skip -= b.numRows; continue; }
    const n = Math.min(b.numRows - skip, left);
    left -= n;
    yield b.slice(skip, n);
    skip = 0;
    if (left <= 0) return;
  }
}
/** Limits all rows together, which must be in one partition. */
export class GlobalLimitExec extends ExecutionPlan {
  readonly name = 'GlobalLimitExec';
  readonly input: ExecutionPlan;
  readonly skip: number;
  override readonly fetch: number | null;
  constructor(input: ExecutionPlan, skip: number, fetch: number | null) { super(); this.input = input; this.skip = skip; this.fetch = fetch; }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new GlobalLimitExec(c[0]!, this.skip, this.fetch); }
  protected computeProperties(): PlanProperties { return new PlanProperties(this.input.equivalence, new UnknownPartitioning(1), { emission: this.input.properties.emission }); }
  display(format: DisplayFormat): string { return format === 'tree' ? `${this.fetch === null ? '' : `limit=${this.fetch}\n`}skip=${this.skip}` : `GlobalLimitExec: skip=${this.skip}, fetch=${this.fetch ?? 'None'}`; }
  override inputDistribution(): InputDistributions { return { each: ['single'] }; }
  override maintainsOrder(): readonly boolean[] { return [true]; }
  override benefitsFromPartitioning(): readonly boolean[] { return [false]; }
  override get limitBehavior(): LimitBehavior { return { limit: { skip: this.skip, fetch: this.fetch } }; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics { return limitStatistics(of(this.input, partition), this.fetch, this.skip); }
  protected run(_partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { return limited(this.input.execute(0, ctx), this.skip, this.fetch); }
}
/** Limits each partition on its own. */
export class LocalLimitExec extends ExecutionPlan {
  readonly name = 'LocalLimitExec';
  readonly input: ExecutionPlan;
  override readonly fetch: number;
  constructor(input: ExecutionPlan, fetch: number) { super(); this.input = input; this.fetch = fetch; }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new LocalLimitExec(c[0]!, this.fetch); }
  protected computeProperties(): PlanProperties { return new PlanProperties(this.input.equivalence, this.input.partitioning, { emission: this.input.properties.emission }); }
  display(format: DisplayFormat): string { return format === 'tree' ? `limit=${this.fetch}` : `LocalLimitExec: fetch=${this.fetch}`; }
  override maintainsOrder(): readonly boolean[] { return [true]; }
  override benefitsFromPartitioning(): readonly boolean[] { return [false]; }
  override get limitBehavior(): LimitBehavior { return { limit: { skip: 0, fetch: this.fetch } }; }
  override get cardinality(): Cardinality { return 'lowerEqual'; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics { return limitEach(of(this.input, partition), this.fetch, this.partitioning.count, partition); }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { return limited(this.input.execute(partition, ctx), 0, this.fetch); }
}
/** A plan that returns at most `fetch` rows per partition, by itself if it can. */
export function limitInput(p: ExecutionPlan, fetch: number): ExecutionPlan {
  const n = p.fetch === null ? fetch : Math.min(fetch, p.fetch);
  return p.withFetch(n) ?? new LocalLimitExec(p, n);
}
