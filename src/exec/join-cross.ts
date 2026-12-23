// Ported from Apache DataFusion's physical-plan/joins/cross_join.rs (Apache-2.0).
/* Every row of one input with every row of the other. */
import { RecordBatch } from '../arrow/batch.ts';
import { Schema } from '../arrow/datatype.ts';
import { sizeFor } from '../arrow/size.ts';
import { Scalar } from '../arrow/vector.ts';
import type { InputDistributions } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, type PlanProperties, type TaskContext } from '../physical/plan.ts';
import { type ColumnStatistics, type Precision, type Statistics, type StatisticsOf, castPrecision, plus, times, timesScalar, toSumType } from '../physical/statistics.ts';
import { broadcastPartitioning, joinMetrics, joinOutput, joinShape, oneLeftPartition, projectInputs, restoreOrder } from './join-utils.ts';
import { type ProjectionExec } from './project.ts';
import { readBuildSide } from './join-build.ts';
import { BuildMemory } from './join-memory.ts';

export class CrossJoinExec extends ExecutionPlan {
  readonly name = 'CrossJoinExec';
  readonly left: ExecutionPlan;
  readonly right: ExecutionPlan;
  private readonly out: Schema;
  constructor(left: ExecutionPlan, right: ExecutionPlan) { super(); this.left = left; this.right = right; this.out = new Schema(joinShape(left.schema, right.schema, 'Inner').schema.fields, { ...left.schema.metadata, ...right.schema.metadata }); }
  get children(): readonly ExecutionPlan[] { return [this.left, this.right]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new CrossJoinExec(c[0]!, c[1]!); }
  protected computeProperties(): PlanProperties {
    const { left, right } = this;
    return joinOutput(left, right, 'Inner', this.out, { keeps: [false, false], probe: null, on: [], partitioning: broadcastPartitioning(left, right, 'Inner'), emission: 'final' });
  }
  display(format: DisplayFormat): string { return format === 'tree' ? '' : 'CrossJoinExec'; }
  override inputDistribution(): InputDistributions { return { each: ['single', 'unspecified'] }; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics {
    const l = of(this.left, null), r = of(this.right, partition);
    const repeated = (c: ColumnStatistics, n: Precision<number>): ColumnStatistics => ({ nulls: times(c.nulls, n), distinct: c.distinct, min: c.min, max: c.max, sum: repeatedSum(c, n), bytes: null });
    return { rows: times(l.rows, r.rows), bytes: plus(times(l.bytes, r.rows), times(r.bytes, l.rows)), columns: [...l.columns.map((c) => repeated(c, r.rows)), ...r.columns.map((c) => repeated(c, l.rows))] };
  }
  swapInputs(): ExecutionPlan { return restoreOrder(new CrossJoinExec(this.right, this.left), this.left.schema, this.right.schema); }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null {
    const below = projectInputs(p, this.left, this.right, [], null, joinShape(this.left.schema, this.right.schema, 'Inner').columns);
    return below === null ? null : new CrossJoinExec(below.left, below.right);
  }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { left, right, out } = this;
    oneLeftPartition('CrossJoinExec', left.partitioning.count);
    const m = joinMetrics(this, partition, ctx), { batch: build } = await ctx.shared(this, () => readBuildSide(left, 0, ctx, m, new BuildMemory(ctx, 'CrossJoinExec', m?.buildMemory ?? null), null, true));
    if (build.numRows === 0) return;
    for await (const b of right.execute(partition, ctx)) {
      if (m !== null) { m.inputBatches.value++; m.inputRows.value += b.numRows; }
      if (b.numRows === 0) continue;
      for (let i = 0; i < build.numRows; i++) yield new RecordBatch(out, [...build.columns.map((c) => { const v = Scalar.fromVector(c, i).toVector(b.numRows); sizeFor(v, b.numRows); return v; }), ...b.columns], b.numRows);
    }
  }
}
function repeatedSum(c: ColumnStatistics, n: Precision<number>): Precision<Scalar> {
  const sum = toSumType(c.sum);
  if (sum === null || n === null) return null;
  try { return timesScalar(sum, castPrecision({ value: Scalar.uint64(n.value), exact: n.exact }, sum.value.type)); } catch { return null; }
}
