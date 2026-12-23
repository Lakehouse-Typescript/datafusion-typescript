// Ported from Apache DataFusion's physical-plan/joins/nested_loop_join.rs (Apache-2.0).
/* Joining on any condition by comparing all pairs of rows. */
import type { RecordBatch } from '../arrow/batch.ts';
import type { JoinType } from '../logical/plan.ts';
import type { Config } from '../session/config.ts';
import type { PhysicalExpr } from '../physical/expr.ts';
import type { InputDistributions } from '../physical/partitioning.ts';
import { type ChildFilters, type DisplayFormat, ExecutionPlan, type FilterPhase, type PlanProperties, type TaskContext, passFilters, refuseFilters } from '../physical/plan.ts';
import { type Statistics, type StatisticsOf, projectStatistics } from '../physical/statistics.ts';
import { type ColumnIndex, type JoinFilter, type JoinShape, type Side, broadcastEmission, broadcastPartitioning, checkProjection, chosen, filterText, isExistence, joinOutput, joinShape, joinStatistics, oneLeftPartition, projectInputs, projectionList, restoreOrder, swapProjection, swapType } from './join-utils.ts';
import { type ProjectionExec, embedProjection } from './project.ts';
import { runNestedLoop } from './join-nested-run.ts';

export class NestedLoopJoinExec extends ExecutionPlan {
  readonly name = 'NestedLoopJoinExec';
  readonly left: ExecutionPlan;
  readonly right: ExecutionPlan;
  readonly filter: JoinFilter | null;
  readonly type: JoinType;
  readonly projection: readonly number[] | null;
  /** The output without the projection. */
  readonly shape: JoinShape;
  constructor(left: ExecutionPlan, right: ExecutionPlan, filter: JoinFilter | null, type: JoinType, projection: readonly number[] | null = null) {
    super();
    this.left = left; this.right = right; this.filter = filter; this.type = type; this.projection = projection;
    this.shape = joinShape(left.schema, right.schema, type);
    checkProjection(this.shape.schema, projection);
  }
  get children(): readonly ExecutionPlan[] { return [this.left, this.right]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new NestedLoopJoinExec(c[0]!, c[1]!, this.filter, this.type, this.projection); }
  withProjection(projection: readonly number[] | null): NestedLoopJoinExec { return new NestedLoopJoinExec(this.left, this.right, this.filter, this.type, projection); }
  /** The output columns, after the projection. */
  get columns(): readonly ColumnIndex[] { return chosen(this.shape.columns, this.projection); }
  protected computeProperties(): PlanProperties {
    const { left, right, type, projection } = this;
    return joinOutput(left, right, type, this.shape.schema, { keeps: [false, false], probe: null, on: [], partitioning: broadcastPartitioning(left, right, type), emission: broadcastEmission(left, right, type), projection });
  }
  display(format: DisplayFormat): string {
    const { type, filter, projection } = this;
    if (format === 'tree') return type === 'Inner' ? '' : `join_type=${type}\n`;
    return `NestedLoopJoinExec: join_type=${type}${filterText(filter)}${projectionList(this.shape.schema, projection)}`;
  }
  override inputDistribution(): InputDistributions { return { each: ['single', 'unspecified'] }; }
  override expressions(): readonly PhysicalExpr[] { return this.filter === null ? [] : [this.filter.expr]; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics {
    return projectStatistics(joinStatistics(of(this.left, null), of(this.right, partition), [], false, this.type, this.shape.schema), this.projection);
  }
  /** The same join with its inputs exchanged. */
  swapInputs(): ExecutionPlan {
    const { left, right, type, projection } = this;
    const join = new NestedLoopJoinExec(right, left, this.filter?.swap() ?? null, swapType(type), swapProjection(left.schema.fields.length, right.schema.fields.length, projection, type));
    return isExistence(type) || projection !== null ? join : restoreOrder(join, left.schema, right.schema);
  }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null {
    if (this.projection !== null) return null;
    const below = projectInputs(p, this.left, this.right, [], this.filter, this.shape.columns);
    return below !== null ? new NestedLoopJoinExec(below.left, below.right, below.filter, this.type) : embedProjection(p, this.schema.fields.length, (columns) => this.withProjection(columns));
  }
  /** Only filters that appear while the plan runs are passed on; the optimizer has moved all others already. */
  override filtersForChildren(phase: FilterPhase, parent: readonly PhysicalExpr[], config: Config): readonly ChildFilters[] {
    const { type, columns } = this;
    if (phase !== 'post' || !config.bool('optimizer.enable_join_dynamic_filter_pushdown')) return [refuseFilters(parent), refuseFilters(parent)];
    const describe = (side: Side, keeps: boolean): ChildFilters => {
      if (!keeps) return refuseFilters(parent);
      const pushed = passFilters(parent, this[side], new Map(columns.flatMap((c, i) => (c.side === side ? [[i, c.index] as const] : []))));
      return { parent: pushed.parent.map((f, i) => (parent[i]!.kind === 'dynamic' ? f : { filter: parent[i]!, supported: false })), own: [] };
    };
    return [describe('left', type === 'Inner' || type.startsWith('Left')), describe('right', type === 'Inner' || type.startsWith('Right'))];
  }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    oneLeftPartition('NestedLoopJoinExec', this.left.partitioning.count);
    return runNestedLoop(this, partition, ctx);
  }
}
