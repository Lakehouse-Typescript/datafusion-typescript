// Ported from Apache DataFusion's physical-plan/joins/sort_merge_join/exec.rs (Apache-2.0).
/* Joining inputs that are sorted by their keys. */
import type { RecordBatch } from '../arrow/batch.ts';
import type { JoinType } from '../logical/plan.ts';
import { planErr } from '../util/errors.ts';
import { type Ordering, type OrderingRequirements, hardRequirement, ordering } from '../physical/equivalence.ts';
import { type PhysicalExpr, PhysicalSortKey } from '../physical/expr.ts';
import { ASC, type SortOptions } from '../physical/order.ts';
import type { InputDistributions } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, type PlanProperties, type TaskContext, observe } from '../physical/plan.ts';
import { type Statistics, type StatisticsOf, projectStatistics } from '../physical/statistics.ts';
import { type ColumnIndex, type JoinFilter, type JoinOn, type JoinShape, type Side, checkJoin, checkProjection, chosen, filterText, isExistence, joinOutput, joinShape, joinStatistics, onText, onTree, pairedPartitioning, projectInputs, projectionList, restoreOrder, samePartitions, swapOn, swapProjection, swapType } from './join-utils.ts';
import { type ProjectionExec, embedProjection } from './project.ts';
import { runMergeJoin } from './join-merge-run.ts';

export interface SortMergeJoinOptions {
  readonly filter?: JoinFilter | null;
  readonly type?: JoinType;
  /** How the inputs are sorted by each key; ascending with nulls first if not given. */
  readonly sortOptions?: readonly SortOptions[];
  readonly nullEqualsNull?: boolean;
  readonly projection?: readonly number[] | null;
}
interface Changes extends SortMergeJoinOptions { readonly left?: ExecutionPlan; readonly right?: ExecutionPlan; readonly on?: JoinOn }

export class SortMergeJoinExec extends ExecutionPlan {
  readonly name = 'SortMergeJoinExec';
  readonly left: ExecutionPlan;
  readonly right: ExecutionPlan;
  readonly on: JoinOn;
  readonly filter: JoinFilter | null;
  readonly type: JoinType;
  readonly sortOptions: readonly SortOptions[];
  readonly nullEqualsNull: boolean;
  readonly projection: readonly number[] | null;
  /** The output without the projection. */
  readonly shape: JoinShape;
  private readonly sorts: readonly [Ordering, Ordering];
  constructor(left: ExecutionPlan, right: ExecutionPlan, on: JoinOn, o: SortMergeJoinOptions = {}) {
    super();
    this.left = left; this.right = right; this.on = on;
    this.filter = o.filter ?? null; this.type = o.type ?? 'Inner'; this.sortOptions = o.sortOptions ?? on.map(() => ASC); this.nullEqualsNull = o.nullEqualsNull ?? false; this.projection = o.projection ?? null;
    checkJoin(left.schema, right.schema, on);
    if (this.sortOptions.length !== on.length) throw planErr(`Expected number of sort options: ${on.length}, actual: ${this.sortOptions.length}`);
    const by = (side: 0 | 1): Ordering => {
      const keys = ordering(on.map((p, i) => new PhysicalSortKey(p[side], this.sortOptions[i]!.descending, this.sortOptions[i]!.nullsFirst)));
      if (keys === null) throw planErr(`SortMergeJoinExec requires valid sort expressions for its ${side === 0 ? 'left' : 'right'} side`);
      return keys;
    };
    this.sorts = [by(0), by(1)];
    this.shape = joinShape(left.schema, right.schema, this.type);
    checkProjection(this.shape.schema, this.projection);
  }
  /** The input whose rows come out in order, each with its matches. */
  static probeSide(type: JoinType): Side { return type.startsWith('Right') ? 'right' : 'left'; }
  static keeps(type: JoinType): readonly [boolean, boolean] { return [type === 'Inner' || type.startsWith('Left'), type.startsWith('Right')]; }
  get children(): readonly ExecutionPlan[] { return [this.left, this.right]; }
  /** The same join, except for what is given. */
  with(o: Changes): SortMergeJoinExec {
    const { left, right, on, filter, type, sortOptions, nullEqualsNull, projection } = this;
    return new SortMergeJoinExec(o.left ?? left, o.right ?? right, o.on ?? on, { filter, type, sortOptions, nullEqualsNull, projection, ...o });
  }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return this.with({ left: c[0]!, right: c[1]! }); }
  /** The output columns, after the projection. */
  get columns(): readonly ColumnIndex[] { return chosen(this.shape.columns, this.projection); }
  protected computeProperties(): PlanProperties {
    const { left, right, type, on, projection } = this;
    return joinOutput(left, right, type, this.shape.schema, { keeps: SortMergeJoinExec.keeps(type), probe: SortMergeJoinExec.probeSide(type), on, partitioning: pairedPartitioning(left, right, type), emission: 'incremental', projection });
  }
  display(format: DisplayFormat): string {
    const { type, on, filter, nullEqualsNull, projection } = this;
    if (format === 'tree') return `${type === 'Inner' ? '' : `join_type=${type}\n`}on=${onTree(on)}\n${nullEqualsNull ? 'NullsEqual: true\n' : ''}`;
    return `SortMergeJoinExec: join_type=${type}, on=${onText(on)}${filterText(filter)}${nullEqualsNull ? ', NullsEqual: true' : ''}${projectionList(this.shape.schema, projection)}`;
  }
  override inputDistribution(): InputDistributions { return { each: [{ keys: this.on.map((p) => p[0]) }, { keys: this.on.map((p) => p[1]) }], together: true }; }
  override inputOrdering(): readonly OrderingRequirements[] { return this.sorts.map(hardRequirement); }
  override maintainsOrder(): readonly boolean[] { return SortMergeJoinExec.keeps(this.type); }
  override expressions(): readonly PhysicalExpr[] { return [...this.on.flat(), ...(this.filter === null ? [] : [this.filter.expr])]; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics {
    return projectStatistics(joinStatistics(of(this.left, partition), of(this.right, partition), this.on, this.nullEqualsNull, this.type, this.shape.schema), this.projection);
  }
  /** The same join with its inputs exchanged. */
  swapInputs(): ExecutionPlan {
    const { left, right, type, projection } = this;
    const join = this.with({ left: right, right: left, on: swapOn(this.on), filter: this.filter?.swap() ?? null, type: swapType(type), projection: swapProjection(left.schema.fields.length, right.schema.fields.length, projection, type) });
    return isExistence(type) || projection !== null ? join : restoreOrder(join, left.schema, right.schema);
  }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null {
    if (this.projection !== null) return null;
    const below = projectInputs(p, this.left, this.right, this.on, this.filter, this.shape.columns);
    return below !== null ? this.with(below) : embedProjection(p, this.schema.fields.length, (projection) => this.with({ projection }));
  }
  protected override get measured(): boolean { return this.projection === null; }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    samePartitions('SortMergeJoinExec', this.left.partitioning.count, this.right.partitioning.count);
    return ctx.analyze && this.projection !== null ? this.projected(observe(runMergeJoin(this, partition, ctx, this.shape), ctx, ctx.metrics(this).baseline(partition))) : runMergeJoin(this, partition, ctx, this);
  }
  /** The metrics count the output as it is before the projection. */
  private async *projected(rows: AsyncGenerator<RecordBatch, void, undefined>): AsyncGenerator<RecordBatch, void, undefined> { for await (const b of rows) yield b.project(this.projection!); }
}
