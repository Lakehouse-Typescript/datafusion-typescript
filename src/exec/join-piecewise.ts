// Ported from Apache DataFusion's physical-plan/joins/piecewise_merge_join/exec.rs (Apache-2.0).
/* Joining on one comparison: with sorted rows, all matches of a row lie next to each other. */
import type { RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import type { JoinType } from '../logical/plan.ts';
import { internalErr } from '../util/errors.ts';
import { type OrderingRequirements, hardRequirement } from '../physical/equivalence.ts';
import { type PhysicalExpr, PhysicalSortKey } from '../physical/expr.ts';
import type { SortOptions } from '../physical/order.ts';
import type { InputDistributions } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, type PlanProperties, type TaskContext } from '../physical/plan.ts';
import { broadcastPartitioning, isExistence, joinOutput, joinShape } from './join-utils.ts';
import { runPiecewiseMerge } from './join-piecewise-run.ts';

export type RangeOp = '<' | '<=' | '>' | '>=';
const OP_NAME: Record<RangeOp, string> = { '<': 'Lt', '<=': 'LtEq', '>': 'Gt', '>=': 'GtEq' };
export class PiecewiseMergeJoinExec extends ExecutionPlan {
  readonly name = 'PiecewiseMergeJoinExec';
  /** The left input, which is kept in memory. */
  readonly buffered: ExecutionPlan;
  readonly streamed: ExecutionPlan;
  readonly on: readonly [PhysicalExpr, PhysicalExpr];
  readonly op: RangeOp;
  readonly type: JoinType;
  readonly partitions: number;
  /** How both sides are sorted, so that the rows that match one row come after the first of them. */
  readonly sort: SortOptions;
  private readonly out: Schema;
  constructor(buffered: ExecutionPlan, streamed: ExecutionPlan, on: readonly [PhysicalExpr, PhysicalExpr], op: RangeOp, type: JoinType, partitions: number) {
    super();
    if (!(op in OP_NAME)) throw internalErr('Cannot contain non-range operator in PiecewiseMergeJoinExec');
    this.buffered = buffered; this.streamed = streamed; this.on = on; this.op = op; this.type = type; this.partitions = partitions;
    this.sort = op.startsWith('<') ? { descending: true, nullsFirst: false } : { descending: false, nullsFirst: true };
    this.out = joinShape(buffered.schema, streamed.schema, type).schema;
  }
  /** Joins that only ask whether a row on the right has a match need just the smallest or largest value on the left. */
  get isRightExistence(): boolean { return this.type.startsWith('Right') && isExistence(this.type); }
  get children(): readonly ExecutionPlan[] { return [this.buffered, this.streamed]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new PiecewiseMergeJoinExec(c[0]!, c[1]!, this.on, this.op, this.type, this.partitions); }
  protected computeProperties(): PlanProperties {
    const { buffered, streamed, type } = this;
    return joinOutput(buffered, streamed, type, this.out, { keeps: [false, this.isRightExistence], probe: type.startsWith('Left') ? 'left' : 'right', on: [], partitioning: broadcastPartitioning(buffered, streamed, type), emission: 'incremental' });
  }
  display(format: DisplayFormat): string {
    const { op, type, on } = this, pair = `(${on[0].sql()} ${op} ${on[1].sql()})`;
    if (format === 'tree') return `operator=${OP_NAME[op]}\n${type === 'Inner' ? '' : `join_type=${type}\n`}on=${pair}\n`;
    return `PiecewiseMergeJoin: operator=${OP_NAME[op]}, join_type=${type}, on=${pair}`;
  }
  override inputDistribution(): InputDistributions { return { each: [this.isRightExistence ? 'unspecified' : 'single', 'unspecified'] }; }
  override benefitsFromPartitioning(): readonly boolean[] { return [false, true]; }
  override inputOrdering(): readonly (OrderingRequirements | null)[] { return [this.isRightExistence ? null : hardRequirement([new PhysicalSortKey(this.on[0], this.sort.descending, this.sort.nullsFirst)]), null]; }
  override maintainsOrder(): readonly boolean[] { return [false, this.isRightExistence]; }
  override expressions(): readonly PhysicalExpr[] { return this.on; }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { return runPiecewiseMerge(this, partition, ctx); }
}
