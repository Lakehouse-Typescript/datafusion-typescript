// Ported from Apache DataFusion's physical-plan/joins/symmetric_hash_join.rs (Apache-2.0).
/* Joining two inputs that never end: rows of both are kept until nothing can match them any more. */
import type { RecordBatch } from '../arrow/batch.ts';
import type { JoinType } from '../logical/plan.ts';
import { planErr } from '../util/errors.ts';
import { type Ordering, type OrderingRequirements, hardRequirement } from '../physical/equivalence.ts';
import { Column, type PhysicalExpr, type PhysicalSortKey, columnsOf, mapUp, some } from '../physical/expr.ts';
import type { InputDistributions } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, type PlanProperties, type TaskContext, emissionOf } from '../physical/plan.ts';
import { hasRanges, supportedType } from '../physical/ranges.ts';
import { type JoinFilter, type JoinOn, type JoinShape, type Side, checkJoin, filterText, joinOutput, joinShape, onText, onTree, pairedPartitioning, projectInputs, samePartitions } from './join-utils.ts';
import type { ProjectionExec } from './project.ts';
import { runSymmetricJoin } from './join-symmetric-run.ts';

export type StreamJoinMode = 'Partitioned' | 'SinglePartition';
export interface SymmetricHashJoinOptions {
  readonly filter?: JoinFilter | null;
  readonly type?: JoinType;
  readonly nullEqualsNull?: boolean;
  readonly mode?: StreamJoinMode;
  /** Orders of the inputs that, together with the filter, tell which rows are no longer needed. */
  readonly leftOrder?: Ordering | null;
  readonly rightOrder?: Ordering | null;
}
export class SymmetricHashJoinExec extends ExecutionPlan {
  readonly name = 'SymmetricHashJoinExec';
  readonly left: ExecutionPlan;
  readonly right: ExecutionPlan;
  readonly on: JoinOn;
  readonly filter: JoinFilter | null;
  readonly type: JoinType;
  readonly nullEqualsNull: boolean;
  readonly mode: StreamJoinMode;
  readonly leftOrder: Ordering | null;
  readonly rightOrder: Ordering | null;
  readonly shape: JoinShape;
  constructor(left: ExecutionPlan, right: ExecutionPlan, on: JoinOn, o: SymmetricHashJoinOptions = {}) {
    super();
    this.left = left; this.right = right; this.on = on;
    this.filter = o.filter ?? null; this.type = o.type ?? 'Inner'; this.nullEqualsNull = o.nullEqualsNull ?? false; this.mode = o.mode ?? 'Partitioned'; this.leftOrder = o.leftOrder ?? null; this.rightOrder = o.rightOrder ?? null;
    if (on.length === 0) throw planErr('On constraints in SymmetricHashJoinExec should be non-empty');
    checkJoin(left.schema, right.schema, on);
    this.shape = joinShape(left.schema, right.schema, this.type);
  }
  get children(): readonly ExecutionPlan[] { return [this.left, this.right]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new SymmetricHashJoinExec(c[0]!, c[1]!, this.on, this); }
  protected computeProperties(): PlanProperties {
    const { left, right, type, on } = this;
    return joinOutput(left, right, type, this.shape.schema, { keeps: [false, false], probe: null, on, partitioning: pairedPartitioning(left, right, type), emission: emissionOf([left, right]) });
  }
  display(format: DisplayFormat): string {
    const { mode, type, on, filter } = this;
    if (format === 'tree') return `mode=${mode}\n${type === 'Inner' ? '' : `join_type=${type}\n`}on=${onTree(on)}\n`;
    return `SymmetricHashJoinExec: mode=${mode}, join_type=${type}, on=${onText(on)}${filterText(filter)}`;
  }
  override inputDistribution(): InputDistributions {
    return this.mode === 'SinglePartition' ? { each: ['single', 'single'] } : { each: [{ keys: this.on.map((p) => p[0]) }, { keys: this.on.map((p) => p[1]) }], together: true };
  }
  override inputOrdering(): readonly (OrderingRequirements | null)[] { return [this.leftOrder, this.rightOrder].map((o) => (o === null ? null : hardRequirement(o))); }
  override expressions(): readonly PhysicalExpr[] { return [...this.on.flat(), ...(this.filter === null ? [] : [this.filter.expr])]; }
  /** Whether the orders of the inputs and the ranges in the filter allow rows to be dropped, so that memory stays limited. */
  get canPrune(): boolean {
    const { left, right, filter } = this;
    if (filter === null || !hasRanges(filter.expr, this.schema) || !filter.schema.fields.every((f) => supportedType(f.type))) return false;
    return left.ordering !== null && right.ordering !== null && sortedPart(filter, 'left', left.ordering[0]!) !== null && sortedPart(filter, 'right', right.ordering[0]!) !== null;
  }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null {
    const { left, right, on, filter, type, nullEqualsNull, mode } = this, below = projectInputs(p, left, right, on, filter, this.shape.columns);
    return below === null ? null : new SymmetricHashJoinExec(below.left, below.right, below.on, { filter: below.filter, type, nullEqualsNull, mode, leftOrder: right.ordering, rightOrder: left.ordering });
  }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    samePartitions('SymmetricHashJoinExec', this.left.partitioning.count, this.right.partitioning.count);
    return runSymmetricJoin(this, partition, ctx);
  }
}
/** The part of the filter that is the sort key of an input, in terms of the filter's columns; null if the filter has no such part. */
export function sortedPart(f: JoinFilter, side: Side, key: PhysicalSortKey): PhysicalExpr | null {
  const at = new Map<number, Column>();
  f.columns.forEach((c, i) => { if (c.side === side) at.set(c.index, new Column(f.schema.fields[i]!.name, i)); });
  if (columnsOf(key.expr).some((c) => !at.has(c.index))) return null;
  const e = mapUp(key.expr, (x) => (x.kind === 'column' ? at.get(x.index)! : x));
  return some(f.expr, (x) => x.equals(e)) ? e : null;
}
