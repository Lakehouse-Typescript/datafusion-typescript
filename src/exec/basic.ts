// Ported from Apache DataFusion's physical-plan/{empty,placeholder_row,coop}.rs (Apache-2.0).
/* Plans that need no data. */
import { RecordBatch } from '../arrow/batch.ts';
import { DataType as D, Field, Schema } from '../arrow/datatype.ts';
import { Vector } from '../arrow/vector.ts';
import type { Config } from '../session/config.ts';
import { EquivalenceProperties } from '../physical/equivalence.ts';
import type { PhysicalExpr, PhysicalSortKey } from '../physical/expr.ts';
import { UnknownPartitioning } from '../physical/partitioning.ts';
import { type Cardinality, type ChildFilters, type DisplayFormat, ExecutionPlan, type FilterPhase, PlanProperties, type SortPushdown, type TaskContext, passFilters } from '../physical/plan.ts';
import { type Statistics, type StatisticsOf, UNKNOWN_COLUMN, exactly } from '../physical/statistics.ts';
import { EMPTY_COLUMN } from './filter.ts';

abstract class Leaf extends ExecutionPlan {
  protected override get measured(): boolean { return false; }
  readonly out: Schema;
  readonly count: number;
  constructor(schema: Schema, count: number) { super(); this.out = schema; this.count = count; }
  get children(): readonly ExecutionPlan[] { return []; }
  withChildren(): ExecutionPlan { return this; }
  protected computeProperties(): PlanProperties { return new PlanProperties(new EquivalenceProperties(this.out), new UnknownPartitioning(this.count), { cooperative: true }); }
}
/** No rows at all. */
export class EmptyExec extends Leaf {
  readonly name = 'EmptyExec';
  constructor(schema: Schema, count = 1) { super(schema, count); }
  display(format: DisplayFormat): string { return format === 'tree' ? '' : 'EmptyExec'; }
  override statistics(): Statistics { return { rows: exactly(0), bytes: exactly(0), columns: this.out.fields.map(() => EMPTY_COLUMN) }; }
  protected async *run(): AsyncGenerator<RecordBatch, void, undefined> { /* nothing */ }
}
/** One row per partition without usable columns, for SELECT without FROM. */
export class PlaceholderRowExec extends Leaf {
  readonly name = 'PlaceholderRowExec';
  constructor(schema: Schema, count = 1) { super(schema, count); }
  display(format: DisplayFormat): string { return format === 'tree' ? '' : 'PlaceholderRowExec'; }
  override statistics(partition: number | null): Statistics {
    const rows = exactly(partition === null ? this.count : 1);
    // The original makes a column of nulls for each field, of 8 bytes.
    return { rows, bytes: exactly(8 * rows.value * this.out.fields.length), columns: this.out.fields.map(() => ({ ...UNKNOWN_COLUMN, nulls: rows })) };
  }
  protected async *run(): AsyncGenerator<RecordBatch, void, undefined> {
    const s = new Schema(this.out.fields.map((_, i) => new Field(`placeholder_${i}`, D.Null)));
    yield new RecordBatch(s, s.fields.map(() => Vector.nulls(D.Null, 1)), 1);
  }
}
/** Marks an input that would otherwise never give other work a turn. Every operator here does that already. */
export class CooperativeExec extends ExecutionPlan {
  readonly name = 'CooperativeExec';
  readonly input: ExecutionPlan;
  constructor(input: ExecutionPlan) { super(); this.input = input; }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new CooperativeExec(c[0]!); }
  protected computeProperties(): PlanProperties { return this.input.properties.with({ cooperative: true }); }
  display(format: DisplayFormat): string { return format === 'tree' ? '' : 'CooperativeExec'; }
  override maintainsOrder(): readonly boolean[] { return [true]; }
  override get cardinality(): Cardinality { return 'equal'; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics { return of(this.input, partition); }
  override filtersForChildren(_phase: FilterPhase, parent: readonly PhysicalExpr[], _config: Config): readonly ChildFilters[] { return [passFilters(parent, this.input)]; }
  override sortedBy(keys: readonly PhysicalSortKey[]): SortPushdown | null { const r = this.input.sortedBy(keys); return r === null ? null : { plan: new CooperativeExec(r.plan), exact: r.exact }; }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { return this.input.execute(partition, ctx); }
}
