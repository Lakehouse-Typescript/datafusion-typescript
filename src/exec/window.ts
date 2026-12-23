// Ported from Apache DataFusion's physical-plan/windows (Apache-2.0).
/* Window functions: each row's result comes from the rows around it, and every row is kept. */
import type { RecordBatch } from '../arrow/batch.ts';
import { type Field, Schema, debugField, debugStr, formatMeta, typeToString } from '../arrow/datatype.ts';
import { type Bound, type WindowFrame, scalarDebug } from '../logical/expr.ts';
import { type Ordering, type OrderingRequirements } from '../physical/equivalence.ts';
import type { PhysicalExpr } from '../physical/expr.ts';
import type { InputDistributions } from '../physical/partitioning.ts';
import { type Cardinality, type DisplayFormat, ExecutionPlan, type LimitBehavior, PlanProperties, type TaskContext, type WindowLookahead } from '../physical/plan.ts';
import { type Statistics, type StatisticsOf, UNKNOWN_COLUMN } from '../physical/statistics.ts';
import { AggregateWindow, type WindowCallExpr, isCausal, windowEquivalence, windowRequirements } from './window-expr.ts';
import { runWindows } from './window-run.ts';

/** How partitions come in: one after the other, mixed, or mixed but grouped by some of the PARTITION BY expressions (given by their positions). */
export type InputOrderMode = 'Sorted' | 'Linear' | readonly number[];
export const modeText = (m: InputOrderMode): string => (typeof m === 'string' ? m : `PartiallySorted([${m.join(', ')}])`);

const names = (calls: readonly WindowCallExpr[]): string => calls.map((c) => c.name).join(', ');
const fieldText = (f: Field): string => `Field { ${debugStr(f.name)}: ${f.nullable ? 'nullable ' : ''}${typeToString(f.type)}${formatMeta(f.metadata)} }`;
const debugBound = (b: Bound): string => (b.kind === 'current' ? 'CurrentRow' : `${b.kind === 'preceding' ? 'Preceding' : 'Following'}(${scalarDebug(b.value)})`);
const debugFrame = (f: WindowFrame): string => `WindowFrame { units: ${f.units[0]}${f.units.slice(1).toLowerCase()}, start_bound: ${debugBound(f.start)}, end_bound: ${debugBound(f.end)}, is_causal: ${isCausal(f)} }`;

abstract class WindowExec extends ExecutionPlan {
  readonly calls: readonly WindowCallExpr[];
  readonly input: ExecutionPlan;
  /** Whether partitions can be spread over several workers. */
  readonly canRepartition: boolean;
  /** Which PARTITION BY expressions the input is sorted by, in that order. */
  readonly sortedPartitions: readonly number[];
  constructor(calls: readonly WindowCallExpr[], input: ExecutionPlan, canRepartition: boolean, sortedPartitions: readonly number[]) {
    super();
    this.calls = calls;
    this.input = input;
    this.canRepartition = canRepartition;
    this.sortedPartitions = sortedPartitions;
  }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  protected windowProperties(emission: PlanProperties['emission']): PlanProperties {
    const { input, calls } = this, s = input.schema, schema = new Schema([...s.fields, ...calls.map((c) => c.field)], s.metadata);
    return new PlanProperties(windowEquivalence(schema, input.equivalence, calls), input.partitioning, { emission, boundedness: input.properties.boundedness });
  }
  /** What to partition the input by. */
  get partitionKeys(): readonly PhysicalExpr[] { return this.canRepartition ? this.calls.map((c) => c.partitionBy).reduce((a, b) => (b.length < a.length ? b : a)) : []; }
  protected order(partitions: readonly number[]): readonly (OrderingRequirements | null)[] {
    const { partitionBy, orderBy } = this.calls[0]!;
    return [windowRequirements(partitions.map((i) => partitionBy[i]!), orderBy)];
  }
  override inputDistribution(): InputDistributions { const keys = this.partitionKeys; return { each: [keys.length === 0 ? 'single' : { keys }] }; }
  override maintainsOrder(): readonly boolean[] { return [true]; }
  override expressions(): readonly PhysicalExpr[] { return this.calls.flatMap((c) => [...c.args, ...c.partitionBy, ...c.orderBy.map((k) => k.expr)]); }
  override get cardinality(): Cardinality { return 'equal'; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics {
    const s = of(this.input, partition);
    return { rows: s.rows, bytes: null, columns: [...s.columns, ...this.calls.map(() => UNKNOWN_COLUMN)] };
  }
}
const inOrder = (n: number): number[] => Array.from({ length: n }, (_, i) => i);

/** Computes window functions that need to see complete partitions. */
export class WindowAggExec extends WindowExec {
  readonly name = 'WindowAggExec';
  readonly atOnce = true;
  constructor(calls: readonly WindowCallExpr[], input: ExecutionPlan, canRepartition: boolean) { super(calls, input, canRepartition, input.equivalence.longestPermutation(calls[0]!.partitionBy).indices); }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new WindowAggExec(this.calls, c[0]!, true); }
  protected computeProperties(): PlanProperties { return this.windowProperties('final'); }
  display(format: DisplayFormat): string {
    const { calls } = this;
    return format === 'tree' ? `select_list=${names(calls)}\n` : `WindowAggExec: wdw=[${calls.map((c) => `${c.name}: Ok(${debugField(c.field)}), frame: ${debugFrame(c.frame)}`).join(', ')}]`;
  }
  override inputOrdering(): readonly (OrderingRequirements | null)[] { const n = this.calls[0]!.partitionBy.length; return this.order(this.sortedPartitions.length < n ? inOrder(n) : this.sortedPartitions); }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { return runWindows(this, 'Sorted', partition, ctx); }
}

/** Computes window functions as rows come in, keeping only the rows that later results can need. */
export class BoundedWindowAggExec extends WindowExec {
  readonly name = 'BoundedWindowAggExec';
  readonly atOnce = false;
  readonly mode: InputOrderMode;
  constructor(calls: readonly WindowCallExpr[], input: ExecutionPlan, mode: InputOrderMode, canRepartition: boolean) {
    const { partitionBy } = calls[0]!, n = partitionBy.length, found = mode === 'Sorted' ? input.equivalence.longestPermutation(partitionBy).indices : [];
    super(calls, input, canRepartition, mode === 'Linear' ? [] : mode !== 'Sorted' ? mode : found.length === n ? found : inOrder(n));
    this.mode = mode;
  }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new BoundedWindowAggExec(this.calls, c[0]!, this.mode, this.canRepartition); }
  protected computeProperties(): PlanProperties { return this.windowProperties(this.input.properties.emission); }
  display(format: DisplayFormat): string {
    const { calls } = this, mode = modeText(this.mode);
    return format === 'tree' ? `select_list=${names(calls)}\nmode=${mode}\n` : `BoundedWindowAggExec: wdw=[${calls.map((c) => `${c.name}: ${fieldText(c.field)}, frame: ${c.frame}`).join(', ')}], mode=[${mode}]`;
  }
  override inputOrdering(): readonly (OrderingRequirements | null)[] { return this.order(this.sortedPartitions); }
  override get limitBehavior(): LimitBehavior { return { window: this.mode === 'Sorted' ? lookaheadOf(this.calls) : null }; }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { return runWindows(this, this.mode, partition, ctx); }
}
/** How many rows after a limit the results before it can depend on, or null if that is not known. */
function lookaheadOf(calls: readonly WindowCallExpr[]): WindowLookahead | null {
  let relative = 0, frameEnd = 0;
  for (const { lookahead, frame: { units, end } } of calls) {
    if (lookahead === null || units !== 'ROWS' || (end.kind === 'following' && end.value.isNull)) return null;
    relative = Math.max(relative, lookahead);
    if (end.kind === 'following') frameEnd = Math.max(frameEnd, Number(end.value.value));
  }
  return { minRows: null, frameEnd, relative };
}
