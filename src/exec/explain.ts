// Ported from Apache DataFusion's physical-plan/{explain,analyze}.rs (Apache-2.0).
/* EXPLAIN and EXPLAIN ANALYZE. */
import { RecordBatch } from '../arrow/batch.ts';
import { DataType as D, type Schema } from '../arrow/datatype.ts';
import { Vector } from '../arrow/vector.ts';
import type { ExplainFormat } from '../logical/plan.ts';
import { internalErr } from '../util/errors.ts';
import { type PlanTextOptions, indentText, pgJsonText } from '../physical/display.ts';
import { EquivalenceProperties } from '../physical/equivalence.ts';
import type { MetricCategory, MetricLevel } from '../physical/metrics.ts';
import { UnknownPartitioning } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, PlanProperties, TaskContext } from '../physical/plan.ts';
import type { StatisticsOf } from '../physical/statistics.ts';
import { mergePartitions } from './batches.ts';
import { distribute, settled } from './parallel/distribute.ts';

/** A plan as text, with the name of the stage it comes from. */
export interface PlanStage { readonly name: string; readonly text: string }
/** Stages that EXPLAIN shows without VERBOSE. */
const MAIN = new Set(['logical_plan', 'physical_plan', 'physical_plan_error']);
const twoColumns = (schema: Schema, rows: readonly (readonly [string, string])[]): RecordBatch => new RecordBatch(schema, [0, 1].map((k) => Vector.from(D.Utf8, rows.map((r) => r[k]!))), rows.length);

export class ExplainExec extends ExecutionPlan {
  readonly name = 'ExplainExec';
  readonly children: readonly ExecutionPlan[] = [];
  readonly stages: readonly PlanStage[];
  readonly verbose: boolean;
  private readonly out: Schema;
  constructor(schema: Schema, stages: readonly PlanStage[], verbose: boolean) { super(); this.out = schema; this.stages = stages; this.verbose = verbose; }
  withChildren(): ExecutionPlan { return this; }
  protected computeProperties(): PlanProperties { return new PlanProperties(new EquivalenceProperties(this.out), new UnknownPartitioning(1), { emission: 'final' }); }
  display(format: DisplayFormat): string { return format === 'tree' ? '' : 'ExplainExec'; }
  protected async *run(): AsyncGenerator<RecordBatch, void, undefined> {
    const shown = this.stages.filter((s) => this.verbose || MAIN.has(s.name));
    yield twoColumns(this.out, shown.map((s, i) => [s.name, i > 0 && shown[i - 1]!.text === s.text && !MAIN.has(s.name) ? 'SAME TEXT AS ABOVE' : s.text]));
  }
}
export interface AnalyzeOptions {
  readonly verbose: boolean;
  readonly statistics: StatisticsOf | false;
  readonly format: ExplainFormat;
  readonly levels: readonly MetricLevel[];
  /** Null shows all of them. */
  readonly categories: readonly MetricCategory[] | null;
}
/** Runs its input, throws the rows away and returns the plan with what was measured. */
export class AnalyzeExec extends ExecutionPlan {
  readonly name = 'AnalyzeExec';
  readonly input: ExecutionPlan;
  readonly options: AnalyzeOptions;
  private readonly out: Schema;
  constructor(input: ExecutionPlan, schema: Schema, options: AnalyzeOptions) { super(); this.input = input; this.out = schema; this.options = options; }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new AnalyzeExec(c[0]!, this.out, this.options); }
  protected computeProperties(): PlanProperties {
    const { properties: p } = this.input;
    return new PlanProperties(new EquivalenceProperties(this.out), new UnknownPartitioning(1), { emission: p.emission, boundedness: p.boundedness, eager: true });
  }
  display(format: DisplayFormat): string { return format === 'tree' ? '' : `AnalyzeExec verbose=${this.options.verbose}`; }
  protected async *run(_partition: number, outer: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { verbose, format, statistics, levels, categories } = this.options, ctx = new TaskContext(outer.state, outer.session, { signal: outer.signal, analyze: true });
    const started = performance.now();
    let rows = 0;
    try { for await (const b of mergePartitions(distribute(this.input, ctx), ctx)) rows += b.numRows; } finally { ctx.end(); }
    await settled(ctx);
    const duration = durationText((performance.now() - started) * 1e6);
    const options = (full: boolean): PlanTextOptions => ({ verbose, statistics, metrics: { context: ctx, full, levels, categories } });
    if (format === 'pgjson') { yield twoColumns(this.out, [['Plan with Metrics', pgJsonText(this.input, { ...options(verbose), ...(verbose ? { summary: { rows, duration } } : {}) })]]); return; }
    if (format !== 'indent') throw internalErr(`AnalyzeExec does not support ${format} output format`);
    yield twoColumns(this.out, [
      ['Plan with Metrics', indentText(this.input, options(false))],
      ...(verbose ? [['Plan with Full Metrics', indentText(this.input, options(true))], ['Output Rows', String(rows)], ['Duration', duration]] as const : []),
    ]);
  }
}
/** Such as `1.234567ms`: the largest unit that leaves something before the point. */
function durationText(ns: number): string {
  const n = Math.round(ns), [unit, digits] = n >= 1e9 ? ['s', 9] as const : n >= 1e6 ? ['ms', 6] as const : n >= 1e3 ? ['µs', 3] as const : ['ns', 0] as const;
  const whole = Math.floor(n / 10 ** digits), rest = String(n % 10 ** digits).padStart(digits, '0').replace(/0+$/, '');
  return `${whole}${digits > 0 && rest !== '' ? `.${rest}` : ''}${unit}`;
}
