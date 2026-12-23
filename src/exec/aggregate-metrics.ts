// Ported from Apache DataFusion's physical-plan/aggregates/group_values/metrics.rs (Apache-2.0).
/* What EXPLAIN ANALYZE shows about aggregates. */
import type { Metric } from '../physical/metrics.ts';
import type { TaskContext } from '../physical/plan.ts';
import { type AggregateExec, readsState, returnsState } from './aggregate.ts';
import type { Spiller } from './spill.ts';
import type { Schema } from '../arrow/datatype.ts';

interface CallTimers { readonly arguments: Metric; readonly update?: Metric; readonly merge?: Metric; readonly state?: Metric; readonly convert?: Metric; readonly evaluate?: Metric }
/** Times of the steps of one partition, as far as this kind of aggregate has them. */
export class Timers {
  readonly calls: readonly CallTimers[];
  readonly groupIds: Metric | null = null;
  readonly arguments: Metric | null = null;
  readonly aggregation: Metric | null = null;
  readonly emitting: Metric | null = null;
  readonly topK: Metric | null = null;
  /** Rows returned for rows read. */
  readonly reduction: Metric | null = null;
  /** Rows that were passed on without grouping them. */
  readonly skipped: Metric | null = null;
  /** The most memory that groups took. Only the older of DataFusion's two implementations tells. */
  readonly memory: Metric | null = null;
  /** How often state was returned before the end of the input because memory ran out. */
  readonly early: Metric | null = null;
  /** Writes state to disk and counts what it writes. */
  readonly spiller: Spiller | null = null;
  constructor(plan: AggregateExec, partition: number, ctx: TaskContext, state: Schema = plan.schema) {
    const { mode, groupBy, clustering, limit, aggregates } = plan, m = ctx.metrics(plan), top = limit?.kind === 'top', global = groupBy.isGlobal, partial = mode === 'Partial', hash = clustering === 'none';
    this.calls = aggregates.map((a, i) => {
      const labels = { aggregate: a.shortText }, time = (step: string): Metric => m.time(`agg_expr_${i}_${step}_time`, partition, { labels }), args = time('arguments');
      if (top) return { arguments: args };
      return {
        arguments: args, ...(readsState(mode) ? {} : { update: time('update') }), ...(!readsState(mode) && (partial || global) ? {} : { merge: time('merge') }), ...(!returnsState(mode) && global ? {} : { state: time('state') }),
        ...(partial && !global ? { convert: time('convert_to_state') } : {}), ...(returnsState(mode) ? {} : { evaluate: time('evaluate') }),
      };
    });
    if (global) return;
    this.groupIds = m.time('time_calculating_group_ids', partition);
    this.arguments = m.time('aggregate_arguments_time', partition);
    this.emitting = m.time('emitting_time', partition);
    if (top) { this.topK = m.time('topk_maintenance_time', partition); return; }
    this.aggregation = m.time('aggregation_time', partition);
    this.spiller = ctx.spiller(plan, state, partition);
    const older = !ctx.config.bool('execution.enable_migration_aggregate');
    if (older) this.memory = m.peak('peak_mem_used', partition);
    if (partial) this.reduction = m.ratio('reduction_factor', partition, { level: 'summary' });
    if (returnsState(mode) && hash && !older) this.early = m.count('early_emit_count', partition);
    if (partial && hash && !groupBy.hasGroupingSet && ctx.config.num('execution.skip_partial_aggregation_probe_ratio_threshold') < 1) this.skipped = m.count('skipped_aggregation_rows', partition, { category: 'rows' });
  }
}
