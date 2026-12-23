// Ported from Apache DataFusion's physical-plan/aggregates (Apache-2.0).
/* Grouping rows and computing aggregates. */
import type { RecordBatch } from '../arrow/batch.ts';
import { type DataType, type Field, Schema, isNumeric, isString, isTemporal, typeEquals } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import type { AggregateFunctionExpr } from '../physical/aggregate.ts';
import { EquivalenceProperties, type Ordering, type OrderingRequirements, ordering, requirement, requirementOf } from '../physical/equivalence.ts';
import { Column, DynamicFilter, type PhysicalExpr, some } from '../physical/expr.ts';
import { type InputDistributions, UnknownPartitioning, keepsKeysLocal, projectPartitioning } from '../physical/partitioning.ts';
import { type Cardinality, type ChildFilters, type DisplayFormat, ExecutionPlan, type FilterAnswer, type FilterOutcome, type FilterPhase, PlanProperties, type TaskContext, answerIfAny, everyPlan, passFilters, refuseFilters } from '../physical/plan.ts';
import { type ProjectionExpr, ProjectionMapping } from '../physical/projection.ts';
import { type ColumnStatistics, type Precision, type Statistics, type StatisticsOf, exactly, inexact, mapPrecision, roughly, unknownColumns } from '../physical/statistics.ts';
import type { Config } from '../session/config.ts';
import { internalErr, notImpl } from '../util/errors.ts';
import { PhysicalGroupBy } from './aggregate-group.ts';
import { runAggregate } from './aggregate-run.ts';

export { PhysicalGroupBy } from './aggregate-group.ts';
/**
 * Which step of the computation a plan does. `Single` and `SinglePartitioned` do all of it; otherwise `Partial` makes
 * state from rows, `PartialReduce` merges state into less state, and `Final` or `FinalPartitioned` make results of it.
 * The partitioned ones expect all rows of a group in the same partition, `Single` and `Final` just one partition.
 */
export type AggregateMode = 'Partial' | 'Final' | 'FinalPartitioned' | 'Single' | 'SinglePartitioned' | 'PartialReduce';
export const readsState = (m: AggregateMode): boolean => m === 'Final' || m === 'FinalPartitioned' || m === 'PartialReduce';
export const returnsState = (m: AggregateMode): boolean => m === 'Partial' || m === 'PartialReduce';

/** Whether rows of a group are next to each other: for all group expressions, for those at some positions, or for none. */
export type Clustering = 'none' | 'full' | readonly number[];
/** How many groups are enough: any, or the first ones by the only aggregate or, without one, by the group. */
export type GroupLimit = { readonly kind: 'any'; readonly limit: number } | { readonly kind: 'top'; readonly limit: number; readonly descending: boolean; readonly nullsFirst: boolean };

/** What follows from the input, and what rules have decided. */
interface Derived {
  readonly schema: Schema;
  readonly requirement: OrderingRequirements | null;
  readonly clustering: Clustering;
  readonly limit: GroupLimit | null;
  /** For MIN and MAX without groups: rows that could still change a result. */
  readonly filter: DynamicFilter | null;
}

export class AggregateExec extends ExecutionPlan {
  readonly name = 'AggregateExec';
  readonly mode: AggregateMode;
  readonly groupBy: PhysicalGroupBy;
  readonly aggregates: readonly AggregateFunctionExpr[];
  /** The FILTER of each aggregate. */
  readonly filters: readonly (PhysicalExpr | null)[];
  readonly input: ExecutionPlan;
  /** Schema of the rows that the aggregates are defined on, also for steps that read state. */
  readonly inputSchema: Schema;
  private readonly derived: Derived;
  constructor(mode: AggregateMode, groupBy: PhysicalGroupBy, aggregates: readonly AggregateFunctionExpr[], filters: readonly (PhysicalExpr | null)[], input: ExecutionPlan, inputSchema: Schema, derived: Derived | Schema | null = null) {
    super();
    if (groupBy.isGlobal && aggregates.length === 0) throw internalErr('Grouping expressions and aggregate expressions cannot both be empty');
    if (aggregates.length !== filters.length) throw internalErr(`Assertion failed: aggr_expr.len() == filter_expr.len() (left: ${aggregates.length}, right: ${filters.length}): Inconsistent aggregate expr: [${aggregates.map((a) => a.name).join(', ')}] and filter expr: [${filters.join(', ')}] for AggregateExec, their size should match`);
    this.mode = mode;
    this.groupBy = groupBy;
    this.filters = filters;
    this.input = input;
    this.inputSchema = inputSchema;
    if (derived !== null && !(derived instanceof Schema)) { this.aggregates = aggregates; this.derived = derived; return; }
    const { equivalence: eq } = input, calls = aggregates.slice(), keys = groupBy.inputs;
    const known = eq.longestPermutation(keys), more = finestRequirement(calls, groupBy, eq, mode), need = requirement([...requirementOf(known.ordering), ...requirementOf(more)]);
    const varies = (e: PhysicalExpr): boolean => eq.constantOf(e) === null, at = known.indices.filter((i) => groupBy.sets.every((s) => !s[i]) && varies(keys[i]!));
    const clustered = !groupBy.hasGroupingSet && mode !== 'PartialReduce' && at.length > 0;
    this.aggregates = calls.every((c, i) => c === aggregates[i]) ? aggregates : calls;
    this.derived = {
      schema: derived ?? new Schema([...groupBy.fields(input.schema), ...aggregates.flatMap((a) => (returnsState(mode) ? a.stateFields : [a.field]))], inputSchema.metadata),
      requirement: need === null ? null : { alternatives: [need], soft: true }, clustering: !clustered ? 'none' : at.length === keys.filter(varies).length && groupBy.sets.length === 1 ? 'full' : at, limit: null, filter: this.dynamicFilter(),
    };
  }
  private with(o: Partial<Derived>, aggregates = this.aggregates, filters = this.filters): AggregateExec { return new AggregateExec(this.mode, this.groupBy, aggregates, filters, this.input, this.inputSchema, { ...this.derived, ...o }); }
  private dynamicFilter(): DynamicFilter | null {
    if (this.groupBy.exprs.length > 0 || this.mode !== 'Partial' || this.aggregates.length === 0) return null;
    return this.aggregates.every((a) => a.descending !== null && a.args.length === 1 && a.args[0]!.kind === 'column') ? new DynamicFilter(this.aggregates.map((a) => a.args[0]!)) : null;
  }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan {
    const { limit, filter } = this.derived, plan = new AggregateExec(this.mode, this.groupBy, this.aggregates, this.filters, c[0]!, this.inputSchema, this.derived.schema);
    const limited = limit === null ? null : limit.kind === 'any' ? plan.withDistinctLimit(limit.limit) : plan.withTopK(limit.limit, this.aggregates[0]?.name ?? this.groupBy.exprs[0]!.name, limit.descending, limit.nullsFirst);
    return (limited ?? plan).with({ filter });
  }
  /** The same step with other group expressions over another input. Without a limit, and for steps that read state with the aggregates that made it. */
  withGroups(exprs: readonly ProjectionExpr[], input: ExecutionPlan): AggregateExec {
    const from = readsState(this.mode) && input instanceof AggregateExec ? input : this;
    return new AggregateExec(this.mode, PhysicalGroupBy.of(exprs), from.aggregates, from.filters, input, from.inputSchema);
  }
  /** The same plan with other versions of its aggregates. Everything else stays as it is. */
  withAggregates(aggregates: readonly AggregateFunctionExpr[]): AggregateExec {
    const { limit } = this, same = aggregates.length === this.aggregates.length && (limit === null || aggregates.every((a, i) => a === this.aggregates[i]));
    return same ? this.with({}, aggregates) : this.with({ limit: null }, aggregates, aggregates.map(() => null));
  }

  get limit(): GroupLimit | null { return this.derived.limit; }
  get clustering(): Clustering { return this.derived.clustering; }
  outputGroups(): PhysicalExpr[] { return this.groupBy.outputs(); }
  protected computeProperties(): PlanProperties {
    const { input, mode, groupBy, derived: { schema, clustering } } = this, { properties: p, partitioning } = input;
    if (groupBy.hasGroupingSet) return new PlanProperties(new EquivalenceProperties(schema), new UnknownPartitioning(partitioning.count), { emission: 'final', boundedness: p.boundedness });
    const mapping = ProjectionMapping.of(groupBy.exprs, input.schema), eq = input.equivalence.project(mapping, schema);
    if (clustering === 'none') eq.clearOrderings();
    if (groupBy.isGlobal) eq.addConstants(this.aggregates.map((a, i) => ({ expr: new Column(a.name, i), constant: 'perPartition' })));
    if (!returnsState(mode)) eq.constraints = [...eq.constraints, { kind: 'unique', columns: groupBy.exprs.map((_, i) => i) }];
    return new PlanProperties(eq, readsState(mode) ? partitioning : projectPartitioning(partitioning, mapping, input.equivalence), { emission: clustering === 'none' ? 'final' : p.emission, boundedness: p.boundedness });
  }
  override inputDistribution(): InputDistributions {
    const { mode } = this;
    return { each: [mode === 'Partial' || mode === 'PartialReduce' ? 'unspecified' : mode === 'Final' || mode === 'Single' ? 'single' : { keys: this.groupBy.inputs }] };
  }
  override inputOrdering(): readonly (OrderingRequirements | null)[] { return [this.derived.requirement]; }
  override maintainsOrder(): readonly boolean[] { return [this.clustering !== 'none']; }
  override get cardinality(): Cardinality { return 'lowerEqual'; }
  override expressions(): readonly PhysicalExpr[] { return [...this.groupBy.inputs, ...this.aggregates.flatMap((a) => a.inputs), ...this.filters.filter((f) => f !== null), ...this.dynamicFilters()]; }
  override dynamicFilters(): readonly DynamicFilter[] { return this.derived.filter === null ? [] : [this.derived.filter]; }
  display(format: DisplayFormat): string {
    const { mode, limit, clustering } = this, groups = this.groupBy.texts((e) => (format === 'tree' ? e.sql() : e.toString())).join(', '), calls = this.aggregates.map((a) => (format === 'tree' ? a.shortText : a.text)).join(', ');
    if (format === 'tree') return `mode=${mode}\n${groups === '' ? '' : `group_by=${groups}\n`}${calls === '' ? '' : `aggr=${calls}\n`}${limit === null ? '' : `limit=${limit.limit}\n`}`;
    return `AggregateExec: mode=${mode}, gby=[${groups}], aggr=[${calls}]${limit === null ? '' : `, lim=[${limit.limit}]`}${clustering === 'none' ? '' : `, group_clustering_mode=${clustering === 'full' ? 'Full' : `Partial([${clustering.join(', ')}])`}`}`;
  }

  override statistics(partition: number | null, of: StatisticsOf): Statistics {
    const s = of(this.input, partition), { groupBy } = this, columns = unknownColumns(this.derived.schema);
    groupBy.exprs.forEach(({ expr }, i) => { if (expr.kind === 'column') { const { max, min, distinct } = s.columns[expr.index]!; columns[i] = { ...columns[i]!, max, min, distinct }; } });
    const known = groupBy.isGlobal ? 1 : groupBy.exprs.length === 0 ? groupBy.sets.length : null;
    if (known !== null) { const n = this.perPartition(known, partition); return { rows: exactly(n), bytes: scaledBytes(s, n), columns }; }
    const rows = this.estimateRows(s, partition);
    if (s.rows?.value === 0 && rows !== null && rows.value > 0) this.groupBy.exprs.forEach((_, i) => { columns[i] = nullColumn(columns[i]!, rows, this.derived.schema.fields[i]!); });
    return { rows, bytes: rows === null ? null : scaledBytes(s, rows.value), columns };
  }
  /** Rows of one partition's output, or of all where each partition returns state of its own. */
  private perPartition(rows: number, partition: number | null): number { return returnsState(this.mode) && partition === null ? rows * this.partitioning.count : rows; }
  private estimateRows(s: Statistics, partition: number | null): Precision<number> {
    const { sets } = this.groupBy, distinct = this.distinctGroups(s), limit = this.limit?.limit ?? Infinity;
    if (s.rows === null) { const n = Math.min(distinct ?? Infinity, limit); return n === Infinity ? null : roughly(n); }
    if (s.rows.value > 1) return roughly(Math.min(s.rows.value, distinct ?? Infinity, limit));
    if (s.rows.value === 0) return mapPrecision(s.rows, () => this.perPartition(sets.filter((x) => x.every(Boolean)).length, partition));
    return mapPrecision(s.rows, (n) => Math.min(n * sets.length, limit));
  }
  private distinctGroups(s: Statistics): number | null {
    let total = 0;
    for (const set of this.groupBy.sets) {
      let n = 1;
      for (let i = 0; i < set.length; i++) {
        if (set[i]) continue;
        const { expr } = this.groupBy.exprs[i]!, c = expr.kind === 'column' ? s.columns[expr.index]! : null;
        if (c === null || c.distinct === null) return null;
        n = Math.min(Number.MAX_SAFE_INTEGER, n * Math.max(1, c.distinct.value + ((c.nulls?.value ?? 0) > 0 ? 1 : 0)));
      }
      total = Math.min(Number.MAX_SAFE_INTEGER, total + n);
    }
    return total;
  }

  override filtersForChildren(phase: FilterPhase, parent: readonly PhysicalExpr[], config: Config): readonly ChildFilters[] {
    const { groupBy, derived: { filter } } = this, columns = new Map<number, number>();
    groupBy.exprs.forEach(({ expr }, i) => { if (expr.kind === 'column' && groupBy.sets.every((s) => !s[i])) columns.set(i, expr.index); });
    const own = phase === 'post' && filter !== null && config.bool('optimizer.enable_aggregate_dynamic_filter_pushdown') ? [filter] : [];
    // Groups that exist without input must not disappear with it.
    return [groupBy.isGlobal || groupBy.sets.some((s) => s.every(Boolean)) ? { ...refuseFilters(parent), own } : passFilters(parent, this.input, columns, own)];
  }
  override acceptFilters(phase: FilterPhase, outcome: FilterOutcome, _config: Config): FilterAnswer {
    const { filter } = this.derived, used = (e: PhysicalExpr): boolean => some(e, (x) => x.kind === 'dynamic' && x.sharesStateWith(filter!));
    const drop = phase === 'post' && filter !== null && ![...everyPlan(this.input)].some((p) => p.expressions().some(used));
    return answerIfAny(outcome, drop ? this.with({ filter: null }) : null);
  }

  /** Whether `input` already has all rows of a group in one partition. `allowSubset` also accepts partitions by fewer keys. */
  keepsGroupsLocal(input: ExecutionPlan, allowSubset: boolean): boolean {
    const { mode, groupBy } = this;
    if ((mode !== 'Partial' && mode !== 'SinglePartitioned' && mode !== 'FinalPartitioned') || groupBy.exprs.length === 0 || groupBy.hasGroupingSet) return false;
    if (keepsKeysLocal(input.partitioning, groupBy.inputs, input.equivalence, allowSubset)) return true;
    return mode === 'FinalPartitioned' && input instanceof AggregateExec && input.mode === 'Partial' && sameList(input.outputGroups(), groupBy.inputs) && input.keepsGroupsLocal(input.input, allowSubset);
  }
  /** Whether this finishes what `partial` began. */
  completes(partial: AggregateExec): boolean { return (this.mode === 'Final' || this.mode === 'FinalPartitioned') && partial.mode === 'Partial' && this.groupBy.equals(partial.groupBy.asFinal()); }
  /** Whether this only finds distinct groups, in any order. */
  get isPlainDistinct(): boolean { return this.limit?.kind !== 'top' && !this.groupBy.isGlobal && this.aggregates.length === 0 && this.ordering === null && (this.derived.requirement === null || !this.derived.requirement.soft); }
  /** The same plan stopping once it has `limit` groups. Null if that would change results, this plan if it already stops earlier. */
  withDistinctLimit(limit: number): AggregateExec | null {
    if (!this.isPlainDistinct) return null;
    return limit === 0 || (this.limit !== null && this.limit.limit <= limit) ? this : this.with({ limit: { kind: 'any', limit } });
  }
  /** The same plan returning only the first `limit` groups by the output column `by`. Null if it cannot do that, this plan if it already returns fewer. */
  withTopK(limit: number, by: string, descending: boolean, nullsFirst: boolean): AggregateExec | null {
    const { groupBy, aggregates: [call], limit: old, input, inputSchema } = this;
    if (limit === 0 || old?.kind === 'any' || groupBy.hasGroupingSet || this.filters.some((f) => f !== null) || groupBy.exprs.length !== 1 || this.aggregates.length > 1) return null;
    const key = groupBy.exprs[0]!, keyType = key.expr.typeOf(input.schema);
    if (call === undefined ? key.name !== by || !isTopKType(keyType) : !this.ranksBy(call, by, descending) || !isTopKType(keyType) || !isTopKType(call.field.type)) return null;
    if (this.derived.schema.fields.length !== 1 + this.aggregates.length || (call !== undefined && nullsFirst && call.args[0]!.nullable(inputSchema))) return null;
    if (old?.kind === 'top') {
      if ((call !== undefined && old.nullsFirst !== nullsFirst) || old.descending !== descending) return null;
      if (old.limit <= limit) return this;
    }
    return this.with({ limit: { kind: 'top', limit, descending, nullsFirst }, clustering: 'none', requirement: null });
  }
  /** Whether the first groups by `call` are those with its first values: it is MIN or MAX, wanted in that direction. */
  private ranksBy(call: AggregateFunctionExpr, by: string, descending: boolean): boolean {
    const t = call.field.type, state = call.descending === descending ? call.stateFields : [];
    if (call.name !== by || call.orderBy.length > 0 || call.args.length !== 1 || state.length !== 1 || !typeEquals(state[0]!.type, t) || !typeEquals(call.args[0]!.typeOf(this.inputSchema), t)) return false;
    return typeEquals(readsState(this.mode) ? this.input.schema.fields[1]!.type : call.args[0]!.typeOf(this.input.schema), t);
  }
  /** One plan that does what this and a partial aggregate right below do together, or null if they do not fit. */
  combined(): AggregateExec | null {
    const { mode, input: partial, limit, groupBy } = this;
    if ((mode !== 'Final' && mode !== 'FinalPartitioned') || !(partial instanceof AggregateExec) || partial.mode !== 'Partial') return null;
    const below = partial.groupBy, sameFilter = (a: PhysicalExpr | null, b: PhysicalExpr | null): boolean => (a === null || b === null ? a === b : a.equals(b));
    if (!sameList(below.outputs(), groupBy.inputs) || !below.sameSets(groupBy) || !below.sameNulls(groupBy)) return null;
    if (this.aggregates.length !== partial.aggregates.length || !this.aggregates.every((a, i) => a.equals(partial.aggregates[i]!) && sameFilter(this.filters[i]!, partial.filters[i]!))) return null;
    if (limit === null ? partial.limit !== null : limit.kind !== 'any' || partial.limit?.kind !== 'any' || limit.limit !== partial.limit.limit) return null;
    return new AggregateExec(mode === 'Final' ? 'Single' : 'SinglePartitioned', below, partial.aggregates, partial.filters, partial.input, partial.inputSchema).with({ limit });
  }

  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { return runAggregate(this, partition, ctx); }
}
const sameList = (a: readonly PhysicalExpr[], b: readonly PhysicalExpr[]): boolean => a.length === b.length && a.every((e, i) => e.equals(b[i]!));
/** Types that TopK aggregation can rank and group by. */
export const isTopKType = (t: DataType): boolean => isNumeric(t) || isTemporal(t) || isString(t) || t.kind === 'Interval' || t.kind === 'Duration';
function scaledBytes(s: Statistics, rows: number): Precision<number> { return s.rows !== null && s.bytes !== null && s.rows.value > 0 ? roughly(Math.ceil((s.bytes.value / s.rows.value) * rows)) : null; }
/** A group column of rows that come from grouping sets without columns. */
function nullColumn(c: ColumnStatistics, rows: Precision<number> & object, f: Field): ColumnStatistics {
  const bound = exactly(new Scalar(f.type, null)), known = rows.exact ? bound : inexact(bound);
  return { ...c, min: known, max: known, distinct: { value: 0, exact: rows.exact }, nulls: rows };
}

/** The order that the calls want their input in, as far as they agree. Turns calls around where that saves sorting. */
function finestRequirement(calls: AggregateFunctionExpr[], groupBy: PhysicalGroupBy, eq: EquivalenceProperties, mode: AggregateMode): Ordering {
  if (readsState(mode)) return [];
  const keys = new Set(groupBy.hasGroupingSet ? [] : groupBy.inputs.map((e) => e.key));
  const wanted = (c: AggregateFunctionExpr, soft: boolean): Ordering | null => {
    const s = c.orderSensitivity, own = s === 'hard' || (s === 'soft' && soft) ? ordering(c.orderBy.filter((k) => !keys.has(k.expr.key))) : null;
    return own === null ? null : eq.normalizeOrdering(own);
  };
  let current: Ordering | null = null;
  // Whether `o` says more than the current order: null if they contradict each other.
  const finer = (o: Ordering): boolean | null => (current === null ? true : current.some((k, i) => i < o.length && !k.equals(o[i]!)) ? null : o.length > current.length);
  for (const soft of [false, true]) {
    for (let i = 0; i < calls.length; i++) {
      const call = calls[i]!, own = wanted(call, soft);
      if (own === null) continue;
      const forward = finer(own);
      if (forward === false) continue;
      if (forward === true && eq.satisfies(own)) { current = own; continue; }
      const reverse = call.reverse();
      if (reverse === null) continue;
      const back = wanted(reverse, soft);
      if (back === null) { calls[i] = reverse; continue; }
      const backward = finer(back);
      if (backward === false) calls[i] = reverse;
      else if (backward === true && eq.satisfies(back)) { calls[i] = reverse; current = back; }
      else if (backward === true || forward === true) current = own;
      else if (!soft) throw notImpl('Conflicting ordering requirements in aggregate functions is not supported');
    }
  }
  return current ?? [];
}
