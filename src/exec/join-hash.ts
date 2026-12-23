// Ported from Apache DataFusion's physical-plan/joins/hash_join/exec.rs (Apache-2.0).
/* Joining on equal keys with a hash table of the left input. */
import type { RecordBatch } from '../arrow/batch.ts';
import type { JoinType } from '../logical/plan.ts';
import type { Config } from '../session/config.ts';
import { internalErr, planErr } from '../util/errors.ts';
import { DynamicFilter, type PhysicalExpr, mapDown, some } from '../physical/expr.ts';
import { type InputDistributions, UnknownPartitioning, satisfaction } from '../physical/partitioning.ts';
import { type ChildFilters, type DisplayFormat, ExecutionPlan, type FilterAnswer, type FilterOutcome, type FilterPhase, type PlanProperties, type TaskContext, answerIfAny, everyPlan, passFilters, refuseFilters } from '../physical/plan.ts';
import { type Statistics, type StatisticsOf, limitEach, projectStatistics } from '../physical/statistics.ts';
import { type ColumnIndex, type JoinFilter, type JoinOn, type JoinShape, type Side, broadcastEmission, broadcastPartitioning, checkJoin, checkProjection, chosen, emitsLeftAtEnd, filterText, isExistence, joinOutput, joinShape, joinStatistics, onText, onTree, oneLeftPartition, pairedPartitioning, projectInputs, projectionList, restoreOrder, samePartitions, sameSplits, swapOn, swapProjection, swapType } from './join-utils.ts';
import { runHashJoin } from './join-hash-run.ts';
import { type ProjectionExec, embedProjection } from './project.ts';

/** `CollectLeft`: every partition reads the whole left input. `Partitioned`: both inputs are split by key. `Auto`: not decided yet. */
export type PartitionMode = 'Auto' | 'CollectLeft' | 'Partitioned';
export interface HashJoinOptions {
  readonly filter?: JoinFilter | null;
  readonly type?: JoinType;
  readonly mode?: PartitionMode;
  /** Columns to keep, by their position in the output of a join without projection. */
  readonly projection?: readonly number[] | null;
  /** Null keys match each other. */
  readonly nullEqualsNull?: boolean;
  /** NOT IN semantics: a null key could be equal to anything. */
  readonly nullAware?: boolean;
  /** How many of the keys are the values of the NOT IN; the others only relate it to the outer query. */
  readonly nullAwareKeys?: number;
  /** Filter on the right input that this join fills in once it has read the left one. */
  readonly dynamicFilter?: DynamicFilter | null;
  readonly fetch?: number | null;
}
interface Changes extends HashJoinOptions { readonly left?: ExecutionPlan; readonly right?: ExecutionPlan; readonly on?: JoinOn }

export class HashJoinExec extends ExecutionPlan {
  readonly name = 'HashJoinExec';
  readonly left: ExecutionPlan;
  readonly right: ExecutionPlan;
  readonly on: JoinOn;
  readonly filter: JoinFilter | null;
  readonly type: JoinType;
  readonly mode: PartitionMode;
  readonly projection: readonly number[] | null;
  readonly nullEqualsNull: boolean;
  readonly nullAware: boolean;
  readonly nullAwareKeys: number;
  readonly dynamicFilter: DynamicFilter | null;
  override readonly fetch: number | null;
  /** The output without the projection. */
  readonly shape: JoinShape;
  constructor(left: ExecutionPlan, right: ExecutionPlan, on: JoinOn, o: HashJoinOptions = {}) {
    super();
    this.left = left; this.right = right; this.on = on;
    this.filter = o.filter ?? null; this.type = o.type ?? 'Inner'; this.mode = o.mode ?? 'Auto'; this.projection = o.projection ?? null;
    this.nullEqualsNull = o.nullEqualsNull ?? false; this.nullAware = o.nullAware ?? false; this.nullAwareKeys = o.nullAwareKeys ?? 0;
    this.dynamicFilter = o.dynamicFilter ?? null; this.fetch = o.fetch ?? null;
    if (on.length === 0) throw planErr('On constraints in HashJoinExec should be non-empty');
    if (this.nullAware) checkNullAware(this);
    checkJoin(left.schema, right.schema, on);
    this.shape = joinShape(left.schema, right.schema, this.type);
    checkProjection(this.shape.schema, this.projection);
  }
  get children(): readonly ExecutionPlan[] { return [this.left, this.right]; }
  /** The same join, except for what is given. */
  with(o: Changes): HashJoinExec {
    const { left, right, on, filter, type, mode, projection, nullEqualsNull, nullAware, nullAwareKeys, dynamicFilter, fetch } = this;
    return new HashJoinExec(o.left ?? left, o.right ?? right, o.on ?? on, { filter, type, mode, projection, nullEqualsNull, nullAware, nullAwareKeys, dynamicFilter, fetch, ...o });
  }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return this.with({ left: c[0]!, right: c[1]! }); }
  override withFetch(fetch: number | null): ExecutionPlan { return this.with({ fetch }); }
  /** How many of the keys NOT IN compares; the rest say which rows it compares them in. */
  get valueKeys(): number { return this.nullAwareKeys === 0 ? 1 : this.nullAwareKeys; }
  /** The output columns, after the projection. */
  get columns(): readonly ColumnIndex[] { return chosen(this.shape.columns, this.projection); }
  protected computeProperties(): PlanProperties {
    const { left, right, type, mode, on, projection } = this;
    const partitioning = mode === 'Auto' ? new UnknownPartitioning(right.partitioning.count) : (mode === 'CollectLeft' ? broadcastPartitioning : pairedPartitioning)(left, right, type);
    return joinOutput(left, right, type, this.shape.schema, { keeps: [false, !emitsLeftAtEnd(type)], probe: 'right', on, partitioning, emission: broadcastEmission(left, right, type), projection });
  }
  display(format: DisplayFormat): string {
    const { type, mode, on, filter, projection, nullEqualsNull, fetch, nullAwareKeys } = this, aware = !this.nullAware ? '' : nullAwareKeys > 1 ? `null_aware(value_keys=${nullAwareKeys})` : 'null_aware';
    if (format === 'tree') return `${type === 'Inner' ? '' : `join_type=${type}\n`}on=${onTree(on)}\n${nullEqualsNull ? 'NullsEqual: true\n' : ''}${aware === '' ? '' : `${aware}\n`}${filter === null ? '' : `filter=${filter.expr.sql()}\n`}${fetch === null ? '' : `fetch=${fetch}\n`}`;
    return `HashJoinExec: mode=${mode}, join_type=${type}, on=${onText(on)}${filterText(filter)}${projectionList(this.shape.schema, projection)}${nullEqualsNull ? ', NullsEqual: true' : ''}${fetch === null ? '' : `, fetch=${fetch}`}${aware === '' ? '' : `, ${aware}`}`;
  }
  override inputDistribution(): InputDistributions {
    const { on, mode } = this;
    if (mode === 'Partitioned') return { each: [{ keys: on.map((p) => p[0]) }, { keys: on.map((p) => p[1]) }], together: true };
    return { each: [mode === 'CollectLeft' ? 'single' : 'unspecified', 'unspecified'] };
  }
  override maintainsOrder(): readonly boolean[] { return [false, !emitsLeftAtEnd(this.type)]; }
  override expressions(): readonly PhysicalExpr[] { return [...this.on.flat(), ...(this.filter === null ? [] : [this.filter.expr]), ...(this.dynamicFilter === null ? [] : [this.dynamicFilter])]; }
  override dynamicFilters(): readonly DynamicFilter[] { return this.dynamicFilter === null ? [] : [this.dynamicFilter]; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics {
    const { left, right, on, type, mode, nullEqualsNull, projection, fetch, shape } = this;
    const s = joinStatistics(of(left, mode === 'Partitioned' ? partition : null), of(right, mode === 'Auto' ? null : partition), on, nullEqualsNull, type, shape.schema);
    return limitEach(projectStatistics(s, projection), fetch, this.partitioning.count, partition);
  }

  /** The same join with its inputs exchanged. */
  swapInputs(mode: PartitionMode): ExecutionPlan {
    const { left, right, type, projection } = this;
    if (this.dynamicFilter !== null) throw internalErr('Assertion failed: self.dynamic_filter.is_none(): Cannot swap HashJoinExec inputs after dynamic filters have been constructed. Optimizer rules that reorder join inputs must run before optimizer rules `FilterPushdown::new_post_optimization()`');
    const join = this.with({ left: right, right: left, on: swapOn(this.on), filter: this.filter?.swap() ?? null, type: swapType(type), mode, projection: swapProjection(left.schema.fields.length, right.schema.fields.length, projection, type) });
    return isExistence(type) || projection !== null ? join : restoreOrder(join, left.schema, right.schema);
  }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null {
    if (this.projection !== null) return null;
    const below = projectInputs(p, this.left, this.right, this.on, this.filter, this.shape.columns);
    return below !== null ? this.with(below) : embedProjection(p, this.schema.fields.length, (projection) => this.with({ projection }));
  }
  override filtersForChildren(phase: FilterPhase, parent: readonly PhysicalExpr[], config: Config): readonly ChildFilters[] {
    const { type, columns, on } = this;
    const describe = (side: Side, keeps: boolean, own: readonly PhysicalExpr[]): ChildFilters => {
      if (!keeps) return { ...refuseFilters(parent), own };
      const pushed = passFilters(parent, this[side], new Map(columns.flatMap((c, i) => (c.side === side ? [[i, c.index] as const] : []))), own);
      if (type !== 'Inner' && type !== 'LeftSemi' && type !== 'RightSemi') return pushed;
      // What must hold for a key of one input must hold for the matching key of the other one too.
      const [from, to] = side === 'right' ? [0, 1] as const : [1, 0] as const, keys = new Map<number, PhysicalExpr>();
      columns.forEach((c, i) => {
        const pair = c.side === 'none' || c.side === side ? undefined : on.find((q) => { const k = q[from]; return k.kind === 'column' && k.index === c.index; });
        if (pair !== undefined) keys.set(i, pair[to]);
      });
      return keys.size === 0 ? pushed : { parent: pushed.parent.map((f, i) => { const moved = overKeys(parent[i]!, keys); return moved === null ? f : { filter: moved, supported: true }; }), own };
    };
    const own = phase === 'post' && this.dynamicFilter === null && this.canFilterRight(config) ? [new DynamicFilter(on.map((p) => p[1]))] : [];
    return [describe('left', type !== 'Right' && type !== 'Full' && type !== 'RightAnti' && type !== 'RightMark', []), describe('right', type !== 'Left' && type !== 'Full' && type !== 'LeftAnti' && type !== 'LeftMark', own)];
  }
  /** Whether rows of the right input without a matching key may be dropped before they get here. */
  private canFilterRight(config: Config): boolean {
    const { left, right, type, mode, on } = this, a = left.partitioning, b = right.partitioning;
    if (type === 'Right' || type === 'Full' || type === 'RightAnti' || type === 'RightMark' || !config.bool('optimizer.enable_join_dynamic_filter_pushdown')) return false;
    if (this.nullAware && on.some(([l]) => l.nullable(left.schema))) return false;
    if (mode !== 'Partitioned') return true;
    if (a.kind === 'hash' && b.kind === 'hash') return config.num('optimizer.preserve_file_partitions') === 0 && a.count === b.count;
    if (a.kind !== 'range' || b.kind !== 'range') return a.count === 1 && b.count === 1;
    const { each } = this.inputDistribution();
    return satisfaction(a, each[0]!, left.equivalence, false) !== 'no' && satisfaction(b, each[1]!, right.equivalence, false) !== 'no' && sameSplits(a, b);
  }
  override acceptFilters(_phase: FilterPhase, o: FilterOutcome, _config: Config): FilterAnswer {
    const f = o.own[1]?.[0]?.filter;
    if (f === undefined || f.kind !== 'dynamic') return answerIfAny(o);
    for (const p of everyPlan(this.right)) if (p.expressions().some((e) => some(e, (x) => x.kind === 'dynamic' && x.sharesStateWith(f)))) return answerIfAny(o, this.with({ dynamicFilter: f }));
    return answerIfAny(o);
  }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const l = this.left.partitioning.count, r = this.right.partitioning.count;
    if (this.mode === 'Partitioned') samePartitions('HashJoinExec', l, r);
    if (this.mode === 'CollectLeft') oneLeftPartition('HashJoinExec', l, ' in CollectLeft mode');
    if (this.mode === 'Auto') throw planErr('Invalid HashJoinExec, unsupported PartitionMode Auto in execute()');
    return runHashJoin(this, partition, ctx);
  }
}
/** The filter with each column replaced, if all of its columns have a replacement. */
function overKeys(f: PhysicalExpr, keys: ReadonlyMap<number, PhysicalExpr>): PhysicalExpr | null {
  return some(f, (x) => x.kind === 'column' && !keys.has(x.index)) ? null : mapDown(f, (x) => (x.kind === 'column' ? keys.get(x.index)! : null));
}
function checkNullAware({ type, mode, nullAwareKeys: n, on }: HashJoinExec): void {
  if (type !== 'LeftAnti' && type !== 'LeftMark' && !(type === 'RightAnti' && mode === 'CollectLeft')) throw planErr(`null_aware can only be true for LeftAnti joins and RightAnti joins with \`CollectLeft\` \`PartitionMode\`, or LeftMark joins, got ${type} with ${mode}`);
  if (mode === 'Partitioned') throw planErr('null_aware joins require PartitionMode::CollectLeft, got PartitionMode::Partitioned');
  if (n === 0 && on.length > 1) throw planErr(`null_aware ${type} join with ${on.length} keys needs the number of its \`NOT IN\` value keys, set it with \`with_null_aware_value_keys\``);
  if (n > on.length) throw planErr(`null_aware ${type} join needs between 1 and ${on.length} \`NOT IN\` value keys, got ${n}`);
}
