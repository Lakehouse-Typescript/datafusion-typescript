// Ported from Apache DataFusion's physical-plan/union.rs (Apache-2.0).
/* UNION ALL. */
import type { RecordBatch } from '../arrow/batch.ts';
import { Field, Schema, typeEquals, typeToString } from '../arrow/datatype.ts';
import { mergeMeta } from '../logical/plan.ts';
import type { Config } from '../session/config.ts';
import { execErr, internalErr, planErr } from '../util/errors.ts';
import { EquivalenceProperties, unionProperties } from '../physical/equivalence.ts';
import { Cast, Column, type PhysicalExpr, conjoin } from '../physical/expr.ts';
import { UnknownPartitioning, partitioningEquals } from '../physical/partitioning.ts';
import { type Cardinality, type ChildFilters, type DisplayFormat, ExecutionPlan, type FilterAnswer, type FilterOutcome, type FilterPhase, type LimitBehavior, PlanProperties, type TaskContext, answerIfAll, boundednessOf, emissionOf, passFilters } from '../physical/plan.ts';
import { type Statistics, type StatisticsOf, mergeStatistics, unknownStatistics } from '../physical/statistics.ts';
import { Channel } from './batches.ts';
import { FilterExec } from './filter.ts';
import { ProjectionExec, projectionOver } from './project.ts';

function commonSchema(inputs: readonly ExecutionPlan[]): Schema {
  const all = inputs.map((p) => p.schema), first = all[0]!;
  if (all.every((s) => s.equals(first))) return first;
  all.forEach((s, i) => { if (s.fields.length !== first.fields.length) throw execErr(`UnionExec/InterleaveExec requires all inputs to have the same number of fields. Input 0 has ${first.fields.length} fields, but input ${i} has ${s.fields.length} fields`); });
  return new Schema(first.fields.map((f, i) => {
    const g = (all.find((s) => s.fields[i]!.nullable) ?? first).fields[i]!;
    return new Field(f.name, g.type, g.nullable, mergeMeta(all.map((s) => s.fields[i]!.metadata)));
  }), mergeMeta(all.map((s) => s.metadata)));
}
/** An input with the columns of the union. */
function conform(p: ExecutionPlan, to: Schema): ExecutionPlan {
  if (p.schema.equals(to)) return p;
  return new ProjectionExec(p.schema.fields.map((f, i) => {
    const t = to.fields[i]!, c = new Column(f.name, i);
    if (!typeEquals(f.type, t.type)) throw planErr(`UnionExec/InterleaveExec requires all inputs to have the same data type per column; column ${i} has type ${typeToString(f.type)} in one input, but the union schema expects ${typeToString(t.type)}`);
    return { expr: f.equals(t) ? c : new Cast(c, t, true, false), name: t.name };
  }), p);
}
/** All partitions of all inputs, side by side. */
export class UnionExec extends ExecutionPlan {
  readonly name = 'UnionExec';
  readonly children: readonly ExecutionPlan[];
  private readonly out: Schema;
  private constructor(inputs: readonly ExecutionPlan[], out: Schema) { super(); this.children = inputs; this.out = out; }
  static of(inputs: readonly ExecutionPlan[]): ExecutionPlan {
    if (inputs.length === 0) throw execErr('UnionExec requires at least one input');
    if (inputs.length === 1) return inputs[0]!;
    const s = commonSchema(inputs);
    return new UnionExec(inputs.map((p) => conform(p, s)), s);
  }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return UnionExec.of(c); }
  protected computeProperties(): PlanProperties {
    const { children: c } = this;
    return new PlanProperties(unionProperties(c.map((p) => p.equivalence), this.out), new UnknownPartitioning(c.reduce((n, p) => n + p.partitioning.count, 0)), { emission: emissionOf(c), boundedness: boundednessOf(c) });
  }
  display(format: DisplayFormat): string { return format === 'tree' ? '' : 'UnionExec'; }
  private owner(partition: number): { readonly input: ExecutionPlan; readonly partition: number } | null {
    for (const input of this.children) { const n = input.partitioning.count; if (partition < n) return { input, partition }; partition -= n; }
    return null;
  }
  override maintainsOrder(): readonly boolean[] { const n = this.ordering?.length; return this.children.map((c) => n !== undefined && c.ordering?.length === n); }
  override benefitsFromPartitioning(): readonly boolean[] { return this.children.map(() => false); }
  override get cardinality(): Cardinality { return 'greaterEqual'; }
  override get limitBehavior(): LimitBehavior { return 'copy'; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics {
    if (partition === null) return mergeStatistics(this.children.map((c) => of(c)), this.schema, 'sum');
    const o = this.owner(partition);
    return o === null ? unknownStatistics(this.schema) : of(o.input, o.partition);
  }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null { return p.exprs.length >= p.input.schema.fields.length ? null : UnionExec.of(this.children.map((c) => projectionOver(p, c))); }
  override filtersForChildren(_phase: FilterPhase, parent: readonly PhysicalExpr[], _config: Config): readonly ChildFilters[] { return this.children.map((c) => passFilters(parent, c)); }
  override acceptFilters(phase: FilterPhase, o: FilterOutcome, _config: Config): FilterAnswer {
    if (phase !== 'pre') return answerIfAll(o);
    const inputs = this.children.map((c, i) => { const f = conjoin(o.parent.filter((p) => !p.by[i]!).map((p) => p.filter)); return f === null ? c : new FilterExec(f, c); });
    return { handled: o.parent.map(() => true), plan: inputs.some((c, i) => c !== this.children[i]) ? UnionExec.of(inputs) : null };
  }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const o = this.owner(partition);
    if (o === null) throw execErr(`Partition ${partition} not found in Union`);
    return withSchema(o.input.execute(o.partition, ctx), this.out);
  }
}
async function* withSchema(rows: AsyncGenerator<RecordBatch, void, undefined>, s: Schema): AsyncGenerator<RecordBatch, void, undefined> { for await (const b of rows) yield b.withSchema(s); }

/** Whether all inputs spread their rows over partitions by the same keys. */
export function canInterleave(inputs: readonly ExecutionPlan[]): boolean {
  const p = inputs[0]?.partitioning;
  return p !== undefined && (p.kind === 'hash' || p.kind === 'range') && inputs.every((x) => partitioningEquals(x.partitioning, p));
}
/** Partition `i` has the rows of partition `i` of every input, so that partitioning by keys survives. */
export class InterleaveExec extends ExecutionPlan {
  readonly name = 'InterleaveExec';
  readonly children: readonly ExecutionPlan[];
  private readonly out: Schema;
  constructor(inputs: readonly ExecutionPlan[], checked = true) {
    super();
    if (checked && !canInterleave(inputs)) throw internalErr('Assertion failed: can_interleave(inputs.iter()): Not all InterleaveExec children have a consistent hash or range partitioning');
    this.out = commonSchema(inputs);
    this.children = inputs.map((p) => conform(p, this.out));
  }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new InterleaveExec(c, false); }
  protected computeProperties(): PlanProperties {
    const { children: c } = this;
    return new PlanProperties(new EquivalenceProperties(this.out), canInterleave(c) ? c[0]!.partitioning : new UnknownPartitioning(Math.max(0, ...c.map((p) => p.partitioning.count))), { emission: emissionOf(c), boundedness: boundednessOf(c) });
  }
  display(format: DisplayFormat): string { return format === 'tree' ? '' : 'InterleaveExec'; }
  override benefitsFromPartitioning(): readonly boolean[] { return this.children.map(() => false); }
  override statistics(partition: number | null, of: StatisticsOf): Statistics { return mergeStatistics(this.children.map((c) => of(c, partition)), this.schema, 'sum'); }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    if (this.children.some((c) => partition >= c.partitioning.count)) throw execErr(`Partition ${partition} not found in InterleaveExec`);
    const ch = new Channel<RecordBatch>(this.children.length);
    let open = this.children.length;
    for (const c of this.children) {
      void (async () => {
        try { for await (const b of c.execute(partition, ctx)) if (!(await ch.send(b.withSchema(this.out)))) return; } catch (e) { ch.fail(e); return; }
        if (--open === 0) ch.close();
      })();
    }
    yield* ch;
  }
}
