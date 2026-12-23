// Ported from Apache DataFusion's physical-plan/projection.rs (Apache-2.0).
/* Computing the output columns, and moving that work to where it costs least. */
import type { RecordBatch } from '../arrow/batch.ts';
import { type Field, Schema, metaEquals } from '../arrow/datatype.ts';
import type { Config } from '../session/config.ts';
import { internalErr } from '../util/errors.ts';
import type { EquivalenceProperties } from '../physical/equivalence.ts';
import { Column, type PhysicalExpr, type PhysicalSortKey, columnsOf, isVolatile, mapUp, placementOf, walk } from '../physical/expr.ts';
import { projectPartitioning } from '../physical/partitioning.ts';
import { type Cardinality, type ChildFilters, type DisplayFormat, ExecutionPlan, type FilterPhase, type LimitBehavior, PlanProperties, type SortPushdown, type TaskContext, remapFilter } from '../physical/plan.ts';
import { type ProjectionExpr, ProjectionMapping, columnProjection, projectBatch, projectSchema, projectedStatistics, projectionText, throughProjection } from '../physical/projection.ts';
import type { Statistics, StatisticsOf } from '../physical/statistics.ts';

export class ProjectionExec extends ExecutionPlan {
  readonly name = 'ProjectionExec';
  readonly exprs: readonly ProjectionExpr[];
  readonly input: ExecutionPlan;
  private readonly out: Schema;
  /** What held below and above this projection before its input was replaced. */
  private readonly before: { readonly input: EquivalenceProperties; readonly output: EquivalenceProperties } | null;
  /** `like` gives the metadata of the output where it differs from what the expressions produce. */
  constructor(exprs: readonly ProjectionExpr[], input: ExecutionPlan, like: Schema | null = null, replaces: ProjectionExec | null = null) {
    super();
    this.before = replaces === null ? null : { input: replaces.input.equivalence, output: replaces.equivalence };
    this.exprs = exprs;
    this.input = input;
    const s = projectSchema(exprs, input.schema);
    if (like !== null && like.fields.length !== s.fields.length) throw internalErr(`Projection has ${s.fields.length} output fields but metadata schema has ${like.fields.length} fields`);
    this.out = like === null ? s : new Schema(s.fields.map((f, i) => (metaEquals(f.metadata, like.fields[i]!.metadata) ? f : f.withMetadata(like.fields[i]!.metadata))), like.metadata);
  }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new ProjectionExec(this.exprs, c[0]!, this.out, this); }
  protected computeProperties(): PlanProperties {
    const { properties: p, equivalence, partitioning, schema } = this.input, m = ProjectionMapping.of(this.exprs, schema);
    return new PlanProperties(equivalence.project(m, this.out, this.before), projectPartitioning(partitioning, m, equivalence), { emission: p.emission, boundedness: p.boundedness });
  }
  /** Whether the output has other metadata than its expressions give it. */
  get changesMetadata(): boolean {
    const { schema } = this.input;
    return !metaEquals(schema.metadata, this.out.metadata) || this.exprs.some((e, i) => !metaEquals(e.expr.field(schema).metadata, this.out.fields[i]!.metadata));
  }
  display(format: DisplayFormat): string {
    if (format !== 'tree') return `ProjectionExec: expr=[${this.exprs.map(projectionText).join(', ')}]`;
    return this.exprs.map((e, i) => `${e.expr.toString() === e.name ? `expr${i}` : e.name}=${e.expr.sql()}\n`).join('');
  }
  override maintainsOrder(): readonly boolean[] { return [true]; }
  override benefitsFromPartitioning(): readonly boolean[] { return [this.exprs.some((e) => placementOf(e.expr) === 'keep')]; }
  override expressions(): readonly PhysicalExpr[] { return this.exprs.map((e) => e.expr); }
  override get limitBehavior(): LimitBehavior { return 'move'; }
  override get cardinality(): Cardinality { return 'equal'; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics { return projectedStatistics(this.exprs, of(this.input, partition), this.input.schema, this.out); }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null { return collapse(p) ?? p; }
  override filtersForChildren(_phase: FilterPhase, parent: readonly PhysicalExpr[], _config: Config): readonly ChildFilters[] {
    return [{
      parent: parent.map((filter) => {
        const f = remapFilter(filter, this.out), below = f === null ? null : throughProjection(f, this.exprs, true);
        return below === null || isVolatile(below) ? { filter, supported: false } : { filter: below, supported: true };
      }), own: [],
    }];
  }
  override sortedBy(keys: readonly PhysicalSortKey[]): SortPushdown | null {
    if (keys.some((k) => columnsOf(k.expr).some((c) => this.exprs[c.index]?.expr.kind !== 'column'))) return null;
    const r = this.input.sortedBy(keys.map((k) => k.withExpr(mapUp(k.expr, (x) => (x.kind === 'column' ? this.exprs[x.index]!.expr : x)))));
    return r === null ? null : { plan: this.rebuild([r.plan]), exact: r.exact };
  }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { return this.over(this.input.execute(partition, ctx), partition, ctx); }
  private async *over(input: AsyncIterable<RecordBatch>, partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { exprs, out } = this, metrics = ctx.analyze ? ctx.metrics(this) : null, times = metrics === null ? null : exprs.map((_, i) => metrics.time(`expr_${i}_eval_time`, partition));
    for await (const b of input) yield projectBatch(exprs, out, b, times);
  }
}
/** The same projection over another input. */
export const projectionOver = (p: ProjectionExec, input: ExecutionPlan): ProjectionExec => new ProjectionExec(p.exprs, input, p.schema);

/** Merges a projection with those right below it, unless that computes something several times. */
function collapse(outer: ProjectionExec): ExecutionPlan | null {
  let { exprs, input } = outer;
  let merged = false;
  while (input instanceof ProjectionExec && !input.changesMetadata) {
    const inner = input, uses = new Map<number, number>();
    for (const { expr } of exprs) walk(expr, (x) => { if (x.kind === 'column') uses.set(x.index, (uses.get(x.index) ?? 0) + 1); });
    if ([...uses].some(([i, n]) => { if (n < 2) return false; const p = placementOf(inner.exprs[i]!.expr); return p !== 'column' && p !== 'leaf'; })) break;
    exprs = exprs.map(({ expr, name }) => ({ expr: throughProjection(expr, inner.exprs, true)!, name }));
    input = inner.input;
    merged = true;
  }
  return merged ? simplifyProjection(new ProjectionExec(exprs, input, outer.schema)) : null;
}
/** Drops a projection that changes nothing, or lets the plan below take it over. Other plans stay as they are. */
export function simplifyProjection(p: ExecutionPlan): ExecutionPlan {
  if (!(p instanceof ProjectionExec)) return p;
  if (isIdentity(p)) return p.input;
  return p.changesMetadata ? p : p.input.swapWithProjection(p) ?? p;
}
const isIdentity = (p: ProjectionExec): boolean => p.exprs.every(({ expr, name }, i) => expr.kind === 'column' && expr.index === i && expr.name === name) && p.exprs.length === p.input.schema.fields.length && p.schema.equals(p.input.schema);

/** Lets a plan that can leave out columns do so, and keeps a projection above it for anything else. */
export function embedProjection(p: ProjectionExec, columns: number, make: (indices: readonly number[]) => ExecutionPlan): ExecutionPlan | null {
  if (p.exprs.length === 0) return make([]);
  const used = new Set<number>();
  for (const { expr } of p.exprs) walk(expr, (x) => { if (x.kind === 'column') used.add(x.index); });
  const indices = [...used];
  if (indices.length === 0) return null;
  const plan = make(indices), below = plan.schema.fields.map((f: Field, i): ProjectionExpr => ({ expr: new Column(f.name, indices[i]!), name: f.name }));
  const exprs: ProjectionExpr[] = [];
  for (const { expr, name } of p.exprs) { const e = throughProjection(expr, below, false); if (e === null) return null; exprs.push({ expr: e, name }); }
  const above = new ProjectionExec(exprs, plan);
  return isIdentity(above) ? plan : indices.length < columns ? above : null;
}
/** A projection of the columns at `indices`, or the plan itself without any. */
export const selectColumns = (p: ExecutionPlan, indices: readonly number[] | null): ExecutionPlan => (indices === null ? p : new ProjectionExec(columnProjection(indices, p.schema), p));
/** The projection's columns if it only passes on columns. */
export function asColumns(p: ProjectionExec): readonly { readonly column: Column; readonly name: string }[] | null {
  const out: { column: Column; name: string }[] = [];
  for (const { expr, name } of p.exprs) { if (expr.kind !== 'column') return null; out.push({ column: expr, name }); }
  return out;
}
export const keepsNames = (p: ProjectionExec): boolean => p.exprs.every(({ expr, name }) => expr.kind === 'column' && expr.name === name);
