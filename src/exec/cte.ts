// Ported from Apache DataFusion's physical-plan/{materialized_cte,scalar_subquery}.rs (Apache-2.0).
/* Queries inside a query that run once: materialized CTEs and scalar subqueries. */
import type { RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import type { Config } from '../session/config.ts';
import { execErr, internalErr } from '../util/errors.ts';
import { EquivalenceProperties } from '../physical/equivalence.ts';
import type { PhysicalExpr, SubqueryResults } from '../physical/expr.ts';
import { UnknownPartitioning } from '../physical/partitioning.ts';
import { type Cardinality, type ChildFilters, type DisplayFormat, ExecutionPlan, type FilterAnswer, type FilterOutcome, type FilterPhase, PlanProperties, type TaskContext, answerIfAny, everyPlan, passFilters, refuseFilters, transformUp } from '../physical/plan.ts';
import { type Statistics, type StatisticsOf, unknownStatistics } from '../physical/statistics.ts';
import { collectPartition, mergePartitions } from './batches.ts';

/** Makes the rows of `body` available to every `MaterializedCteScanExec` with the same id in `rest`, whose output it returns. */
export class MaterializedCteExec extends ExecutionPlan {
  readonly name = 'MaterializedCteExec';
  readonly id: number;
  readonly cte: string;
  readonly body: ExecutionPlan;
  readonly rest: ExecutionPlan;
  constructor(id: number, cte: string, body: ExecutionPlan, rest: ExecutionPlan) { super(); this.id = id; this.cte = cte; this.body = body; this.rest = rest; }
  get children(): readonly ExecutionPlan[] { return [this.body, this.rest]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new MaterializedCteExec(this.id, this.cte, c[0]!, c[1]!); }
  protected computeProperties(): PlanProperties { return this.rest.properties; }
  display(format: DisplayFormat): string { return format === 'tree' ? `name=${this.cte}` : `MaterializedCteExec: name=${this.cte}`; }
  protected override get measured(): boolean { return false; }
  override maintainsOrder(): readonly boolean[] { return [false, true]; }
  override benefitsFromPartitioning(): readonly boolean[] { return [true, false]; }
  override get cardinality(): Cardinality { return 'equal'; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics { return of(this.rest, partition); }
  override filtersForChildren(_phase: FilterPhase, parent: readonly PhysicalExpr[], _config: Config): readonly ChildFilters[] { return [refuseFilters(parent), passFilters(parent, this.rest)]; }
  override acceptFilters(_phase: FilterPhase, o: FilterOutcome, _config: Config): FilterAnswer { return answerIfAny(o); }
  /** Tells `ctx` where the rows of the CTE come from. They are computed when a scan first asks for them. */
  define(ctx: TaskContext): void {
    ctx.shared(this, () => {
      let rows: Promise<RecordBatch[][]> | null = null;
      const buffered = ctx.analyze ? ctx.metrics(this).count('buffered_rows', null, { category: 'rows' }) : null;
      if (ctx.analyze) ctx.metrics(this).spills(null);
      ctx.defineCte(this.id, () => (rows ??= Promise.all(Array.from({ length: this.body.partitioning.count }, async (_, i) => { const bs = await collectPartition(this.body, i, ctx); for (const b of bs) buffered?.add(b.numRows); return bs; }))));
      return true;
    });
  }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    this.define(ctx);
    return this.rest.execute(partition, ctx);
  }
}
export class MaterializedCteScanExec extends ExecutionPlan {
  readonly name = 'MaterializedCteScanExec';
  readonly children: readonly ExecutionPlan[] = [];
  readonly id: number;
  readonly cte: string;
  private readonly out: Schema;
  private readonly count: number;
  /** What is known about the rows of the CTE. */
  private readonly rows: Statistics | null;
  constructor(id: number, cte: string, schema: Schema, partitions: number, rows: Statistics | null = null) { super(); this.id = id; this.cte = cte; this.out = schema; this.count = Math.max(1, partitions); this.rows = rows; }
  withChildren(): ExecutionPlan { return this; }
  withStatistics(rows: Statistics): MaterializedCteScanExec { return new MaterializedCteScanExec(this.id, this.cte, this.out, this.count, rows); }
  protected computeProperties(): PlanProperties { return new PlanProperties(new EquivalenceProperties(this.out), new UnknownPartitioning(this.count), { emission: 'final', cooperative: true }); }
  display(format: DisplayFormat): string { return format === 'tree' ? `name=${this.cte}` : `MaterializedCteScanExec: name=${this.cte}`; }
  override statistics(partition: number | null): Statistics { return this.rows !== null && (partition === null || this.count === 1) ? this.rows : unknownStatistics(this.schema); }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const rows = ctx.cte(this.id);
    if (rows === null) throw internalErr(`MaterializedCteScanExec ${this.cte} is not bound to its CTE`);
    const all = await rows();
    for (let i = partition; i < all.length; i += this.count) for (const b of all[i]!) yield b.withSchema(this.out);
  }
}
/** Tells each scan of a materialized CTE how many rows to expect. */
export function describeCtes(p: ExecutionPlan, of: StatisticsOf): ExecutionPlan {
  const ctes = new Map<number, MaterializedCteExec>(), known = new Map<number, Statistics | null>();
  for (const x of everyPlan(p)) {
    if (!(x instanceof MaterializedCteExec)) continue;
    if (ctes.has(x.id)) throw internalErr(`Two MaterializedCteExec nodes have the id ${x.id}`);
    ctes.set(x.id, x);
  }
  if (ctes.size === 0) return p;
  const describe = (q: ExecutionPlan): ExecutionPlan => transformUp(q, (x) => { const s = x instanceof MaterializedCteScanExec ? rowsOf(x.id) : null; return s === null ? x : (x as MaterializedCteScanExec).withStatistics(s); });
  const rowsOf = (id: number): Statistics | null => {
    const cte = ctes.get(id);
    if (cte === undefined) return null;
    if (!known.has(id)) { known.set(id, null); known.set(id, of(describe(cte.body))); }
    return known.get(id)!;
  };
  return describe(p);
}

/** Runs scalar subqueries before the rest of the plan, whose expressions then find the values in `results`. */
export class ScalarSubqueryExec extends ExecutionPlan {
  readonly name = 'ScalarSubqueryExec';
  readonly input: ExecutionPlan;
  readonly subqueries: readonly ExecutionPlan[];
  readonly results: SubqueryResults;
  constructor(input: ExecutionPlan, subqueries: readonly ExecutionPlan[], results: SubqueryResults) { super(); this.input = input; this.subqueries = subqueries; this.results = results; }
  get children(): readonly ExecutionPlan[] { return [this.input, ...this.subqueries]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new ScalarSubqueryExec(c[0]!, c.slice(1), this.results); }
  protected computeProperties(): PlanProperties { return this.input.properties; }
  display(format: DisplayFormat): string { return format === 'tree' ? '' : `ScalarSubqueryExec: subqueries=${this.subqueries.length}`; }
  override maintainsOrder(): readonly boolean[] { return this.children.map((_, i) => i === 0); }
  override benefitsFromPartitioning(): readonly boolean[] { return this.children.map(() => false); }
  override get cardinality(): Cardinality { return 'equal'; }
  override statistics(partition: number | null, of: StatisticsOf): Statistics { return of(this.input, partition); }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    // Subqueries may read a CTE that is defined further down in the main plan.
    await ctx.shared(this, async () => { for (const x of everyPlan(this.input)) if (x instanceof MaterializedCteExec) x.define(ctx); this.results.clear(); await Promise.all(this.subqueries.map(async (q, i) => { this.results.set(i, await onlyValue(q, ctx)); })); });
    yield* this.input.execute(partition, ctx);
  }
}
async function onlyValue(q: ExecutionPlan, ctx: TaskContext): Promise<Scalar> {
  const { fields } = q.schema;
  if (fields.length !== 1) throw internalErr(`Scalar subquery must return exactly one column, got ${fields.length}`);
  let found: Scalar | null = null;
  for await (const b of mergePartitions(q, ctx)) {
    if (b.numRows === 0) continue;
    if (found !== null || b.numRows > 1) throw execErr('Scalar subquery returned more than one row');
    found = Scalar.fromVector(b.columns[0]!, 0);
  }
  return found ?? Scalar.null(fields[0]!.type);
}
