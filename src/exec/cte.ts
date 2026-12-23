// Ported from Apache DataFusion's physical-plan/{materialized_cte,scalar_subquery}.rs (Apache-2.0).
/* Queries inside a query that run once: materialized CTEs and scalar subqueries. */
import type { RecordBatch } from '../arrow/batch.ts';
import { batchSize } from '../arrow/size.ts';
import type { Schema } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import type { Config } from '../session/config.ts';
import { execErr, internalErr } from '../util/errors.ts';
import { EquivalenceProperties } from '../physical/equivalence.ts';
import type { PhysicalExpr, SubqueryResults } from '../physical/expr.ts';
import { UnknownPartitioning } from '../physical/partitioning.ts';
import { type Cardinality, type ChildFilters, type DisplayFormat, ExecutionPlan, type FilterAnswer, type FilterOutcome, type FilterPhase, PlanProperties, type TaskContext, answerIfAny, everyPlan, passFilters, refuseFilters, transformUp } from '../physical/plan.ts';
import { type Statistics, type StatisticsOf, unknownStatistics } from '../physical/statistics.ts';
import type { Metric } from '../physical/metrics.ts';
import { mergePartitions } from './batches.ts';
import type { MemoryReservation } from './memory.ts';
import type { SpillFile, SpillWriter, Spiller } from './spill.ts';

/** The rows of one partition of a CTE: the first ones in memory, and those after them on disk if there was no room. */
class KeptRows {
  private readonly reservation: MemoryReservation;
  private readonly spiller: Spiller;
  private readonly batches: RecordBatch[] = [];
  private readonly files: SpillFile[] = [];
  private writer: SpillWriter | null = null;
  /** Size of the largest batch on disk. */
  largest = 0;
  constructor(reservation: MemoryReservation, spiller: Spiller) { this.reservation = reservation; this.spiller = spiller; }
  async add(b: RecordBatch): Promise<void> {
    if (this.writer === null && (!this.reservation.limited || this.reservation.tryGrow(batchSize(b.columns)))) { this.batches.push(b); return; }
    this.writer ??= this.spiller.start('MaterializedCte');
    this.largest = Math.max(this.largest, await this.writer.append(b));
  }
  async finish(): Promise<void> { const f = await this.writer?.finish(); if (f != null) this.files.push(f); this.writer = null; }
  /** Finds out how many of the last batches to write to disk to free `bytes`, given what reading them back adds. */
  planSpill(bytes: number, piece: number, added: (largest: number) => number): SpillPlan | null {
    let best: SpillPlan | null = null, freed = 0, { largest } = this, more = 0;
    for (let from = this.batches.length - 1; from >= 0; from--) {
      const b = this.batches[from]!, size = batchSize(b.columns), written = b.numRows <= 1 ? size : Math.min(size, piece);
      freed += size;
      if (written > largest) { largest = written; more = added(largest); }
      const gain = Math.max(0, freed - more);
      if (gain > (best?.gain ?? 0)) best = { from, piece, gain };
      if (gain >= bytes) break;
    }
    return best;
  }
  async spill({ from, piece }: SpillPlan): Promise<void> {
    const w = this.spiller.start('MaterializedCte');
    let freed = 0;
    for (const b of this.batches.splice(from)) {
      const size = batchSize(b.columns), n = b.numRows, rows = Math.max(1, Math.ceil(n / Math.max(1, Math.ceil(size / piece))));
      freed += size;
      for (let at = 0; at < n; at += rows) this.largest = Math.max(this.largest, await w.append(b.slice(at, Math.min(rows, n - at))));
    }
    const f = await w.finish();
    if (f !== null) this.files.unshift(f);
    this.reservation.shrink(freed);
  }
  async *replay(): AsyncGenerator<RecordBatch, void, undefined> { yield* this.batches; for (const f of this.files) yield* f.read(); }
}
interface SpillPlan { readonly from: number; readonly piece: number; readonly gain: number }
/** Memory for reading back: every scan holds the largest batch of the partitions that each of its own partitions reads. */
const replayMemory = (largest: readonly number[], scans: readonly number[]): number =>
  scans.reduce((sum, n) => { for (let p = 0; p < n; p++) { let most = 0; for (let i = p; i < largest.length; i += n) most = Math.max(most, largest[i]!); sum += most; } return sum; }, 0);
async function reserveReplay(parts: readonly KeptRows[], scans: readonly number[], r: MemoryReservation): Promise<void> {
  while (r.limited) {
    const sizes = parts.map((p) => p.largest), needed = replayMemory(sizes, scans), most = Math.max(1, ...sizes);
    if (r.tryResize(needed)) return;
    let best: { readonly part: KeptRows; readonly plan: SpillPlan } | null = null;
    for (const [i, part] of parts.entries()) {
      const plan = part.planSpill(needed, sizes[i]! === 0 ? most : sizes[i]!, (n) => Math.max(0, replayMemory(sizes.with(i, n), scans) - needed));
      if (plan !== null && plan.gain >= (best?.plan.gain ?? 0)) best = { part, plan };
    }
    if (best === null) { r.mustResize(needed); return; }
    await best.part.spill(best.plan);
  }
}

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
  /** Tells `ctx` where the rows of the CTE come from. They are computed when a scan first asks for them. `reader` has all scans in it. */
  define(ctx: TaskContext, reader: ExecutionPlan = this.rest): void {
    ctx.shared(this, () => {
      let rows: Promise<readonly KeptRows[]> | null = null;
      const buffered = ctx.analyze ? ctx.metrics(this).count('buffered_rows', null, { category: 'rows' }) : null, spiller = ctx.spiller(this, this.body.schema, null);
      ctx.defineCte(this.id, () => (rows ??= this.collect(ctx, reader, spiller, buffered)));
      return true;
    });
  }
  private async collect(ctx: TaskContext, reader: ExecutionPlan, spiller: Spiller, buffered: Metric | null): Promise<readonly KeptRows[]> {
    const { cte, body } = this;
    const parts = await Promise.all(Array.from({ length: body.partitioning.count }, async (_, i) => {
      const kept = new KeptRows(ctx.reserve(`MaterializedCte[${cte}][${i}]`, true), spiller);
      for await (const b of body.execute(i, ctx)) { buffered?.add(b.numRows); await kept.add(b); }
      await kept.finish();
      return kept;
    }));
    const scans = [...everyPlan(reader)].flatMap((p) => (p instanceof MaterializedCteScanExec && p.id === this.id ? [p.partitioning.count] : []));
    await reserveReplay(parts, scans, ctx.reserve(`MaterializedCte[${cte}] replay`));
    return parts;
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
    for (let i = partition; i < all.length; i += this.count) for await (const b of all[i]!.replay()) yield b.withSchema(this.out);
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
    await ctx.shared(this, async () => { for (const x of everyPlan(this.input)) if (x instanceof MaterializedCteExec) x.define(ctx, this); this.results.clear(); await Promise.all(this.subqueries.map(async (q, i) => { this.results.set(i, await onlyValue(q, ctx)); })); });
    yield* this.input.execute(partition, ctx);
  }
}
/** The result of a scalar subquery. */
export async function onlyValue(q: ExecutionPlan, ctx: TaskContext): Promise<Scalar> {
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
