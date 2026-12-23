// Ported from Apache DataFusion's physical-plan/{recursive_query,work_table}.rs (Apache-2.0).
/* WITH RECURSIVE. */
import type { RecordBatch } from '../arrow/batch.ts';
import { type Schema, metaEquals, typeEquals } from '../arrow/datatype.ts';
import { batchSize } from '../arrow/size.ts';
import { internalErr, notImpl, planErr } from '../util/errors.ts';
import { EquivalenceProperties } from '../physical/equivalence.ts';
import { Cast, Column } from '../physical/expr.ts';
import { type InputDistributions, UnknownPartitioning } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, PlanProperties, type TaskContext, everyPlan } from '../physical/plan.ts';
import { TableKeys } from './aggregate-keys.ts';
import { ProjectionExec } from './project.ts';

/** The rows that the previous round of a recursive query added. */
export class WorkTableExec extends ExecutionPlan {
  readonly name = 'WorkTableExec';
  readonly children: readonly ExecutionPlan[] = [];
  readonly table: string;
  private readonly full: Schema;
  private readonly projection: readonly number[] | null;
  constructor(table: string, schema: Schema, projection: readonly number[] | null = null) { super(); this.table = table; this.full = schema; this.projection = projection; }
  withChildren(): ExecutionPlan { return this; }
  protected computeProperties(): PlanProperties { return new PlanProperties(new EquivalenceProperties(this.projection === null ? this.full : this.full.project(this.projection)), new UnknownPartitioning(1), { cooperative: true }); }
  display(format: DisplayFormat): string { return format === 'tree' ? `name=${this.table}` : `WorkTableExec: name=${this.table}`; }
  protected async *run(_partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const rows = ctx.workTables.get(this.table);
    if (rows === undefined) throw internalErr('Unexpected empty work table');
    for (const b of rows) yield (this.projection === null ? b : b.project(this.projection)).withSchema(this.schema);
  }
}
/** Renames columns and widens nullability so that a plan has exactly the given schema. */
export function conformTo(p: ExecutionPlan, to: Schema): ExecutionPlan {
  const s = p.schema;
  if (s.equals(to)) return p;
  if (s.fields.length !== to.fields.length) throw planErr(`Cannot project plan to expected schema: expected ${to.fields.length} column(s), got ${s.fields.length}`);
  if (!metaEquals(s.metadata, to.metadata)) throw planErr('Cannot project plan to expected schema: schema metadata differ');
  return new ProjectionExec(to.fields.map((t, i) => {
    const f = s.fields[i]!, wrong = !typeEquals(f.type, t.type) ? 'data type' : f.nullable && !t.nullable ? 'nullability' : !metaEquals(f.metadata, t.metadata) ? 'metadata' : null;
    if (wrong !== null) throw planErr(`Cannot project plan column ${i} ('${f.name}') to expected output field '${t.name}': field ${wrong} differs (input field: ${f}, expected field: ${t})`);
    const c = new Column(f.name, i);
    return { expr: !f.nullable && t.nullable ? new Cast(c, t, true, false) : c, name: t.name };
  }), p);
}
/** Runs the first term once and the second one again and again on what the round before added, until nothing is added. */
export class RecursiveQueryExec extends ExecutionPlan {
  readonly name = 'RecursiveQueryExec';
  readonly table: string;
  readonly start: ExecutionPlan;
  readonly step: ExecutionPlan;
  readonly distinct: boolean;
  private readonly out: Schema;
  constructor(table: string, schema: Schema, start: ExecutionPlan, step: ExecutionPlan, distinct: boolean) {
    super();
    if ([...everyPlan(step)].filter((p) => p instanceof WorkTableExec && p.table === table).length > 1) throw notImpl('Multiple recursive references to the same CTE are not supported');
    this.table = table;
    this.out = schema;
    this.start = conformTo(start, schema);
    this.step = conformTo(step, schema);
    this.distinct = distinct;
  }
  get children(): readonly ExecutionPlan[] { return [this.start, this.step]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new RecursiveQueryExec(this.table, this.out, c[0]!, c[1]!, this.distinct); }
  protected computeProperties(): PlanProperties { return new PlanProperties(new EquivalenceProperties(this.out), new UnknownPartitioning(1)); }
  display(format: DisplayFormat): string { return format === 'tree' ? '' : `RecursiveQueryExec: name=${this.table}, is_distinct=${this.distinct}`; }
  override inputDistribution(): InputDistributions { return { each: ['single', 'single'] }; }
  override benefitsFromPartitioning(): readonly boolean[] { return [false, false]; }
  protected async *run(_partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { start, step, out } = this, seen = this.distinct ? new TableKeys(out.fields.map((f, i) => new Column(f.name, i)), out) : null;
    const memory = ctx.reserve('RecursiveQuery'), table = ctx.reserve('RecursiveQueryHashTable');
    let source = start.execute(0, ctx), last = 0;
    for (;;) {
      const added: RecordBatch[] = [];
      let rows = 0, bytes = 0;
      for await (const b of source) {
        const fresh = seen === null ? b : unseen(seen, b);
        if (memory.limited) { if (seen !== null) table.mustResize(seen.byteSize()); const n = batchSize(fresh.columns); memory.mustGrow(n); bytes += n; }
        if (fresh.numRows === 0) continue;
        rows += fresh.numRows;
        added.push(fresh);
        yield fresh;
      }
      // The rows of the round before are not needed any more.
      memory.shrink(last);
      last = bytes;
      if (rows === 0) return;
      await ctx.breathe();
      // What a round has learned about rows that matter is not true for the next one.
      for (const p of everyPlan(step)) for (const f of p.dynamicFilters()) f.reset();
      source = step.execute(0, ctx.again(this.table, added));
    }
  }
}
/** Rows not in the table yet, which they are from now on. */
function unseen(t: TableKeys, b: RecordBatch): RecordBatch {
  let known = t.size;
  const ids = t.add(b)[0]!, keep = new Int32Array(b.numRows);
  let n = 0;
  for (let i = 0; i < ids.length; i++) if (ids[i]! >= known) { known = ids[i]! + 1; keep[n++] = i; }
  return n === b.numRows ? b : b.take(keep.subarray(0, n));
}
