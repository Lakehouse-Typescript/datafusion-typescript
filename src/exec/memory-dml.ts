// Ported from Apache DataFusion's catalog/memory/table.rs (Apache-2.0).
/* DELETE and UPDATE for tables in memory. They run when the plan does, so that EXPLAIN changes nothing. */
import { RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import { Scalar, type Vector, concat, maskToIndices } from '../arrow/vector.ts';
import { EquivalenceProperties } from '../physical/equivalence.ts';
import { type PhysicalExpr, conjoin, pickRows } from '../physical/expr.ts';
import { UnknownPartitioning } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, PlanProperties, type TaskContext } from '../physical/plan.ts';
import { arrowErr, internalErr } from '../util/errors.ts';
import { COUNT, type MemoryRows, countBatch } from './sink.ts';

/** A table in memory whose rows may change. */
export interface ChangeableRows extends MemoryRows { /** Called before rows change, since they may no longer be sorted. */ changing(): void }
abstract class ChangeExec extends ExecutionPlan {
  readonly table: ChangeableRows;
  readonly filters: readonly PhysicalExpr[];
  constructor(table: ChangeableRows, filters: readonly PhysicalExpr[]) { super(); this.table = table; this.filters = filters; }
  get children(): readonly ExecutionPlan[] { return []; }
  withChildren(): ExecutionPlan { return this; }
  protected computeProperties(): PlanProperties { return new PlanProperties(new EquivalenceProperties(COUNT), new UnknownPartitioning(1), { emission: 'final' }); }
  /** What a batch becomes when these of its rows are concerned; null drops it. All rows are if `rows` is null. */
  protected abstract change(b: RecordBatch, rows: Int32Array | null): RecordBatch | null;
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    if (partition !== 0) throw internalErr(`${this.name} has one partition, but partition ${partition} was requested`);
    const { partitions } = this.table, filter = conjoin(this.filters);
    this.table.changing();
    let n = 0;
    for (const [i, p] of partitions.entries()) {
      const out: RecordBatch[] = [];
      for (const b of p) {
        if (b.numRows === 0) continue;
        await ctx.breathe();
        const rows = filter === null ? null : matching(filter, b), count = rows?.length ?? b.numRows;
        n += count;
        const c = count === 0 ? b : this.change(b, count === b.numRows ? null : rows);
        if (c !== null) out.push(c);
      }
      partitions[i] = out;
    }
    yield countBatch(n);
  }
}
/** Rows for which the filter is true; null means all. */
function matching(filter: PhysicalExpr, b: RecordBatch): Int32Array | null {
  const m = filter.evaluate(b);
  if (m.type.kind !== 'Boolean') throw internalErr('Filter did not evaluate to boolean');
  return m instanceof Scalar ? (m.value === true ? null : new Int32Array(0)) : maskToIndices(m);
}
/** Removes the rows for which all filters are true. */
export class MemDeleteExec extends ChangeExec {
  readonly name = 'MemDeleteExec';
  display(_format: DisplayFormat): string { return `MemDeleteExec${this.filters.length === 0 ? '' : `: predicate=[${this.filters.join(', ')}]`}`; }
  protected change(b: RecordBatch, rows: Int32Array | null): RecordBatch | null {
    if (rows === null) return null;
    const kept = new Int32Array(b.numRows - rows.length);
    let k = 0;
    for (let i = 0, r = 0; i < b.numRows; i++) if (rows[r] === i) r++; else kept[k++] = i;
    return b.take(kept);
  }
}
/** Gives columns new values in the rows for which all filters are true. */
export class MemUpdateExec extends ChangeExec {
  readonly name = 'MemUpdateExec';
  /** New value of each column of the table, or null where it stays. */
  readonly values: readonly (PhysicalExpr | null)[];
  constructor(table: ChangeableRows, values: readonly (PhysicalExpr | null)[], filters: readonly PhysicalExpr[]) { super(table, filters); this.values = values; }
  private get tableSchema(): Schema { return this.table.schema; }
  display(_format: DisplayFormat): string {
    const set = this.tableSchema.fields.flatMap((f, i) => (this.values[i] === null ? [] : [`${f.name}=${this.values[i]}`]));
    return `MemUpdateExec: set=[${set.join(', ')}]${this.filters.length === 0 ? '' : `, predicate=[${this.filters.join(', ')}]`}`;
  }
  protected change(b: RecordBatch, rows: Int32Array | null): RecordBatch {
    let merged: Int32Array | null = null;
    if (rows !== null) { merged = Int32Array.from({ length: b.numRows }, (_, i) => i); for (let k = 0; k < rows.length; k++) merged[rows[k]!] = b.numRows + k; }
    const columns = b.columns.map((old, i): Vector => {
      const e = this.values[i]!, f = this.tableSchema.fields[i]!;
      if (e === null) return old;
      const fresh = e.column(rows === null ? b : pickRows(b, rows, e.columns)), all = merged === null ? fresh : concat([old, fresh], f.type).take(merged);
      if (!f.nullable && all.nullCount > 0) throw arrowErr(`Invalid argument error: Column '${f.name}' is declared as non-nullable but contains null values`);
      return all;
    });
    return new RecordBatch(this.tableSchema, columns, b.numRows);
  }
}
