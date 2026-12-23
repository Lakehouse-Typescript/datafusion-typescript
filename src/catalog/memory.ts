// Ported from Apache DataFusion's catalog/memory/table.rs (Apache-2.0).
import type { RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import { type ChangeableRows, MemDeleteExec, MemUpdateExec } from '../exec/memory-dml.ts';
import { DataSinkExec, MemorySink, checkInsert } from '../exec/sink.ts';
import { DataSourceExec, MemorySource } from '../exec/source.ts';
import type { Constraint } from '../logical/deps.ts';
import type { Expr, SortKey } from '../logical/expr.ts';
import { DFSchema } from '../logical/schema.ts';
import { ordering } from '../physical/equivalence.ts';
import type { PhysicalExpr } from '../physical/expr.ts';
import { planExpr, planSortKey } from '../physical/expr-planner.ts';
import type { ExecutionPlan, SessionState } from '../physical/plan.ts';
import { notImpl, planErr } from '../util/errors.ts';
import type { ScanRequest, TableProvider } from './provider.ts';

/** What a table in memory has besides its rows. */
export interface MemTableOptions {
  readonly constraints?: readonly Constraint[];
  readonly defaults?: Readonly<Record<string, Expr>>;
  readonly definition?: string | null;
  /** Orders in which the rows of each partition are. */
  readonly sortOrder?: readonly (readonly SortKey[])[];
}
/** A table held in memory, in one or more partitions. */
export class MemTable implements TableProvider, ChangeableRows {
  readonly schema: Schema;
  readonly type = 'base';
  readonly constraints: readonly Constraint[];
  readonly definition: string | null;
  /** Batches of each partition. Writers replace the inner arrays. */
  readonly partitions: (readonly RecordBatch[])[];
  private readonly defaults: Readonly<Record<string, Expr>>;
  private sortOrder: readonly (readonly SortKey[])[];
  constructor(schema: Schema, partitions: readonly (readonly RecordBatch[])[], options: MemTableOptions = {}) {
    if (partitions.length === 0) throw planErr('No partitions provided, expected at least one partition');
    for (const p of partitions) for (const b of p) if (b.columns.length !== schema.fields.length) throw planErr('Mismatch between schema and batches');
    this.schema = schema;
    this.partitions = [...partitions];
    this.constraints = options.constraints ?? [];
    this.defaults = options.defaults ?? {};
    this.definition = options.definition ?? null;
    this.sortOrder = options.sortOrder ?? [];
  }
  columnDefault(column: string): Expr | null { return Object.hasOwn(this.defaults, column) ? this.defaults[column]! : null; }
  changing(): void { this.sortOrder = []; }
  private get columns(): DFSchema { return DFSchema.fromSchema(this.schema); }
  private expressions(session: SessionState, es: readonly Expr[]): PhysicalExpr[] { const s = this.columns, ctx = { session: session.functionSession() }; return es.map((e) => planExpr(e, s, ctx)); }
  async scan(session: SessionState, { projection }: ScanRequest): Promise<ExecutionPlan> {
    const source = new MemorySource([...this.partitions], this.schema, { projection, showSizes: session.config.bool('explain.show_sizes') });
    if (this.sortOrder.length === 0) return new DataSourceExec(source);
    const s = this.columns, ctx = { session: session.functionSession() };
    return new DataSourceExec(source.withOrderings(this.sortOrder.flatMap((o) => { const k = ordering(o.map((x) => planSortKey(x, s, ctx))); return k === null ? [] : [k]; })));
  }
  async insertInto(_session: SessionState, input: ExecutionPlan, op: 'append' | 'overwrite' | 'replace'): Promise<ExecutionPlan> {
    this.changing();
    checkInsert(this.schema, input.schema);
    if (op === 'replace') throw notImpl('Replace Into not implemented for MemoryTable yet');
    return new DataSinkExec(input, new MemorySink(this, op === 'overwrite'));
  }
  async deleteFrom(session: SessionState, filters: readonly Expr[]): Promise<ExecutionPlan> { return new MemDeleteExec(this, this.expressions(session, filters)); }
  async update(session: SessionState, assignments: readonly (readonly [string, Expr])[], filters: readonly Expr[]): Promise<ExecutionPlan> {
    const values = this.schema.fields.map((): PhysicalExpr | null => null);
    for (const [name, e] of assignments) {
      const i = this.schema.indexOf(name);
      if (i < 0) throw planErr(`UPDATE failed: column '${name}' does not exist. Available columns: ${this.schema.names().join(', ')}`);
      values[i] = this.expressions(session, [e])[0]!;
    }
    return new MemUpdateExec(this, values, this.expressions(session, filters));
  }
}
