import type { RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import type { Constraint } from '../logical/deps.ts';
import type { Expr } from '../logical/expr.ts';
import type { ExecutionPlan } from '../physical/plan.ts';
import { planErr } from '../util/errors.ts';
import type { TableProvider } from './provider.ts';

export interface MemTableOptions {
  readonly constraints?: readonly Constraint[];
  readonly defaults?: Readonly<Record<string, Expr>>;
  readonly definition?: string | null;
}
/** A table held in memory, in one or more partitions. */
export class MemTable implements TableProvider {
  readonly schema: Schema;
  readonly type = 'base';
  readonly constraints: readonly Constraint[];
  readonly definition: string | null;
  /** Batches of each partition. Writers replace the inner arrays. */
  readonly partitions: (readonly RecordBatch[])[];
  private readonly defaults: Readonly<Record<string, Expr>>;
  constructor(schema: Schema, partitions: readonly (readonly RecordBatch[])[], options: MemTableOptions = {}) {
    for (const p of partitions) for (const b of p) if (b.columns.length !== schema.fields.length) throw planErr('Mismatch between schema and batches');
    this.schema = schema;
    this.partitions = [...partitions];
    this.constraints = options.constraints ?? [];
    this.defaults = options.defaults ?? {};
    this.definition = options.definition ?? null;
  }
  columnDefault(column: string): Expr | null { return Object.hasOwn(this.defaults, column) ? this.defaults[column]! : null; }
  async scan(): Promise<ExecutionPlan> { throw planErr('todo'); }
}
