import type { Schema } from '../arrow/datatype.ts';
import { WorkTableExec } from '../exec/recursive.ts';
import type { ExecutionPlan, SessionState } from '../physical/plan.ts';
import type { ScanRequest, TableProvider } from './provider.ts';

/** Stands for the rows of the previous round inside a recursive query. */
export class WorkTable implements TableProvider {
  readonly name: string;
  readonly schema: Schema;
  readonly type = 'temporary';
  constructor(name: string, schema: Schema) { this.name = name; this.schema = schema; }
  async scan(_: SessionState, { projection }: ScanRequest): Promise<ExecutionPlan> { return new WorkTableExec(this.name, this.schema, projection); }
}
