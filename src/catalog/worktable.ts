import type { Schema } from '../arrow/datatype.ts';
import type { ExecutionPlan } from '../physical/plan.ts';
import { internalErr } from '../util/errors.ts';
import type { TableProvider } from './provider.ts';

/** Stands for the rows of the previous round inside a recursive query. The engine fills it in. */
export class WorkTable implements TableProvider {
  readonly name: string;
  readonly schema: Schema;
  readonly type = 'temporary';
  constructor(name: string, schema: Schema) { this.name = name; this.schema = schema; }
  scan(): Promise<ExecutionPlan> { return Promise.reject(internalErr(`Work table ${this.name} read outside its recursive query`)); }
}
