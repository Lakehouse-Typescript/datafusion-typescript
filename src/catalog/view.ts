import type { Schema } from '../arrow/datatype.ts';
import type { LogicalPlan } from '../logical/plan.ts';
import type { ExecutionPlan } from '../physical/plan.ts';
import { internalErr } from '../util/errors.ts';
import type { TableProvider } from './provider.ts';

/** A named query. The optimizer replaces scans of it with the query itself. */
export class ViewTable implements TableProvider {
  readonly schema: Schema;
  readonly type = 'view';
  readonly logicalPlan: LogicalPlan;
  readonly definition: string | null;
  constructor(plan: LogicalPlan, definition: string | null = null) { this.logicalPlan = plan; this.schema = plan.schema.toArrow(); this.definition = definition; }
  scan(): Promise<ExecutionPlan> { return Promise.reject(internalErr('A view is planned as its query, not scanned')); }
}
