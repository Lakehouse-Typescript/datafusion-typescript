import type { Schema } from '../arrow/datatype.ts';
import type { Constraint } from '../logical/deps.ts';
import type { Expr } from '../logical/expr.ts';
import type { LogicalPlan } from '../logical/plan.ts';
import type { ExecutionPlan, SessionState } from '../physical/plan.ts';

/** How far a table can apply a filter itself: completely, only roughly (rows are checked again), or not at all. */
export type FilterSupport = 'exact' | 'inexact' | 'unsupported';
/** What a scan should read. */
export interface ScanRequest {
  /** Indices of the columns to return, in order; null means all. */
  readonly projection: readonly number[] | null;
  /** Filters the table said it supports. */
  readonly filters: readonly Expr[];
  /** Enough rows; more are allowed. */
  readonly limit: number | null;
  /** Rows to leave out first. Only set for tables with `supportsSkip`, which must then do so exactly. */
  readonly skip?: number;
}
/** A table that queries can read, and perhaps change. Implement `schema` and `scan` to add a data source. */
export interface TableProvider {
  readonly schema: Schema;
  readonly type?: 'base' | 'view' | 'temporary';
  readonly constraints?: readonly Constraint[];
  /** SQL text that made the table, for SHOW CREATE TABLE. */
  readonly definition?: string | null;
  /** The query a view stands for. */
  readonly logicalPlan?: LogicalPlan;
  columnDefault?(column: string): Expr | null;
  supportsFilters?(filters: readonly Expr[]): FilterSupport[];
  /** Set when `scan` can leave out the first rows itself. */
  readonly supportsSkip?: boolean;
  scan(session: SessionState, request: ScanRequest): Promise<ExecutionPlan>;
  insertInto?(session: SessionState, input: ExecutionPlan, op: 'append' | 'overwrite' | 'replace'): Promise<ExecutionPlan>;
  deleteFrom?(session: SessionState, filters: readonly Expr[]): Promise<ExecutionPlan>;
  update?(session: SessionState, assignments: readonly (readonly [string, Expr])[], filters: readonly Expr[]): Promise<ExecutionPlan>;
  truncate?(session: SessionState): Promise<ExecutionPlan>;
}
