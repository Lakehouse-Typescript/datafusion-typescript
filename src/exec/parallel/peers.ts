/* What operators see of the other threads that work on the same query. */
import type { RecordBatch } from '../../arrow/batch.ts';
import type { ExecutionPlan } from '../../physical/plan.ts';
import type { ExchangeExec } from './exchange.ts';

/** The threads of a query. Each runs its own partitions of every operator. */
export interface Peers {
  /** Partitions of this operator that run on this thread, or null if all of them do. */
  partitionsOf(plan: ExecutionPlan): readonly number[] | null;
  /**
   * Gives `value` to all threads that run the operator, and returns those of all of them, in the same order everywhere.
   * Every one of them must do this once for each `key`. Large arrays are shared, so nobody may change them afterwards.
   */
  gather<T>(plan: ExecutionPlan, key: string, value: T): Promise<readonly T[]>;
  /** The same, but only the first of the threads gets the values. The others get null at once. */
  collect<T>(plan: ExecutionPlan, key: string, value: T): Promise<readonly T[] | null>;
  /** Resolves when what a part of the plan depends on is there, such as the results of scalar subqueries. */
  enter(scope: number): Promise<void>;
  /** One partition of what an exchange brings to this thread. */
  read(x: ExchangeExec, partition: number): AsyncGenerator<RecordBatch, void, undefined>;
}
