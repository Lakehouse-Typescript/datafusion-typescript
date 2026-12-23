import type { RecordBatch } from '../arrow/batch.ts';
import { notImpl } from '../util/errors.ts';
import type { TaskContext } from '../physical/plan.ts';
import type { SymmetricHashJoinExec } from './join-symmetric.ts';

export async function* runSymmetricJoin(plan: SymmetricHashJoinExec, _partition: number, _ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { throw notImpl(plan.name); }
