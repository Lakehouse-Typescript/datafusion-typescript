import type { RecordBatch } from '../arrow/batch.ts';
import { notImpl } from '../util/errors.ts';
import type { TaskContext } from '../physical/plan.ts';
import type { AsOfJoinExec } from './join-asof.ts';

export async function* runAsOfJoin(plan: AsOfJoinExec, _partition: number, _ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> { throw notImpl(plan.name); }
