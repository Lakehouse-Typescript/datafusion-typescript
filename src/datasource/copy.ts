import type { CopyTo } from '../logical/plan.ts';
import type { ExecutionPlan, SessionState } from '../physical/plan.ts';
import { notImpl } from '../util/errors.ts';
export async function planCopy(node: CopyTo, _input: ExecutionPlan, _state: SessionState): Promise<ExecutionPlan> { throw notImpl(`COPY TO ${node.url}`); }
