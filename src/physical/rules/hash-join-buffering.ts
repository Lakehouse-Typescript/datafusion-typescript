// Ported from Apache DataFusion's physical-optimizer/hash_join_buffering.rs (Apache-2.0).
/* Lets the right input of hash joins read ahead while the left one is still being read. */
import { BufferExec } from '../../exec/buffer.ts';
import { HashJoinExec } from '../../exec/join-hash.ts';
import { transformDown } from '../plan.ts';
import type { PhysicalRule } from './rule.ts';

export const hashJoinBuffering: PhysicalRule = {
  name: 'HashJoinBuffering',
  optimize(plan, { config }) {
    const capacity = config.num('execution.hash_join_buffering_capacity');
    return capacity === 0 ? plan : transformDown(plan, (p) => (p instanceof HashJoinExec && !(p.right instanceof BufferExec) ? p.with({ right: new BufferExec(p.right, capacity) }) : p));
  },
};
