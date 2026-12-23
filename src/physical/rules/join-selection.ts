// Ported from Apache DataFusion's physical-optimizer/join_selection.rs (Apache-2.0).
/* Decides which input of a join is kept in memory and how hash joins are split, from estimated sizes. */
import { CrossJoinExec } from '../../exec/join-cross.ts';
import { HashJoinExec } from '../../exec/join-hash.ts';
import { NestedLoopJoinExec } from '../../exec/join-nested.ts';
import { SymmetricHashJoinExec } from '../../exec/join-symmetric.ts';
import type { Side } from '../../exec/join-utils.ts';
import type { Ordering } from '../equivalence.ts';
import { Column } from '../expr.ts';
import { type ExecutionPlan, transformUp } from '../plan.ts';
import type { PhysicalContext, PhysicalRule } from './rule.ts';

/** Whether the left input, which joins keep in memory, is the larger one. */
function shouldSwap(left: ExecutionPlan, right: ExecutionPlan, { config, statistics }: PhysicalContext): boolean {
  if (!config.bool('optimizer.join_reordering')) return false;
  const l = statistics(left), r = statistics(right);
  if (l.bytes !== null && r.bytes !== null) return l.bytes.value > r.bytes.value;
  return l.rows !== null && r.rows !== null && l.rows.value > r.rows.value;
}
/** Whether a whole input is small enough to be read by every partition. */
function isSmall(p: ExecutionPlan, { config, statistics }: PhysicalContext): boolean {
  try {
    const { bytes, rows } = statistics(p);
    if (bytes !== null) return bytes.value < config.num('optimizer.hash_join_single_partition_threshold');
    return rows !== null && rows.value < config.num('optimizer.hash_join_single_partition_threshold_rows');
  } catch { return false; }
}
const canSwap = (j: HashJoinExec): boolean => !j.nullAware || j.type === 'LeftAnti';
function selectMode(j: HashJoinExec, ctx: PhysicalContext): ExecutionPlan {
  const { left, right, mode, nullAware } = j, swap = canSwap(j) && shouldSwap(left, right, ctx);
  if (mode === 'Partitioned') return swap ? j.swapInputs(mode) : j;
  const l = mode === 'CollectLeft' || isSmall(left, ctx), r = mode === 'CollectLeft' || isSmall(right, ctx);
  if (l) return r && swap ? j.swapInputs('CollectLeft') : mode === 'CollectLeft' ? j : j.with({ mode: 'CollectLeft' });
  if (r && canSwap(j) && ctx.config.bool('optimizer.join_reordering')) return j.swapInputs('CollectLeft');
  const split = nullAware ? 'CollectLeft' : 'Partitioned';
  return swap ? j.swapInputs(split) : j.with({ mode: split });
}
function select(p: ExecutionPlan, ctx: PhysicalContext): ExecutionPlan {
  if (p instanceof HashJoinExec) return p.dynamicFilter === null ? selectMode(p, ctx) : p;
  if (p instanceof CrossJoinExec || p instanceof NestedLoopJoinExec) return shouldSwap(p.left, p.right, ctx) ? p.swapInputs() : p;
  return p;
}

const isStream = (p: ExecutionPlan): boolean => p.isUnbounded && p.properties.emission !== 'final';
/** The order of an input, if the filter reads a column whose values follow it. */
function usefulOrder(j: HashJoinExec, side: Side): Ordering | null {
  const input = j[side];
  const follows = j.filter?.columns.some((c) => c.side === side && input.equivalence.propertiesOf(new Column(input.schema.fields[c.index]!.name, c.index)).order !== 'none') ?? false;
  return follows ? input.ordering : null;
}
/** Changes hash joins that would first read an endless input completely. */
function forStreams(p: ExecutionPlan, { config }: PhysicalContext): ExecutionPlan {
  if (!(p instanceof HashJoinExec)) return p;
  const { left, right, on, filter, type, nullEqualsNull, mode } = p;
  if (isStream(left) && isStream(right)) return new SymmetricHashJoinExec(left, right, on, { filter, type, nullEqualsNull, leftOrder: usefulOrder(p, 'left'), rightOrder: usefulOrder(p, 'right'), mode: config.bool('optimizer.repartition_joins') ? 'Partitioned' : 'SinglePartition' });
  const swaps = p.dynamicFilter === null && left.isUnbounded && !right.isUnbounded && !p.nullAware && (type === 'Inner' || type === 'Left' || type === 'LeftSemi' || type === 'LeftAnti');
  return swaps ? p.swapInputs(mode === 'CollectLeft' ? mode : 'Partitioned') : p;
}
export const joinSelection: PhysicalRule = {
  name: 'join_selection',
  optimize: (plan, ctx) => transformUp(transformUp(plan, (p) => forStreams(p, ctx)), (p) => select(p, ctx)),
};
