// Ported from Apache DataFusion's physical-optimizer/window_topn.rs (Apache-2.0).
/* Keeps only the first rows of each partition where a filter on their rank drops the others anyway. */
import { isInteger } from '../../arrow/datatype.ts';
import type { Scalar } from '../../arrow/vector.ts';
import { FilterExec } from '../../exec/filter.ts';
import { RepartitionExec } from '../../exec/partition.ts';
import { PartitionedTopKExec, type RankingFunction } from '../../exec/partitioned-topk.ts';
import { ProjectionExec } from '../../exec/project.ts';
import { FunctionWindow, type WindowCallExpr } from '../../exec/window-expr.ts';
import { BoundedWindowAggExec } from '../../exec/window.ts';
import { windowFunctions } from '../../functions/window.ts';
import { ordering } from '../equivalence.ts';
import { type PhysicalExpr, PhysicalSortKey } from '../expr.ts';
import { type ExecutionPlan, transformDown } from '../plan.ts';
import type { PhysicalRule } from './rule.ts';

const rankings = new Map(windowFunctions.filter((f) => ['row_number', 'rank', 'dense_rank'].includes(f.name)).map((f) => [f, f.name as RankingFunction]));
const rankingOf = (c: WindowCallExpr): RankingFunction | null => (c instanceof FunctionWindow ? rankings.get(c.func) ?? null : null);

function positive(s: Scalar): number | null {
  if (s.isNull || !isInteger(s.type)) return null;
  const n = Number(s.value);
  return n > 0 ? n : null;
}
/** Reads `column <= n` and what means the same: the column, and how many rows pass. */
function limitIn(e: PhysicalExpr): { readonly column: number; readonly rows: number } | null {
  if (e.kind !== 'binary') return null;
  const { left: l, right: r, op } = e;
  const [column, value, through, below] = l.kind === 'column' && r.kind === 'literal' ? [l, r, '<=', '<'] : l.kind === 'literal' && r.kind === 'column' ? [r, l, '>=', '>'] : [];
  const n = value === undefined ? null : positive(value.value);
  return n === null || (op !== through && op !== below) ? null : { column: column!.index, rows: op === through ? n : n - 1 };
}
function limitWindow(p: ExecutionPlan): ExecutionPlan {
  if (!(p instanceof FilterExec) || p.projection !== null || p.fetch !== null) return p;
  const limit = limitIn(p.predicate), between: ExecutionPlan[] = [];
  if (limit === null || limit.rows === 0) return p;
  let below = p.input, { column } = limit;
  while (!(below instanceof BoundedWindowAggExec)) {
    if (below instanceof ProjectionExec) { const e = below.exprs[column]?.expr; if (e?.kind !== 'column') return p; column = e.index; }
    else if (!(below instanceof RepartitionExec)) return p;
    between.push(below);
    below = below.children[0]!;
  }
  const { calls, input } = below, call = calls[column - input.schema.fields.length], func = call === undefined ? null : rankingOf(call);
  if (call === undefined || func === null) return p;
  const { partitionBy, orderBy } = call, same = (c: WindowCallExpr): boolean => c.partitionBy.length === partitionBy.length && c.partitionBy.every((e, i) => e.equals(partitionBy[i]!)) && c.orderBy.length === orderBy.length && c.orderBy.every((k, i) => k.equals(orderBy[i]!));
  if (partitionBy.length === 0 || !calls.every((c) => rankingOf(c) !== null && same(c))) return p;
  const keys = ordering([...partitionBy.map((e) => new PhysicalSortKey(e, false, true)), ...orderBy])!;
  if (keys.length <= partitionBy.length) return p;
  const top = new PartitionedTopKExec(input, keys, partitionBy.length, limit.rows, func, calls.length === 1 ? call.field : null);
  return between.reduceRight((plan: ExecutionPlan, b) => b.withChildren([plan]), calls.length === 1 ? top : below.withChildren([top]));
}
export const windowTopN: PhysicalRule = { name: 'WindowTopN', optimize: (plan, { config }) => (config.bool('optimizer.enable_window_topn') ? transformDown(plan, limitWindow) : plan) };
