// Ported from Apache DataFusion's physical-optimizer/topk_aggregation.rs (Apache-2.0).
/* Lets an aggregate below ORDER BY … LIMIT keep only the groups that can be among the first ones. */
import { AggregateExec } from '../../exec/aggregate.ts';
import { ProjectionExec } from '../../exec/project.ts';
import { SortExec } from '../../exec/sort.ts';
import { type ExecutionPlan, transformDown } from '../plan.ts';
import type { PhysicalRule } from './rule.ts';

function limitGroups(sort: ExecutionPlan): ExecutionPlan {
  if (!(sort instanceof SortExec) || sort.fetch === null) return sort;
  const { fetch, ordering } = sort, key = ordering?.length === 1 ? ordering[0]! : null;
  if (key === null || key.expr.kind !== 'column') return sort;
  let column = key.expr.name, open = true;
  const input = transformDown(sort.input, (p) => {
    if (!open) return p;
    if (p instanceof AggregateExec) {
      const limited = p.withTopK(fetch, column, key.descending, key.nullsFirst);
      open = limited !== null;
      return limited ?? p;
    }
    if (p instanceof ProjectionExec) { for (const { expr, name } of p.exprs) if (expr.kind === 'column' && name === column) column = expr.name; } else open = p.cardinality === 'equal' || p.cardinality === 'greaterEqual';
    return p;
  });
  return input === sort.input ? sort : new SortExec(sort.keys, input, { preserve: sort.preserve, fetch });
}
export const topKAggregation: PhysicalRule = { name: 'LimitAggregation', optimize: (plan, { config }) => (config.bool('optimizer.enable_topk_aggregation') ? transformDown(plan, limitGroups) : plan) };
