// Ported from Apache DataFusion's physical-optimizer/aggregate_statistics.rs (Apache-2.0).
/* Answers aggregates over all rows from statistics, without reading any. */
import type { Scalar } from '../../arrow/vector.ts';
import { AggregateExec, readsState } from '../../exec/aggregate.ts';
import { PlaceholderRowExec } from '../../exec/basic.ts';
import { ProjectionExec } from '../../exec/project.ts';
import { Literal } from '../expr.ts';
import type { ExecutionPlan } from '../plan.ts';
import type { StatisticsOf } from '../statistics.ts';
import type { PhysicalRule } from './rule.ts';

const coversAll = (p: ExecutionPlan): p is AggregateExec => p instanceof AggregateExec && !readsState(p.mode) && p.groupBy.exprs.length === 0 && p.filters.every((f) => f === null);
/** The step that reads the rows which `p` is the result of, if they are all rows of its input. */
function firstStep(p: ExecutionPlan): AggregateExec | null {
  if (!(p instanceof AggregateExec) || p.mode === 'Partial') return null;
  if (!readsState(p.mode)) return coversAll(p) ? p : null;
  if (p.groupBy.exprs.length > 0) return null;
  for (let c = p.input; ; c = c.children[0]!) { if (coversAll(c)) return c; if (c.children.length !== 1) return null; }
}
function answer(p: ExecutionPlan, of: StatisticsOf): ExecutionPlan {
  const first = firstStep(p);
  if (first !== null) {
    const known = of(first.input), values: Scalar[] = [];
    for (const a of first.aggregates) { const v = a.valueFrom(known); if (v === null) break; values.push(v); }
    if (values.length === first.aggregates.length) return new ProjectionExec(first.aggregates.map((a, i) => ({ expr: new Literal(values[i]!, a.field.metadata), name: a.name })), new PlaceholderRowExec(p.schema));
  }
  return p.rebuild(p.children.map((c) => answer(c, of)));
}
export const aggregateStatistics: PhysicalRule = { name: 'aggregate_statistics', optimize: (plan, { statistics }) => answer(plan, statistics) };
