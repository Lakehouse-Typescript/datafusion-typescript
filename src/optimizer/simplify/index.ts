/* The rule `simplify_expressions`. */
import { columnizer, keepName, namesOutput } from '../../logical/builder.ts';
import { type AggregateExpr, type Expr, dedupe, mapChildren, unaliasNested, walk } from '../../logical/expr.ts';
import { Aggregate, type LogicalPlan, Projection, mapPlanExprs, refreshDeps } from '../../logical/plan.ts';
import type { OptimizerRule } from '../rule.ts';
import { exprSchema } from '../utils.ts';
import { splitLinearAggregates } from './linear-aggregates.ts';
import { simplifyExpr } from './simplifier.ts';

export { type Guarantees, guarantees } from './guarantees.ts';
export { type SimplifyOptions, simplifyExpr } from './simplifier.ts';

/** Simplifies every expression of a plan. Output columns keep their names. */
export const simplifyExpressions: OptimizerRule = {
  name: 'simplify_expressions', order: 'bottomUp',
  rewrite(p, ctx) {
    if (p.expressions().length === 0) return p;
    // The keys of a join are pairs with a left and a right side, so nothing is swapped there.
    const s = exprSchema(p), options = { canonicalize: p.kind !== 'join' }, named = namesOutput(p);
    const one = (e: Expr): Expr => { const n = simplifyExpr(e, s, ctx, options); return named ? keepName(e, n) : n; };
    const q = mapPlanExprs(p, (e) => (e.kind === 'groupingSet' ? mapChildren(e, one) : one(e)));
    return q.kind === 'aggregate' ? separateAggregates(q) : q;
  },
};

/** Computes aggregates first and what is made from them in a projection above. */
function separateAggregates(p: Aggregate): LogicalPlan {
  const aggs = splitLinearAggregates(p.aggs);
  if (aggs.every((e) => unaliasNested(e).kind === 'aggregate')) return refreshDeps(p);
  const calls: AggregateExpr[] = [];
  for (const e of aggs) walk(e, (x) => { if (x.kind !== 'aggregate') return true; calls.push(x); return false; });
  const inner = new Aggregate(p.input, p.group, dedupe(calls)), keys = p.outputExprs().slice(0, p.keyCount);
  return new Projection([...keys, ...aggs].map(columnizer(inner)), inner);
}
