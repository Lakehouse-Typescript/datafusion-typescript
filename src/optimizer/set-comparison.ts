// Ported from Apache DataFusion's rewrite_set_comparison.rs (Apache-2.0).
import { Scalar } from '../arrow/vector.ts';
import { columnAt, filter, keepName, namesOutput } from '../logical/builder.ts';
import { BinaryExpr, CaseExpr, ExistsExpr, type Expr, OuterRefExpr, type SetComparisonExpr, SubqueryPlan, UnaryExpr, type UnaryKind, literal, mapUp } from '../logical/expr.ts';
import { mapPlanExprs } from '../logical/plan.ts';
import type { DFSchema } from '../logical/schema.ts';
import { planErr } from '../util/errors.ts';
import { outerRefsOf } from './decorrelate.ts';
import type { OptimizerRule } from './rule.ts';
import { exprSchema } from './utils.ts';

/** `x < ANY (q)` is true if any row says so, else null if any row says null, else false. ALL looks for a false row first. */
function asExists(e: SetComparisonExpr, outer: DFSchema): Expr {
  const q = e.subquery.plan;
  if (q.schema.length === 0) throw planErr('single expression required.');
  const left = mapUp(e.expr, (x) => (x.kind === 'column' ? new OuterRefExpr(outer.fieldOf(x.relation, x.name), x) : x));
  const test = new BinaryExpr(left, e.op, columnAt(q.schema, 0)), any = e.quantifier === 'ANY';
  const rowWhere = (op: UnaryKind): Expr => { const p = filter(q, new UnaryExpr(op, test)); return new ExistsExpr(new SubqueryPlan(p, outerRefsOf(p)), false); };
  return new CaseExpr(null, [[rowWhere(any ? 'isTrue' : 'isFalse'), literal(any)], [rowWhere('isNull'), literal(Scalar.bool(null))]], literal(!any));
}
/** Turns comparisons with ANY and ALL into EXISTS, which the later rules know how to join. */
export const rewriteSetComparison: OptimizerRule = {
  name: 'rewrite_set_comparison',
  order: 'bottomUp',
  rewrite(p) {
    let s: DFSchema | null = null;
    const names = namesOutput(p);
    return mapPlanExprs(p, (e) => {
      const r = mapUp(e, (x) => (x.kind === 'setComparison' ? asExists(x, (s ??= exprSchema(p))) : x));
      return names ? keepName(e, r) : r;
    });
  },
};
