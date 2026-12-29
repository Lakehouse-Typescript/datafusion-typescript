// Ported from Apache DataFusion's rewrite_set_comparison.rs (Apache-2.0).
import { Scalar } from '../arrow/vector.ts';
import { columnAt, filter, keepName, namesOutput } from '../logical/builder.ts';
import { BinaryExpr, CaseExpr, ExistsExpr, type Expr, OuterRefExpr, ScalarSubqueryExpr, type SetComparisonExpr, SubqueryPlan, UnaryExpr, type UnaryKind, literal, mapUp } from '../logical/expr.ts';
import { mapPlanExprs, withSubquery } from '../logical/plan.ts';
import type { DFSchema } from '../logical/schema.ts';
import { planErr } from '../util/errors.ts';
import { outerRefsOf, singleAggregateValue, withoutKeyCollision } from './decorrelate.ts';
import type { OptimizerRule } from './rule.ts';
import { exprSchema } from './utils.ts';

/** `x < ANY (q)` is true if any row says so, else null if any row says null, else false. ALL looks for a false row first. */
function comparison(e: SetComparisonExpr, outer: DFSchema): Expr {
  const q = e.subquery.plan;
  if (q.schema.length === 0) throw planErr('single expression required.');
  // ANY and ALL compare the same single value. The scalar join restores COUNT's zero and MIN's null for missing keys.
  if (singleAggregateValue(e.subquery)) return new BinaryExpr(e.expr, e.op, new ScalarSubqueryExpr(e.subquery));
  const left = mapUp(e.expr, (x) => (x.kind === 'column' ? new OuterRefExpr(outer.fieldOf(x.relation, x.name), x) : x));
  const test = new BinaryExpr(left, e.op, columnAt(q.schema, 0)), any = e.quantifier === 'ANY';
  const rowWhere = (op: UnaryKind): Expr => { const p = filter(q, new UnaryExpr(op, test)); return new ExistsExpr(new SubqueryPlan(p, outerRefsOf(p)), false); };
  return new CaseExpr(null, [[rowWhere(any ? 'isTrue' : 'isFalse'), literal(any)], [rowWhere('isNull'), literal(Scalar.bool(null))]], literal(!any));
}
/** Turns ANY and ALL into scalar comparisons or EXISTS predicates for later join rules. */
export const rewriteSetComparison: OptimizerRule = {
  name: 'rewrite_set_comparison',
  order: 'bottomUp',
  rewrite(p) {
    let s: DFSchema | null = null;
    const names = namesOutput(p);
    return mapPlanExprs(p, (e) => {
      const r = mapUp(e, (x) => {
        if (x.kind === 'setComparison' || x.kind === 'inSubquery' || x.kind === 'scalarSubquery') {
          const q = withoutKeyCollision(x.subquery);
          if (q !== x.subquery) x = withSubquery(x, q);
        }
        return x.kind === 'setComparison' ? comparison(x, (s ??= exprSchema(p))) : x;
      });
      return names ? keepName(e, r) : r;
    });
  },
};
