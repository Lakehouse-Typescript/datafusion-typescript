// Ported from Apache DataFusion's propagate_empty_relation.rs (Apache-2.0).
import { columnAt } from '../logical/builder.ts';
import { AliasExpr, type Expr, literal } from '../logical/expr.ts';
import { EmptyRelation, type Join, type LogicalPlan, Projection, Union } from '../logical/plan.ts';
import type { OptimizerRule } from './rule.ts';

const isEmpty = (p: LogicalPlan): boolean => p.kind === 'empty' && !p.oneRow;
const nothing = (p: LogicalPlan): LogicalPlan => new EmptyRelation(false, p.schema);
/** The rows of one input of an outer join, with nulls for the columns of the other. */
function padded(p: Join, rows: LogicalPlan): LogicalPlan {
  const s = p.schema, n = p.left.schema.length;
  const es = s.fields.map(({ qualifier, field }, i): Expr => ((i < n) === (rows === p.left) ? columnAt(s, i) : new AliasExpr(literal(null).cast(field.type), field.name, qualifier)));
  return new Projection(es, rows, s);
}
function join(p: Join): LogicalPlan {
  const l = isEmpty(p.left), r = isEmpty(p.right);
  if (!l && !r) return p;
  switch (p.type) {
    case 'Inner': case 'LeftSemi': case 'RightSemi': return nothing(p);
    case 'Full': return l && r ? nothing(p) : padded(p, r ? p.left : p.right);
    case 'Left': return l ? nothing(p) : padded(p, p.left);
    case 'Right': return r ? nothing(p) : padded(p, p.right);
    case 'LeftAnti': return l ? nothing(p) : p.left;
    case 'RightAnti': return r ? nothing(p) : p.right;
    default: return p;
  }
}
function union(p: Union): LogicalPlan {
  const plans = p.plans.filter((i) => !isEmpty(i)), [only] = plans, s = p.schema;
  if (plans.length === p.plans.length) return p;
  if (only === undefined) return nothing(p);
  if (plans.length > 1) return new Union(plans, s);
  return only.schema.equals(s) ? only : new Projection(s.fields.map((f, i) => new AliasExpr(columnAt(only.schema, i), f.field.name, f.qualifier)), only);
}
/** Whether an aggregate returns a row even without input. */
const hasTotal = (group: readonly Expr[]): boolean => {
  const g = group[0];
  return g === undefined || (g.kind === 'groupingSet' && (g.type !== 'GROUPING SETS' || g.sets.some((s) => s.length === 0)));
};
/** Replaces nodes that cannot return rows because an input returns none. */
export const propagateEmptyRelation: OptimizerRule = {
  name: 'propagate_empty_relation',
  order: 'bottomUp',
  rewrite(p) {
    switch (p.kind) {
      case 'projection': case 'filter': case 'window': case 'sort': case 'subqueryAlias': case 'repartition': case 'limit': return isEmpty(p.input) ? nothing(p) : p;
      case 'aggregate': return isEmpty(p.input) && !hasTotal(p.group) ? nothing(p) : p;
      case 'join': return join(p);
      case 'union': return union(p);
      default: return p;
    }
  },
};
