// Ported from Apache DataFusion's decorrelate_lateral_join.rs (Apache-2.0).
import { Scalar } from '../arrow/vector.ts';
import { alias as aliased, columnsIn, filter, joinOn, project } from '../logical/builder.ts';
import { AliasExpr, CaseExpr, ColumnExpr, type Expr, LiteralExpr, UnaryExpr, andAll, columnsOf, mapUp } from '../logical/expr.ts';
import { type Join, type LogicalPlan, planSome } from '../logical/plan.ts';
import type { DFSchema, TableRef } from '../logical/schema.ts';
import { type EmptyValues, PullUp, UNMATCHED, mentionsOuter } from './decorrelate.ts';
import { type OptimizeContext, type OptimizerRule, done } from './rule.ts';
import { isColumnOrNull, offers, stripOuterRefs } from './utils.ts';

/** The query of a LATERAL item and the name it was given. */
function lateralQuery(p: LogicalPlan): { query: LogicalPlan; name: TableRef | null } | null {
  if (p.kind === 'subquery') return { query: p.query.plan, name: null };
  return p.kind === 'subqueryAlias' && p.input.kind === 'subquery' ? { query: p.input.query.plan, name: p.alias } : null;
}
const under = (e: Expr, s: DFSchema, name: TableRef): Expr => mapUp(e, (x) => (x.kind === 'column' && offers(s, x) ? new ColumnExpr(name, x.name) : x));
/** Rewrites the columns of a join's right side and passes the left ones on. */
const mapRight = (p: LogicalPlan, from: number, f: (c: ColumnExpr, i: number) => Expr): LogicalPlan => project(p, columnsIn(p.schema).map((c, i) => (i < from ? c : f(c, i))));

/** Turns a lateral join into a plain one, or returns null when its query cannot be taken apart. */
function flatten(j: Join, ctx: OptimizeContext): LogicalPlan | null {
  if (j.type !== 'Inner' && j.type !== 'Left') return null;
  const item = lateralQuery(j.right);
  if (item === null || !planSome(item.query, mentionsOuter)) return null;
  const { name } = item, up = new PullUp(ctx, { trackEmpty: true }), inner = up.run(item.query);
  if (!up.possible || up.having !== null) return null;
  const right = name === null ? inner : aliased(inner, name), rename = (e: Expr | null): Expr | null => (e === null || name === null ? e : under(e, inner.schema, name));
  const raw = rename(andAll(up.joinFilters)), correlation = raw === null ? null : stripOuterRefs(raw), on = rename(j.filter);
  const outer = j.type === 'Left', scalar = up.scalarAggregate;
  if (outer && correlation !== null && columnsOf(correlation).some((c) => !offers(j.left.schema, c) && !offers(right.schema, c))) return null;
  // An aggregate without keys gives a row for every outer row, so ON must not decide which of its rows are joined.
  const condition = outer && !scalar ? andAll([correlation, on].filter((e) => e !== null)) : correlation;
  const width = j.left.schema.length, joined: LogicalPlan = joinOn(j.left, right, outer || scalar ? 'Left' : 'Inner', condition);
  const p = withEmptyValues(joined, width, up.emptyValues(inner), name, ctx);
  if (on === null || (outer && !scalar)) return p;
  return outer ? mapRight(p, width, (c, i) => new AliasExpr(new CaseExpr(null, [[new UnaryExpr('isNotTrue', on), new LiteralExpr(Scalar.null(p.schema.field(i).type))]], c), c.name, c.relation)) : filter(p, on);
}
/** Gives columns of aggregates such as `count` their value for outer rows without a match. */
function withEmptyValues(p: LogicalPlan, width: number, values: EmptyValues | null, name: TableRef | null, ctx: OptimizeContext): LogicalPlan {
  if (values === null) return p;
  return mapRight(p, width, (c) => {
    const v = values.get(c.name);
    return v === undefined || isColumnOrNull(v, ctx) ? c : new AliasExpr(new CaseExpr(null, [[new ColumnExpr(name, UNMATCHED).isNull(), v]], c), c.name, c.relation);
  });
}
/** Turns LATERAL subqueries that depend on the left side into joins on the conditions they contain. */
export const decorrelateLateralJoin: OptimizerRule = {
  name: 'decorrelate_lateral_join', order: 'topDown',
  rewrite(p, ctx) { const q = p.kind === 'join' ? flatten(p, ctx) : null; return q === null ? p : done(q); },
};
