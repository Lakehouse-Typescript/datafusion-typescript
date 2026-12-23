/* Checks that a plan makes sense before it is optimized or run. */
import { type Expr, type SubqueryPlan, exprEquals, some, walk } from './expr.ts';
import { type JoinType, type LogicalPlan, maxRows, visitPlan } from './plan.ts';
import { tupleValues } from './types.ts';
import { planErr } from '../util/errors.ts';

type SubqueryExpr = Extract<Expr, { readonly subquery: SubqueryPlan }>;
const hasOuter = (e: Expr): boolean => some(e, (x) => x.kind === 'outerRef');
/** Rejects duplicate column names and subqueries in places, or of kinds, that cannot run. */
export function checkExecutable(p: LogicalPlan): void {
  p.schema.checkNames();
  checkSubqueries(p);
}
function checkSubqueries(p: LogicalPlan): void {
  visitPlan(p, (node) => { for (const e of node.expressions()) walk(e, (x) => { if ('subquery' in x) checkSubquery(node, x); }); });
}
/** Whether `inner`, used by `e` in `outer`, is allowed there. */
export function checkSubquery(outer: LogicalPlan, e: SubqueryExpr): void {
  const inner = e.subquery.plan, n = inner.schema.length, names = (): string => inner.schema.qualifiedNames().join(', ');
  checkSubqueries(inner);
  const merge = outer.kind === 'dml' && outer.op.k === 'merge';
  if (e.kind === 'scalarSubquery') {
    if (n > 1) throw planErr(`Scalar subquery should only return one column, but found ${n}: ${names()}`);
    if (e.subquery.outerRefs.length === 0) { checkOuterRefs(inner); return; }
    const top = strip(inner), agg = top.kind === 'aggregate' ? top : top.kind === 'filter' && top.input.kind === 'aggregate' ? top.input : null;
    if (agg !== null) checkAggregate(inner, agg);
    else if ((maxRows(inner) ?? 2) > 1) throw planErr('Correlated scalar subquery must be aggregated to return at most one row');
    if (outer.kind === 'aggregate') {
      if (outer.group.some((g) => exprEquals(g, e)) && !outer.aggs.some((a) => exprEquals(a, e))) throw planErr('Correlated scalar subquery in the GROUP BY clause must also be in the aggregate expressions');
    } else if (outer.kind !== 'projection' && outer.kind !== 'filter' && !merge) throw planErr('Correlated scalar subquery can only be used in Projection, Filter, Aggregate and MERGE DML plan nodes');
  } else {
    if (e.kind === 'inSubquery' && tupleValues(e.expr, n) === null && n > 1) throw planErr(`InSubquery should only return one column, but found ${n}: ${names()}`);
    if (e.kind === 'setComparison' && n > 1) throw planErr(`Set comparison subquery should only return one column, but found ${n}: ${names()}`);
    if (!['projection', 'filter', 'tableScan', 'window', 'aggregate', 'join'].includes(outer.kind) && !merge) {
      throw planErr(`In/Exist/SetComparison subquery can only be used in Projection, Filter, TableScan, Window functions, Aggregate and Join plan nodes, but was used in [${outer.label()}]`);
    }
  }
  checkOuterRefs(inner);
}
const strip = (p: LogicalPlan): LogicalPlan => (p.kind === 'projection' || p.kind === 'subqueryAlias' ? strip(p.input) : p);
function checkAggregate(inner: LogicalPlan, agg: Extract<LogicalPlan, { kind: 'aggregate' }>): void {
  if (agg.aggs.length === 0) throw planErr('Correlated scalar subquery must be aggregated to return at most one row');
  if (agg.group.length === 0) return;
  const s = agg.input.schema, allowed = new Set<string>();
  const take = (e: Expr): void => walk(e, (x) => { if (x.kind === 'column' && s.has(x.relation, x.name)) allowed.add(x.toString()); if (x.kind === 'outerRef') return false; return true; });
  visitPlan(inner, (p) => { if (p.kind === 'filter') for (const c of splitAnd(p.predicate)) if (hasOuter(c)) { take(c); walk(c, (x) => { if (x.kind === 'outerRef' && s.has(x.column.relation, x.column.name)) allowed.add(x.column.toString()); }); } });
  for (const g of agg.group) walk(g, (x) => { if (x.kind === 'column' && !allowed.has(x.toString())) throw planErr('A GROUP BY clause in a scalar correlated subquery cannot contain non-correlated columns'); });
}
const splitAnd = (e: Expr): Expr[] => (e.kind === 'binary' && e.op === 'AND' ? [...splitAnd(e.left), ...splitAnd(e.right)] : e.kind === 'alias' ? splitAnd(e.expr) : [e]);

const LEFT: readonly JoinType[] = ['Left', 'LeftSemi', 'LeftAnti', 'LeftMark'], RIGHT: readonly JoinType[] = ['Right', 'RightSemi', 'RightAnti', 'RightMark'];
/** Rejects references to the outer query in places from which they cannot be pulled up. */
function checkOuterRefs(p: LogicalPlan): void {
  switch (p.kind) {
    case 'join':
      if (p.type === 'Inner') break;
      if (LEFT.includes(p.type)) { checkOuterRefs(p.left); noOuterRefs(p.right); return; }
      if (RIGHT.includes(p.type)) { noOuterRefs(p.left); checkOuterRefs(p.right); return; }
      noOuterRefs(p.left); noOuterRefs(p.right);
      return;
    case 'materializedCte': return;
    case 'filter': checkOuterRefs(p.input); return;
    case 'window': checkWindow(p); break;
    case 'aggregate': case 'projection': case 'distinct': case 'distinctOn': case 'sort': case 'union': case 'tableScan': case 'empty': case 'limit': case 'values': case 'subquery': case 'subqueryAlias': case 'unnest': break;
    default: noOuterRefs(p); return;
  }
  for (const i of p.inputs()) checkOuterRefs(i);
}
function noOuterRefs(p: LogicalPlan): void {
  if (p.expressions().some(hasOuter)) throw planErr(`Accessing outer reference columns is not allowed in the plan: ${p.label()}`);
}
function checkWindow(p: Extract<LogicalPlan, { kind: 'window' }>): void {
  if (p.exprs.some((e) => hasOuter(e) && some(e, (x) => x.kind === 'column'))) throw planErr('Window expressions should not contain a mixed of outer references and inner columns');
}
