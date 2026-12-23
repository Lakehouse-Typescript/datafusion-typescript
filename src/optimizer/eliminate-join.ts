// Ported from Apache DataFusion's eliminate_join.rs (Apache-2.0).
import { type Expr, walk } from '../logical/expr.ts';
import { EmptyRelation, type Join, type JoinType, type LogicalPlan, mapInputs, mapPlanExprs, mapSubqueries, refresh, refreshDeps, samePlan, subqueriesOf, withSchema } from '../logical/plan.ts';
import type { DFSchema } from '../logical/schema.ts';
import type { OptimizerRule } from './rule.ts';
import { ignoresDuplicates, isRepeatable } from './utils.ts';

/** Positions of the columns that something above a node still reads. */
type Live = ReadonlySet<number>;
const NOTHING: Live = new Set();
const everything = (s: DFSchema): Live => new Set(s.fields.keys());
/** Adds the columns expressions read, also through the outer references of their subqueries. */
function reading(es: readonly Expr[], s: DFSchema, more: Live = NOTHING): Live {
  const out = new Set(more);
  const add = (e: Expr): void => walk(e, (x) => {
    const c = x.kind === 'column' ? x : x.kind === 'outerRef' ? x.column : null;
    if (c !== null) { const i = s.matching(c.relation, c.name)[0]; if (i !== undefined) out.add(i); } else if ('subquery' in x) x.subquery.outerRefs.forEach(add);
  });
  es.forEach(add);
  return out;
}

const rewriteAll = (p: LogicalPlan): LogicalPlan => rewrite(p, everything(p.schema), false);
/** Rewrites a tree, given which of its columns are read and whether it may return a different number of copies of each row. */
function rewrite(p: LogicalPlan, live: Live, copiesDoNotMatter: boolean): LogicalPlan {
  let q = p.kind === 'join' ? rewriteJoin(p, live, copiesDoNotMatter) : mapInputs(p, (i) => { const [l, c] = below(p, i, live, copiesDoNotMatter); return rewrite(i, l, c); });
  if (q.kind === 'subqueryAlias') q = refresh(q);
  if (q.kind === 'aggregate') q = refreshDeps(q);
  return subqueriesOf(q).length === 0 ? q : mapPlanExprs(q, (e) => mapSubqueries(e, (s) => s.withPlan(rewriteAll(s.plan))));
}
/** What a node other than a join asks of its input. */
function below(p: LogicalPlan, input: LogicalPlan, live: Live, copies: boolean): [Live, boolean] {
  const s = input.schema, es = p.expressions();
  switch (p.kind) {
    case 'projection': return [reading(es, s), copies && es.every(isRepeatable)];
    case 'filter': return [reading(es, s, live), copies && es.every(isRepeatable)];
    case 'aggregate': return [reading(es, s), p.aggs.every(ignoresDuplicates) && p.group.every(isRepeatable)];
    case 'distinctOn': return [reading(es, s), es.every(isRepeatable)];
    case 'sort': return [reading(es, s, live), copies && p.fetch === null && es.every(isRepeatable)];
    case 'limit': return [live, false];
    case 'subqueryAlias': return [live, copies];
    case 'repartition': return [reading(es, s, live), copies];
    case 'distinct': return [everything(s), true];
    default: return [everything(s), false];
  }
}
const LEFT_ONLY: ReadonlySet<JoinType> = new Set<JoinType>(['LeftSemi', 'LeftAnti', 'LeftMark']), RIGHT_ONLY: ReadonlySet<JoinType> = new Set<JoinType>(['RightSemi', 'RightAnti', 'RightMark']);
/** Whether each row of the other side finds at most one match on this side. */
function matchesOnce(s: DFSchema, keys: readonly Expr[], nullEqualsNull: boolean): boolean {
  const at = new Set<number>();
  for (const k of keys) { const c = k.kind === 'alias' ? k.expr : k; if (c.kind === 'column') { const i = s.matching(c.relation, c.name)[0]; if (i !== undefined) at.add(i); } }
  return s.deps.some((d) => d.single && !(d.nullable && nullEqualsNull) && d.source.every((i) => at.has(i)));
}
function rewriteJoin(j: Join, live: Live, copies: boolean): LogicalPlan {
  const { left, right, on, filter, type } = j, ls = left.schema, rs = right.schema, n = ls.length;
  if (type === 'Inner' && on.length === 0 && filter?.kind === 'literal' && filter.value.type.kind === 'Boolean' && filter.value.value === false) return new EmptyRelation(false, j.schema);
  const seenLeft: Live = LEFT_ONLY.has(type) ? live : RIGHT_ONLY.has(type) ? NOTHING : new Set([...live].filter((i) => i < n));
  const seenRight: Live = RIGHT_ONLY.has(type) ? live : LEFT_ONLY.has(type) ? NOTHING : new Set([...live].filter((i) => i >= n).map((i) => i - n));
  const repeatable = j.expressions().every(isRepeatable), any = copies && repeatable;
  const lk = on.map((p) => p[0]), rk = on.map((p) => p[1]);
  const dropRight = seenRight.size === 0 && (any || matchesOnce(rs, rk, j.nullEqualsNull)), dropLeft = seenLeft.size === 0 && (any || matchesOnce(ls, lk, j.nullEqualsNull));
  if (type === 'Left' && dropRight) return rewrite(left, seenLeft, any);
  if (type === 'Right' && dropLeft) return rewrite(right, seenRight, any);
  const t: JoinType = type !== 'Inner' || on.length === 0 ? type : dropRight ? 'LeftSemi' : dropLeft ? 'RightSemi' : type;
  const onlyLeft = LEFT_ONLY.has(t), onlyRight = RIGHT_ONLY.has(t), extra = filter === null ? [] : [filter];
  // A semi, anti or mark join only asks whether there is a match, so copies on the other side never matter.
  const l = rewrite(left, reading([...lk, ...extra], ls, onlyRight ? NOTHING : seenLeft), t === 'Inner' || onlyLeft ? any : onlyRight && repeatable);
  const r = rewrite(right, reading([...rk, ...extra], rs, onlyLeft ? NOTHING : seenRight), t === 'Inner' || onlyRight ? any : onlyLeft && repeatable);
  if (l === left && r === right && t === type) return j;
  const q = j.with({ left: l, right: r, type: t });
  // The schema stays when an input has only had its own schema brought up to date.
  return samePlan(q, j) ? withSchema(q, j.schema) : q;
}
/** Drops joins that add no rows and no columns that are read, and turns others into semi joins. */
export const eliminateJoin: OptimizerRule = { name: 'eliminate_join', order: null, rewrite: rewriteAll };
