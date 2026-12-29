// Ported from Apache DataFusion's replace_distinct_aggregate.rs, eliminate_aggregate_distinct.rs and single_distinct_to_groupby.rs (Apache-2.0).
import { isInteger, typeEquals } from '../arrow/datatype.ts';
import type { AggregateFunction } from '../functions/types.ts';
import { aggregate, columnAt, expandWildcard, keepName, project, sort } from '../logical/builder.ts';
import { validAcrossNulls } from '../logical/deps.ts';
import { AggregateExpr, AliasExpr, CaseExpr, ColumnExpr, type Expr, UnaryExpr, exprKey, literal, mapUp, walk } from '../logical/expr.ts';
import { Aggregate, type Distinct, type DistinctOn, Limit, type LogicalPlan, mapPlanExprs } from '../logical/plan.ts';
import { typeOf } from '../logical/types.ts';
import type { OptimizeContext, OptimizerRule } from './rule.ts';

/** DISTINCT groups by every column. It is dropped when a key already keeps rows apart. */
function groupByAll({ input }: Distinct): LogicalPlan {
  const group = expandWildcard(input), s = input.schema;
  if (group.length === 0) return new Limit(input, null, literal(1));
  const unique = s.deps.some((d) => d.single && validAcrossNulls(d, s) && d.source.length >= s.length && s.fields.every((_, i) => d.source[i] === i));
  return unique ? input : new Aggregate(input, group, []);
}
/** DISTINCT ON takes the first value of each output column per group. */
function firstOfEach(p: DistinctOn, ctx: OptimizeContext): LogicalPlan {
  const first = ctx.functions.aggregate.get('first_value')!, n = p.on.length;
  let q: LogicalPlan = aggregate(p.input, p.on, p.select.map((e) => new AggregateExpr(first, [e], false, null, p.keys ?? [])));
  if (p.keys !== null) q = sort(q, p.keys.slice(0, n));
  return project(q, p.schema.fields.map((f, i) => new AliasExpr(columnAt(q.schema, n + i), f.field.name, f.qualifier)));
}
export const replaceDistinctAggregate: OptimizerRule = {
  name: 'replace_distinct_aggregate',
  order: 'bottomUp',
  rewrite: (p, ctx) => (p.kind === 'distinct' ? groupByAll(p) : p.kind === 'distinctOn' ? firstOfEach(p, ctx) : p),
};

/** Whether there are DISTINCT calls and all of them give the same without it. */
function distinctIsIdle(aggs: readonly Expr[]): boolean {
  let found = false, idle = true;
  for (const a of aggs) walk(a, (e) => { if (e.kind === 'aggregate' && e.distinct) { found = true; idle &&= e.func.ignoresDistinct === true; } return idle; });
  return found && idle;
}
/** `max(DISTINCT x)` is `max(x)`. A mix with calls that need DISTINCT stays, as it may still become a GROUP BY. */
export const eliminateAggregateDistinct: OptimizerRule = {
  name: 'eliminate_aggregate_distinct',
  order: 'bottomUp',
  rewrite: (p) => (p.kind !== 'aggregate' || !distinctIsIdle(p.aggs) ? p
    : mapPlanExprs(p, (e) => keepName(e, mapUp(e, (x) => (x.kind === 'aggregate' && x.distinct && x.func.ignoresDistinct === true ? x.with({ distinct: false }) : x))))),
};

interface Rollup { readonly count: AggregateFunction | undefined; readonly sum: AggregateFunction | undefined }
const KEY = 'alias1', COMBINES = new Set(['min', 'max']);
/** Whether distinct counts of this argument would otherwise keep one hash set per group. */
const slowDistinct = (e: AggregateExpr, p: Aggregate, count: AggregateFunction | undefined): boolean =>
  e.func === count && !(e.args.length === 1 && isInteger(typeOf(e.args[0]!, p.input.schema)));
/** The calls of an aggregate whose DISTINCT ones all share one argument, if the others can be computed in two steps. */
function singleDistinct(p: Aggregate, { count, sum }: Rollup): readonly AggregateExpr[] | null {
  const keys = new Set<string>(), calls: AggregateExpr[] = [];
  let counts = false;
  for (const e of p.aggs) {
    if (e.kind !== 'aggregate' || e.filter !== null || e.orderBy.length > 0) return null;
    calls.push(e);
    if (e.distinct) for (const a of e.args) keys.add(exprKey(a));
    else if (sum !== undefined && e.func === count) counts = true;
    else if (e.func.name === 'sum') {
      // A SQL subtotal would round the expansion before the outer sum.
      if (typeOf(e, p.input.schema).kind === 'Float64') return null;
    } else if (!COMBINES.has(e.func.name.toLowerCase())) return null;
  }
  return keys.size !== 1 || (counts && !calls.some((e) => e.distinct && slowDistinct(e, p, count))) ? null : calls;
}
/** Groups by the DISTINCT argument first, so that the outer aggregate sees each of its values once per group. */
function twoSteps(p: Aggregate, calls: readonly AggregateExpr[], { count, sum }: Rollup): LogicalPlan {
  const s = p.schema, n = p.group.length, innerAggs: Expr[] = [], outerAggs: Expr[] = [], results: Expr[] = [];
  const innerGroup = [...p.group.map((e, i): Expr => (e.kind === 'column' ? e : new AliasExpr(e, `group_alias_${i}`))), new AliasExpr(calls.find((e) => e.distinct)!.args[0]!, KEY)];
  const outerGroup = p.group.map((e, i) => (e.kind === 'column' ? e : new ColumnExpr(null, `group_alias_${i}`)));
  for (const e of calls) {
    if (e.distinct) {
      const outer = e.with({ args: e.args.map(() => new ColumnExpr(null, KEY)), distinct: false });
      outerAggs.push(outer); results.push(outer);
      continue;
    }
    const name = `alias${innerAggs.length + 2}`, counted = sum !== undefined && e.func === count;
    innerAggs.push(new AliasExpr(e, name));
    const outer = new AggregateExpr(counted ? sum : e.func, [new ColumnExpr(null, name)]);
    outerAggs.push(outer);
    results.push(counted ? new CaseExpr(null, [[new UnaryExpr('isNotNull', outer), outer]], literal(0)) : outer);
  }
  const q = new Aggregate(new Aggregate(p.input, innerGroup, innerAggs), outerGroup, outerAggs);
  const named = (e: Expr, i: number): Expr => new AliasExpr(e, s.field(i).name, s.fields[i]!.qualifier);
  return project(q, [
    ...outerGroup.map((e, i) => (p.group[i]!.kind === 'column' ? e : named(e, i))),
    ...results.map((e, j) => { const i = n + j, t = s.field(i).type; return named(typeEquals(q.schema.field(i).type, t) ? e : e.cast(t), i); }),
  ]);
}
export const singleDistinctToGroupBy: OptimizerRule = {
  name: 'single_distinct_aggregation_to_group_by',
  order: 'topDown',
  rewrite(p, { functions }) {
    if (p.kind !== 'aggregate' || p.hasSets) return p;
    const rollup = { count: functions.aggregate.get('count'), sum: functions.aggregate.get('sum') }, calls = singleDistinct(p, rollup);
    return calls === null ? p : twoSteps(p, calls, rollup);
  },
};
