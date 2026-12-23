// Ported from Apache DataFusion's core/physical_planner.rs and physical-expr/aggregate.rs (Apache-2.0).
/* Plans GROUP BY: grouping sets, aggregate calls and the two steps they run in. */
import { type Schema, metaEquals, typeEquals, typeToString } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import { AggregateExec, PhysicalGroupBy } from '../exec/aggregate.ts';
import { AsyncFuncExec, extractAsync } from '../exec/async.ts';
import { type AggregateExpr, type Expr, type GroupingSetExpr, exprKey } from '../logical/expr.ts';
import type { Aggregate } from '../logical/plan.ts';
import type { DFSchema } from '../logical/schema.ts';
import { sqlDisplay } from '../logical/sql-display.ts';
import type { Config } from '../session/config.ts';
import { internalErr } from '../util/errors.ts';
import { AggregateFunctionExpr } from './aggregate.ts';
import { type ExprContext, planExpr, planExprs, planSortKey } from './expr-planner.ts';
import { type AsyncCall, Literal, type PhysicalExpr } from './expr.ts';
import type { ExecutionPlan } from './plan.ts';
import { type ProjectionExpr } from './projection.ts';

/** Name of the column an expression gives in a physical plan. */
export const physicalName = (e: Expr): string => (e.kind === 'column' || e.kind === 'alias' ? e.name : e.outName);

function planGroups(group: readonly Expr[], s: DFSchema, input: Schema, ctx: ExprContext): PhysicalGroupBy {
  const pair = (e: Expr): ProjectionExpr => ({ expr: planExpr(e, s, ctx), name: physicalName(e) }), first = group[0];
  if (group.length !== 1 || first!.kind !== 'groupingSet') return PhysicalGroupBy.of(group.map(pair));
  const { type, sets } = first as GroupingSetExpr, unique = new Map<string, Expr>();
  for (const e of sets.flat()) { const k = exprKey(e); if (type !== 'GROUPING SETS') unique.set(`${unique.size}`, e); else if (!unique.has(k)) unique.set(k, e); }
  const exprs = [...unique.values()].map(pair), n = exprs.length, nulls = exprs.map(({ expr, name }) => ({ expr: new Literal(Scalar.null(expr.typeOf(input))), name }));
  const keys = [...unique.keys()], masks = type === 'GROUPING SETS' ? sets.map((set) => { const has = new Set(set.map(exprKey)); return keys.map((k) => !has.has(k)); })
    : type === 'ROLLUP' ? Array.from({ length: n + 1 }, (_, total) => keys.map((_k, i) => i >= total)) : cube(n);
  return new PhysicalGroupBy(exprs, nulls, masks, true);
}
/** All ways to leave out columns, those that leave out fewer first. */
function cube(n: number): boolean[][] {
  const out: boolean[][] = [], pick = (left: number, from: number, mask: boolean[]): void => {
    if (left === 0) { out.push(mask); return; }
    for (let i = from; i <= n - left; i++) pick(left - 1, i + 1, mask.map((b, j) => b || j === i));
  };
  for (let nulls = 0; nulls <= n; nulls++) pick(nulls, 0, Array.from({ length: n }, () => false));
  return out;
}

export interface PlannedAggregate { readonly call: AggregateFunctionExpr; readonly filter: PhysicalExpr | null }
/** `input` holds the arguments. */
export function planAggregate(e: Expr, s: DFSchema, input: Schema, ctx: ExprContext): PlannedAggregate {
  const outer = e.kind === 'alias' ? e : null;
  while (e.kind === 'alias') e = e.expr;
  if (e.kind !== 'aggregate') throw internalErr(`Invalid aggregate expression '${e}'`);
  const a: AggregateExpr = e, name = outer?.name ?? a.outName, text = sqlDisplay(a), plain = outer !== null && (text === '' || text === name);
  const call = new AggregateFunctionExpr(a.func, planExprs(a.args, s, ctx), {
    name, display: plain ? name : text, alias: outer === null || plain ? null : name, schema: input, orderBy: a.orderBy.map((k) => planSortKey(k, s, ctx)),
    distinct: a.distinct, ignoreNulls: a.nullTreatment === 'IGNORE NULLS', metadata: outer?.metadata ?? null,
  });
  return { call, filter: a.filter === null ? null : planExpr(a.filter, s, ctx) };
}

const metaText = (m: Readonly<Record<string, string>>): string => `{${Object.entries(m).map(([k, v]) => `${JSON.stringify(k)}: ${JSON.stringify(v)}`).join(', ')}}`;
function checkInput(physical: Schema, logical: Schema): void {
  const a = physical.fields, b = logical.fields, d: string[] = [];
  if (!metaEquals(physical.metadata, logical.metadata)) d.push(`schema metadata differs: (physical) ${metaText(physical.metadata)} vs (logical) ${metaText(logical.metadata)}`);
  if (a.length !== b.length) d.push(`Different number of fields: (physical) ${a.length} vs (logical) ${b.length}`);
  for (let i = 0; i < Math.min(a.length, b.length); i++) {
    const p = a[i]!, l = b[i]!, at = `at index ${i} [${p.name}]: (physical)`;
    if (p.name !== l.name) d.push(`field name at index ${i}: (physical) ${p.name} vs (logical) ${l.name}`);
    if (!typeEquals(p.type, l.type)) d.push(`field data type ${at} ${typeToString(p.type)} vs (logical) ${typeToString(l.type)}`);
    if (p.nullable && !l.nullable) d.push(`field nullability ${at} ${p.nullable} vs (logical) ${l.nullable}`);
    if (!metaEquals(p.metadata, l.metadata)) d.push(`field metadata ${at} ${metaText(p.metadata)} vs (logical) ${metaText(l.metadata)}`);
  }
  if (d.length > 0) throw internalErr(`Physical input schema should be the same as the one converted from logical input schema. Differences: ${d.map((x) => `\n\t- ${x}`).join('')}`);
}

/** Aggregates each partition first, then combines the results. */
export function planGroupBy(node: Aggregate, input: ExecutionPlan, config: Config, ctx: ExprContext): ExecutionPlan {
  const s = node.input.schema, rows = input.schema;
  if (!config.bool('execution.skip_physical_aggregate_schema_check')) checkInput(rows, s.toArrow());
  const groups = planGroups(node.group, s, rows, ctx), planned = node.aggs.map((e) => planAggregate(e, s, rows, ctx)), filters = planned.map((p) => p.filter);
  let calls: readonly AsyncCall[] = [];
  const aggregates = planned.map(({ call }) => {
    const later = extractAsync(call.args, input, calls);
    if (later === null) return call;
    calls = later.calls;
    const next = call.withInputs(later.exprs, call.orderBy.map((k) => k.expr));
    if (next === null) throw internalErr('Failed to plan async expression');
    return next;
  });
  const partial = new AggregateExec('Partial', groups, aggregates, filters, calls.length === 0 ? input : new AsyncFuncExec(calls, input), rows);
  const split = groups.exprs.length > 0 && config.num('execution.target_partitions') > 1 && config.bool('optimizer.repartition_aggregations');
  return new AggregateExec(split ? 'FinalPartitioned' : 'Final', partial.groupBy.asFinal(), aggregates, filters, partial, rows);
}
