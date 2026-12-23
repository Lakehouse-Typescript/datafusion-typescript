// Ported from Apache DataFusion's core/physical_planner.rs (Apache-2.0).
/* Plans window functions. */
import type { Schema } from '../arrow/datatype.ts';
import { cmpScalar } from '../arrow/scalar.ts';
import type { Scalar } from '../arrow/vector.ts';
import { AggregateWindow, FunctionWindow, type Over, type WindowCallExpr } from '../exec/window-expr.ts';
import { BoundedWindowAggExec, WindowAggExec } from '../exec/window.ts';
import { type Expr, type WindowFrame, boundText } from '../logical/expr.ts';
import type { Window } from '../logical/plan.ts';
import type { DFSchema } from '../logical/schema.ts';
import type { Config } from '../session/config.ts';
import { internalErr, planErr } from '../util/errors.ts';
import { AggregateFunctionExpr } from './aggregate.ts';
import { type ExprContext, planExpr, planExprs, planSortKey } from './expr-planner.ts';
import type { ExecutionPlan } from './plan.ts';

/** Whether the frame does not end before it starts. */
function isValid({ start, end }: WindowFrame): boolean {
  if (start.kind === 'current') return end.kind !== 'preceding';
  if (end.kind === 'current') return start.kind !== 'following';
  if (start.kind !== end.kind) return start.kind === 'preceding';
  const [far, near] = start.kind === 'preceding' ? [start.value, end.value] : [end.value, start.value], ordered = (a: Scalar, b: Scalar): boolean => (cmpScalar(a, b) ?? -1) >= 0;
  return !near.isNull && (far.isNull || ordered(far, near));
}
/** `s` holds the input's columns first, then the results. */
export function planWindowCall(e: Expr, s: DFSchema, schema: Schema, ctx: ExprContext): WindowCallExpr {
  const name = e.kind === 'alias' ? e.name : e.outName;
  while (e.kind === 'alias') e = e.expr;
  if (e.kind !== 'window') throw planErr(`Invalid window expression '${e}'`);
  const { func, frame, distinct } = e, args = planExprs(e.args, s, ctx), ignoreNulls = e.nullTreatment === 'IGNORE NULLS';
  const over: Over = { partitionBy: planExprs(e.partitionBy, s, ctx), orderBy: e.orderBy.map((k) => planSortKey(k, s, ctx)), frame };
  if (!isValid(frame)) throw planErr(`Invalid window frame: start bound (${boundText(frame.start)}) cannot be larger than end bound (${boundText(frame.end)})`);
  const filter = e.filter === null ? null : planExpr(e.filter, s, ctx);
  if ('window' in func) return new FunctionWindow(func.window, args, args.map((a) => a.field(schema)), name, over, ignoreNulls);
  return new AggregateWindow(new AggregateFunctionExpr(func.aggregate, args, { name, schema, distinct, ignoreNulls }), over, filter);
}
/** `input` is the plan of the node's input. */
export function planWindow(node: Window, input: ExecutionPlan, config: Config, ctx: ExprContext): ExecutionPlan {
  if (node.exprs.length === 0) throw internalErr('Assertion failed: !window_expr.is_empty(): Impossibly got empty window expression');
  const schema = node.schema.toArrow(), calls = node.exprs.map((e) => planWindowCall(e, node.schema, schema, ctx));
  const canRepartition = config.num('execution.target_partitions') > 1 && config.bool('optimizer.repartition_windows');
  return calls.every((c) => c.bounded) ? new BoundedWindowAggExec(calls, input, 'Sorted', canRepartition) : new WindowAggExec(calls, input, canRepartition);
}
