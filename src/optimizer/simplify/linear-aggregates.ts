/* `sum(x + 1), sum(x + 2)` need only one sum. */
import type { Operator } from '../../arrow/coercion.ts';
import { keepName } from '../../logical/builder.ts';
import { type AggregateExpr, type Expr, type LiteralExpr, exprKey, isVolatile } from '../../logical/expr.ts';

/** The argument of `f(x op constant)` taken apart, when nothing else is special about the call. */
function parts(e: Expr): { readonly agg: AggregateExpr; readonly arg: Expr; readonly op: Operator; readonly constant: LiteralExpr } | null {
  if (e.kind !== 'aggregate' || e.distinct || e.filter !== null || e.orderBy.length > 0 || e.nullTreatment !== null || e.args.length !== 1) return null;
  const a = e.args[0]!;
  if (a.kind !== 'binary' || isVolatile(a)) return null;
  const { left, op, right } = a;
  return left.kind === 'literal' ? { agg: e, arg: right, op, constant: left } : right.kind === 'literal' ? { agg: e, arg: left, op, constant: right } : null;
}
/** Splits calls that share their argument up to a constant. Gives back the same list when there are none. */
export function splitLinearAggregates(aggs: readonly Expr[]): readonly Expr[] {
  const all = aggs.map(parts), count = new Map<string, number>();
  for (const p of all) if (p !== null) { const k = exprKey(p.arg); count.set(k, (count.get(k) ?? 0) + 1); }
  let changed = false;
  const out = aggs.map((e, i) => {
    const p = all[i]!, n = p !== null && count.get(exprKey(p.arg))! > 1 ? (p.agg.func.splitConstant?.(p.agg, p.arg, p.op, p.constant) ?? null) : null;
    if (n === null) return e;
    changed = true;
    return keepName(e, n);
  });
  return changed ? out : aggs;
}
