/* Comparisons of a cast or a function call with a constant, turned into comparisons of the argument itself. */
import { type Operator, isComparisonOp } from '../../arrow/coercion.ts';
import type { Scalar } from '../../arrow/vector.ts';
import type { Preimage, SimplifyInfo } from '../../functions/types.ts';
import { castPreimage, exactPreimage } from '../../logical/cast-preimage.ts';
import { BinaryExpr, type Expr, InListExpr, LiteralExpr, isVolatile } from '../../logical/expr.ts';
import { Interval } from '../../logical/interval.ts';
import { DataFusionError, internalErr } from '../../util/errors.ts';
import { SWAPPED, isLit, isNullLit } from './utils.ts';

/** `f(x) op constant` for a constant that `f` gives exactly for the values of `x` in `[lower, upper)`. */
function compareWithRange(x: Expr, op: Operator, lower: Scalar, upper: Scalar): Expr {
  const lo = new LiteralExpr(lower), hi = new LiteralExpr(upper);
  switch (op) {
    case '<': return x.lt(lo);
    case '>=': return x.gtEq(lo);
    case '>': return x.gtEq(hi);
    case '<=': return x.lt(hi);
    case '=': return x.gtEq(lo).and(x.lt(hi));
    case '!=': return x.lt(lo).or(x.gtEq(hi));
    case 'IS NOT DISTINCT FROM': return x.isNotNull().and(x.gtEq(lo)).and(x.lt(hi));
    case 'IS DISTINCT FROM': return x.lt(lo).or(x.gtEq(hi)).or(x.isNull());
    default: throw internalErr('Expect comparison operators');
  }
}
const usesTwice = (op: Operator): boolean => op === '=' || op === '!=' || op === 'IS DISTINCT FROM' || op === 'IS NOT DISTINCT FROM';

/** `CAST(x AS t) op constant` without the cast, or null. */
function withoutCast(l: Expr, op: Operator, r: Expr, info: SimplifyInfo): Expr | null {
  if (l.kind !== 'cast' || !isLit(r)) return null;
  const from = typeIfKnown(l.expr, info), p = from === null ? null : castPreimage(from, l.type, op, r.value);
  if (p === null) return null;
  if (!(p instanceof Interval)) return new BinaryExpr(l.expr, op, new LiteralExpr(p));
  return usesTwice(op) && isVolatile(l.expr) ? null : compareWithRange(l.expr, op, p.lower, p.upper);
}
function typeIfKnown(e: Expr, info: SimplifyInfo): ReturnType<SimplifyInfo['typeOf']> | null { try { return info.typeOf(e); } catch (x) { if (x instanceof DataFusionError) return null; throw x; } }

const isConstant = (e: Expr): boolean => isLit(e) || (e.kind === 'cast' && isLit(e.expr));
function callPreimage(l: Expr, r: Expr, info: SimplifyInfo): Preimage | null {
  if (l.kind !== 'scalarFn' || l.func.preimage === undefined || !isConstant(r) || (l.func.signature.volatility ?? 'immutable') !== 'immutable' || l.args.some(isVolatile)) return null;
  return l.func.preimage(l.args, r, info);
}

/** A comparison with the cast or call around one side taken off, or null. */
export function unwrapComparison(e: BinaryExpr, info: SimplifyInfo): Expr | null {
  const { left, op, right } = e, swapped = SWAPPED[op];
  if (!isComparisonOp(op) || swapped === undefined) return null;
  const cast = withoutCast(left, op, right, info) ?? withoutCast(right, swapped, left, info);
  if (cast !== null || isNullLit(right)) return cast;
  const p = callPreimage(left, right, info);
  if (p !== null) return compareWithRange(p.arg, op, p.lower, p.upper);
  const q = callPreimage(right, left, info);
  return q === null ? null : compareWithRange(q.arg, swapped, q.lower, q.upper);
}

/** Lists longer than this stay lists. */
export const SHORT_LIST = 3;
/** The same for an IN list, where every item must allow it. */
export function unwrapInList(e: InListExpr, info: SimplifyInfo): Expr | null {
  const { expr, list, negated } = e;
  if (expr.kind === 'cast') {
    const from = typeIfKnown(expr.expr, info);
    if (from === null) return null;
    const items: Expr[] = [];
    for (const x of list) {
      const v = isLit(x) ? exactPreimage(from, expr.type, x.value) : null;
      if (v === null) return null;
      items.push(new LiteralExpr(v));
    }
    return new InListExpr(expr.expr, items, negated);
  }
  if (expr.kind !== 'scalarFn' || list.length > SHORT_LIST || list.some(isNullLit)) return null;
  let all: Expr | null = null;
  for (const x of list) {
    const p = callPreimage(expr, x, info);
    if (p === null) return null;
    const one = compareWithRange(p.arg, negated ? '!=' : '=', p.lower, p.upper);
    all = all === null ? one : negated ? all.and(one) : all.or(one);
  }
  return all;
}
