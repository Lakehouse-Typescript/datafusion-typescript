/* Uses what is known about the values of expressions, such as the range of a column in one file. */
import { DataType as D } from '../../arrow/datatype.ts';
import { Scalar } from '../../arrow/vector.ts';
import { type BetweenExpr, type Expr, InListExpr, LiteralExpr, exprKey, mapUp } from '../../logical/expr.ts';
import { Interval } from '../../logical/interval.ts';
import { NullableInterval } from '../../logical/nullable-interval.ts';
import { DataFusionError } from '../../util/errors.ts';
import { boolLit } from './utils.ts';

/** Possible values of expressions, by `exprKey`. */
export type Guarantees = ReadonlyMap<string, NullableInterval>;
export const guarantees = (known: Iterable<readonly [Expr, NullableInterval]>): Guarantees => new Map([...known].map(([e, v]) => [exprKey(e), v]));

/** Replaces what the guarantees decide by constants, and drops items of IN lists that cannot occur. */
export const applyGuarantees = (e: Expr, g: Guarantees): Expr => (g.size === 0 ? e : mapUp(e, (x) => {
  const known = (y: Expr): NullableInterval | null => g.get(exprKey(y)) ?? null, one = known(x)?.singleValue() ?? null;
  if (one !== null) return new LiteralExpr(one);
  switch (x.kind) {
    case 'unary': {
      const v = x.op === 'isNull' || x.op === 'isNotNull' ? known(x.expr) : null;
      return v === null || (v.values !== null && v.nullable) ? x : boolLit((v.values === null) === (x.op === 'isNull'));
    }
    case 'between': return between(x, known(x.expr)) ?? x;
    case 'binary': {
      const range = (y: Expr): NullableInterval | null => known(y) ?? (y.kind === 'literal' ? NullableInterval.point(y.value) : null);
      const l = range(x.left), r = l && range(x.right), v = l && r && l.applyOperator(x.op, r);
      return v?.equals(NullableInterval.TRUE) ? boolLit(true) : v?.equals(NullableInterval.FALSE) ? boolLit(false) : x;
    }
    case 'inList': {
      const v = known(x.expr), list = v === null ? x.list : x.list.filter((y) => y.kind !== 'literal' || !v.contains(NullableInterval.point(y.value)).equals(NullableInterval.FALSE));
      return list.length === x.list.length ? x : new InListExpr(x.expr, list, x.negated);
    }
    default: return x;
  }
}));

/** The value of a BETWEEN with constant limits. A limit that is null leaves only the other one to decide. */
function between(e: BetweenExpr, known: NullableInterval | null): Expr | null {
  if (known === null || e.low.kind !== 'literal' || e.high.kind !== 'literal') return null;
  const typed = (v: Scalar, like: Scalar): Scalar => (v.type.kind === 'Null' ? Scalar.null(like.type) : v), low = typed(e.low.value, e.high.value), high = typed(e.high.value, low);
  let limits: Interval;
  try { limits = Interval.of(low, high); } catch (x) { if (x instanceof DataFusionError) return null; throw x; }
  if (limits.lower.isNull && limits.upper.isNull) return new LiteralExpr(limits.lower);
  const { values } = known;
  if (values === null) return new LiteralExpr(Scalar.null(known.type));
  if (known.nullable) return null;
  if (!limits.lower.isNull && !limits.upper.isNull) {
    const inside = limits.contains(values);
    return inside.equals(Interval.TRUE) ? boolLit(!e.negated) : inside.equals(Interval.FALSE) ? boolLit(e.negated) : null;
  }
  const open = limits.lower.isNull, limit = Interval.point(open ? limits.upper : limits.lower);
  const outside = open ? values.gt(limit) : values.lt(limit), within = open ? values.ltEq(limit) : values.gtEq(limit);
  return outside.equals(Interval.TRUE) ? boolLit(e.negated) : within.equals(Interval.TRUE) ? new LiteralExpr(Scalar.null(values.type ?? D.Null)) : null;
}
