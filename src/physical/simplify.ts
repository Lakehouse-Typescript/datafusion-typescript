// Ported from Apache DataFusion's physical-expr/simplifier (Apache-2.0).
/* Simplifies physical expressions once the types of the columns, or some of their values, are known. */
import { RecordBatch } from '../arrow/batch.ts';
import type { Operator } from '../arrow/coercion.ts';
import { DataType as D, Field, Schema, typeEquals } from '../arrow/datatype.ts';
import { Scalar, Vector } from '../arrow/vector.ts';
import { castPreimage, isEqualityOp } from '../logical/cast-preimage.ts';
import type { Interval } from '../logical/interval.ts';
import { Binary, InList, IsNull, Literal, Not, type PhysicalExpr, isVolatile, isVolatileNode, mapUp } from './expr.ts';

const PASSES = 5;
const NEGATED: Partial<Record<Operator, Operator>> = {
  '=': '!=', '!=': '=', '<': '>=', '<=': '>', '>': '<=', '>=': '<', 'IS DISTINCT FROM': 'IS NOT DISTINCT FROM', 'IS NOT DISTINCT FROM': 'IS DISTINCT FROM',
  '~~': '!~~', '~~*': '!~~*', '!~~': '~~', '!~~*': '~~*', '~': '!~', '~*': '!~*', '!~': '~', '!~*': '~*',
};
const SWAPPED: Partial<Record<Operator, Operator>> = { '=': '=', '!=': '!=', '<': '>', '<=': '>=', '>': '<', '>=': '<=', 'IS DISTINCT FROM': 'IS DISTINCT FROM', 'IS NOT DISTINCT FROM': 'IS NOT DISTINCT FROM' };
/** The comparison that holds with its sides exchanged, if there is one. */
export const swapComparison = (op: Operator): Operator | null => SWAPPED[op] ?? null;
const ONE_ROW = new RecordBatch(new Schema([new Field('_', D.Null)]), [Vector.nulls(D.Null, 1)], 1);

/** Moves NOT inwards, takes casts off columns that are compared with constants, and computes constant parts. */
export function simplifyExpr(e: PhysicalExpr, s: Schema): PhysicalExpr {
  for (let i = 0; i < PASSES; i++) {
    const next = mapUp(e, (x) => foldConstant(unwrapCast(pushNot(x), s)));
    if (next === e) break;
    e = next;
  }
  return e;
}
function pushNot(e: PhysicalExpr): PhysicalExpr {
  if (e.kind !== 'not') return e;
  const x = e.expr;
  switch (x.kind) {
    case 'not': return x.expr;
    case 'literal': return typeof x.value.value === 'boolean' ? new Literal(Scalar.bool(!x.value.value)) : x.value.type.kind === 'Boolean' ? new Literal(Scalar.bool(null)) : e;
    case 'inList': return new InList(x.expr, x.list, !x.negated);
    case 'binary': {
      const op = NEGATED[x.op];
      if (op !== undefined) return new Binary(x.left, op, x.right);
      return x.op === 'AND' || x.op === 'OR' ? new Binary(new Not(x.left), x.op === 'AND' ? 'OR' : 'AND', new Not(x.right)) : e;
    }
    default: return e;
  }
}
/** `CAST(a AS BIGINT) > 5` becomes `a > 5` where that means the same. */
function unwrapCast(e: PhysicalExpr, s: Schema): PhysicalExpr {
  if (e.kind !== 'binary') return e;
  const op = SWAPPED[e.op];
  if (op === undefined) return e;
  return (e.right.kind === 'literal' ? withoutCast(e.left, e.op, e.right.value, s) : null) ?? (e.left.kind === 'literal' ? withoutCast(e.right, op, e.left.value, s) : null) ?? e;
}
function withoutCast(side: PhysicalExpr, op: Operator, v: Scalar, s: Schema): PhysicalExpr | null {
  if (side.kind !== 'cast') return null;
  const p = castPreimage(side.expr.typeOf(s), side.to, op, v);
  if (p === null) return null;
  if (p instanceof Scalar) return new Binary(side.expr, op, new Literal(p));
  return isEqualityOp(op) && isVolatile(side.expr) ? null : inRange(p, op, side.expr);
}
/** A comparison with a constant that the inputs in `[lower, upper)` turn into. */
function inRange(i: Interval, op: Operator, e: PhysicalExpr): PhysicalExpr {
  const lower = new Literal(i.lower), upper = new Literal(i.upper), is = (o: Operator, v: PhysicalExpr): PhysicalExpr => new Binary(e, o, v);
  switch (op) {
    case '<': case '>=': return is(op, lower);
    case '>': return is('>=', upper);
    case '<=': return is('<', upper);
    case '=': return new Binary(is('>=', lower), 'AND', is('<', upper));
    case '!=': return new Binary(is('<', lower), 'OR', is('>=', upper));
    case 'IS NOT DISTINCT FROM': return new Binary(new Binary(new IsNull(e, true), 'AND', is('>=', lower)), 'AND', is('<', upper));
    default: return new Binary(new Binary(is('<', lower), 'OR', is('>=', upper)), 'OR', new IsNull(e));
  }
}
/** Computes an expression whose inputs are all constants. One that fails is left for the time it runs. */
function foldConstant(e: PhysicalExpr): PhysicalExpr {
  if (e.kind === 'literal' || e.kind === 'dynamic' || isVolatileNode(e)) return e;
  const c = e.children();
  if (c.length === 0 || c.some((x) => x.kind !== 'literal')) return e;
  try {
    const v = e.evaluate(ONE_ROW), out = v instanceof Scalar ? v : v.length === 1 ? Scalar.fromVector(v, 0) : null, type = e.typeOf(ONE_ROW.schema);
    return out === null || !typeEquals(out.type, type) ? e : new Literal(out);
  } catch { return e; }
}
