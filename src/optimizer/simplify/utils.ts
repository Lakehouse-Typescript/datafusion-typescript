/* Questions about expressions that the simplification rules ask. */
import type { Operator } from '../../arrow/coercion.ts';
import { NO_META, isNumeric, isString, metaEquals, typeEquals } from '../../arrow/datatype.ts';
import { cmpRaw } from '../../arrow/compare.ts';
import { oneOf, scalarEq, zeroOf } from '../../arrow/scalar.ts';
import { Scalar } from '../../arrow/vector.ts';
import { BetweenExpr, BinaryExpr, type Expr, InListExpr, LikeExpr, LiteralExpr, UnaryExpr, exprEquals, isVolatile, nodeKey } from '../../logical/expr.ts';
import { DataFusionError } from '../../util/errors.ts';

export const TRUE = new LiteralExpr(Scalar.bool(true)), FALSE = new LiteralExpr(Scalar.bool(false)), NULL_BOOL = new LiteralExpr(Scalar.bool(null));
export const boolLit = (b: boolean): Expr => (b ? TRUE : FALSE);
export const isLit = (e: Expr): e is LiteralExpr => e.kind === 'literal';
export const isBoolLit = (e: Expr): e is LiteralExpr => e.kind === 'literal' && e.value.type.kind === 'Boolean';
export const isTrue = (e: Expr): boolean => isBoolLit(e) && e.value.value === true;
export const isFalse = (e: Expr): boolean => isBoolLit(e) && e.value.value === false;
export const isNullLit = (e: Expr): boolean => e.kind === 'literal' && e.value.isNull;
/** The value of a string literal, null for other expressions. */
export const stringLiteral = (e: Expr): Scalar | null => (e.kind === 'literal' && isString(e.value.type) ? e.value : null);
/** Exactly zero or one: a float minus zero is not zero. */
export const isZero = (e: Expr): boolean => e.kind === 'literal' && isNumeric(e.value.type) && scalarEq(e.value, zeroOf(e.value.type));
export function isOne(e: Expr): boolean {
  if (e.kind !== 'literal' || !isNumeric(e.value.type)) return false;
  try { return scalarEq(e.value, oneOf(e.value.type)); } catch (x) { if (x instanceof DataFusionError) return false; throw x; }
}

const COMMUTES: ReadonlySet<Operator> = new Set<Operator>(['+', '*', '&', '|', 'BIT_XOR', '=', '!=']);
const keys = new WeakMap<Expr, string>();
/** Text that is equal when two expressions are the same up to the order of operands. */
function looseKey(e: Expr): string {
  let k = keys.get(e);
  if (k === undefined) {
    if (e.kind === 'binary' && COMMUTES.has(e.op)) { const a = looseKey(e.left), b = looseKey(e.right); k = a <= b ? `(${a} ${e.op} ${b})` : `(${b} ${e.op} ${a})`; } else k = nodeKey(e, looseKey);
    keys.set(e, k);
  }
  return k;
}
const looseEquals = (a: Expr, b: Expr): boolean => a === b || (a.kind === b.kind && looseKey(a) === looseKey(b));

const isChain = (e: Expr, op: Operator): e is BinaryExpr => e.kind === 'binary' && e.op === op;
const operands = new WeakMap<Expr, Set<string>>();
/** The keys of the operands of a chain. The set of a chain moves on to the longer one built from it, so that long chains take linear time. */
function operandKeys(e: BinaryExpr): Set<string> {
  const rights: Expr[] = [];
  let x: Expr = e;
  while (isChain(x, e.op) && !operands.has(x)) { rights.push(x.right); x = x.left; }
  const keys = (isChain(x, e.op) ? operands.get(x) : undefined) ?? new Set([looseKey(x)]);
  if (isChain(x, e.op)) operands.delete(x);
  const add = (y: Expr): void => { if (isChain(y, e.op)) { add(y.left); add(y.right); } else keys.add(looseKey(y)); };
  rights.forEach(add);
  operands.set(e, keys);
  return keys;
}
/** Whether `needle` is one of the operands of a chain of `op`. */
export function chainHas(e: Expr, needle: Expr, op: Operator): boolean {
  return (isChain(e, op) ? !isChain(needle, op) && operandKeys(e).has(looseKey(needle)) : looseEquals(e, needle)) && !isVolatile(needle);
}
/** Whether `e` is `needle op x` or `x op needle`. */
export const isOpWith = (op: Operator, e: Expr, needle: Expr): boolean =>
  e.kind === 'binary' && e.op === op && (exprEquals(needle, e.left) || exprEquals(needle, e.right)) && !isVolatile(needle);
export const isNotOf = (e: Expr, x: Expr): boolean => e.kind === 'unary' && e.op === 'not' && exprEquals(x, e.expr);

/** Value of `e ^ needle`, where `needle` is an operand of the chain `e`: equal operands cancel out. */
export function cancelXor(e: Expr, needle: Expr, needleFirst: boolean): Expr {
  let removed = 0;
  const go = (x: Expr): Expr => {
    if (x.kind !== 'binary' || x.op !== 'BIT_XOR') return x;
    const l = go(x.left), r = go(x.right);
    if (looseEquals(l, needle)) { removed++; return r; }
    if (looseEquals(r, needle)) { removed++; return l; }
    return l === x.left && r === x.right ? x : new BinaryExpr(l, 'BIT_XOR', r);
  };
  const rest = go(e);
  if (looseEquals(rest, needle)) return needle;
  if (removed % 2 !== 0) return rest;
  return needleFirst ? new BinaryExpr(needle, 'BIT_XOR', rest) : new BinaryExpr(rest, 'BIT_XOR', needle);
}

/** Whether `eq AND ne` is `x = a AND x != b` with different constants, where the second part adds nothing. */
export function isEqAndOtherNe(eq: Expr, ne: Expr): boolean {
  if (eq.kind !== 'binary' || ne.kind !== 'binary' || eq.op !== '=' || ne.op !== '!=') return false;
  const a = constantSide(eq), b = constantSide(ne);
  return a !== null && b !== null && exprEquals(a[0], b[0]) && !sameConstant(a[1], b[1]);
}
const constantSide = (e: BinaryExpr): [x: Expr, constant: LiteralExpr] | null => (isLit(e.left) ? [e.right, e.left] : isLit(e.right) ? [e.left, e.right] : null);
/** Whether two constants are the same, where 0.0 and -0.0 are. */
function sameConstant(a: LiteralExpr, b: LiteralExpr): boolean {
  const x = a.value, y = b.value;
  return metaEquals(a.metadata ?? NO_META, b.metadata ?? NO_META) && typeEquals(x.type, y.type) && (x.isNull || y.isNull ? x.isNull && y.isNull : cmpRaw(x.type, x.value, y.value) === 0);
}

const NEGATED: Partial<Record<Operator, Operator>> = {
  '=': '!=', '!=': '=', '<': '>=', '<=': '>', '>': '<=', '>=': '<', 'IS DISTINCT FROM': 'IS NOT DISTINCT FROM', 'IS NOT DISTINCT FROM': 'IS DISTINCT FROM',
  '~~': '!~~', '~~*': '!~~*', '!~~': '~~', '!~~*': '~~*', '~': '!~', '~*': '!~*', '!~': '~', '!~*': '~*',
};
export const SWAPPED: Partial<Record<Operator, Operator>> = {
  '=': '=', '!=': '!=', '<': '>', '<=': '>=', '>': '<', '>=': '<=', '@>': '<@', '<@': '@>', 'IS DISTINCT FROM': 'IS DISTINCT FROM', 'IS NOT DISTINCT FROM': 'IS NOT DISTINCT FROM',
};
/** The opposite of a condition, with the negation moved inwards. `not` is the original NOT, given back when nothing can be moved. */
export function negateClause(e: Expr, not: UnaryExpr | null = null): Expr {
  const same = (): Expr => (not !== null && not.expr === e ? not : new UnaryExpr('not', e));
  switch (e.kind) {
    case 'binary': {
      const op = NEGATED[e.op];
      if (op !== undefined) return new BinaryExpr(e.left, op, e.right);
      return e.op === 'AND' ? negateClause(e.left).or(negateClause(e.right)) : e.op === 'OR' ? negateClause(e.left).and(negateClause(e.right)) : same();
    }
    case 'unary': return e.op === 'not' ? e.expr : e.op === 'isNotNull' ? e.expr.isNull() : e.op === 'isNull' ? e.expr.isNotNull() : same();
    case 'inList': return new InListExpr(e.expr, e.list, !e.negated);
    case 'between': return new BetweenExpr(e.expr, !e.negated, e.low, e.high);
    case 'like': return e.similar ? same() : new LikeExpr(e.expr, e.pattern, !e.negated, e.escape, e.caseInsensitive);
    default: return same();
  }
}
