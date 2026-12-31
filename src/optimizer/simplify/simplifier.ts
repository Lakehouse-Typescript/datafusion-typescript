/* Simplifies one expression: computes constants, removes what has no effect, and brings comparisons into a form that others know. */
import { binarySignature, type Operator } from '../../arrow/coercion.ts';
import { type DataType, isDecimal, isFloat, isInteger, typeEquals } from '../../arrow/datatype.ts';
import { zeroOf } from '../../arrow/scalar.ts';
import { Scalar } from '../../arrow/vector.ts';
import type { SimplifyInfo } from '../../functions/types.ts';
import { compareColumns } from '../../logical/builder.ts';
import { BinaryExpr, CaseExpr, type Expr, InSubqueryExpr, LikeExpr, LiteralExpr, andAll, conjuncts, exprEquals, exprKey, isVolatile, mapUp } from '../../logical/expr.ts';
import type { DFSchema } from '../../logical/schema.ts';
import { DataFusionError } from '../../util/errors.ts';
import type { OptimizeContext } from '../rule.ts';
import { nullOnNull } from '../utils.ts';
import { foldConstants } from './constants.ts';
import { type Guarantees, applyGuarantees } from './guarantees.ts';
import { joinLists, shortenList } from './in-list.ts';
import { unwrapComparison, unwrapInList } from './preimage.ts';
import { isCostlyPattern, isRegexOp, simplifyRegex } from './regex.ts';
import {
  FALSE, NULL_BOOL, SWAPPED, TRUE, boolLit, cancelXor, chainHas, isBoolLit, isEqAndOtherNe, isFalse, isLit, isNotOf, isNullLit, isOne, isOpWith, isTrue, isZero, negateClause, stringLiteral,
} from './utils.ts';

export interface SimplifyOptions {
  /** Puts columns before constants, and the greater of two columns first. The default is true. */
  readonly canonicalize?: boolean;
  /** What is known about the values of some expressions. */
  readonly guarantees?: Guarantees;
}
const MAX_CYCLES = 3;
/** A simpler expression with the same value, or the same object. `s` has the columns it reads. */
export function simplifyExpr(e: Expr, s: DFSchema, ctx: OptimizeContext, o: SimplifyOptions = {}): Expr {
  if (e.kind === 'column' && o.guarantees === undefined) return e;
  const info = ctx.info(s);
  let x = o.canonicalize === false ? e : mapUp(e, canonical);
  for (let i = 0; i < MAX_CYCLES; i++) {
    const before = x;
    x = mapUp(foldConstants(x, ctx), (y) => simplifyNode(y, info));
    if (o.guarantees !== undefined) x = applyGuarantees(x, o.guarantees);
    if (x === before) break;
  }
  return mapUp(x, (y) => shortenList(y, s));
}
function canonical(e: Expr): Expr {
  if (e.kind !== 'binary' || e.right.kind !== 'column') return e;
  const op = SWAPPED[e.op], { left, right } = e;
  return op !== undefined && (left.kind === 'literal' || (left.kind === 'column' && compareColumns(right, left) > 0)) ? new BinaryExpr(right, op, left) : e;
}

/** Applies the first rule that fits to a node whose children are simplified already. */
function simplifyNode(e: Expr, info: SimplifyInfo): Expr {
  switch (e.kind) {
    case 'binary': return simplifyBinary(e, info) ?? e;
    case 'unary': switch (e.op) {
      case 'not': return negateClause(e.expr, e);
      case 'negative': return e.expr.kind === 'unary' && e.expr.op === 'negative' ? e.expr.expr : e;
      case 'isNotNull': case 'isNotUnknown': return info.nullable(e.expr) ? e : TRUE;
      case 'isNull': case 'isUnknown': return info.nullable(e.expr) ? e : FALSE;
      default: return e;
    }
    case 'case': return e.operand === null ? simplifyCase(e, info) : e;
    case 'scalarFn': return e.func.simplify?.(e.args, info) ?? e;
    case 'aggregate': return e.func.simplify?.(e, info) ?? e;
    case 'between': return e.negated ? e.expr.lt(e.low).or(e.expr.gt(e.high)) : e.expr.gtEq(e.low).and(e.expr.ltEq(e.high));
    case 'like': return e.similar ? e : simplifyLike(e, info);
    case 'inList': {
      if (e.list.length === 0) return boolLit(e.negated);
      if (isNullLit(e.expr)) return NULL_BOOL;
      const only = e.list[0]!;
      return e.list.length === 1 && only.kind === 'scalarSubquery' ? new InSubqueryExpr(e.expr, only.subquery, e.negated) : (unwrapInList(e, info) ?? e);
    }
    default: return e;
  }
}

/** Constants of a prepared statement may be compared before they have the same time zone. */
const isSameInstant = (a: Expr, b: Expr): boolean => isLit(a) && isLit(b) && a.value.type.kind === 'Timestamp' && b.value.type.kind === 'Timestamp' && a.value.type.unit === b.value.type.unit && !a.value.isNull && a.value.value === b.value.value;
function simplifyBinary(e: BinaryExpr, info: SimplifyInfo): Expr | null {
  const { left: l, op, right: r } = e;
  if (nullOnNull(op) && (isNullLit(l) || isNullLit(r))) return new LiteralExpr(Scalar.null(info.typeOf(e)));
  switch (op) {
    case 'AND': case 'OR': return simplifyLogic(e, op === 'OR', info);
    case '=': case '!=': {
      const eq = op === '=';
      for (const [b, x] of [[l, r], [r, l]] as const) if (isBoolLit(b) && info.typeOf(x).kind === 'Boolean') return b.value.isNull ? NULL_BOOL : (b.value.value === true) === eq ? x : x.not();
      if (eq && (exprEquals(l, r) || isSameInstant(l, r)) && !isVolatile(l)) return info.nullable(l) ? l.isNotNull().or(NULL_BOOL) : TRUE;
      if (l.kind === 'case' && l.operand === null && isLit(r) && l.branches.every(([, then]) => isLit(then)) && (l.otherwise === null || isLit(l.otherwise))) {
        const compare = (x: Expr): Expr => new BinaryExpr(x, op, r);
        return new CaseExpr(null, l.branches.map(([when, then]) => [when, compare(then)]), l.otherwise && compare(l.otherwise));
      }
      break;
    }
    case '*':
      if (isOne(r)) return timesOne(l, op, r, info);
      if (isOne(l)) return timesOne(r, op, l, info);
      for (const [x, zero] of [[l, r], [r, l]] as const) if (!info.nullable(x) && !isFloat(info.typeOf(x)) && isZero(zero)) return zero;
      return null;
    case '/': return isOne(r) ? timesOne(l, op, r, info) : null;
    case '%': return !info.nullable(l) && hasNoFraction(info.typeOf(l)) && isOne(r) ? new LiteralExpr(zeroOf(info.typeOf(l))) : null;
    case '&': case '|': {
      const other = op === '&' ? '|' : '&';
      for (const [x, zero] of [[l, r], [r, l]] as const) if (isZero(zero) && (op === '|' || !info.nullable(x))) return op === '&' ? zero : x;
      if (chainHas(l, r, op)) return l;
      if (chainHas(r, l, op)) return r;
      if (isOpWith(other, r, l) && !info.nullable(r)) return l;
      return isOpWith(other, l, r) && !info.nullable(l) ? r : null;
    }
    case 'BIT_XOR': {
      for (const [x, zero] of [[l, r], [r, l]] as const) if (isZero(zero) && !info.nullable(x)) return x;
      for (const [chain, x] of [[l, r], [r, l]] as const) {
        if (info.nullable(x) || !chainHas(chain, x, op)) continue;
        const rest = cancelXor(chain, x, chain === r);
        return exprEquals(rest, x) ? new LiteralExpr(zeroOf(info.typeOf(x))) : rest;
      }
      return null;
    }
    case '>>': case '<<': return isZero(r) ? l : null;
    case '~': case '~*': case '!~': case '!~*': return isLit(l) && isCostlyPattern(op, r) ? null : simplifyRegex(l, op, r);
  }
  return unwrapComparison(e, info);
}
const hasNoFraction = (t: DataType): boolean => isInteger(t) || (isDecimal(t) && t.scale <= 0);
/** `x * 1` and `x / 1`, in the type of the result. */
function timesOne(x: Expr, op: Operator, one: Expr, info: SimplifyInfo): Expr {
  const t = info.typeOf(x);
  try { const to = binarySignature(t, op, info.typeOf(one)).ret; return typeEquals(t, to) ? x : x.cast(to); } catch (error) { if (error instanceof DataFusionError) return x; throw error; }
}

function simplifyLogic(e: BinaryExpr, or: boolean, info: SimplifyInfo): Expr | null {
  const { left: l, op, right: r } = e, dominates = or ? isTrue : isFalse, neutral = or ? isFalse : isTrue, inner = or ? 'AND' : 'OR';
  if (isNullLit(l) && isNullLit(r)) return NULL_BOOL;
  if (dominates(l)) return l;
  if (neutral(l)) return r;
  if (dominates(r)) return r;
  if (neutral(r)) return l;
  if (((isNotOf(r, l) && !info.nullable(l)) || (isNotOf(l, r) && !info.nullable(r))) && !isVolatile(l)) { return boolLit(or); }
  if (chainHas(l, r, op)) return l;
  if (chainHas(r, l, op)) return r;
  if (isOpWith(inner, r, l)) return l;
  if (isOpWith(inner, l, r)) return r;
  return (or ? commonConditions(l, r) : combineComparisons(l, r)) ?? joinLists(e, info);
}
/** Two bounds on the same value can share an evaluation only if it is repeatable. */
function combineComparisons(l: Expr, r: Expr): Expr | null {
  if (l.kind !== 'binary' || r.kind !== 'binary') { return null; }
  if (l.op === '>=' && r.op === '<=' && exprEquals(l.left, r.left) && exprEquals(l.right, r.right) && !isVolatile(l)) {
    return l.left.eq(l.right);
  }
  if (isEqAndOtherNe(l, r) && !isVolatile(l)) { return l; }
  if (isEqAndOtherNe(r, l) && !isVolatile(r)) { return r; }
  return null;
}
/** `(a AND b) OR (a AND c)` is `a AND (b OR c)`. */
function commonConditions(l: Expr, r: Expr): Expr | null {
  const left = conjuncts(l), right = conjuncts(r);
  // Long chains of OR have a single condition on each side. Comparing two is then cheaper than looking up the text of both.
  const has = left.length === 1 ? (x: Expr) => exprEquals(x, left[0]!) : ((keys) => (x: Expr) => keys.has(exprKey(x)))(new Set(left.map(exprKey)));
  const common = right.filter((x) => has(x) && !isVolatile(x));
  if (common.length === 0) return null;
  const shared = new Set(common.map(exprKey)), restL = andAll(left.filter((x) => !shared.has(exprKey(x)))), restR = andAll(right.filter((x) => !shared.has(exprKey(x)))), both = andAll(common)!;
  return restL === null || restR === null ? both : both.and(restL.or(restR));
}

const isLeaf = (e: Expr): boolean => e.kind === 'column' || e.kind === 'literal';
function simplifyCase(e: CaseExpr, info: SimplifyInfo): Expr {
  const { branches, otherwise } = e;
  if (branches.some(([when]) => isTrue(when) || isFalse(when))) {
    // Branches that never apply go, and one that always does ends the list.
    const end = branches.findIndex(([when]) => isTrue(when)), last = end < 0 ? otherwise : branches[end]![1];
    const rest = (end < 0 ? branches : branches.slice(0, end)).filter(([when]) => !isFalse(when));
    return rest.length > 0 ? new CaseExpr(null, rest, last) : (last ?? new LiteralExpr(Scalar.null(info.typeOf(branches[0]![1]))));
  }
  if (branches.length === 0 || !branches.every(([when, then]) => isLeaf(when) && isLeaf(then)) || (otherwise !== null && !isLeaf(otherwise))) return e;
  const constants = branches.every(([, then]) => isBoolLit(then)), count = (f: (e: Expr) => boolean): number => branches.filter(([, then]) => f(then)).length;
  if ((branches.length < 3 || (constants && count(isTrue) < 3)) && info.typeOf(branches[0]![1]).kind === 'Boolean') {
    let earlier: Expr = FALSE, all: Expr = FALSE;
    for (const [when, then] of branches) {
      const w = info.nullable(when) ? when.isNotDistinctFrom(TRUE) : when;
      all = all.or(w.and(earlier.not()).and(then));
      earlier = earlier.or(w);
    }
    return mapUp(all.or(earlier.not().and(otherwise ?? NULL_BOOL)), (x) => simplifyNode(x, info));
  }
  return constants && count(isFalse) < 3 && (otherwise === null || isBoolLit(otherwise)) ? new CaseExpr(null, branches.map(([when, then]) => [when, then.not()]), otherwise && otherwise.not()).not() : e;
}

function simplifyLike(e: LikeExpr, info: SimplifyInfo): Expr {
  const pattern = stringLiteral(e.pattern), escape = e.escape ?? '\\';
  if (pattern === null) return e;
  if (pattern.isNull) return NULL_BOOL;
  const p = pattern.value as string;
  if (p === '%') return info.nullable(e.expr) ? new CaseExpr(e.expr.isNotNull(), [[TRUE, boolLit(!e.negated)]], null) : boolLit(!e.negated);
  if (p.includes('%%') && !p.includes(escape)) return new LikeExpr(e.expr, new LiteralExpr(new Scalar(pattern.type, p.replace(/%%+/g, '%'))), e.negated, e.escape, e.caseInsensitive);
  return !e.caseInsensitive && !p.includes('%') && !p.includes('_') && !p.includes(escape) ? new BinaryExpr(e.expr, e.negated ? '!=' : '=', e.pattern) : e;
}
