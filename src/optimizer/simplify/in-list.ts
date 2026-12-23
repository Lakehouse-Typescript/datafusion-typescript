/* Joining IN lists over the same value, and writing short ones as comparisons. */
import { type DataType, isFloat } from '../../arrow/datatype.ts';
import type { SimplifyInfo } from '../../functions/types.ts';
import { type BinaryExpr, type Expr, InListExpr, exprEquals, exprKey, isVolatile } from '../../logical/expr.ts';
import type { DFSchema } from '../../logical/schema.ts';
import { typeOf } from '../../logical/types.ts';
import { DataFusionError } from '../../util/errors.ts';
import { SHORT_LIST } from './preimage.ts';
import { FALSE, NULL_BOOL, TRUE, isLit } from './utils.ts';

const keysOf = (list: readonly Expr[]): Set<string> => new Set(list.map(exprKey));
/** `column = constant` as a list of one. */
function asList(e: Expr): InListExpr | null {
  if (e.kind === 'inList') return e;
  if (e.kind !== 'binary' || e.op !== '=') return null;
  const { left: l, right: r } = e;
  return l.kind === 'column' && isLit(r) ? new InListExpr(l, [r], false) : isLit(l) && r.kind === 'column' ? new InListExpr(r, [l], false) : null;
}
const anyVolatile = (a: InListExpr, b: InListExpr): boolean => a.list.some(isVolatile) || b.list.some(isVolatile);
/** The keys of a joined list, kept for joining it with the next one: a long chain of OR adds one item at a time. */
const joinedKeys = new WeakMap<InListExpr, Set<string>>();
/** The items of both lists, each once, or null when one of them is volatile. */
function joinItems(a: InListExpr, b: InListExpr): InListExpr | null {
  const known = joinedKeys.get(a), seen = known ?? new Set<string>();
  if (b.list.some(isVolatile) || (known === undefined && a.list.some(isVolatile))) return null;
  const add = (x: Expr): boolean => { const k = exprKey(x); return !seen.has(k) && (seen.add(k), true); };
  joinedKeys.delete(a);
  const first = known === undefined ? a.list.filter(add) : a.list, all = new InListExpr(a.expr, [...first, ...b.list.filter(add)], false);
  joinedKeys.set(all, seen);
  return all;
}

/** Joins two IN lists (or `=`) on both sides of AND or OR into one list, or null. */
export function joinLists(e: BinaryExpr, info: SimplifyInfo): Expr | null {
  const or = e.op === 'OR';
  if (or) {
    const a = asList(e.left), b = asList(e.right);
    if (a !== null && b !== null && !a.negated && !b.negated && a.expr.kind === 'column' && b.expr.kind === 'column' && exprEquals(a.expr, b.expr)) {
      const all = joinItems(a, b);
      if (all !== null) return all;
    }
  }
  const { left: a, right: b } = e;
  if (a.kind !== 'inList' || b.kind !== 'inList' || !exprEquals(a.expr, b.expr) || isVolatile(a.expr) || anyVolatile(a, b)) return null;
  if (!or && a.negated && b.negated) { const have = keysOf(a.list); return new InListExpr(a.expr, [...a.list, ...b.list.filter((x) => !have.has(exprKey(x)))], true); }
  if ((or && !(a.negated && b.negated)) || !(a.list.every(isPlainConstant) && b.list.every(isPlainConstant))) return null;
  // What is left of one list: the items also in the other, or those not in it when one side is NOT IN.
  const [from, other] = a.negated && !b.negated ? [b, a] : [a, b], have = keysOf(other.list), both = a.negated === b.negated;
  const list = from.list.filter((x) => have.has(exprKey(x)) === both);
  if (list.length > 0) return new InListExpr(from.expr, list, from.negated);
  if (!info.nullable(a.expr)) return or ? TRUE : FALSE;
  return or ? a.expr.isNotNull().or(NULL_BOOL) : a.expr.isNull().and(NULL_BOOL);
}
/** Whether equal values are spelled equally: not so for floats, where 0.0 equals -0.0. */
const isPlainConstant = (e: Expr): boolean => isLit(e) && !e.value.isNull && !hasFloat(e.value.type);
function hasFloat(t: DataType): boolean {
  switch (t.kind) {
    case 'List': case 'LargeList': case 'FixedSizeList': case 'ListView': case 'LargeListView': return hasFloat(t.item.type);
    case 'Struct': return t.fields.some((f) => hasFloat(f.type));
    case 'Union': return t.fields.some(([, f]) => hasFloat(f.type));
    case 'Map': return hasFloat(t.entries.type);
    case 'Dictionary': return hasFloat(t.value);
    case 'RunEndEncoded': return hasFloat(t.values.type);
    default: return isFloat(t);
  }
}

/** Writes lists of one item, and short lists that have no fast lookup, as `=` or `!=`. */
export function shortenList(e: Expr, s: DFSchema): Expr {
  if (e.kind !== 'inList' || e.list.length === 0 || e.list.length > SHORT_LIST || (e.list.length > 1 && (e.expr.kind !== 'column' || hasFastLookup(e, s)))) return e;
  const { expr, negated } = e;
  return e.list.map((x): Expr => (negated ? expr.notEq(x) : expr.eq(x))).reduce((a, b) => (negated ? a.and(b) : a.or(b)));
}
function hasFastLookup(e: InListExpr, s: DFSchema): boolean {
  if (!e.list.every(isLit)) return false;
  let t: DataType;
  try { t = typeOf(e.expr, s); } catch (x) { if (x instanceof DataFusionError) return false; throw x; }
  return ['Int32', 'Int64', 'UInt64', 'Float32', 'Float64'].includes(t.kind) || (t.kind === 'FixedSizeBinary' && [1, 2, 4, 8, 16].includes(t.size));
}
