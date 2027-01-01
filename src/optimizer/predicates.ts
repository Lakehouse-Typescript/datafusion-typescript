// Ported from Apache DataFusion's simplify_predicates and reorder_predicates (Apache-2.0).
import type { Operator } from '../arrow/coercion.ts';
import { cmpRaw, cmpStr } from '../arrow/compare.ts';
import { type DataType, isNested, typeEquals, valueType } from '../arrow/datatype.ts';
import { Scalar } from '../arrow/vector.ts';
import { BinaryExpr, type ColumnExpr, type Expr, LiteralExpr, andAll, conjuncts, disjuncts, exprEquals, exprKey, isVolatile, orAll, some } from '../logical/expr.ts';
import { DataFusionError, internalErr } from '../util/errors.ts';

/** `column op literal`, the only shape whose bounds are compared. */
type Bound = BinaryExpr & { readonly left: ColumnExpr; readonly right: LiteralExpr };
const SWAPPED: Partial<Record<Operator, Operator>> = { '=': '=', '!=': '!=', '<': '>', '<=': '>=', '>': '<', '>=': '<=' };
const bool = (b: boolean): LiteralExpr => new LiteralExpr(Scalar.bool(b));
const isFalse = (e: Expr): boolean => e.kind === 'literal' && e.value.type.kind === 'Boolean' && e.value.value === false;
const isOr = (e: Expr): boolean => e.kind === 'binary' && e.op === 'OR';
const FALSE: readonly Expr[] = Object.freeze([bool(false)]);

/** How much work, in predicates looked at, nested ORs may cost in total, and how deep they are followed. */
const MAX_WORK = 4096, MAX_DEPTH = 32;
/** Drops comparisons of a column with constants that others in the same AND imply, also inside ORs. Contradictions give `false`. */
export function simplifyPredicates(es: readonly Expr[]): readonly Expr[] { return simplifyWithin(es, [], 0, { left: MAX_WORK }); }

function simplifyWithin(es: readonly Expr[], known: readonly Expr[], depth: number, work: { left: number }): readonly Expr[] {
  const ps = simplifyAnd(es);
  if (ps.some(isFalse)) return FALSE;
  if (known.length === 0 && !ps.some(isOr)) return ps;
  const cost = known.length + ps.length;
  if (depth >= MAX_DEPTH || cost > work.left) return ps;
  work.left -= cost;
  const context = simplifyAnd([...known, ...ps.filter(comparesColumn)]);
  if (context.some(isFalse)) return FALSE;
  const out: Expr[] = [];
  for (const p of ps) {
    const q = isOr(p) ? simplifyOr(p, context, depth, work) : p;
    if (isFalse(q)) return FALSE;
    out.push(q);
  }
  return out;
}
function simplifyOr(e: Expr, context: readonly Expr[], depth: number, work: { left: number }): Expr {
  const branches: Expr[] = [];
  for (const b of disjuncts(e)) {
    const old = conjuncts(b), now = simplifyWithin(old, context, depth + 1, work);
    const p = andAll(sameSet(old, now) ? old : now) ?? bool(true);
    if (!isFalse(p)) branches.push(p);
  }
  return orAll(branches) ?? bool(false);
}
/** Whether two lists hold the same predicates in any order. */
export function sameSet(a: readonly Expr[], b: readonly Expr[]): boolean {
  if (a === b) return true;
  if (a.length !== b.length) return false;
  // Simplification often keeps the original conjuncts in order.
  for (let i = 0; i < a.length; i++) {
    if (exprEquals(a[i]!, b[i]!)) continue;
    if (a.length === 1) return false;
    const keys = new Set(a.map(exprKey)), other = new Set(b.map(exprKey));
    if (keys.size !== other.size) return false;
    for (const key of other) if (!keys.has(key)) return false;
    break;
  }
  return true;
}
const comparesColumn = (e: Expr): boolean => e.kind === 'binary' && SWAPPED[e.op] !== undefined && ((e.left.kind === 'column' && e.right.kind === 'literal') || (e.right.kind === 'column' && e.left.kind === 'literal'));

/** The predicate as `column op literal`, or null when it is not a comparison with a plain, non-null constant. */
function asBound(e: Expr): Bound | null {
  if (!comparesColumn(e)) return null;
  const { left, op, right } = e as BinaryExpr, v = (left.kind === 'literal' ? left : right) as LiteralExpr;
  if (v.value.isNull || isNested(valueType(v.value.type))) return null;
  const n = Object.is(v.value.value, -0) ? new LiteralExpr(new Scalar(v.value.type, 0), v.metadata) : v;
  return (left.kind === 'column' ? (n === v ? e : new BinaryExpr(left, op, n)) : new BinaryExpr(right, SWAPPED[op]!, n)) as Bound;
}
function simplifyAnd(es: readonly Expr[]): readonly Expr[] {
  if (es.length <= 1) return es;
  const out: Expr[] = [], byColumn = new Map<string, Bound[]>();
  for (const e of es) {
    const b = asBound(e);
    if (b === null) { out.push(e); continue; }
    const k = exprKey(b.left), l = byColumn.get(k);
    if (l === undefined) byColumn.set(k, [b]); else l.push(b);
  }
  for (const bs of [...byColumn.values()].sort((a, b) => cmpColumns(a[0]!.left, b[0]!.left))) {
    let kept: readonly Expr[] = bs;
    try { kept = simplifyBounds(bs); } catch (e) { if (!(e instanceof DataFusionError)) throw e; /* values that have no order stay as they are */ }
    if (kept.some(isFalse)) return FALSE;
    out.push(...kept);
  }
  return out;
}
/** Unqualified names first, then by the parts of the table name, then by column name. */
function cmpColumns(a: ColumnExpr, b: ColumnExpr): number {
  const parts = ({ relation: r, name }: ColumnExpr): string[] => [...(r === null ? [] : [r.catalog, r.schema, r.table].filter((x) => x !== null)), name];
  const x = parts(a), y = parts(b);
  if (x.length !== y.length) return x.length - y.length;
  for (let i = 0; i < x.length; i++) { const c = cmpStr(x[i]!, y[i]!); if (c !== 0) return c; }
  return 0;
}
function comparable(a: DataType, b: DataType): boolean {
  switch (a.kind) {
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': return b.kind === a.kind && a.scale === b.scale;
    case 'Timestamp': return b.kind === 'Timestamp' && a.unit === b.unit;
    case 'FixedSizeBinary': return b.kind === a.kind;
    case 'Dictionary': return b.kind === 'Dictionary' && typeEquals(a.key, b.key) && comparable(a.value, b.value);
    default: return typeEquals(a, b);
  }
}
function cmp(a: Bound, b: Bound): number {
  const x = a.right.value, y = b.right.value;
  if (!comparable(x.type, y.type)) throw internalErr(`Uncomparable values: ${a.right}, ${b.right}`);
  return cmpRaw(x.type, x.value, y.value);
}
/** Whether the constant of `v` satisfies all the bounds. */
const satisfies = (v: Bound, bounds: readonly Bound[]): boolean => bounds.every((b) => {
  const c = cmp(v, b);
  switch (b.op) { case '>': return c > 0; case '>=': return c >= 0; case '<': return c < 0; case '<=': return c <= 0; case '=': return c === 0; default: return c !== 0; }
});
/** The tightest of several bounds on one side; `strict` is the operator that excludes the constant itself. */
function tightest(bs: readonly Bound[], strict: '<' | '>'): Bound[] {
  let best = bs[0];
  if (best === undefined) return [];
  for (const b of bs.slice(1)) { const c = strict === '>' ? cmp(b, best) : cmp(best, b); if (c > 0 || (c === 0 && b.op === strict)) best = b; }
  return [best];
}
function simplifyBounds(bs: readonly Bound[]): readonly Expr[] {
  if (bs.length <= 1) return bs;
  const of = (...ops: Operator[]): Bound[] => bs.filter((b) => ops.includes(b.op));
  const low = tightest(of('>', '>='), '>'), high = tightest(of('<', '<='), '<'), eq = of('='), ne = of('!='), value = eq.pop();
  if (value !== undefined) return satisfies(value, [...eq, ...ne, ...low, ...high]) ? [value] : FALSE;
  if (low.length > 0 && high.length > 0) { const c = cmp(low[0]!, high[0]!); if (c > 0 || (c === 0 && (low[0]!.op === '>' || high[0]!.op === '<'))) return FALSE; }
  return [...ne.filter((e) => satisfies(e, [...low, ...high])), ...low, ...high];
}

const PATTERN: ReadonlySet<Operator> = new Set<Operator>(['~~', '~~*', '!~~', '!~~*', '~', '~*', '!~', '!~*']);
/** Neither calls a function nor matches a pattern nor runs a query. */
const isCheap = (e: Expr): boolean => !some(e, (x) => {
  switch (x.kind) {
    case 'column': case 'literal': case 'variable': case 'placeholder': case 'outerRef': case 'lambdaVar': case 'alias': case 'unary': case 'between': case 'case': case 'cast': case 'inList': return false;
    case 'binary': return PATTERN.has(x.op);
    default: return true;
  }
});
/** Puts cheap predicates first, keeping the order otherwise. Returns the same list when it is in order already. */
export function reorderPredicates(es: readonly Expr[]): readonly Expr[] {
  if (es.length <= 1 || es.some(isVolatile)) return es;
  const cheap = es.map(isCheap);
  return cheap.some((c, i) => c && i > 0 && !cheap[i - 1]) ? [...es.filter((_, i) => cheap[i]), ...es.filter((_, i) => !cheap[i])] : es;
}
