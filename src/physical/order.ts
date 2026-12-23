// Ported from Apache DataFusion's sort_properties.rs and the get_properties methods of its physical expressions (Apache-2.0).
/* How the order of an expression's values follows from the order of its inputs. */
import { DataType as D, type DataType, type Schema, isInteger, isNumeric, isSigned, isUnsigned, typeEquals } from '../arrow/datatype.ts';
import type { Scalar } from '../arrow/vector.ts';
import { cmpScalar } from '../arrow/scalar.ts';
import { Interval, applyOperator, negateBounds } from '../logical/interval.ts';
import { type PhysicalExpr, PhysicalSortKey, widens } from './expr.ts';

export interface SortOptions { readonly descending: boolean; readonly nullsFirst: boolean }
export const ASC: SortOptions = { descending: false, nullsFirst: true };
/** Sorted one way, in no known order, or the same value throughout. */
export type Order = SortOptions | 'none' | 'constant';
export const sameOptions = (a: SortOptions, b: SortOptions): boolean => a.descending === b.descending && a.nullsFirst === b.nullsFirst;
export const compatibleOptions = (a: SortOptions, b: SortOptions, nullable: boolean): boolean => (nullable ? sameOptions(a, b) : a.descending === b.descending);
export const isOrdered = (o: Order): o is SortOptions => typeof o === 'object';

export interface ExprProperties {
  readonly order: Order;
  /** Values the expression can take. */
  readonly range: Interval;
  /** Sorting by the arguments, one after the other, also sorts by the result. */
  readonly lexicographic: boolean;
  /** Different inputs give different results. */
  readonly strict: boolean;
}
/** What a function can say about the order of its results. Everything defaults to "nothing is known". */
export interface FunctionOrder {
  order?(args: readonly ExprProperties[]): Order;
  lexicographic?(args: readonly ExprProperties[]): boolean;
  strict?(args: readonly ExprProperties[]): boolean;
  bounds?(args: readonly Interval[]): Interval;
  /** Narrows the arguments' ranges, given the result's; null when the result is impossible. */
  propagate?(result: Interval, args: readonly Interval[]): readonly Interval[] | null;
  /** Rows of one range partition can only share a result with rows of the same partition. */
  keepsRangesApart?(types: readonly DataType[], constants: readonly (Scalar | null)[]): boolean;
}
export const unknownProperties = (range: Interval = Interval.unbounded(D.Null)): ExprProperties => ({ order: 'none', range, lexicographic: false, strict: false });

const flip = (o: SortOptions): SortOptions => ({ descending: !o.descending, nullsFirst: o.nullsFirst });
const plus = (l: Order, r: Order): Order => (l === 'constant' ? r : r === 'constant' ? l : isOrdered(l) && isOrdered(r) && sameOptions(l, r) ? l : 'none');
const opposite = (l: Order, r: Order): Order => (isOrdered(l) && isOrdered(r) && l.descending !== r.descending && l.nullsFirst === r.nullsFirst ? l : 'none');
const minus = (l: Order, r: Order): Order => (l === 'constant' ? (isOrdered(r) ? flip(r) : r === 'constant' ? 'constant' : 'none') : r === 'constant' ? l : opposite(l, r));
const greater = (l: Order, r: Order): Order => (l === 'constant' && isOrdered(r) ? flip(r) : r === 'constant' ? l : opposite(l, r));
function kleene(l: Order, r: Order, keeps: (o: SortOptions) => boolean): Order {
  if (l === 'constant' && r === 'constant') return 'constant';
  if (l === 'none' || r === 'none') return 'none';
  const o = isOrdered(l) ? l : (r as SortOptions);
  return keeps(o) && (l === 'constant' || r === 'constant' || sameOptions(l, r)) ? o : 'none';
}
export const negated = (o: Order): Order => (isOrdered(o) ? flip(o) : o);

const isTime = (t: DataType): boolean => t.kind === 'Time32' || t.kind === 'Time64';
export function mayUnderflow(op: string, l: Interval, r: Interval, range: Interval): boolean {
  if (op !== '-' || !isUnsigned(range.type)) return false;
  return l.lower.isNull || r.upper.isNull || (cmpScalar(l.lower, r.upper) ?? -1) < 0;
}
function arithmetic(op: '+' | '-', l: ExprProperties, r: ExprProperties, checked: boolean): ExprProperties {
  let range = applyOperator(op, l.range, r.range);
  if (!checked && isInteger(range.type) && (range.isUnbounded || mayUnderflow(op, l.range, r.range, range))) range = Interval.unbounded(range.type);
  let order = op === '+' ? plus(l.order, r.order) : minus(l.order, r.order);
  if (order !== 'constant') {
    const lt = l.range.type, rt = r.range.type;
    const wraps = op === '+' ? (isTime(lt) && rt.kind === 'Interval') || (isTime(rt) && lt.kind === 'Interval') : isTime(lt) && rt.kind === 'Interval';
    const safe = !range.isUnbounded && !mayUnderflow(op, l.range, r.range, range);
    if (wraps || !(checked || safe)) order = 'none';
  }
  return { order, range, lexicographic: false, strict: false };
}
const fixedZone = (z: string): boolean => z === 'UTC' || z[0] === '+' || z[0] === '-';
/** Casts after which sorted input is still sorted. */
function keepsOrder(from: DataType, to: DataType): boolean {
  if (typeEquals(from, to) || ((isNumeric(from) || from.kind === 'Boolean') && isNumeric(to))) return true;
  const date = (t: DataType): boolean => t.kind === 'Date32' || t.kind === 'Date64';
  if (date(from)) return date(to) || (to.kind === 'Timestamp' && to.tz === null);
  if (from.kind === 'Timestamp') {
    if (to.kind === 'Date32') return from.tz === null || fixedZone(from.tz);
    return to.kind === 'Date64' || (to.kind === 'Timestamp' && (from.tz !== null || to.tz === null || fixedZone(to.tz)));
  }
  if (from.kind === 'Time32') return isTime(to);
  return (from.kind === 'Time64' && to.kind === 'Time64') || (from.kind === 'Duration' && to.kind === 'Duration');
}
/** Properties of an expression, given those of its children. May throw when the children's ranges make no sense for it. */
export function propertiesOf(e: PhysicalExpr, c: readonly ExprProperties[]): ExprProperties {
  switch (e.kind) {
    case 'literal': return { order: 'constant', range: Interval.of(e.value, e.value), lexicographic: true, strict: true };
    case 'subquery': return { ...unknownProperties(), order: 'constant' };
    case 'negative': {
      const { order, range } = c[0]!, t = range.type;
      const wraps = t.kind === 'Null' || (isSigned(t) && (range.lower.isNull || range.lower.value === MIN[t.kind]));
      return { order: order !== 'constant' && wraps ? 'none' : negated(order), range: negateBounds(range), lexicographic: false, strict: false };
    }
    case 'cast': {
      const range = Interval.unbounded(e.to), from = c[0]!.range.type, wider = widens(from, e.to) && !typeEquals(from, D.Null);
      if (!wider && (e.safe || !keepsOrder(from, e.to))) return unknownProperties(range);
      return { ...c[0]!, range, strict: c[0]!.strict && wider };
    }
    case 'binary': {
      const l = c[0]!, r = c[1]!, of = (order: Order, range: Interval): ExprProperties => ({ order, range, lexicographic: false, strict: false });
      switch (e.op) {
        case '+': case '-': return arithmetic(e.op, l, r, e.checked);
        case '>': return of(greater(l.order, r.order), l.range.gt(r.range));
        case '>=': return of(greater(l.order, r.order), l.range.gtEq(r.range));
        case '<': return of(greater(r.order, l.order), l.range.lt(r.range));
        case '<=': return of(greater(r.order, l.order), l.range.ltEq(r.range));
        case 'AND': return of(kleene(l.order, r.order, (o) => o.descending === o.nullsFirst), l.range.and(r.range));
        case 'OR': return of(kleene(l.order, r.order, (o) => o.descending !== o.nullsFirst), l.range.or(r.range));
        default: return unknownProperties();
      }
    }
    case 'call': {
      const f = e.func.ordering, lexicographic = f?.lexicographic?.(c) ?? false;
      const order = f?.order ? f.order(c) : !lexicographic ? 'none' : c.length === 0 ? 'constant' : c.every((x) => sameOrder(x.order, c[0]!.order)) ? c[0]!.order : 'none';
      let range = f?.bounds?.(c.map((x) => x.range)) ?? Interval.unbounded(D.Null);
      if (range.type.kind === 'Null') range = Interval.unbounded(e.returnField.type);
      return { order, range, lexicographic, strict: f?.strict?.(c) ?? false };
    }
    default: return unknownProperties();
  }
}
const MIN: Partial<Record<string, number | bigint>> = { Int8: -128, Int16: -32768, Int32: -2147483648, Int64: -(2n ** 63n) };
export const sameOrder = (a: Order, b: Order): boolean => (isOrdered(a) && isOrdered(b) ? sameOptions(a, b) : a === b);

const refers = (e: PhysicalExpr, to: PhysicalExpr): boolean => e.equals(to) || e.children().some((c) => refers(c, to));
export { refers };
const ranges = new WeakMap<Schema, Map<string, Interval>>();
/** Any value of the expression's type. */
export function anyValue(e: PhysicalExpr, s: Schema): Interval {
  let m = ranges.get(s);
  if (m === undefined) ranges.set(s, (m = new Map()));
  let r = m.get(e.key);
  if (r === undefined) m.set(e.key, (r = Interval.unbounded(e.typeOf(s))));
  return r;
}
/** Properties of an expression when only the given expressions are known to be sorted. Null when they cannot be worked out. */
export function propertiesGiven(e: PhysicalExpr, sorted: readonly PhysicalSortKey[], s: Schema): ExprProperties | null {
  const go = (x: PhysicalExpr): ExprProperties => {
    const k = sorted.find((o) => o.expr.equals(x));
    if (k !== undefined) return { order: k, range: anyValue(x, s), lexicographic: false, strict: true };
    if (x.kind === 'column') return { order: 'none', range: anyValue(x, s), lexicographic: false, strict: true };
    return propertiesOf(x, x.children().map(go));
  };
  try { return go(e); } catch { return null; }
}
