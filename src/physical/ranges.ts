// Ported from Apache DataFusion's physical-expr/intervals/cp_solver.rs and analysis.rs (Apache-2.0).
/* Which values columns can have where a condition holds, and what share of rows that leaves. */
import { type DataType, type Schema, isFloat, isInteger } from '../arrow/datatype.ts';
import { scalarEq, zeroOf } from '../arrow/scalar.ts';
import { Scalar } from '../arrow/vector.ts';
import { Interval, applyOperator, cardinalityRatio, negateBounds, propagateArithmetic, propagateComparison } from '../logical/interval.ts';
import { internalErr, notImpl } from '../util/errors.ts';
import { type Binary, type PhysicalExpr, widens } from './expr.ts';
import { mayUnderflow } from './order.ts';
import type { ColumnStatistics, Precision } from './statistics.ts';

interface Node { readonly expr: PhysicalExpr; readonly children: readonly Node[]; range: Interval }
const isArithmetic = (op: string): boolean => op === '+' || op === '-' || op === '*' || op === '/';
const COMPARISONS = new Set(['=', '!=', '<', '<=', '>', '>=']);
const mayWrap = (e: Binary, l: Interval, r: Interval, result: Interval): boolean => !e.checked && isInteger(result.type) && (e.op === '+' || e.op === '-' || e.op === '*') && (result.isUnbounded || mayUnderflow(e.op, l, r, result));

function boundsOf(e: PhysicalExpr, c: readonly Interval[]): Interval {
  switch (e.kind) {
    case 'binary': { const r = applyOperator(e.op, c[0]!, c[1]!); return mayWrap(e, c[0]!, c[1]!, r) ? Interval.unbounded(r.type) : r; }
    case 'cast': return c[0]!.cast(e.to, e.safe);
    case 'negative': return negateBounds(c[0]!);
    case 'not': return c[0]!.not();
    case 'call': { const r = e.func.ordering?.bounds?.(c); return r && r.type.kind !== 'Null' ? r : Interval.unbounded(e.returnField.type); }
    default: throw notImpl(`Not implemented for ${e}`);
  }
}
const keepsRange = (from: DataType, to: DataType): boolean => widens(from, to) || (isInteger(from) && isInteger(to)) || (from.kind === 'Float32' && to.kind === 'Float64');
/** Ranges of the children for which the parent's range is possible: null if there are none, empty if nothing is learned. */
function narrow(e: PhysicalExpr, range: Interval, c: readonly Interval[]): readonly Interval[] | null {
  switch (e.kind) {
    case 'binary': {
      const [l, r] = c as [Interval, Interval], { op } = e;
      if (isInteger(l.type) && isInteger(r.type) && isArithmetic(op)) {
        const zero = (i: Interval): boolean => i.containsValue(zeroOf(i.type));
        if (op === '/' || (op === '*' && zero(range) && (zero(l) || zero(r))) || mayWrap(e, l, r, applyOperator(op, l, r))) return [];
      }
      if (op === 'AND' || op === 'OR') {
        // For OR the same rules hold with true and false exchanged.
        const T = op === 'AND' ? Interval.TRUE : Interval.FALSE, F = op === 'AND' ? Interval.FALSE : Interval.TRUE;
        if (range.equals(T)) return l.equals(F) || r.equals(F) ? null : [T, T];
        if (!range.equals(F)) return [];
        if (l.equals(T) && r.equals(Interval.TRUE_OR_FALSE)) return [T, F];
        return r.equals(T) && l.equals(Interval.TRUE_OR_FALSE) ? [F, T] : [];
      }
      return COMPARISONS.has(op) ? propagateComparison(op, range, l, r) : propagateArithmetic(op, range, l, r);
    }
    case 'cast': return keepsRange(c[0]!.type, e.to) ? [range.cast(c[0]!.type)] : [];
    case 'negative': { const r = c[0]!.intersect(negateBounds(range)); return r === null ? null : [r]; }
    case 'not': { const r = c[0]!.intersect(range.not()); return r === null ? null : [r]; }
    case 'call': return e.func.ordering?.propagate?.(range, c) ?? [];
    default: return [];
  }
}
/** The parts of an expression with the range of values of each. Equal parts share a node. */
export class RangeGraph {
  private readonly root: Node;
  private readonly nodes = new Map<string, Node>();
  /** Children before parents. */
  private readonly upwards: Node[] = [];
  /** Expressions in `leaves` are not taken apart. */
  constructor(e: PhysicalExpr, s: Schema, leaves: readonly PhysicalExpr[] = []) {
    const stop = new Set(leaves.map((x) => x.key));
    const make = (x: PhysicalExpr): Node => {
      const old = this.nodes.get(x.key);
      if (old !== undefined) return old;
      const children = stop.has(x.key) ? [] : x.children().map(make);
      const n: Node = { expr: x, children, range: x.kind === 'literal' ? Interval.of(x.value, x.value) : Interval.unbounded(x.typeOf(s)) };
      this.nodes.set(x.key, n);
      this.upwards.push(n);
      return n;
    };
    this.root = make(e);
  }
  set(e: PhysicalExpr, range: Interval): void { const n = this.nodes.get(e.key); if (n !== undefined) n.range = range; }
  get(e: PhysicalExpr): Interval | null { return this.nodes.get(e.key)?.range ?? null; }
  /** Works out all ranges, given that the whole expression has a value in `given`. */
  solve(given: Interval): 'nothing learned' | 'impossible' | 'narrowed' {
    for (const n of this.upwards) if (n.children.length > 0) n.range = boundsOf(n.expr, n.children.map((c) => c.range));
    const { root } = this;
    if (given.contains(root.range).equals(Interval.TRUE)) return 'nothing learned';
    if (root.range.contains(given).equals(Interval.FALSE)) return 'impossible';
    const top = root.range.intersect(given);
    if (top === null) return 'impossible';
    root.range = top;
    const seen = new Set([root]), queue = [root];
    for (let at = 0; at < queue.length; at++) {
      const n = queue[at]!, { children, expr } = n;
      for (let i = children.length - 1; i >= 0; i--) if (!seen.has(children[i]!)) { seen.add(children[i]!); queue.push(children[i]!); }
      if (children.length === 0) continue;
      if (n.range.equals(Interval.TRUE) && expr.kind === 'binary' && expr.op === 'OR') throw notImpl('OR operator cannot yet propagate true intervals');
      const rs = narrow(expr, n.range, children.map((c) => c.range));
      if (rs === null) return 'impossible';
      rs.forEach((r, i) => { children[i]!.range = r; });
    }
    return 'narrowed';
  }
}

const SUPPORTED = new Set(['+', '-', 'AND', '>', '>=', '<', '<=', '=', '*', '/']);
/** Whether columns of a type have ranges that can be computed with. */
export const supportedType = (t: DataType): boolean => isInteger(t) || (isFloat(t) && t.kind !== 'Float16') || t.kind === 'Date32' || t.kind === 'Date64' || t.kind === 'Timestamp';
/** Whether ranges say something about an expression. */
export function hasRanges(e: PhysicalExpr, s: Schema): boolean {
  switch (e.kind) {
    case 'binary': return SUPPORTED.has(e.op) && hasRanges(e.left, s) && hasRanges(e.right, s);
    case 'column': { const f = s.fields.find((x) => x.name === e.name); return f !== undefined && supportedType(f.type); }
    case 'literal': return supportedType(e.value.type);
    case 'cast': return supportedType(e.to) && hasRanges(e.expr, s);
    case 'negative': return hasRanges(e.expr, s);
    default: return false;
  }
}
/** Ranges of all columns after filtering, null where there are no rows left. */
export interface Analysis { readonly ranges: readonly (Interval | null)[]; readonly selectivity: number }
export const rangeOf = (c: ColumnStatistics, t: DataType): Interval => Interval.of(c.min?.value ?? Scalar.null(t), c.max?.value ?? Scalar.null(t));
export function analyze(predicate: PhysicalExpr, s: Schema, columns: readonly ColumnStatistics[]): Analysis {
  const before = columns.map((c, i) => rangeOf(c, s.fields[i]!.type));
  if (before.length === 0) return { ranges: [], selectivity: 1 };
  const graph = new RangeGraph(predicate, s), used: { readonly expr: PhysicalExpr; readonly index: number }[] = [];
  const seen = new Set<string>();
  const visit = (e: PhysicalExpr): void => {
    if (e.kind === 'column') { if (!seen.has(e.key) && s.fields[e.index]?.name === e.name) { seen.add(e.key); used.push({ expr: e, index: e.index }); } } else e.children().forEach(visit);
  };
  visit(predicate);
  for (const u of used) graph.set(u.expr, before[u.index]!);
  const outcome = graph.solve(Interval.TRUE);
  if (outcome === 'impossible') return { ranges: before.map(() => null), selectivity: 0 };
  if (outcome === 'nothing learned') return { ranges: before, selectivity: 1 };
  const after = before.slice();
  for (const u of used) after[u.index] = graph.get(u.expr)!;
  let selectivity = 1;
  after.forEach((r, i) => { selectivity *= shareOf(before[i]!, r, columns[i]!.distinct); });
  if (!(selectivity >= 0 && selectivity <= 1)) throw internalErr(`Assertion failed: (0.0..=1.0).contains(&selectivity): Selectivity is out of limit: ${selectivity}`);
  return { ranges: after, selectivity };
}
function shareOf(before: Interval, after: Interval, distinct: Precision<number>): number {
  const single = !after.lower.isNull && scalarEq(after.lower, after.upper);
  if (distinct !== null && distinct.value > 0 && single && !(scalarEq(before.lower, before.upper) && scalarEq(before.lower, after.lower))) return 1 / distinct.value;
  return cardinalityRatio(before, after);
}
