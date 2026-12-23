/* Sorting many rows a part at a time, so that other work gets its turns in between. */
import { isNested, valueType } from '../arrow/datatype.ts';
import { cmpStr } from '../arrow/compare.ts';
import { type SortColumn, rowComparator, sortIndices } from '../arrow/sort.ts';
import { storageOf } from '../arrow/vector.ts';
import type { TaskContext } from '../physical/plan.ts';

/** Rows that are sorted in one go. */
const STEP = 1 << 16;
const SAMPLE = 32;
/** Characters from here on are not in the same order in JavaScript as in UTF-8. */
const HIGH = /[\ud800-\uffff]/;

/** Numbers sort fast, in time that depends on nothing but their count. Other keys take longer. */
const isSlow = ({ values: v }: SortColumn): boolean => v.codes === null && (isNested(valueType(v.type)) || storageOf(v.type) === 'str' || storageOf(v.type) === 'bin' || v.type.kind.startsWith('Decimal'));
/** Compares any row with one of the few that divide the parts. */
function dividerOrder(cols: readonly SortColumn[]): (row: number, divider: number) => number {
  const all = rowComparator(cols), { values: v, descending } = cols[0]!, { data, validity: valid } = v;
  if (v.codes !== null) return all;
  if (storageOf(v.type) === 'str') {
    const d = data as string[], less = descending ? 1 : -1, plain = new Map<number, boolean>();
    return (a, b) => {
      if (valid !== null && (valid[a] === 0 || valid[b] === 0)) return all(a, b);
      const x = d[a]!, y = d[b]!;
      if (x === y) return cols.length === 1 ? 0 : all(a, b);
      let p = plain.get(b);
      if (p === undefined) plain.set(b, (p = !HIGH.test(y)));
      return (p ? x < y : cmpStr(x, y) < 0) ? less : -less;
    };
  }
  if (data instanceof Float64Array || data instanceof Int32Array) {
    const less = descending ? 1 : -1;
    // Comparisons with NaN are false, and -0 comes before 0, so what is not clearly less or more is left to the full comparison.
    return (a, b) => { if (valid !== null && (valid[a] === 0 || valid[b] === 0)) return all(a, b); const x = data[a]!, y = data[b]!; return x < y ? less : x > y ? -less : all(a, b); };
  }
  return all;
}

/** Row positions in sorted order, as `sortIndices` gives them. */
export async function sortInSteps(cols: readonly SortColumn[], n: number, ctx: TaskContext): Promise<Int32Array> {
  if (n <= 2 * STEP || !cols.some(isSlow)) return sortIndices(cols, n);
  // Rows of a sample divide the others into parts, each of which comes before the next.
  const parts = Math.ceil(n / STEP), some = Int32Array.from({ length: parts * SAMPLE }, (_, i) => Math.floor(((i + 0.5) * n) / (parts * SAMPLE)));
  const picked = sortIndices(cols.map((c) => ({ ...c, values: c.values.take(some) })), some.length), dividers = Array.from({ length: parts - 1 }, (_, i) => some[picked[(i + 1) * SAMPLE]!]!);
  const order = dividerOrder(cols), part = new Uint16Array(n), sizes = new Int32Array(parts);
  for (let from = 0; from < n; from += STEP) {
    for (let i = from; i < Math.min(n, from + STEP); i++) {
      let lo = 0, hi = parts - 1;
      // Rows equal to a divider go after it, all of them, so that they keep their order.
      while (lo < hi) { const mid = (lo + hi) >> 1; if (order(i, dividers[mid]!) < 0) hi = mid; else lo = mid + 1; }
      part[i] = lo;
      sizes[lo]!++;
    }
    await ctx.breathe();
  }
  const starts = new Int32Array(parts), rows = new Int32Array(n);
  for (let p = 1; p < parts; p++) starts[p] = starts[p - 1]! + sizes[p - 1]!;
  const at = starts.slice();
  for (let i = 0; i < n; i++) rows[at[part[i]!]!++] = i;
  for (let p = 0; p < parts; p++) {
    const own = rows.subarray(starts[p], starts[p]! + sizes[p]!), sorted = sortIndices(cols.map((c) => ({ ...c, values: c.values.take(own) })), own.length), before = own.slice();
    for (let i = 0; i < own.length; i++) own[i] = before[sorted[i]!]!;
    await ctx.breathe();
  }
  return rows;
}
