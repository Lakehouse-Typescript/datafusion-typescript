/* Rows by group, and lists of them. */
import type { Vector } from '../../arrow/vector.ts';

/** Row positions arranged by group, keeping the order of `from` within each. Group `g` has those from `offsets[g]` to `offsets[g + 1]`. */
export function byGroup(groups: Int32Array, numGroups: number, from: Int32Array | null = null): { rows: Int32Array; offsets: Int32Array } {
  const n = from === null ? groups.length : from.length, offsets = new Int32Array(numGroups + 1), rows = new Int32Array(n);
  for (let i = 0; i < n; i++) offsets[groups[i]! + 1]!++;
  for (let g = 0; g < numGroups; g++) offsets[g + 1]! += offsets[g]!;
  const next = offsets.slice(0, numGroups);
  for (let i = 0; i < n; i++) { const r = from === null ? i : from[i]!; rows[next[groups[r]!]!++] = r; }
  return { rows, offsets };
}
/** The elements of all lists, with the group of the list each belongs to. */
export function explode(lists: Vector, groups: Int32Array, backwards = false): { items: Vector; groups: Int32Array } {
  const v = lists.plain(), o = v.offsets!;
  let n = 0;
  for (let i = 0; i < v.length; i++) if (v.isValid(i)) n += o[i + 1]! - o[i]!;
  const at = new Int32Array(n), g = new Int32Array(n);
  for (let i = 0, k = 0; i < v.length; i++) {
    if (!v.isValid(i)) continue;
    const lo = o[i]!, hi = o[i + 1]!, mine = groups[i]!;
    for (let j = lo; j < hi; j++) { at[k] = backwards ? hi - 1 - (j - lo) : j; g[k++] = mine; }
  }
  return { items: v.children[0]!.take(at), groups: g };
}
