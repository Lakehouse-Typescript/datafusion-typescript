// Ported from Apache DataFusion's physical-plan/joins/utils.rs (Apache-2.0).
/* Rows without a match, for joins that keep them. All functions get the probe rows of matches in rising order. */

/** Pairs of rows: `li[k]` of the left input with `ri[k]` of the right one; -1 stands for a row of nulls. */
export interface Pairs { readonly li: Int32Array; readonly ri: Int32Array }

/** The rows from `from` up to `to` that are not in `rows`. */
export function unmatched(rows: Int32Array, from: number, to: number): Int32Array {
  const out = new Int32Array(Math.max(0, to - from));
  let m = 0, next = from;
  for (let k = 0; k < rows.length; k++) { const i = rows[k]!; if (i < from) continue; for (; next < i; next++) out[m++] = next; next = i + 1; }
  for (; next < to; next++) out[m++] = next;
  return out.subarray(0, m);
}
/** The rows from `from` on that are in `rows`, each once. */
export function matched(rows: Int32Array, from: number): Int32Array {
  const out = new Int32Array(rows.length);
  let m = 0, last = from - 1;
  for (let k = 0; k < rows.length; k++) { const i = rows[k]!; if (i > last) out[m++] = last = i; }
  return out.subarray(0, m);
}
/** Adds the right rows without a match, with nulls for the left: at the end, or between the others if their order counts. */
export function withUnmatched({ li, ri }: Pairs, from: number, to: number, inOrder: boolean): Pairs {
  const rest = unmatched(ri, from, to), n = ri.length;
  if (rest.length === 0) return { li, ri };
  const l = new Int32Array(n + rest.length), r = new Int32Array(n + rest.length);
  if (!inOrder) { l.set(li); r.set(ri); l.fill(-1, n); r.set(rest, n); return { li: l, ri: r }; }
  for (let k = 0, a = 0, b = 0; k < l.length; k++) {
    if (b >= rest.length || (a < n && ri[a]! < rest[b]!)) { l[k] = li[a]!; r[k] = ri[a++]!; } else { l[k] = -1; r[k] = rest[b++]!; }
  }
  return { li: l, ri: r };
}
/** One byte for each row from `from` up to `to`: whether it is in `rows`. */
export function marks(rows: Int32Array, from: number, to: number): Uint8Array {
  const out = new Uint8Array(Math.max(0, to - from));
  for (let k = 0; k < rows.length; k++) { const i = rows[k]!; if (i >= from) out[i - from] = 1; }
  return out;
}
export const range = (from: number, to: number): Int32Array => { const out = new Int32Array(Math.max(0, to - from)); for (let i = 0; i < out.length; i++) out[i] = from + i; return out; };
/** Positions of the bytes equal to `want`. */
export function rowsWhere(flags: Uint8Array, want: 0 | 1): Int32Array {
  const out = new Int32Array(flags.length);
  let m = 0;
  for (let i = 0; i < flags.length; i++) { out[m] = i; m += flags[i] === want ? 1 : 0; }
  return out.subarray(0, m);
}
