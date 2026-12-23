/* Sorting strings that mostly differ. */
import { cmpStr } from './compare.ts';
import { radix } from './radix.ts';

/** Whether it seems that most strings occur only a few times. */
export function manyDistinct(d: readonly string[]): boolean {
  const n = d.length, step = Math.floor(n / 256);
  if (step < 4) return false;
  const seen = new Set<string>();
  for (let i = 0; i < 256; i++) seen.add(d[i * step]!);
  return seen.size > 128;
}
const FEW = 24;
/** The given rows in the order of their strings, by UTF-8 bytes. Rows with equal strings keep their order. */
export function orderStrings(d: readonly string[], rows: Int32Array): Int32Array {
  if (rows.length <= FEW) { insertion(d, rows, 0, rows.length); return rows; }
  const stack: { readonly rows: Int32Array; readonly from: number; readonly to: number; readonly skip: number }[] = [];
  let out = rows;
  const sortBy = (from: number, to: number, skip: number): void => {
    const part = out.subarray(from, to), n = to - from, high = new Uint32Array(n), low = new Uint32Array(n);
    const narrow = packBytes(d, part, skip, high, low), more = narrow ?? packUnits(d, part, skip, high, low), step = narrow === null ? 4 : 8;
    const places = new Int32Array(n);
    for (let i = 0; i < n; i++) places[i] = i;
    const order = radix([low, high], places, n), sorted = new Int32Array(n);
    for (let i = 0; i < n; i++) sorted[i] = part[order[i]!]!;
    if (n === out.length) out = sorted; else part.set(sorted);
    if (!more) return;
    // What is equal so far goes on with the next characters.
    for (let i = 0; i < n;) {
      const h = high[order[i]!]!, l = low[order[i]!]!;
      let j = i + 1;
      while (j < n && high[order[j]!] === h && low[order[j]!] === l) j++;
      if (j - i > FEW) stack.push({ rows: out, from: from + i, to: from + j, skip: skip + step });
      else if (j - i > 1) insertion(d, out, from + i, from + j);
      i = j;
    }
  };
  sortBy(0, rows.length, 0);
  for (let s = stack.pop(); s !== undefined; s = stack.pop()) sortBy(s.from, s.to, s.skip);
  return out;
}
/** Packs eight characters after the first `skip`. Returns whether there are more, or null if some do not fit into bytes. */
function packBytes(d: readonly string[], rows: Int32Array, skip: number, high: Uint32Array, low: Uint32Array): boolean | null {
  let all = 0, longest = 0;
  for (let i = 0; i < rows.length; i++) {
    const s = d[rows[i]!]!, n = s.length;
    if (n > longest) longest = n;
    let h = 0, l = 0;
    if (n >= skip + 8) {
      const a = s.charCodeAt(skip), b = s.charCodeAt(skip + 1), c = s.charCodeAt(skip + 2), e = s.charCodeAt(skip + 3), f = s.charCodeAt(skip + 4), g = s.charCodeAt(skip + 5), o = s.charCodeAt(skip + 6), p = s.charCodeAt(skip + 7);
      all |= a | b | c | e | f | g | o | p;
      h = (a << 24) | (b << 16) | (c << 8) | e; l = (f << 24) | (g << 16) | (o << 8) | p;
    } else {
      for (let k = skip; k < n; k++) { const c = s.charCodeAt(k), at = k - skip; all |= c; if (at < 4) h |= c << (24 - 8 * at); else l |= c << (56 - 8 * at); }
    }
    high[i] = h; low[i] = l;
  }
  return all > 255 ? null : longest > skip + 8;
}
/** The same with four characters of any kind. Surrogates stand for characters that come after all others. */
function packUnits(d: readonly string[], rows: Int32Array, skip: number, high: Uint32Array, low: Uint32Array): boolean {
  let longest = 0;
  for (let i = 0; i < rows.length; i++) {
    const s = d[rows[i]!]!, n = s.length, end = Math.min(n, skip + 4);
    if (n > longest) longest = n;
    let h = 0, l = 0;
    for (let k = skip; k < end; k++) {
      const u = s.charCodeAt(k), c = u < 0xd800 ? u : u < 0xe000 ? u + 0x2000 : u - 0x800;
      if (k - skip < 2) h |= c << (16 - 16 * (k - skip)); else l |= c << (48 - 16 * (k - skip));
    }
    high[i] = h; low[i] = l;
  }
  return longest > skip + 4;
}
function insertion(d: readonly string[], rows: Int32Array, from: number, to: number): void {
  for (let i = from + 1; i < to; i++) {
    const r = rows[i]!, s = d[r]!;
    let j = i;
    while (j > from && cmpStr(d[rows[j - 1]!]!, s) > 0) { rows[j] = rows[j - 1]!; j--; }
    rows[j] = r;
  }
}
