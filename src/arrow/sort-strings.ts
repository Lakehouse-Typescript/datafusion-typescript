/* Sorting strings that mostly differ, by eight characters at a time. */
import { cmpStr } from './compare.ts';
import { radix } from './radix.ts';

/** Whether it seems that most strings occur only a few times. */
export function manyDistinct(d: readonly string[]): boolean {
  const step = Math.floor(d.length / 256);
  if (step < 4) return false;
  const seen = new Set<string>();
  for (let i = 0; i < 256; i++) seen.add(d[i * step]!);
  return seen.size > 128;
}
/** Up to this many are compared one by one. */
const FEW = 24;
/** What packing found: everything fits, there are more characters, some need more than a byte, or a NUL, which looks like the end of a string. */
const ALL = 0, MORE = 1, WIDE = 2, NUL = 3;
/** The given rows in the order of their strings, by UTF-8 bytes. Rows with equal strings keep their order. */
export function orderStrings(d: readonly string[], rows: Int32Array): Int32Array {
  const out = rows.slice(), todo: (readonly [from: number, to: number, skip: number])[] = [[0, out.length, 0]];
  for (let next = todo.pop(); next !== undefined; next = todo.pop()) {
    const [from, to, skip] = next, n = to - from;
    if (n <= FEW) { insertion(d, out, from, to); continue; }
    const part = out.subarray(from, to), high = new Uint32Array(n), low = new Uint32Array(n);
    let found = packBytes(d, part, skip, high, low), step = 8;
    if (found === WIDE) { found = packUnits(d, part, skip, high, low); step = 4; }
    if (found === NUL) { part.set(Array.from(part).sort((a, b) => cmpStr(d[a]!, d[b]!))); continue; }
    const places = new Int32Array(n), before = part.slice();
    for (let i = 0; i < n; i++) places[i] = i;
    const order = radix([low, high], places, n);
    for (let i = 0; i < n; i++) part[i] = before[order[i]!]!;
    if (found === MORE) for (let i = 0; i < n;) {
      const h = high[order[i]!]!, l = low[order[i]!]!, first = i++;
      while (i < n && high[order[i]!] === h && low[order[i]!] === l) i++;
      if (i - first > FEW) todo.push([from + first, from + i, skip + step]);
      else if (i - first > 1) insertion(d, out, from + first, from + i);
    }
  }
  return out;
}
/** Packs the eight characters after the first `skip` into two words. */
function packBytes(d: readonly string[], rows: Int32Array, skip: number, high: Uint32Array, low: Uint32Array): number {
  let all = 0, nul = 0, longest = 0;
  for (let i = 0; i < rows.length; i++) {
    const s = d[rows[i]!]!, n = s.length;
    if (n > longest) longest = n;
    let h = 0, l = 0;
    if (n >= skip + 8) {
      const a = s.charCodeAt(skip), b = s.charCodeAt(skip + 1), c = s.charCodeAt(skip + 2), e = s.charCodeAt(skip + 3), f = s.charCodeAt(skip + 4), g = s.charCodeAt(skip + 5), o = s.charCodeAt(skip + 6), p = s.charCodeAt(skip + 7);
      all |= a | b | c | e | f | g | o | p;
      nul |= (a - 1) | (b - 1) | (c - 1) | (e - 1) | (f - 1) | (g - 1) | (o - 1) | (p - 1);
      h = (a << 24) | (b << 16) | (c << 8) | e; l = (f << 24) | (g << 16) | (o << 8) | p;
    } else {
      for (let k = skip, at = 24; k < n; k++, at -= 8) {
        const c = s.charCodeAt(k);
        all |= c; nul |= c - 1;
        if (at >= 0) h |= c << at; else l |= c << (at + 32);
      }
    }
    high[i] = h; low[i] = l;
  }
  return all > 255 ? WIDE : nul < 0 ? NUL : longest > skip + 8 ? MORE : ALL;
}
/** The same with four characters of any kind. Surrogates stand for characters that come after all others. */
function packUnits(d: readonly string[], rows: Int32Array, skip: number, high: Uint32Array, low: Uint32Array): number {
  let nul = 0, longest = 0;
  for (let i = 0; i < rows.length; i++) {
    const s = d[rows[i]!]!, n = s.length, end = Math.min(n, skip + 4);
    if (n > longest) longest = n;
    let h = 0, l = 0;
    for (let k = skip, at = 16; k < end; k++, at -= 16) {
      const u = s.charCodeAt(k), c = u < 0xd800 ? u : u < 0xe000 ? u + 0x2000 : u - 0x800;
      nul |= u - 1;
      if (at >= 0) h |= c << at; else l |= c << (at + 32);
    }
    high[i] = h; low[i] = l;
  }
  return nul < 0 ? NUL : longest > skip + 4 ? MORE : ALL;
}
function insertion(d: readonly string[], rows: Int32Array, from: number, to: number): void {
  for (let i = from + 1; i < to; i++) {
    const r = rows[i]!, s = d[r]!;
    let j = i;
    while (j > from && cmpStr(d[rows[j - 1]!]!, s) > 0) { rows[j] = rows[j - 1]!; j--; }
    rows[j] = r;
  }
}
