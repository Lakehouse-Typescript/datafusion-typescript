import { valueType } from './datatype.ts';
import { Vector, storageOf, isBig } from './vector.ts';
import { cmpRaw, cmpStr } from './compare.ts';
import { radix } from './radix.ts';
import { manyDistinct, orderStrings } from './sort-strings.ts';

/** How one column is sorted. */
export interface SortOptions { descending: boolean; nullsFirst: boolean }
/** A column to sort by. The ones that follow decide between rows that are equal in it. */
export interface SortColumn extends SortOptions { values: Vector }

const buf = new Float64Array(1), words = new Uint32Array(buf.buffer);
const LOW_WORD = new Uint32Array(BigUint64Array.of(1n).buffer)[0] === 1 ? 0 : 1;
const HIGH_WORD = 1 - LOW_WORD;
const SURROGATE = /[\ud800-\udfff]/;

/** Sort keys as unsigned words, least significant first; comparing words compares values. */
function keyWords(c: SortColumn, n: number): Uint32Array[] | null {
  let v = c.values;
  if (storageOf(valueType(v.type)) === 'null') return [];
  const flip = c.descending ? 0xffffffff : 0;
  if (v.codes !== null) {
    const d = v.dict!;
    if (d.length <= n * 2) {
      const rank = ranks(d, c.descending), out = new Uint32Array(n), codes = v.codes, valid = v.validity, dv = d.validBytes();
      if (rank === null) return null;
      const nullKey = c.nullsFirst ? 0 : d.length + 1;
      for (let i = 0; i < n; i++) { const k = codes[i]!; out[i] = (valid !== null && valid[i] === 0) || (dv !== null && dv[k] === 0) ? nullKey : rank[k]! + 1; }
      return [out];
    }
    v = v.plain();
  }
  const valid = v.validBytes(), nulls = valid === null ? null : new Uint32Array(n);
  if (nulls !== null) { const nk = c.nullsFirst ? 0 : 2; for (let i = 0; i < n; i++) nulls[i] = valid![i] === 1 ? 1 : nk; }
  const tail = nulls === null ? [] : [nulls];
  switch (storageOf(v.type)) {
    case 'bool': case 'u8': case 'u16': case 'u32': { const d = v.data as Uint32Array, o = new Uint32Array(n); for (let i = 0; i < n; i++) o[i] = valid !== null && valid[i] === 0 ? 0 : d[i]! ^ flip; return [o, ...tail]; }
    case 'i8': case 'i16': case 'i32': { const d = v.data as Int32Array, o = new Uint32Array(n); for (let i = 0; i < n; i++) o[i] = valid !== null && valid[i] === 0 ? 0 : d[i]! ^ 0x80000000 ^ flip; return [o, ...tail]; }
    case 'wide': {
      if (isBig(v.data)) {
        if (Array.isArray(v.data)) { return null; } // Decimal128 and Decimal256
        const bias = v.type.kind === 'UInt64' ? 0 : 0x80000000;
        return [...integerWords(v.data, n, valid, flip, bias), ...tail];
      }
      // Exact integers: subtracting the minimum often leaves a single word.
      const d = v.data as Float64Array;
      let min = Infinity, max = -Infinity;
      for (let i = 0; i < n; i++) { if (valid !== null && valid[i] === 0) continue; const x = d[i]!; if (x < min) min = x; if (x > max) max = x; }
      if (min === Infinity) return tail;
      if (max - min < 4294967296) { const o = new Uint32Array(n); for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) o[i] = c.descending ? max - d[i]! : d[i]! - min; return [o, ...tail]; }
      return doubles(d, n, valid, flip, tail);
    }
    case 'f16': case 'f32': case 'f64': return doubles(v.data as Float64Array, n, valid, flip, tail);
    case 'str': {
      const rank = ranks(v, c.descending)!, o = new Uint32Array(n), nk = c.nullsFirst ? 0 : 0xffffffff;
      for (let i = 0; i < n; i++) o[i] = valid !== null && valid[i] === 0 ? nk : rank[i]! + 1;
      return [o];
    }
    default: return null;
  }
}
/** Read both words directly from the slice. Only the high word carries the sign. */
function integerWords(data: BigInt64Array | BigUint64Array, n: number, valid: Uint8Array | null, flip: number, bias: number): Uint32Array[] {
  const d = new Uint32Array(data.buffer, data.byteOffset, 2 * n);
  const lo = new Uint32Array(n), first = d[HIGH_WORD]!;
  let changed = 0;
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) { continue; }
    lo[i] = d[2 * i + LOW_WORD]! ^ flip;
    changed |= d[2 * i + HIGH_WORD]! ^ first;
  }
  // Nearby IDs and timestamps often share the upper 32 bits.
  if (changed === 0) { return [lo]; }
  const hi = new Uint32Array(n);
  for (let i = 0; i < n; i++) {
    if (valid === null || valid[i] === 1) { hi[i] = d[2 * i + HIGH_WORD]! ^ bias ^ flip; }
  }
  return [lo, hi];
}
function doubles(d: Float64Array, n: number, valid: Uint8Array | null, flip: number, tail: Uint32Array[]): Uint32Array[] {
  const lo = new Uint32Array(n), hi = new Uint32Array(n);
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    const x = d[i]!;
    buf[0] = x;
    let l = words[0]!, h = words[1]!;
    if (x !== x) { l = 0xffffffff; h = 0xffffffff; } else if (h & 0x80000000) { l = ~l; h = ~h; } else h ^= 0x80000000;
    lo[i] = l ^ flip; hi[i] = h ^ flip;
  }
  return [lo, hi, ...tail];
}

/** The position of each value among the sorted distinct values. */
function ranks(v: Vector, desc: boolean): Uint32Array | null {
  const n = v.length, out = new Uint32Array(n);
  if (storageOf(v.type) === 'str') {
    const d = v.data as string[], valid = v.validity;
    if (manyDistinct(d)) return ranksInOrder(d, valid, desc);
    const seen = new Map<string, number>(), distinct: string[] = [], ids = new Uint32Array(n);
    let odd = false;
    for (let i = 0; i < n; i++) {
      if (valid !== null && valid[i] === 0) continue;
      const s = d[i]!;
      let id = seen.get(s);
      if (id === undefined) { id = distinct.length; seen.set(s, id); distinct.push(s); if (!odd && SURROGATE.test(s)) odd = true; }
      ids[i] = id;
    }
    const sorted = distinct.slice();
    if (odd) sorted.sort(cmpStr); else sorted.sort();
    const rank = new Uint32Array(sorted.length), top = sorted.length - 1;
    for (let r = 0; r < sorted.length; r++) rank[seen.get(sorted[r]!)!] = desc ? top - r : r;
    for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) out[i] = rank[ids[i]!]!;
    return out;
  }
  if (v.codes !== null) return null;
  const idx = sortIndices([{ values: v, descending: desc, nullsFirst: true }], n);
  const cmp = rowComparator([{ values: v, descending: false, nullsFirst: true }]);
  let r = 0;
  for (let i = 0; i < n; i++) { if (i > 0 && cmp(idx[i - 1]!, idx[i]!) !== 0) r++; out[idx[i]!] = r; }
  return out;
}

function ranksInOrder(d: readonly string[], valid: Uint8Array | null, desc: boolean): Uint32Array {
  const n = d.length, out = new Uint32Array(n);
  let k = 0;
  const rows = new Int32Array(n);
  for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) rows[k++] = i;
  const order = orderStrings(d, rows.subarray(0, k));
  let rank = 0;
  for (let i = 1; i < k; i++) { if (d[order[i]!] !== d[order[i - 1]!]) rank++; out[order[i]!] = rank; }
  if (desc) for (let i = 0; i < k; i++) out[rows[i]!] = rank - out[rows[i]!]!;
  return out;
}

/** Orders two rows by the sort columns. */
export function rowComparator(cols: readonly SortColumn[]): (a: number, b: number) => number {
  const cs = cols.map((c) => {
    const v = c.values, sign = c.descending ? -1 : 1, nf = c.nullsFirst ? -1 : 1, t = valueType(v.type), inside = nf === sign ? 1 : -1; // nulls inside nested values go where the outer ones go
    return (a: number, b: number): number => {
      const x = v.get(a), y = v.get(b);
      if (x === null || y === null) return x === y ? 0 : x === null ? nf : -nf;
      return sign * cmpRaw(t, x, y, inside, true);
    };
  });
  if (cs.length === 1) return cs[0]!;
  return (a, b) => { for (const c of cs) { const r = c(a, b); if (r !== 0) return r; } return 0; };
}

/** Row positions in sorted order. Equal rows keep their input order. */
export function sortIndices(cols: readonly SortColumn[], n: number): Int32Array {
  const idx = new Int32Array(n);
  for (let i = 0; i < n; i++) idx[i] = i;
  if (n < 2 || cols.length === 0) return idx;
  if (n > 48) {
    const all: Uint32Array[] = [];
    let ok = true;
    for (let k = cols.length - 1; k >= 0 && ok; k--) { const w = keyWords(cols[k]!, n); if (w === null) ok = false; else all.push(...w); }
    if (ok) return radix(all, idx, n);
  }
  const cmp = rowComparator(cols);
  return Int32Array.from(Array.from(idx).sort(cmp));
}
