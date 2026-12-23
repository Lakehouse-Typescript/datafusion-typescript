import { isFloat, valueType } from './datatype.ts';
import { Vector, type WideData, storageOf, isBig } from './vector.ts';
import { cmpRaw, cmpStr, cmpTotal } from './compare.ts';

export interface SortOptions { descending: boolean; nullsFirst: boolean }
export interface SortColumn extends SortOptions { values: Vector }

const buf = new Float64Array(1), words = new Uint32Array(buf.buffer);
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
        if (v.type.kind === 'Decimal128' || v.type.kind === 'Decimal256') return null;
        const d = v.data as WideData, lo = new Uint32Array(n), hi = new Uint32Array(n), bias = v.type.kind === 'UInt64' ? 0 : 0x80000000;
        for (let i = 0; i < n; i++) { if (valid !== null && valid[i] === 0) continue; const b = d[i] as bigint; lo[i] = Number(b & 0xffffffffn) ^ flip; hi[i] = Number(BigInt.asUintN(32, b >> 32n)) ^ bias ^ flip; }
        return [lo, hi, ...tail];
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
    const d = v.data as string[], valid = v.validity, seen = new Map<string, number>(), distinct: string[] = [], ids = new Uint32Array(n);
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

/** Orders two rows by the sort columns. */
export function rowComparator(cols: readonly SortColumn[]): (a: number, b: number) => number {
  const cs = cols.map((c) => {
    const v = c.values, sign = c.descending ? -1 : 1, nf = c.nullsFirst ? -1 : 1, t = valueType(v.type), float = isFloat(t), inside = nf === sign ? 1 : -1; // nulls inside nested values go where the outer ones go
    return (a: number, b: number): number => {
      const x = v.get(a), y = v.get(b);
      if (x === null || y === null) return x === y ? 0 : x === null ? nf : -nf;
      return sign * (float ? cmpTotal(x as number, y as number) : cmpRaw(t, x, y, inside));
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

function radix(keys: readonly Uint32Array[], idx0: Int32Array, n: number): Int32Array {
  let idx: Int32Array = idx0, tmp: Int32Array = new Int32Array(n);
  const wide = n > 60000, bits = wide ? 16 : 8, size = 1 << bits, m = size - 1;
  const count = new Int32Array(size);
  for (const k of keys) {
    let or = 0, and = 0xffffffff;
    for (let i = 0; i < n; i++) { or |= k[i]!; and &= k[i]!; }
    const vary = (or ^ and) >>> 0;
    for (let shift = 0; shift < 32; shift += bits) {
      if (((vary >>> shift) & m) === 0) continue;
      count.fill(0);
      for (let i = 0; i < n; i++) count[(k[i]! >>> shift) & m]!++;
      let at = 0;
      for (let i = 0; i < size; i++) { const c = count[i]!; count[i] = at; at += c; }
      for (let i = 0; i < n; i++) { const j = idx[i]!; tmp[count[(k[j]! >>> shift) & m]!++] = j; }
      const t = idx; idx = tmp; tmp = t;
    }
  }
  return idx;
}

