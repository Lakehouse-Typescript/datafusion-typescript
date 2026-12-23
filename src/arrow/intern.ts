import { type DataType, isFloat, valueType } from './datatype.ts';
import { Vector, type NumData, type Raw, type WideData, UnionValue, storageOf, isBig, concat } from './vector.ts';
import { IntervalValue } from '../util/time.ts';

const f64 = new Float64Array(1), i32 = new Int32Array(f64.buffer);
/** Mixes the bits of a double into 32 bits. */
export function hashNumber(x: number): number {
  f64[0] = x;
  let h = Math.imul(i32[0]! ^ Math.imul(i32[1]!, 0x9e3779b1), 0x85ebca6b);
  h ^= h >>> 15;
  return Math.imul(h, 0xc2b2ae35) ^ (h >>> 13);
}
/** Text that two values share exactly when SQL calls them equal (nulls and NaNs included). */
export function keyText(v: Raw): string {
  if (v === null) return 'n';
  switch (typeof v) {
    case 'string': return `s${v.length}:${v}`;
    case 'number': return v === 0 ? '0' : `${v},`;
    case 'bigint': return `${v},`;
    case 'boolean': return v ? 't' : 'f';
    default:
      if (v instanceof Vector) { let s = `[${v.length}:`; for (let i = 0; i < v.length; i++) s += keyText(v.get(i)); return s; }
      if (v instanceof Uint8Array) return `b${v.length}:${Buffer.from(v.buffer, v.byteOffset, v.length).toString('latin1')}`;
      if (v instanceof IntervalValue) return `i${v.months},${v.days},${v.nanos};`;
      if (v instanceof UnionValue) return `u${v.typeId}:${keyText(v.value)}`;
      { let s = '{'; for (const x of v) s += keyText(x); return s; }
  }
}

/** Like `keyText`, but tells -0 from 0 as Arrow's own equality does. */
export const exactText = (v: Raw): string =>
  Object.is(v, -0) ? '-0,' : v instanceof Vector ? `[${v.length}:${Array.from(v, exactText).join('')}` : Array.isArray(v) ? `{${v.map(exactText).join('')}` : keyText(v);
/** Whether a column of floats has a -0. */
export function hasNegZero(v: Vector): boolean { const d = v.data as NumData; for (let i = 0; i < d.length; i++) if (d[i] === 0 && Object.is(d[i], -0)) return true; return false; }
/** The same values with every -0 turned into 0. */
export function withoutNegZero(v: Vector): Vector {
  if (v.codes !== null) { const d = withoutNegZero(v.dict!); return d === v.dict ? v : Vector.encoded(v.type, v.codes, d, v.validity); }
  if (isFloat(valueType(v.type))) return hasNegZero(v) ? new Vector(v.type, v.length, (v.data as Float64Array).map((x) => x + 0), v.validity) : v;
  if (v.children.length === 0 || v.type.kind === 'Union') return v;
  const kids = v.children.map(withoutNegZero);
  return kids.every((k, i) => k === v.children[i]) ? v : new Vector(v.type, v.length, v.data, v.validity, v.offsets, kids);
}

/** The rows where the ids from `from` up to `to` appear first. Ids are given out in the order of rows. */
function firstRows(ids: Int32Array, from: number, to: number): Int32Array {
  const out = new Int32Array(to - from);
  for (let i = 0, id = from; id < to; i++) if (ids[i] === id) out[id++ - from] = i;
  return out;
}

/** The low and high 32 bits of 64-bit integers, one after the other. */
const halves = (d: BigInt64Array | BigUint64Array): Int32Array => new Int32Array(d.buffer, d.byteOffset, d.length * 2);
function hashLong(lo: number, hi: number): number {
  const h = Math.imul(lo ^ Math.imul(hi, 0x9e3779b1), 0x85ebca6b);
  return Math.imul(h ^ (h >>> 15), 0xc2b2ae35) ^ (h >>> 13);
}
/** Ids of 64-bit integers that doubles cannot hold. */
class LongTable {
  private size = 0;
  /** Low half, high half and id of each number. */
  private items = new Int32Array(48);
  private slots = new Int32Array(32);
  /** The id of a number. New ones get `fresh`, unless that is -1. */
  id(lo: number, hi: number, fresh: number): number {
    const { items, slots } = this, mask = slots.length - 1;
    let h = hashLong(lo, hi) & mask, s: number;
    while ((s = slots[h]!) !== 0) {
      if (items[3 * s - 3] === lo && items[3 * s - 2] === hi) return items[3 * s - 1]!;
      h = (h + 1) & mask;
    }
    if (fresh < 0) return -1;
    slots[h] = this.size + 1;
    this.push(lo, hi, fresh);
    return fresh;
  }
  private push(lo: number, hi: number, id: number): void {
    const at = 3 * this.size++;
    if (at === this.items.length) { const more = new Int32Array(at * 2); more.set(this.items); this.items = more; }
    const { items } = this;
    items[at] = lo; items[at + 1] = hi; items[at + 2] = id;
    if (this.size * 2 <= this.slots.length) return;
    const slots = (this.slots = new Int32Array(this.slots.length * 4)), mask = slots.length - 1;
    for (let j = 0; j < this.size; j++) { let h = hashLong(items[3 * j]!, items[3 * j + 1]!) & mask; while (slots[h] !== 0) h = (h + 1) & mask; slots[h] = j + 1; }
  }
}

const DENSE = 1 << 21;
/** Gives each distinct value of a column a small integer: the first new value gets 0, the next 1, and so on. Null is a value too. */
class ColumnTable {
  readonly type: DataType;
  size = 0;
  private readonly mode: 'num' | 'str' | 'key';
  /** Direct lookup for small non-negative integers: id + 1. */
  private dense = new Int32Array(0);
  private slots = new Int32Array(0);
  private keys = new Float64Array(16);
  private keyIds = new Int32Array(16);
  private used = 0;
  private readonly map = new Map<string | bigint, number>();
  private longs: LongTable | null = null;
  nullId = -1;
  private minusZeroId = -1;
  private readonly parts: Vector[] = [];
  private lastDict: Vector | null = null;
  private lastIds = new Int32Array(0);
  /** Whether to hold on to one row of each value, for `values()`. */
  private readonly keeps: boolean;
  /** Whether -0 differs from 0. Otherwise both are kept as 0. */
  private readonly exact: boolean;

  constructor(type: DataType, keeps: boolean, exact: boolean) {
    this.type = type;
    this.keeps = keeps;
    this.exact = exact;
    const s = storageOf(valueType(type));
    this.mode = s === 'str' ? 'str' : s === 'list' || s === 'struct' || s === 'union' || s === 'bin' || s === 'interval' ? 'key' : 'num';
  }

  /** One vector holding each distinct value at its id. */
  values(): Vector {
    if (this.parts.length === 0) return Vector.empty(this.type);
    if (this.parts.length > 1) { const all = concat(this.parts.map((p) => p.plain()), valueType(this.type)); this.parts.length = 0; this.parts.push(all); }
    return this.parts[0]!;
  }

  /** Ids for each row. With `insert` off, unseen values give -1. */
  ids(v: Vector, insert: boolean): Int32Array {
    const n = v.length;
    if (v.codes !== null) {
      const d = v.dict!;
      if (d.length <= Math.max(64, n) || this.lastDict === d) {
        if (this.lastDict !== d || !insert) { this.lastIds = new Int32Array(d.length).fill(-2); this.lastDict = insert ? d : null; }
        return this.viaDict(v, insert);
      }
      v = v.plain();
    }
    const out = new Int32Array(n), before = this.size;
    this.fill(v, n, insert, out);
    if (this.keeps && this.size > before) { const rows = v.take(firstRows(out, before, this.size)); this.parts.push(this.exact ? rows : withoutNegZero(rows)); }
    return out;
  }

  private viaDict(v: Vector, insert: boolean): Int32Array {
    const n = v.length, codes = v.codes!, cache = this.lastIds, valid = v.validity, out = new Int32Array(n);
    // Resolve only entries that are used, in order of first use, so ids follow row order.
    const need: number[] = [];
    let nulls = false;
    for (let i = 0; i < n; i++) {
      if (valid !== null && valid[i] === 0) { nulls = true; continue; }
      const c = codes[i]!;
      if (cache[c] === -2) { cache[c] = -3; need.push(c); }
    }
    if (need.length > 0) {
      const part = v.dict!.take(Int32Array.from(need)), ids = this.ids(part.codes !== null ? part.plain() : part, insert);
      for (let k = 0; k < need.length; k++) cache[need[k]!] = ids[k]!;
    }
    let nid = this.nullId;
    if (nulls && nid < 0 && insert) { nid = this.nullId = this.size++; if (this.keeps) this.parts.push(Vector.nulls(valueType(this.type), 1)); }
    for (let i = 0; i < n; i++) out[i] = valid !== null && valid[i] === 0 ? nid : cache[codes[i]!]!;
    return out;
  }

  private fill(v: Vector, n: number, insert: boolean, out: Int32Array): void {
    const valid = v.validBytes();
    if (this.mode === 'num' && storageOf(v.type) !== 'null') {
      if (storageOf(v.type) === 'wide' && isBig(v.data)) return this.fillBig(v, n, insert, valid, out);
      const d = v.data as Float64Array;
      if (this.exact && isFloat(valueType(v.type)) && hasNegZero(v)) {
        for (let i = 0; i < n; i++) out[i] = valid !== null && valid[i] === 0 ? this.nullSlot(insert) : Object.is(d[i], -0) ? this.minusZeroSlot(insert) : this.one(d[i]!, insert);
        return;
      }
      let dense = this.dense;
      for (let i = 0; i < n; i++) {
        if (valid !== null && valid[i] === 0) { out[i] = this.nullSlot(insert); continue; }
        const x = d[i]!;
        const k = x | 0;
        if (k === x && k >= 0 && k < DENSE) {
          if (k < dense.length) { const c = dense[k]!; if (c !== 0) { out[i] = c - 1; continue; } }
          if (!insert) { out[i] = -1; continue; }
          if (k >= dense.length) { const g = new Int32Array(Math.min(DENSE, Math.max(256, dense.length * 2, k + 1))); g.set(dense); dense = this.dense = g; }
          out[i] = this.size;
          dense[k] = ++this.size;
          continue;
        }
        const id = this.number(x, insert);
        if (id === this.size) this.size++;
        out[i] = id;
      }
      return;
    }
    const map = this.map, text = this.exact ? exactText : keyText;
    if (this.mode === 'str' && storageOf(v.type) === 'str') {
      const d = v.data as string[];
      for (let i = 0; i < n; i++) {
        if (valid !== null && valid[i] === 0) { out[i] = this.nullSlot(insert); continue; }
        const x = d[i]!;
        let id = map.get(x);
        if (id === undefined) { if (insert) { id = this.size++; map.set(x, id); } else id = -1; }
        out[i] = id;
      }
      return;
    }
    for (let i = 0; i < n; i++) {
      const raw = v.get(i);
      if (raw === null) { out[i] = this.nullSlot(insert); continue; }
      const x = text(raw);
      let id = map.get(x);
      if (id === undefined) { if (insert) { id = this.size++; map.set(x, id); } else id = -1; }
      out[i] = id;
    }
  }
  private nullSlot(insert: boolean): number {
    if (this.nullId < 0 && insert) this.nullId = this.size++;
    return this.nullId;
  }
  private minusZeroSlot(insert: boolean): number {
    if (this.minusZeroId < 0 && insert) this.minusZeroId = this.size++;
    return this.minusZeroId;
  }
  /** The id of one number. */
  private one(x: number, insert: boolean): number {
    if (x >= 0 && x < DENSE && (x | 0) === x) {
      if (x < this.dense.length && this.dense[x] !== 0) return this.dense[x]! - 1;
      if (!insert) return -1;
      if (x >= this.dense.length) { const g = new Int32Array(Math.min(DENSE, Math.max(256, this.dense.length * 2, x + 1))); g.set(this.dense); this.dense = g; }
      this.dense[x] = this.size + 1;
      return this.size++;
    }
    const id = this.number(x, insert);
    if (id === this.size) this.size++;
    return id;
  }
  private fillBig(v: Vector, n: number, insert: boolean, valid: Uint8Array | null, out: Int32Array): void {
    const d = v.data as WideData, map = this.map;
    if (!Array.isArray(d)) {
      // Reading the halves saves making a bigint per row.
      const w = halves(d as BigInt64Array), top = d instanceof BigUint64Array ? 2 ** 32 : 0, longs = (this.longs ??= new LongTable());
      for (let i = 0; i < n; i++) {
        if (valid !== null && valid[i] === 0) { out[i] = this.nullSlot(insert); continue; }
        const lo = w[2 * i]!, hi = w[2 * i + 1]!, x = (hi < 0 ? hi + top : hi) * 4294967296 + (lo >>> 0);
        if (x <= 9007199254740991 && x >= -9007199254740991) { out[i] = this.one(x, insert); continue; }
        const id = longs.id(lo, hi, insert ? this.size : -1);
        if (id === this.size) this.size++;
        out[i] = id;
      }
      return;
    }
    for (let i = 0; i < n; i++) {
      if (valid !== null && valid[i] === 0) { out[i] = this.nullSlot(insert); continue; }
      const b = d[i] as bigint;
      if (b <= 9007199254740991n && b >= -9007199254740991n) { out[i] = this.one(Number(b), insert); continue; }
      let id = map.get(b);
      if (id === undefined) { if (insert) { id = this.size++; map.set(b, id); } else id = -1; }
      out[i] = id;
    }
  }
  /** Looks up a double; returns the current size when it was just added. */
  private number(x0: number, insert: boolean): number {
    const x = x0 === 0 ? 0 : x0;
    if (this.slots.length === 0) { if (!insert) return -1; this.slots = new Int32Array(32); }
    let slots = this.slots, mask = slots.length - 1, h = hashNumber(x) & mask;
    const nan = x !== x;
    for (;;) {
      const s = slots[h]!;
      if (s === 0) break;
      const k = this.keys[s - 1]!;
      if (k === x || (nan && k !== k)) return this.keyIds[s - 1]!;
      h = (h + 1) & mask;
    }
    if (!insert) return -1;
    if (this.used === this.keys.length) {
      const k = new Float64Array(this.used * 2), d = new Int32Array(this.used * 2);
      k.set(this.keys); d.set(this.keyIds);
      this.keys = k; this.keyIds = d;
    }
    this.keys[this.used] = x;
    this.keyIds[this.used] = this.size;
    slots[h] = ++this.used;
    if (this.used * 2 > slots.length) {
      slots = this.slots = new Int32Array(slots.length * 4);
      mask = slots.length - 1;
      for (let j = 0; j < this.used; j++) { let g = hashNumber(this.keys[j]!) & mask; while (slots[g] !== 0) g = (g + 1) & mask; slots[g] = j + 1; }
    }
    return this.size;
  }
}

/** Maps pairs of small integers to consecutive ids. */
export class PairTable {
  size = 0;
  a = new Int32Array(64);
  b = new Int32Array(64);
  private slots = new Int32Array(256);
  ids(xs: Int32Array, ys: Int32Array, insert: boolean): Int32Array {
    const n = xs.length, out = new Int32Array(n);
    let { a, b, slots } = this, mask = slots.length - 1, size = this.size;
    for (let i = 0; i < n; i++) {
      const x = xs[i]!, y = ys[i]!;
      if (x < 0 || y < 0) { out[i] = -1; continue; }
      let h = Math.imul(x, 0x9e3779b1) ^ Math.imul(y, 0x85ebca6b);
      h = (h ^ (h >>> 15)) & mask;
      let s: number;
      while ((s = slots[h]!) !== 0 && (a[s - 1] !== x || b[s - 1] !== y)) h = (h + 1) & mask;
      if (s !== 0) { out[i] = s - 1; continue; }
      if (!insert) { out[i] = -1; continue; }
      if (size === a.length) {
        const na = new Int32Array(size * 2), nb = new Int32Array(size * 2);
        na.set(a); nb.set(b);
        a = this.a = na; b = this.b = nb;
      }
      a[size] = x; b[size] = y;
      out[i] = size;
      slots[h] = ++size;
      if (size * 2 > slots.length) {
        slots = this.slots = new Int32Array(slots.length * 4);
        mask = slots.length - 1;
        for (let j = 0; j < size; j++) {
          let g = Math.imul(a[j]!, 0x9e3779b1) ^ Math.imul(b[j]!, 0x85ebca6b);
          g = (g ^ (g >>> 15)) & mask;
          while (slots[g] !== 0) g = (g + 1) & mask;
          slots[g] = j + 1;
        }
      }
    }
    this.size = size;
    return out;
  }
}

/** Numbers distinct rows of one or more key columns. Rows are equal when every column is, with null equal to null. */
export class KeyTable {
  private readonly cols: ColumnTable[];
  private readonly pairs: PairTable[];
  private readonly types: readonly DataType[];
  private rows = 0;
  /**
   * Without `keeps` the table takes less time and memory, but `keys()` is not available. With `exact` -0 and 0 are two
   * values, otherwise they are one, 0.
   */
  constructor(types: readonly DataType[], keeps = true, exact = false) {
    this.types = types;
    this.cols = types.map((t) => new ColumnTable(t, keeps, exact));
    this.pairs = types.slice(1).map(() => new PairTable());
  }
  get size(): number { return this.cols.length === 0 ? Math.min(1, this.rows) : this.cols.length === 1 ? this.cols[0]!.size : this.pairs[this.pairs.length - 1]!.size; }
  private run(vs: readonly Vector[], n: number, insert: boolean): Int32Array {
    if (vs.length === 0) { if (insert) this.rows += n; return new Int32Array(n); }
    let id = this.cols[0]!.ids(vs[0]!, insert);
    for (let k = 1; k < vs.length; k++) id = this.pairs[k - 1]!.ids(id, this.cols[k]!.ids(vs[k]!, insert), insert);
    return id;
  }
  /** The id of each row's key, adding keys not seen before. */
  intern(vs: readonly Vector[], n: number): Int32Array { return this.run(vs, n, true); }
  /** The id of each row's key, or -1 where it was never added. */
  find(vs: readonly Vector[], n: number): Int32Array { return this.run(vs, n, false); }
  /** The key columns, one row per id. */
  keys(from = 0, to = this.size): Vector[] {
    if (this.cols.length === 0) return [];
    let id: Int32Array = new Int32Array(to - from);
    for (let i = from; i < to; i++) id[i - from] = i;
    const out = new Array<Vector>(this.cols.length);
    for (let k = this.cols.length - 1; k >= 0; k--) {
      let mine = id;
      if (k > 0) {
        const p = this.pairs[k - 1]!, prev = new Int32Array(id.length);
        mine = new Int32Array(id.length);
        for (let i = 0; i < id.length; i++) { prev[i] = p.a[id[i]!]!; mine[i] = p.b[id[i]!]!; }
        id = prev;
      }
      const vals = this.cols[k]!.values();
      const t = this.types[k]!;
      const col = mine.length === vals.length && isIdentity(mine) ? vals : vals.take(mine);
      out[k] = t.kind === 'Dictionary' || t.kind === 'RunEndEncoded' ? encodedKey(t, col) : col.withType(t);
    }
    return out;
  }
  /** Bytes held by the table, roughly. */
  byteSize(): number { return this.size * 24 * Math.max(1, this.cols.length); }
}
const isIdentity = (a: Int32Array): boolean => { for (let i = 0; i < a.length; i++) if (a[i] !== i) return false; return true; };
function encodedKey(t: DataType, col: Vector): Vector {
  const p = col.codes !== null ? col.plain() : col, codes = new Int32Array(p.length);
  for (let i = 0; i < codes.length; i++) codes[i] = i;
  return Vector.encoded(t, codes, p.withValidity(null), p.validity);
}

const hashText = (s: string): number => { let h = 0x811c9dc5; for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 0x01000193); return h ^ (h >>> 15); };
const hashRaw = (v: Raw): number => (v === null ? 0x9e37 : typeof v === 'string' ? hashText(v) : typeof v === 'number' ? hashNumber(v === 0 ? 0 : v) : typeof v === 'bigint' ? hashBig(v) : hashText(keyText(v)));
const hashBig = (v: bigint): number => (v >= -9223372036854775808n && v <= 18446744073709551615n ? hashLong(Number(BigInt.asIntN(32, v)), Number(BigInt.asIntN(32, v >> 32n))) : hashText(keyText(v)));
/** A hash per row over all columns. Rows with equal values get the same one, however the columns are stored. */
export function hashRows(vs: readonly Vector[], n: number): Uint32Array {
  const out = new Uint32Array(n);
  for (const v of vs) {
    const add = (i: number, h: number): void => { const x = Math.imul(out[i]! ^ h, 0x85ebca6b); out[i] = x ^ (x >>> 13); };
    if (v.codes !== null) {
      const d = hashRows([v.dict!], v.dict!.length), { codes, validity } = v, none = hashRows([new Vector(v.type, 1, new Float64Array(1), new Uint8Array(1))], 1)[0]!;
      for (let i = 0; i < n; i++) add(i, validity !== null && validity[i] === 0 ? none : d[codes[i]!]!);
      continue;
    }
    const s = storageOf(v.type);
    // One more round, so that plain and encoded columns agree.
    const mix = (h: number): number => { const x = Math.imul(h, 0x85ebca6b); return (x ^ (x >>> 13)) >>> 0; };
    if (v.data instanceof Float64Array && s !== 'str') {
      const { data, validity } = v;
      for (let i = 0; i < n; i++) { const x = data[i]!; add(i, mix(validity !== null && validity[i] === 0 ? 0x9e37 : hashNumber(x === 0 ? 0 : x))); }
    } else if (s === 'wide' && !Array.isArray(v.data)) {
      const { data, validity } = v, w = halves(data as BigInt64Array), top = data instanceof BigUint64Array ? 2 ** 32 : 0;
      for (let i = 0; i < n; i++) {
        const lo = w[2 * i]!, hi = w[2 * i + 1]!, x = (hi < 0 ? hi + top : hi) * 4294967296 + (lo >>> 0);
        add(i, mix(validity !== null && validity[i] === 0 ? 0x9e37 : x <= 9007199254740991 && x >= -9007199254740991 ? hashNumber(x) : hashLong(lo, hi)));
      }
    } else for (let i = 0; i < n; i++) add(i, mix(hashRaw(v.get(i))));
  }
  return out;
}
