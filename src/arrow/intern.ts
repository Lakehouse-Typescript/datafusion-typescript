import { type DataType, isFloat, valueType } from './datatype.ts';
import { GrowingBytes, widthOf } from './size.ts';
import { Vector, type NumData, type Raw, type WideData, UnionValue, storageOf, isBig, concat, seriesOf } from './vector.ts';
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
  /** Four numbers for each place: id + 1, low half, high half, and nothing. */
  private slots = new Int32Array(64);
  /** The id of a number. New ones get `fresh`, unless that is -1. */
  id(lo: number, hi: number, fresh: number): number {
    const { slots } = this, mask = slots.length - 4;
    let h = (hashLong(lo, hi) << 2) & mask, s: number;
    for (; (s = slots[h]!) !== 0; h = (h + 4) & mask) if (slots[h + 1] === lo && slots[h + 2] === hi) return s - 1;
    if (fresh < 0) return -1;
    slots[h] = fresh + 1; slots[h + 1] = lo; slots[h + 2] = hi;
    if (++this.size * 8 > slots.length) this.grow();
    return fresh;
  }
  private grow(): void {
    const old = this.slots, slots = (this.slots = new Int32Array(old.length * (old.length < 1 << 22 ? 4 : 2))), mask = slots.length - 4;
    for (let i = 0; i < old.length; i += 4) {
      if (old[i] === 0) continue;
      const lo = old[i + 1]!, hi = old[i + 2]!;
      let h = (hashLong(lo, hi) << 2) & mask;
      while (slots[h] !== 0) h = (h + 4) & mask;
      slots[h] = old[i]!; slots[h + 1] = lo; slots[h + 2] = hi;
    }
  }
}

/** Texts up to this length are hashed here. For longer ones the hash that the engine keeps with each string pays off. */
const SHORT = 64;
/** Ids of short texts. Twice as fast as a `Map` for strings that were just made, whose hash is not known yet. */
class TextTable {
  /** Texts by id. Ids that belong to other values have an empty text. */
  private readonly texts: string[] = [];
  private size = 0;
  /** Id + 1 and hash of each entry. */
  private slots: Int32Array;
  constructor(expected: number) { let n = 64; while (n < expected * 4) n *= 2; this.slots = new Int32Array(n); }
  /** The id of a text. New ones get `fresh`, unless that is -1. */
  id(x: string, fresh: number): number {
    const { slots, texts } = this, mask = slots.length - 2, g = shortHash(x);
    let h = (g << 1) & mask, s: number;
    while ((s = slots[h]!) !== 0) {
      if (slots[h + 1] === g && texts[s - 1] === x) return s - 1;
      h = (h + 2) & mask;
    }
    if (fresh < 0) return -1;
    while (texts.length < fresh) texts.push('');
    texts.push(x);
    slots[h] = fresh + 1; slots[h + 1] = g;
    if (++this.size * 4 > slots.length) this.grow();
    return fresh;
  }
  private grow(): void {
    const old = this.slots, slots = (this.slots = new Int32Array(old.length * 4)), mask = slots.length - 2;
    for (let i = 0; i < old.length; i += 2) {
      if (old[i] === 0) continue;
      let h = (old[i + 1]! << 1) & mask;
      while (slots[h] !== 0) h = (h + 2) & mask;
      slots[h] = old[i]!; slots[h + 1] = old[i + 1]!;
    }
  }
}
function shortHash(s: string): number {
  let h = 0x811c9dc5;
  for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 0x01000193);
  h = Math.imul(h ^ (h >>> 15), 0x85ebca6b);
  return h ^ (h >>> 13);
}

const DENSE = 1 << 21, DENSER = 1 << 23, DENSEST = 1 << 27;
/**
 * Numbers below this are looked up directly in a table of `size` values. A table of moderate size may be rather empty: when
 * keys are divided by their hash, each part has only few of a range, and in no order.
 */
const directly = (size: number): number => (size < 1 << 14 ? DENSE : Math.min(DENSEST, Math.max(size * 16, Math.min(DENSER, size * 128))));
/** Gives each distinct value of a column a small integer: the first new value gets 0, the next 1, and so on. Null is a value too. */
class ColumnTable {
  readonly type: DataType;
  size = 0;
  private readonly mode: 'num' | 'str' | 'key';
  /** Direct lookup for small non-negative integers: id + 1. */
  private dense = new Int32Array(0);
  /**
   * All other numbers, each at the place its hash gives or after it. A place has 16 bytes, so that finding a number takes one
   * access to memory: the number, as `keys[2 * place]`, and its id + 1, as `slots[4 * place + 2]`.
   */
  private keys = new Float64Array(0);
  private slots = new Int32Array(0);
  private used = 0;
  /** How many values are expected. */
  private expected = 0;
  private readonly map = new Map<string | bigint, number>();
  private longs: LongTable | null = null;
  private texts: TextTable | null = null;
  nullId = -1;
  private minusZeroId = -1;
  private readonly parts: Vector[] = [];
  private readonly bytes = new GrowingBytes();
  private lastDict: object | null = null;
  private seenDict: object | null = null;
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

  /** Bytes that a value takes, on average for types whose values differ in size. */
  valueBytes(): number { return widthOf(valueType(this.type)) ?? (this.size === 0 ? 0 : this.bytes.of(this.parts) / this.size); }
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
      const d = v.dict!, id = seriesOf(d);
      // A lookup cannot keep misses across inserts. Its temporary table should fit in the batch.
      if (d.length <= n || (insert && (d.length <= 64 || this.lastDict === id || this.seenDict === id))) {
        if (this.lastDict !== id || !insert) { this.lastIds = new Int32Array(d.length).fill(-2); this.lastDict = insert ? id : null; }
        else if (this.lastIds.length < d.length) { const more = new Int32Array(d.length).fill(-2); more.set(this.lastIds); this.lastIds = more; }
        return this.viaDict(v, insert);
      }
      if (insert) this.seenDict = id;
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
        if (k === x && k >= 0) {
          if (k < dense.length) { const c = dense[k]!; if (c !== 0) { out[i] = c - 1; continue; } }
          out[i] = this.one(x, insert);
          dense = this.dense;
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
      const d = v.data as string[], short = (this.texts ??= new TextTable(this.expected));
      for (let i = 0; i < n; i++) {
        if (valid !== null && valid[i] === 0) { out[i] = this.nullSlot(insert); continue; }
        const x = d[i]!;
        if (x.length <= SHORT) { const id = short.id(x, insert ? this.size : -1); if (id === this.size) this.size++; out[i] = id; continue; }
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
  /** The id of one number. Whole numbers below the length of `dense` are only looked up there. */
  private one(x: number, insert: boolean): number {
    if (x >= 0 && x < DENSEST && (x | 0) === x) {
      if (insert && x >= this.dense.length) this.widen(x);
      const { dense } = this;
      if (x < dense.length) {
        const c = dense[x]!;
        if (c !== 0 || !insert) return c - 1;
        return (dense[x] = ++this.size) - 1;
      }
    }
    const id = this.number(x, insert);
    if (id === this.size) this.size++;
    return id;
  }
  /** Lets `dense` reach up to `x` if there are enough values for that. */
  private widen(x: number): void {
    const { dense, slots, keys } = this, most = directly(this.size);
    // It grows by a half at least, or else it would be copied again for every few numbers.
    if (x >= most || (most !== DENSE && most < dense.length * 1.5)) return;
    const more = (this.dense = new Int32Array(Math.min(most, Math.max(256, dense.length * 2, x + 1))));
    more.set(dense);
    if (this.used === 0) return;
    // Numbers that came when there were fewer values.
    for (let i = 0; 4 * i < slots.length; i++) {
      const id = slots[4 * i + 2]!, k = keys[2 * i]!;
      if (id !== 0 && k >= dense.length && k < more.length && (k | 0) === k) more[k] = id;
    }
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
    if (this.used * 8 >= this.slots.length) { if (!insert && this.used === 0) return -1; this.makeRoom(); }
    const { slots, keys } = this, mask = (slots.length >> 2) - 1, nan = x !== x;
    let h = hashNumber(x) & mask, s: number;
    while ((s = slots[4 * h + 2]!) !== 0) {
      const k = keys[2 * h]!;
      if (k === x || (nan && k !== k)) return s - 1;
      h = (h + 1) & mask;
    }
    if (!insert) return -1;
    keys[2 * h] = x;
    slots[4 * h + 2] = this.size + 1;
    this.used++;
    return this.size;
  }
  private makeRoom(): void {
    const { keys, slots } = this, old = slots.length >> 2;
    let room = Math.max(32, old * 4);
    while (room < this.expected * 2) room *= 2;
    const mask = room - 1, k = (this.keys = new Float64Array(room * 2)), s = (this.slots = new Int32Array(k.buffer));
    for (let i = 0; i < old; i++) {
      const id = slots[4 * i + 2]!;
      if (id === 0) continue;
      const x = keys[2 * i]!;
      let h = hashNumber(x) & mask;
      while (s[4 * h + 2] !== 0) h = (h + 1) & mask;
      k[2 * h] = x; s[4 * h + 2] = id;
    }
  }
  expect(n: number): void { this.expected = n; }
}

/** Maps pairs of small integers to consecutive ids. */
export class PairTable {
  size = 0;
  a = new Int32Array(64);
  b = new Int32Array(64);
  /** Four numbers for each place: id + 1, both parts of the pair, and nothing. */
  private slots = new Int32Array(1024);
  ids(xs: Int32Array, ys: Int32Array, insert: boolean): Int32Array {
    const n = xs.length, out = new Int32Array(n);
    let { a, b, slots } = this, mask = slots.length - 4, size = this.size;
    for (let i = 0; i < n; i++) {
      const x = xs[i]!, y = ys[i]!;
      if (x < 0 || y < 0) { out[i] = -1; continue; }
      let h = (pairHash(x, y) << 2) & mask, s: number;
      while ((s = slots[h]!) !== 0 && (slots[h + 1] !== x || slots[h + 2] !== y)) h = (h + 4) & mask;
      if (s !== 0) { out[i] = s - 1; continue; }
      if (!insert) { out[i] = -1; continue; }
      if (size === a.length) {
        const na = new Int32Array(size * 2), nb = new Int32Array(size * 2);
        na.set(a); nb.set(b);
        a = this.a = na; b = this.b = nb;
      }
      a[size] = x; b[size] = y;
      out[i] = size;
      slots[h] = ++size; slots[h + 1] = x; slots[h + 2] = y;
      if (size * 8 > slots.length) {
        slots = this.slots = new Int32Array(slots.length * (slots.length < 1 << 20 ? 4 : 2));
        mask = slots.length - 4;
        for (let j = 0; j < size; j++) {
          let g = (pairHash(a[j]!, b[j]!) << 2) & mask;
          while (slots[g] !== 0) g = (g + 4) & mask;
          slots[g] = j + 1; slots[g + 1] = a[j]!; slots[g + 2] = b[j]!;
        }
      }
    }
    this.size = size;
    return out;
  }
}
const pairHash = (x: number, y: number): number => { const h = Math.imul(x, 0x9e3779b1) ^ Math.imul(y, 0x85ebca6b); return h ^ (h >>> 15); };

/** Maps rows of three or more small integers to consecutive ids. */
class TupleTable {
  size = 0;
  private readonly width: number;
  /** The rows, one after the other. */
  items: Int32Array;
  /** Two numbers for each place: id + 1 and hash. */
  private slots = new Int32Array(1024);
  private rows = new Int32Array(0);
  private hashes = new Int32Array(0);
  constructor(width: number) { this.width = width; this.items = new Int32Array(64 * width); }
  /** The same rows with the same ids. */
  static of({ a, b, size }: PairTable): TupleTable { const t = new TupleTable(2); for (let i = 0; i < size; i += 8192) { const n = Math.min(8192, size - i); t.ids([a.subarray(i, i + n), b.subarray(i, i + n)], n, true); } return t; }
  ids(cols: readonly Int32Array[], n: number, insert: boolean): Int32Array {
    const { width } = this, out = new Int32Array(n);
    if (this.hashes.length < n) { this.hashes = new Int32Array(n); this.rows = new Int32Array(n * width); }
    const { rows, hashes } = this;
    hashes.fill(0, 0, n);
    for (let c = 0; c < width; c++) {
      const col = cols[c]!;
      for (let i = 0, at = c; i < n; i++, at += width) {
        const x = col[i]!, h = Math.imul(hashes[i]! ^ x, 0x9e3779b1);
        rows[at] = x;
        hashes[i] = h ^ (h >>> 15);
        if (x < 0) out[i] = -1;
      }
    }
    let { items, slots, size } = this, mask = slots.length - 2;
    for (let i = 0, at = 0; i < n; i++, at += width) {
      if (out[i] !== 0) continue;
      const g = Math.imul(hashes[i]!, 0x85ebca6b);
      let h = (g ^ (g >>> 13)) & mask & ~1, s: number;
      for (; (s = slots[h]!) !== 0; h = (h + 2) & mask) {
        if (slots[h + 1] !== g) continue;
        const from = (s - 1) * width;
        let k = 0;
        while (k < width && items[from + k] === rows[at + k]) k++;
        if (k === width) break;
      }
      if (s !== 0) { out[i] = s - 1; continue; }
      if (!insert) { out[i] = -1; continue; }
      const to = size * width;
      if (to === items.length) { items = new Int32Array(to * 2); items.set(this.items); this.items = items; }
      for (let k = 0; k < width; k++) items[to + k] = rows[at + k]!;
      out[i] = size;
      slots[h] = ++size; slots[h + 1] = g;
      if (size * 3 > slots.length) { slots = this.grow(); mask = slots.length - 2; }
    }
    this.size = size;
    return out;
  }
  private grow(): Int32Array<ArrayBuffer> {
    const old = this.slots, slots = (this.slots = new Int32Array(old.length * (old.length < 1 << 20 ? 4 : 2))), mask = slots.length - 2;
    for (let i = 0; i < old.length; i += 2) {
      if (old[i] === 0) continue;
      const g = old[i + 1]!;
      let h = (g ^ (g >>> 13)) & mask & ~1;
      while (slots[h] !== 0) h = (h + 2) & mask;
      slots[h] = old[i]!; slots[h + 1] = g;
    }
    return slots;
  }
}

const MANY = 1 << 18;
/** Numbers distinct rows of one or more key columns. Rows are equal when every column is, with null equal to null. */
export class KeyTable {
  private readonly cols: ColumnTable[];
  /** Tells the rows apart when there are two columns, or more. */
  private pairs: PairTable | null;
  private tuples: TupleTable | null;
  private readonly types: readonly DataType[];
  private rows = 0;
  /**
   * Without `keeps` the table takes less time and memory, but `keys()` is not available. With `exact` -0 and 0 are two
   * values, otherwise they are one, 0.
   */
  constructor(types: readonly DataType[], keeps = true, exact = false) {
    this.types = types;
    this.cols = types.map((t) => new ColumnTable(t, keeps, exact));
    this.pairs = types.length === 2 ? new PairTable() : null;
    this.tuples = types.length > 2 ? new TupleTable(types.length) : null;
  }
  get size(): number { return this.cols.length === 0 ? Math.min(1, this.rows) : (this.pairs ?? this.tuples ?? this.cols[0]!).size; }
  private run(vs: readonly Vector[], n: number, insert: boolean): Int32Array {
    if (vs.length === 0) { if (insert) this.rows += n; return new Int32Array(n); }
    const ids = vs.map((v, k) => this.cols[k]!.ids(v, insert));
    // Places of half the size pay off when there are many.
    if (this.pairs !== null && this.pairs.size > MANY) { this.tuples = TupleTable.of(this.pairs); this.pairs = null; }
    return this.pairs !== null ? this.pairs.ids(ids[0]!, ids[1]!, insert) : this.tuples !== null ? this.tuples.ids(ids, n, insert) : ids[0]!;
  }
  /** The id of each row's key, adding keys not seen before. */
  intern(vs: readonly Vector[], n: number): Int32Array { return this.run(vs, n, true); }
  /** Says that about `n` rows will be added, most of them with keys of their own. */
  expect(n: number): void { for (const c of this.cols) c.expect(n); }
  /** The id of each row's key, or -1 where it was never added. */
  find(vs: readonly Vector[], n: number): Int32Array { return this.run(vs, n, false); }
  /** The key columns, one row per id. */
  keys(from = 0, to = this.size): Vector[] {
    const { pairs, tuples } = this, width = this.cols.length, n = to - from;
    return this.cols.map((c, k) => {
      const mine = new Int32Array(n), vals = c.values(), t = this.types[k]!;
      if (pairs !== null) mine.set((k === 0 ? pairs.a : pairs.b).subarray(from, to));
      else if (tuples !== null) { const { items } = tuples; for (let i = 0, at = from * width + k; i < n; i++, at += width) mine[i] = items[at]!; }
      else for (let i = 0; i < n; i++) mine[i] = from + i;
      const col = n === vals.length && isIdentity(mine) ? vals : vals.take(mine);
      return t.kind === 'Dictionary' || t.kind === 'RunEndEncoded' ? encodedKey(t, col) : col.withType(t);
    });
  }
  /** Per column how many different values there are, and how many bytes one takes on average. */
  columnSizes(): { readonly count: number; readonly bytes: number }[] { return this.cols.map((c) => ({ count: c.size, bytes: c.valueBytes() })); }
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
const hashRaw = (v: Raw): number => (v === null ? 0x9e37 : typeof v === 'string' ? hashText(v) : typeof v === 'number' ? hashNumber(v || 0) : typeof v === 'bigint' ? hashBig(v) : hashText(keyText(v)));
const hashBig = (v: bigint): number => (v >= -9223372036854775808n && v <= 18446744073709551615n ? hashLong(Number(BigInt.asIntN(32, v)), Number(BigInt.asIntN(32, v >> 32n))) : hashText(keyText(v)));
const NULL_HASH = 0x9e37;
/** Hashes of dictionaries, which many batches share. */
const dictHashes = new WeakMap<object, Int32Array>();
function hashesOf(dict: Vector): Int32Array {
  const id = seriesOf(dict), have = dictHashes.get(id);
  if (have !== undefined && have.length >= dict.length) return have;
  let all: Int32Array;
  if (have === undefined) all = hashColumn(dict);
  else { all = new Int32Array(dict.length); all.set(have); all.set(hashColumn(dict.slice(have.length, dict.length - have.length)), have.length); }
  dictHashes.set(id, all);
  return all;
}
/** The hash of each value of a column, the same for plain and encoded columns. */
function hashColumn(v: Vector): Int32Array {
  const n = v.length, out = new Int32Array(n), { data, validity, codes } = v;
  if (codes !== null) {
    const d = hashesOf(v.dict!);
    for (let i = 0; i < n; i++) out[i] = validity !== null && validity[i] === 0 ? NULL_HASH : d[codes[i]!]!;
    return out;
  }
  const s = storageOf(v.type);
  if ((data instanceof Float64Array && s !== 'str') || (data instanceof Int32Array && s === 'i32')) {
    for (let i = 0; i < n; i++) out[i] = validity !== null && validity[i] === 0 ? NULL_HASH : hashNumber(data[i]! || 0);
  } else if (s === 'wide' && !Array.isArray(data)) {
    const w = halves(data as BigInt64Array), top = data instanceof BigUint64Array ? 2 ** 32 : 0;
    for (let i = 0; i < n; i++) {
      const lo = w[2 * i]!, hi = w[2 * i + 1]!, x = (hi < 0 ? hi + top : hi) * 4294967296 + (lo >>> 0);
      out[i] = validity !== null && validity[i] === 0 ? NULL_HASH : x <= 9007199254740991 && x >= -9007199254740991 ? hashNumber(x) : hashLong(lo, hi);
    }
  } else for (let i = 0; i < n; i++) out[i] = hashRaw(v.get(i));
  return out;
}
/** A hash per row over all columns. Rows with equal values get the same one, however the columns are stored. */
export function hashRows(vs: readonly Vector[], n: number): Uint32Array {
  const out = new Uint32Array(n);
  for (const v of vs) {
    const h = hashColumn(v);
    for (let i = 0; i < n; i++) { const x = Math.imul(out[i]! ^ h[i]!, 0x85ebca6b); out[i] = x ^ (x >>> 13); }
  }
  return out;
}
