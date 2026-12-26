/* Finding the rows of a join's build side by key. */
import { type DataType, DataType as D } from '../arrow/datatype.ts';
import { KeyTable } from '../arrow/intern.ts';
import { type NumData, Vector, andValidity, seriesOf, storageOf } from '../arrow/vector.ts';
import type { KeySet } from '../physical/expr.ts';
import type { TaskContext } from '../physical/plan.ts';
import { cls, perKey } from '../util/specialize.ts';

/** Where the search for matches of a batch goes on. `at`: position within the rows of a repeated key, -1 for its first. */
export interface Cursor { row: number; at: number }

interface Extent { readonly low: number; readonly span: number }
const extentOf = perKey((d: NumData, valid: Uint8Array | null): { low: number; high: number } => {
  let low = Infinity, high = -Infinity;
  if (valid === null) for (let i = 0; i < d.length; i++) { const x = d[i]!; if (x < low) low = x; if (x > high) high = x; }
  else for (let i = 0; i < d.length; i++) if (valid[i] !== 0) { const x = d[i]!; if (x < low) low = x; if (x > high) high = x; }
  return { low, high };
});
const offsets = perKey((d: NumData, valid: Uint8Array | null, low: number, span: number, out: Int32Array): void => {
  if (valid === null) for (let i = 0; i < out.length; i++) { const x = d[i]! - low; out[i] = x >= 0 && x < span ? x : -1; }
  else for (let i = 0; i < out.length; i++) { const x = d[i]! - low; out[i] = valid[i] !== 0 && x >= 0 && x < span ? x : -1; }
});
const lookUp = perKey((d: NumData, valid: Uint8Array | null, low: number, span: number, groups: Int32Array, out: Int32Array): void => {
  if (valid === null) for (let i = 0; i < out.length; i++) { const x = d[i]! - low; out[i] = x >= 0 && x < span ? groups[x]! - 1 : -1; }
  else for (let i = 0; i < out.length; i++) { const x = d[i]! - low; out[i] = valid[i] !== 0 && x >= 0 && x < span ? groups[x]! - 1 : -1; }
});

/*
 * Whole numbers that are further apart are marked in a bitmap. Each 32 of them have two numbers in `marks`: their bits, and
 * how many keys come before them. So the place of a key among all keys takes one access to memory, and so does finding out
 * that there is no such key.
 */
const mark = perKey((d: NumData, valid: Uint8Array | null, low: number, marks: Int32Array): void => {
  for (let i = 0; i < d.length; i++) if (valid === null || valid[i] !== 0) { const x = (d[i]! - low) | 0; marks[(x >>> 5) << 1]! |= 1 << (x & 31); }
});
const places = perKey((d: NumData, valid: Uint8Array | null, low: number, span: number, marks: Int32Array, groups: Int32Array | null, out: Int32Array): void => {
  for (let i = 0; i < out.length; i++) {
    const x = d[i]! - low;
    out[i] = -1;
    if (!(x >= 0 && x < span) || (valid !== null && valid[i] === 0)) continue;
    const k = x | 0, at = (k >>> 5) << 1, bit = 1 << (k & 31), w = marks[at]!;
    if ((w & bit) === 0) continue;
    let b = w & (bit - 1);
    b -= (b >>> 1) & 0x55555555;
    b = (b & 0x33333333) + ((b >>> 2) & 0x33333333);
    const place = marks[at + 1]! + (Math.imul((b + (b >>> 4)) & 0x0f0f0f0f, 0x01010101) >>> 24);
    out[i] = groups === null ? place : groups[place]! - 1;
  }
});
const bitCount = (b: number): number => { b -= (b >>> 1) & 0x55555555; b = (b & 0x33333333) + ((b >>> 2) & 0x33333333); return Math.imul((b + (b >>> 4)) & 0x0f0f0f0f, 0x01010101) >>> 24; };
/** Fills in how many keys come before each group of 32, and returns the number of keys. */
function countMarks(marks: Int32Array): number {
  let n = 0;
  for (let i = 0; i < marks.length; i += 2) { marks[i + 1] = n; n += bitCount(marks[i]!); }
  return n;
}
const isWhole = (t: DataType): boolean => { const s = storageOf(t); return s === 'wide' || s === 'bool' || (s.length <= 3 && (s[0] === 'i' || s[0] === 'u')); };
/** Numbers whose offsets from the smallest one can be used as positions; null for anything else. */
const asWhole = (v: Vector): Vector | null => { const p = v.plain(); return isWhole(p.type) && ArrayBuffer.isView(p.data) && !(p.data instanceof BigInt64Array) && !(p.data instanceof BigUint64Array) ? p : null; };

/** Whole numbers in another form, as doubles. Those that are not exact become NaN, which no key is equal to. */
function asNumbers(v: Vector, n: number): Vector {
  const p = v.plain(), out = new Float64Array(n);
  for (let i = 0; i < n; i++) { const x = p.get(i); out[i] = typeof x === 'number' ? x : typeof x === 'boolean' ? Number(x) : NaN; }
  return new Vector(D.Float64, n, out);
}

export interface Found {
  readonly distinct: number;
  readonly groupOf: Int32Array | null;
  readonly extent: Extent | null;
  readonly marks: Int32Array | null;
  readonly hash: KeyTable | null;
  readonly groups: Int32Array | null;
  readonly start: Int32Array | null;
  readonly rows: Int32Array | null;
}
/** How many rows are done in one go. */
const STEP = 1 << 16;
const NO_GROUPS = new Int32Array(0);
function* index(keys: readonly Vector[], n: number, nullsMatch: boolean): Generator<undefined, Found, undefined> {
  let usable: Uint8Array | null = null;
  if (!nullsMatch) for (const k of keys) usable = andValidity(usable, k.validBytes());
  const whole = keys.length === 1 && (usable !== null || keys[0]!.nullCount === 0) ? asWhole(keys[0]!) : null, d = whole === null ? null : whole.data as NumData, kind = d === null ? '' : cls(d);
  const dataOf = (at: number): NumData => d!.subarray(at, at + STEP), validOf = (at: number): Uint8Array | null => usable?.subarray(at, at + STEP) ?? null;
  let extent: Extent | null = null, marks: Int32Array | null = null;
  if (d !== null && n > 0) {
    let low = Infinity, high = -Infinity;
    for (let at = 0; at < n; at += STEP) { const e = extentOf(kind)(dataOf(at), validOf(at)); low = Math.min(low, e.low); high = Math.max(high, e.high); yield; }
    const span = high - low + 1;
    if (span > 0 && span <= Math.max(1 << 16, n * 8)) extent = { low, span };
    else if (span > 0 && span <= Math.min(n * 512, 2 ** 31)) { extent = { low, span }; marks = new Int32Array(Math.ceil(span / 32) * 2); }
  }
  const hash = extent === null ? new KeyTable(keys.map((k) => k.type), false) : null, slots = new Int32Array(n);
  let count = extent?.span ?? 0;
  if (extent !== null) {
    const { low, span } = extent;
    if (marks !== null) {
      for (let at = 0; at < n; at += STEP) { mark(kind)(dataOf(at), validOf(at), low, marks); yield; }
      count = countMarks(marks);
      yield;
    }
    for (let at = 0; at < n; at += STEP) {
      const out = slots.subarray(at, at + STEP);
      if (marks !== null) places(kind)(dataOf(at), validOf(at), low, span, marks, null, out); else offsets(kind)(dataOf(at), validOf(at), low, span, out);
      yield;
    }
  } else {
    hash!.expect(n);
    for (let at = 0; at < n; at += STEP) {
      const size = Math.min(STEP, n - at), ids = hash!.intern(n <= STEP ? keys : keys.map((k) => k.slice(at, size)), size);
      if (usable !== null) for (let i = 0; i < size; i++) if (usable[at + i] === 0) ids[i] = -1;
      slots.set(ids, at);
      yield;
    }
    count = hash!.size;
    if (count === n && usable === null) return { distinct: n, groupOf: null, extent, marks, hash, groups: null, start: null, rows: null };
  }
  const groups = new Int32Array(count);
  let distinct = 0, used = 0;
  for (let at = 0; at < n; at += STEP) {
    for (let i = at, to = Math.min(n, at + STEP); i < to; i++) { const s = slots[i]!; if (s >= 0) { used++; if (groups[s] === 0) { distinct++; groups[s] = i + 1; } } }
    yield;
  }
  if (distinct === used) {
    if (used < n) for (let i = 0; i < n; i++) if (slots[i]! >= 0) slots[i] = i;
    return { distinct, groupOf: used === n ? null : slots, extent, marks, hash, groups, start: null, rows: null };
  }
  // Number the groups in the order in which they appear, so that rows of neighbouring groups are close to each other.
  const start = new Int32Array(distinct + 1), rows = new Int32Array(used);
  groups.fill(0);
  let next = 0;
  for (let at = 0; at < n; at += STEP) {
    for (let i = at, to = Math.min(n, at + STEP); i < to; i++) {
      const s = slots[i]!;
      if (s < 0) continue;
      let g = groups[s]!;
      if (g === 0) g = groups[s] = ++next;
      start[g]!++;
      slots[i] = g - 1;
    }
    yield;
  }
  for (let g = 1; g <= distinct; g++) start[g]! += start[g - 1]!;
  // `start[g]` moves to the end of the group while its rows are filled in from the back.
  for (let g = 0; g < distinct; g++) start[g] = start[g + 1]!;
  for (let to = n; to > 0; to -= STEP) {
    for (let i = to - 1, from = Math.max(0, to - STEP); i >= from; i--) { const g = slots[i]!; if (g >= 0) rows[--start[g]!] = i; }
    yield;
  }
  return { distinct, groupOf: slots, extent, marks, hash, groups, start, rows };
}

/**
 * Build rows by key. Every key has a group: the row itself while no key occurs twice, and otherwise a number whose rows
 * are listed together, in their old order. Whole numbers close to each other are looked up by position, those further apart
 * in a bitmap, and other keys by hash.
 */
export class JoinTable implements KeySet {
  /** Whether no key occurs twice: groups are rows then. */
  readonly isUnique: boolean;
  /** How many different keys there are, without those that cannot match. */
  readonly distinct: number;
  /** Group of each build row, -1 where its key cannot match. Null if that is the row's own number. */
  readonly groupOf: Int32Array | null;
  private readonly extent: Extent | null;
  /** Which numbers of the extent are keys. Null when all have a position. */
  private readonly marks: Int32Array | null;
  private readonly hash: KeyTable | null;
  /** Group + 1 for each position or hashed key, 0 for none. Null if they are the same. */
  private readonly groups: Int32Array | null;
  /** The rows of group `g` are `rows[start[g]]` up to `rows[start[g + 1] - 1]`. */
  private readonly start: Int32Array | null;
  private readonly rows: Int32Array | null;

  constructor(p: Found) {
    this.isUnique = p.start === null; this.distinct = p.distinct; this.groupOf = p.groupOf; this.extent = p.extent; this.marks = p.marks;
    this.hash = p.hash; this.groups = p.groups; this.start = p.start; this.rows = p.rows;
  }
  static of(keys: readonly Vector[], n: number, nullsMatch: boolean): JoinTable {
    const steps = index(keys, n, nullsMatch);
    for (;;) { const r = steps.next(); if (r.done) return new JoinTable(r.value); }
  }
  /** The same, giving other work a turn in between. */
  static async build(keys: readonly Vector[], n: number, nullsMatch: boolean, ctx: TaskContext): Promise<JoinTable> {
    const steps = index(keys, n, nullsMatch);
    for (;;) { const r = steps.next(); if (r.done) return new JoinTable(r.value); await ctx.breathe(); }
  }

  /** Groups for the first `filled` entries of the last dictionary, and rows probed without that cache. */
  private dict: { id: object; groups: Int32Array; filled: number; rows: number } | null = null;
  private dictionaryGroups(dict: Vector, n: number): Int32Array | null {
    const id = seriesOf(dict);
    if (this.dict?.id !== id) this.dict = { id, groups: NO_GROUPS, filled: 0, rows: 0 };
    const cache = this.dict, missing = dict.length - cache.filled;
    if (missing <= 0) return cache.groups;
    // A filter may leave few rows. Once the dictionary repeats, allow up to four sequential
    // lookups per probe, since the next batches can then use the codes directly.
    const budget = cache.rows === 0 ? n : 4 * (cache.rows + n);
    if (missing > budget) { cache.rows += n; return null; }

    const more = this.search([dict.slice(cache.filled, missing)], missing);
    if (cache.filled === 0) cache.groups = more;
    else {
      // File dictionaries can grow by just one entry per batch.
      if (dict.length > cache.groups.length) {
        const all = new Int32Array(Math.max(dict.length, 2 * cache.groups.length));
        all.set(cache.groups);
        cache.groups = all;
      }
      cache.groups.set(more, cache.filled);
    }
    cache.filled = dict.length;
    cache.rows = 0;
    return cache.groups;
  }

  /** The group of each key, -1 for keys that no build row has. */
  find(keys: readonly Vector[], n: number): Int32Array {
    if (n === 0) return NO_GROUPS;
    const k = keys[0];
    if (keys.length !== 1 || k!.codes === null || k!.dict!.nullCount > 0) return this.search(keys, n);
    const { codes, validity } = k!, of = this.dictionaryGroups(k!.dict!, n);
    if (of === null) return this.search(keys, n);
    const out = new Int32Array(n);
    const none = validity === null || validity.every((x) => x === 1) ? -1 : this.search([Vector.nulls(k!.type, 1)], 1)[0]!;
    if (validity === null) for (let i = 0; i < n; i++) out[i] = of[codes![i]!]!;
    else for (let i = 0; i < n; i++) out[i] = validity[i] === 0 ? none : of[codes![i]!]!;
    return out;
  }
  private search(keys: readonly Vector[], n: number): Int32Array {
    const { extent, groups, marks } = this;
    if (extent !== null) {
      const out = new Int32Array(n), v = asWhole(keys[0]!) ?? asNumbers(keys[0]!, n);
      if (marks !== null) places(cls(v.data))(v.data as NumData, v.validity, extent.low, extent.span, marks, groups!, out);
      else lookUp(cls(v.data))(v.data as NumData, v.validity, extent.low, extent.span, groups!, out);
      return out;
    }
    const out = this.hash!.find(keys, n);
    if (groups !== null) for (let i = 0; i < n; i++) { const s = out[i]!; out[i] = s < 0 ? -1 : groups[s]! - 1; }
    return out;
  }
  contains(keys: readonly Vector[], n: number): Vector {
    const g = this.find(keys, n), out = new Uint8Array(n);
    for (let i = 0; i < n; i++) out[i] = g[i]! >= 0 ? 1 : 0;
    return new Vector(D.Boolean, n, out);
  }
  /** Whether all that it consists of are numbers, which threads can share. */
  get isPlain(): boolean { return this.hash === null; }
  /** How many build rows a group has. */
  size(group: number): number { return this.start === null ? 1 : this.start[group + 1]! - this.start[group]!; }

  /**
   * Writes pairs of a build row (`li`) and a probe row (`ri`) with the same key, by probe row and then by build row, until
   * the arrays are full. Moves `c` to where the next call goes on, which is `found.length` when there is nothing left.
   */
  pairs(found: Int32Array, c: Cursor, li: Int32Array, ri: Int32Array): number {
    const { start, rows } = this, limit = li.length, n = found.length;
    let m = 0, i = c.row;
    if (start === null) {
      const end = Math.min(n, i + limit);
      for (; i < end; i++) { const g = found[i]!; li[m] = g; ri[m] = i; m += g >= 0 ? 1 : 0; }
      c.row = end;
      return m;
    }
    for (let at = c.at; i < n; i++) {
      const g = found[i]!;
      if (g < 0) continue;
      const end = start[g + 1]!, from = at < 0 ? start[g]! : at, to = Math.min(end, from + limit - m);
      for (let k = from; k < to; k++) { li[m] = rows![k]!; ri[m++] = i; }
      if (m === limit) {
        if (to < end) { c.row = i; c.at = to; } else { c.row = i + 1; c.at = -1; }
        return m;
      }
      at = -1;
    }
    c.row = n; c.at = -1;
    return m;
  }
}
