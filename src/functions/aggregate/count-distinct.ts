/* count(DISTINCT x) for whole numbers of up to 64 bits: one table holds the values of all groups. */
import { type DataType, DataType as D, isInteger } from '../../arrow/datatype.ts';
import { allocNum, storageOf, Vector } from '../../arrow/vector.ts';
import { room, tableBytes } from '../../arrow/size.ts';
import type { Accumulator } from '../types.ts';
import { byGroup, explode } from './lists.ts';
import { counts, fit } from './state.ts';

export const countsWhole = (t: DataType): boolean => isInteger(t) || t.kind === 'Date32' || t.kind === 'Date64' || t.kind === 'Timestamp' || t.kind === 'Duration' || t.kind === 'Time32' || t.kind === 'Time64';

const hash = (group: number, lo: number, hi: number): number => {
  let h = Math.imul(lo ^ Math.imul(hi, 0x9e3779b1) ^ Math.imul(group, 0xc2b2ae35), 0x85ebca6b);
  h = Math.imul(h ^ (h >>> 15), 0x2c1b3c6d);
  return h ^ (h >>> 13);
};

export class CountDistinct implements Accumulator {
  private readonly type: DataType;
  /** Four numbers for each place: group + 1, the low and high half of the value, and nothing. */
  private slots = new Int32Array(1024);
  private size = 0;
  private count = new Float64Array(0);
  private groups = 0;
  constructor(type: DataType) { this.type = type; }

  update([v]: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.count = fit(this.count, numGroups);
    this.groups = numGroups;
    const p = v!.plain(), n = p.length, valid = p.nullCount === 0 ? null : p.validity, { data } = p;
    if (data instanceof BigInt64Array || data instanceof BigUint64Array) {
      const w = new Int32Array(data.buffer, data.byteOffset, n * 2);
      for (let i = 0; i < n; i++) if (valid === null || valid[i] !== 0) this.add(groups[i]!, w[2 * i]!, w[2 * i + 1]!);
      return;
    }
    const d = data as Float64Array;
    for (let i = 0; i < n; i++) {
      if (valid !== null && valid[i] === 0) continue;
      const x = d[i]!, lo = x | 0;
      this.add(groups[i]!, lo, lo === x ? lo >> 31 : Math.floor(x / 4294967296) | 0);
    }
  }
  private add(group: number, lo: number, hi: number): void {
    const { slots } = this, mask = slots.length - 4, g = group + 1;
    let h = (hash(group, lo, hi) << 2) & mask, s: number;
    for (; (s = slots[h]!) !== 0; h = (h + 4) & mask) if (s === g && slots[h + 1] === lo && slots[h + 2] === hi) return;
    slots[h] = g; slots[h + 1] = lo; slots[h + 2] = hi;
    this.count[group]!++;
    if (++this.size * 8 > slots.length) this.grow();
  }
  private grow(): void {
    const old = this.slots, slots = (this.slots = new Int32Array(old.length * (old.length < 1 << 22 ? 4 : 2))), mask = slots.length - 4;
    for (let i = 0; i < old.length; i += 4) {
      const g = old[i]!;
      if (g === 0) continue;
      const lo = old[i + 1]!, hi = old[i + 2]!;
      let h = (hash(g - 1, lo, hi) << 2) & mask;
      while (slots[h] !== 0) h = (h + 4) & mask;
      slots[h] = g; slots[h + 1] = lo; slots[h + 2] = hi;
    }
  }

  evaluate(numGroups: number): Vector { this.count = fit(this.count, numGroups); return counts(this.count, numGroups, D.Int64); }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void { const { items, groups: g } = explode(state[0]!, groups); this.update([items], g, numGroups); }
  /** The values of each group, as a list. */
  state(numGroups: number): Vector[] {
    const { slots, size, type } = this, groups = new Int32Array(size), at = new Int32Array(size);
    for (let i = 0, k = 0; k < size; i += 4) if (slots[i] !== 0) { groups[k] = slots[i]! - 1; at[k++] = i; }
    const { rows, offsets } = byGroup(groups, numGroups);
    return [Vector.list(D.List(type), offsets, this.values(rows.map((r) => at[r]!)))];
  }
  private values(at: Int32Array): Vector {
    const { slots, type } = this, n = at.length, unsigned = type.kind === 'UInt64', storage = storageOf(type), out = allocNum(storage, n);
    let big = false;
    for (let i = 0; i < n; i++) {
      const lo = slots[at[i]! + 1]!, hi = slots[at[i]! + 2]!, x = (unsigned ? hi >>> 0 : hi) * 4294967296 + (lo >>> 0);
      if (x > Number.MAX_SAFE_INTEGER || x < -Number.MAX_SAFE_INTEGER) big = true;
      out[i] = x;
    }
    if (!big) return new Vector(type, n, out);
    const words = new Int32Array(n * 2);
    for (let i = 0; i < n; i++) { words[2 * i] = slots[at[i]! + 1]!; words[2 * i + 1] = slots[at[i]! + 2]!; }
    return new Vector(type, n, unsigned ? new BigUint64Array(words.buffer) : new BigInt64Array(words.buffer));
  }
  /** As much as the original's one table for all groups takes. */
  byteSize(): number { return (tableBytes(this.size, 23) / 8) * 7 + room(this.groups) * 8; }
}
