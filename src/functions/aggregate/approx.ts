/* approx_distinct. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, Field, type DataType, typeToString, valueType } from '../../arrow/datatype.ts';
import { PairTable } from '../../arrow/intern.ts';
import { room } from '../../arrow/size.ts';
import { Scalar, Vector, storageOf } from '../../arrow/vector.ts';
import { sig, signature } from '../signature.ts';
import type { Accumulator, AggregateFunction } from '../types.ts';
import { notImpl } from '../../util/errors.ts';
import { hashColumn } from './foldhash.ts';
import { counts, doc, fit } from './state.ts';

const M = 16384, Q = 50;
/** Sketches with more registers in use than this get a full array. */
const SPARSE = 1024;

const HISTOGRAM = new Float64Array(Q + 2);
/** Ertl's estimator over the number of registers holding each value. */
function estimate(h: Float64Array): number {
  let z = M * tau((M - h[Q + 1]!) / M);
  for (let i = Q; i >= 1; i--) z = (z + h[i]!) * 0.5;
  z += M * sigma(h[0]! / M);
  return Math.round(((0.5 / Math.LN2) * M * M) / z);
}
function sigma(x: number): number {
  if (x === 1) return Infinity;
  let y = 1, z = x, was: number;
  do { x *= x; was = z; z += x * y; y += y; } while (was !== z);
  return z;
}
function tau(x: number): number {
  if (x === 0 || x === 1) return 0;
  let y = 1, z = 1 - x, was: number;
  do { x = Math.sqrt(x); was = z; y *= 0.5; z -= (1 - x) * (1 - x) * y; } while (was !== z);
  return z / 3;
}

/** One HyperLogLog sketch per group: all registers for big ones, just those in use for the others. */
class Sketches implements Accumulator {
  private full: (Uint8Array | null)[] = [];
  /** (group, register) of the small sketches, `rho` their values and `used` the number per group. */
  private table = new PairTable();
  private rho = new Uint8Array(64);
  private used = new Int32Array(0);
  private lo = new Int32Array(0);
  private hi = new Int32Array(0);
  private resize(n: number): void {
    // With few groups full sketches are fastest and still small.
    while (this.full.length < n) this.full.push(n <= 64 ? new Uint8Array(M) : null);
    this.used = fit(this.used, n);
  }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups);
    const v = args[0]!, n = v.length, valid = v.nullCount === 0 ? null : v.validBytes();
    const lo = (this.lo = fit(this.lo, n)), hi = (this.hi = fit(this.hi, n));
    hashColumn(v, lo, hi);
    const reg = new Int32Array(n), rho = new Uint8Array(n);
    for (let i = 0; i < n; i++) {
      const l = lo[i]!, h = hi[i]!, low = (l >>> 14) | (h << 18), high = (h >>> 14) | (1 << 18);
      reg[i] = l & (M - 1);
      rho[i] = low !== 0 ? 32 - Math.clz32(low & -low) : 64 - Math.clz32(high & -high);
    }
    this.add(reg, rho, groups, valid);
  }
  private add(reg: Int32Array, rho: Uint8Array, groups: Int32Array, valid: Uint8Array | null): void {
    const { full, used } = this, n = reg.length;
    let rest = 0, g2 = new Int32Array(0);
    for (let i = 0; i < n; i++) {
      if (valid !== null && valid[i] === 0) continue;
      const r = full[groups[i]!]!;
      if (r !== null) { if (rho[i]! > r[reg[i]!]!) r[reg[i]!] = rho[i]!; continue; }
      if (rest === 0) g2 = new Int32Array(n);
      g2[rest] = groups[i]!; reg[rest] = reg[i]!; rho[rest++] = rho[i]!;
    }
    if (rest === 0) return;
    const before = this.table.size, id = this.table.ids(g2.subarray(0, rest), reg.subarray(0, rest), true);
    const all = (this.rho = fit(this.rho, this.table.size));
    for (let i = 0; i < rest; i++) if (rho[i]! > all[id[i]!]!) all[id[i]!] = rho[i]!;
    // Entries of a sketch that becomes full stay in the table until the next evaluation.
    for (let k = before; k < this.table.size; k++) { const g = this.table.a[k]!; if (++used[g]! > SPARSE) full[g] ??= new Uint8Array(M); }
  }
  /** Moves table entries of full sketches there and lists the others by group. */
  private sparse(numGroups: number): { at: Int32Array; order: Int32Array } {
    const { a, b, size } = this.table, { full, rho } = this, at = new Int32Array(numGroups + 1), order = new Int32Array(size);
    for (let k = 0; k < size; k++) {
      const g = a[k]!, r = full[g]!;
      if (r === null) at[g + 1]!++; else if (rho[k]! > r[b[k]!]!) r[b[k]!] = rho[k]!;
    }
    for (let g = 0; g < numGroups; g++) at[g + 1]! += at[g]!;
    const next = at.slice();
    for (let k = 0; k < size; k++) if (full[a[k]!] === null) order[next[a[k]!]!++] = k;
    return { at, order };
  }
  evaluate(numGroups: number): Vector {
    this.resize(numGroups);
    const out = new Float64Array(numGroups), h = HISTOGRAM, { at, order } = this.sparse(numGroups);
    for (let g = 0; g < numGroups; g++) {
      const r = this.full[g]!;
      if (r === null && at[g] === at[g + 1]) continue;
      h.fill(0);
      if (r !== null) for (let i = 0; i < M; i++) h[r[i]!]!++;
      else { h[0] = M - (at[g + 1]! - at[g]!); for (let k = at[g]!; k < at[g + 1]!; k++) h[this.rho[order[k]!]!]!++; }
      out[g] = estimate(h);
    }
    return counts(out, numGroups);
  }
  /** Full sketches are their registers; others three bytes per register in use: its number and its value. */
  state(numGroups: number): Vector[] {
    this.resize(numGroups);
    const { at, order } = this.sparse(numGroups), out: Uint8Array[] = [];
    for (let g = 0; g < numGroups; g++) {
      const r = this.full[g]!;
      if (r !== null) { out.push(r.slice()); continue; }
      const b = new Uint8Array((at[g + 1]! - at[g]!) * 3);
      for (let k = at[g]!, i = 0; k < at[g + 1]!; k++) { const reg = this.table.b[order[k]!]!; b[i++] = reg & 255; b[i++] = reg >> 8; b[i++] = this.rho[order[k]!]!; }
      out.push(b);
    }
    return [Vector.from(D.Binary, out)];
  }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups);
    const reg: number[] = [], rho: number[] = [], g: number[] = [];
    for (let i = 0; i < state[0]!.length; i++) {
      const b = state[0]!.get(i) as Uint8Array;
      if (b.length !== M) { for (let k = 0; k < b.length; k += 3) { reg.push(b[k]! | (b[k + 1]! << 8)); rho.push(b[k + 2]!); g.push(groups[i]!); } continue; }
      const r = (this.full[groups[i]!] ??= new Uint8Array(M));
      for (let k = 0; k < M; k++) if (b[k]! > r[k]!) r[k] = b[k]!;
    }
    this.add(Int32Array.from(reg), Uint8Array.from(rho), Int32Array.from(g), null);
  }
  byteSize(): number { return this.full.reduce((s, r, g) => s + (this.used[g]! > 256 || (r !== null && this.used[g] === 0) ? M : room(this.used[g]!) * 8), room(this.full.length) * 24); }
}

/** Types with few possible values are counted exactly. */
class SmallDistinct implements Accumulator {
  private readonly type: DataType;
  private readonly table = new PairTable();
  private cnt = new Float64Array(0);
  constructor(type: DataType) { this.type = type; }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    const cnt = (this.cnt = fit(this.cnt, numGroups)), v = args[0]!.plain(), d = v.data as Int16Array, n = v.length;
    const valid = v.nullCount === 0 ? null : v.validity, y = new Int32Array(n), before = this.table.size;
    for (let i = 0; i < n; i++) y[i] = valid !== null && valid[i] === 0 ? -1 : d[i]! + 32768;
    this.table.ids(groups.length === n ? groups : groups.subarray(0, n), y, true);
    for (let k = before; k < this.table.size; k++) cnt[this.table.a[k]!]!++;
  }
  evaluate(numGroups: number): Vector { this.cnt = fit(this.cnt, numGroups); return counts(this.cnt, numGroups); }
  state(numGroups: number): Vector[] {
    this.cnt = fit(this.cnt, numGroups);
    const offsets = new Int32Array(numGroups + 1), values = new Array<number>(this.table.size), bool = this.type.kind === 'Boolean';
    for (let g = 0; g < numGroups; g++) offsets[g + 1] = offsets[g]! + this.cnt[g]!;
    const next = offsets.slice();
    for (let k = 0; k < this.table.size; k++) values[next[this.table.a[k]!]!++] = this.table.b[k]! - 32768;
    return [Vector.list(D.List(this.type), offsets, Vector.from(this.type, bool ? values.map((x) => x === 1) : values))];
  }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void {
    const v = state[0]!.plain(), o = v.offsets!, rows: number[] = [], g: number[] = [];
    for (let i = 0; i < v.length; i++) for (let j = o[i]!; j < o[i + 1]!; j++) { rows.push(j); g.push(groups[i]!); }
    this.update([v.children[0]!.take(Int32Array.from(rows))], Int32Array.from(g), numGroups);
  }
  byteSize(): number { return room(this.table.size) * 16 + this.cnt.length * 160; }
}
const isSmall = (t: DataType): boolean => t.kind === 'Boolean' || t.kind === 'Int8' || t.kind === 'UInt8' || t.kind === 'Int16' || t.kind === 'UInt16';

/** A column of nulls has no distinct values. */
const none: Accumulator = { update() {}, evaluate: (n) => counts(new Float64Array(n), n), state: (n) => [Vector.nulls(D.Null, n)], merge() {} };
/** For types that cannot be counted. Like the original, it says so when the first group turns up. */
function refused(t: DataType): Accumulator {
  const fail = (n = 1): void => { if (n > 0) throw notImpl(`Support for 'approx_distinct' for data type ${typeToString(t)} is not implemented`); };
  return { update: () => fail(), merge: () => fail(), evaluate: (n) => { fail(n); return counts(new Float64Array(0), 0); }, state: (n) => { fail(n); return [Vector.empty(D.Binary)]; } };
}

export const approxDistinct: AggregateFunction = {
  name: 'approx_distinct',
  signature: signature(sig.any(1)),
  returnType: () => D.UInt64,
  returnField: () => new Field('approx_distinct', D.UInt64, false),
  create(a) {
    const t = a.argTypes[0]!, kind = storageOf(valueType(t));
    if (t.kind === 'Null') return none;
    if (isSmall(t)) return new SmallDistinct(t);
    if (kind === 'f16' || kind === 'f32' || kind === 'f64') return refused(t);
    return new Sketches();
  },
  stateTypes: (a) => [a.argTypes[0]!.kind === 'Null' ? D.Null : isSmall(a.argTypes[0]!) ? D.List(a.argTypes[0]!) : D.Binary],
  ignoresDistinct: true,
  emptyValue: () => Scalar.uint64(0),
  doc: doc('Approximate', 'Returns the approximate number of distinct input values calculated using the HyperLogLog algorithm.', 'approx_distinct(expression)'),
};
