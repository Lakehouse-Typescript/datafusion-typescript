/* min and max. Ported from Apache DataFusion (Apache-2.0). */
import { type DataType, isFloat, typeToString, valueType } from '../../arrow/datatype.ts';
import { Vector, allocBig, storageOf, type BigData, type NumData, type Raw } from '../../arrow/vector.ts';
import { cmpRaw, cmpStr } from '../../arrow/compare.ts';
import { sig, signature } from '../signature.ts';
import type { Accumulator, AggregateArgs, AggregateFunction } from '../types.ts';
import { execErr, internalErr } from '../../util/errors.ts';
import { cls, perKey } from '../../util/specialize.ts';
import { room, widthOf } from '../../arrow/size.ts';
import { ObjectBytes, doc, fit, fitWith, fromDoubles, whereNonZero } from './state.ts';

/** Orders values the way MIN and MAX do: -0.0 before 0.0, NaN last, nulls last inside lists and ignored inside structs and run-end encoded lists. */
export function order(t: DataType, a: Raw, b: Raw): number {
  if (a === 0 && b === 0) return Object.is(a, b) ? 0 : Object.is(a, -0) ? -1 : 1;
  if (a instanceof Vector) {
    const v = b as Vector, n = Math.min(a.length, v.length);
    for (let i = 0; i < n; i++) {
      const x = a.get(i), y = v.get(i), c = x === null || y === null ? (x === y || a.type.kind === 'RunEndEncoded' ? 0 : x === null ? 1 : -1) : order(a.type, x, y);
      if (c !== 0) return c;
    }
    return a.length - v.length;
  }
  if (Array.isArray(a)) {
    for (let i = 0; i < a.length; i++) {
      const x = a[i] as Raw, y = (b as readonly Raw[])[i]!, c = x === null || y === null ? 0 : order(t.kind === 'Struct' ? t.fields[i]!.type : t, x, y);
      if (c !== 0) return c;
    }
    return 0;
  }
  return cmpRaw(t, a, b);
}

/** Bit 1 of `seen` marks groups with a value, bit 2 those with a value other than NaN, which MIN prefers. */
const extremes = perKey((d: ArrayLike<number>, valid: Uint8Array | null, groups: Int32Array, n: number, one: boolean, max: boolean, m: Float64Array, seen: Uint8Array): void => {
  if (one) {
    let x = m[0]!, k = 0;
    if (valid === null) {
      if (max) { for (let i = 0; i < n; i++) x = Math.max(x, d[i]!); k = n; }
      else for (let i = 0; i < n; i++) { const v = d[i]!; if (v === v) { x = Math.min(x, v); k++; } }
      if (n > 0) seen[0]! |= k > 0 ? 3 : 1;
    } else for (let i = 0; i < n; i++) {
      if (valid[i] === 0) continue;
      const v = d[i]!;
      if (max) x = Math.max(x, v); else if (v === v) x = Math.min(x, v);
      seen[0]! |= v === v ? 3 : 1;
    }
    m[0] = x;
  } else if (max) {
    for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) { const g = groups[i]!; m[g] = Math.max(m[g]!, d[i]!); seen[g] = 3; }
  } else {
    for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) {
      const g = groups[i]!, v = d[i]!;
      if (v === v) { m[g] = Math.min(m[g]!, v); seen[g] = 3; } else seen[g]! |= 1;
    }
  }
});
const extremesBig = perKey((d: ArrayLike<bigint>, valid: Uint8Array | null, groups: Int32Array, n: number, one: boolean, max: boolean, m: { [i: number]: bigint }, seen: Uint8Array): void => {
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    const g = one ? 0 : groups[i]!, v = d[i]!;
    if (seen[g] === 0) { seen[g] = 3; m[g] = v; } else if (max ? v > m[g]! : v < m[g]!) m[g] = v;
  }
});

/** Everything stored as numbers. Wide types move to bigints when a value needs it. */
class NumberExtreme implements Accumulator {
  private readonly type: DataType;
  private readonly max: boolean;
  private m: Float64Array = new Float64Array(0);
  private seen = new Uint8Array(0);
  private big: BigData | null = null;
  private readonly bytes = new ObjectBytes();
  constructor(type: DataType, max: boolean) { this.type = type; this.max = max; }
  private resize(n: number): void {
    this.seen = fit(this.seen, n);
    if (this.big === null) { this.m = fitWith(this.m, n, this.max ? -Infinity : Infinity); return; }
    if (!Array.isArray(this.big)) this.big = fit(this.big, n); else while (this.big.length < n) this.big.push(0n);
  }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    const v = args[0]!.plain(), valid = v.nullCount === 0 ? null : v.validity, wide = storageOf(this.type) === 'wide';
    if (this.type.kind === 'Boolean') this.bytes.note(v.length, numGroups);
    if (wide && !(v.data instanceof Float64Array) && this.big === null) {
      const big = allocBig(this.type, numGroups);
      for (let i = 0; i < this.seen.length && i < numGroups; i++) if (this.seen[i] !== 0) big[i] = BigInt(this.m[i]!);
      this.big = big;
    }
    this.resize(numGroups);
    if (this.big !== null) { const d = v.big(); extremesBig(cls(d))(d, valid, groups, v.length, numGroups === 1, this.max, this.big, this.seen); }
    else extremes(cls(v.data) + this.max)(v.data as NumData, valid, groups, v.length, numGroups === 1, this.max, this.m, this.seen);
  }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void { this.update(state, groups, numGroups); }
  evaluate(numGroups: number): Vector {
    this.resize(numGroups);
    const { seen, m, big } = this, valid = whereNonZero(seen, numGroups);
    if (big !== null) { const out = new Array<Raw>(numGroups); for (let i = 0; i < numGroups; i++) out[i] = seen[i] === 0 ? null : big[i]!; return Vector.from(this.type, out); }
    const v = fromDoubles(this.type, m, numGroups, valid);
    if (!this.max && isFloat(this.type)) { const d = v.data as Float64Array; for (let i = 0; i < numGroups; i++) if (seen[i] === 1) d[i] = NaN; }
    return v;
  }
  state(numGroups: number): Vector[] { return [this.evaluate(numGroups)]; }
  /** Only booleans have no width: DataFusion has an object per group for them. */
  byteSize(): number { const { bytes, seen, type } = this; return bytes.groups > 0 ? bytes.of(88) : seen.length * widthOf(type)!; }
}

/** Characters that JavaScript's `<` may order differently from UTF-8 bytes, though only when compared with one another. */
const ODD = /[\ud800-\uffff]/;
class StringExtreme implements Accumulator {
  private readonly type: DataType;
  private readonly max: boolean;
  private readonly best: (string | null)[] = [];
  /** Some kept value has such a character, so `<` is not enough. */
  private odd = false;
  /** Length of all kept values. */
  private chars = 0;
  constructor(type: DataType, max: boolean) { this.type = type; this.max = max; }
  private resize(n: number): void { while (this.best.length < n) this.best.push(null); }
  private offer(g: number, s: string): void {
    const b = this.best[g]!;
    if (b !== null && (this.odd ? (this.max ? cmpStr(s, b) <= 0 : cmpStr(s, b) >= 0) : this.max ? s <= b : s >= b)) return;
    this.chars += b === null ? s.length : s.length - b.length;
    this.best[g] = s;
    if (!this.odd && ODD.test(s)) this.odd = true;
  }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    let v = args[0]!;
    this.resize(numGroups);
    if (v.codes !== null && v.dict!.codes !== null) v = v.plain();
    const valid = v.nullCount === 0 ? null : v.validBytes(), n = v.length;
    if (v.codes === null) {
      const d = v.data as string[];
      for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) this.offer(numGroups === 1 ? 0 : groups[i]!, d[i]!);
      return;
    }
    const codes = v.codes, d = v.dict!.data as string[];
    if (numGroups > 1 || d.length > n) {
      for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) this.offer(numGroups === 1 ? 0 : groups[i]!, d[codes[i]!]!);
      return;
    }
    // One group: compare each distinct value once.
    const used = new Uint8Array(d.length);
    if (valid === null) for (let i = 0; i < n; i++) used[codes[i]!] = 1;
    else for (let i = 0; i < n; i++) used[codes[i]!]! |= valid[i]!;
    for (let k = 0; k < used.length; k++) if (used[k] === 1) this.offer(0, d[k]!);
  }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void { this.update(state, groups, numGroups); }
  evaluate(numGroups: number): Vector { this.resize(numGroups); return Vector.from(this.type, this.best.slice(0, numGroups)); }
  state(numGroups: number): Vector[] { return [this.evaluate(numGroups)]; }
  byteSize(): number { return room(this.best.length) * 24 + this.chars; }
}

/** Binary, intervals, lists and structs. */
class RawExtreme implements Accumulator {
  private readonly type: DataType;
  private readonly sign: number;
  private readonly best: Raw[] = [];
  constructor(type: DataType, max: boolean) { this.type = type; this.sign = max ? 1 : -1; }
  private resize(n: number): void { while (this.best.length < n) this.best.push(null); }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    const v = args[0]!, t = this.type;
    this.resize(numGroups);
    for (let i = 0; i < v.length; i++) {
      const x = v.get(i), g = groups[i]!;
      if (x === null) continue;
      const b = this.best[g]!;
      if (b === null || order(t, x, b) * this.sign > 0) this.best[g] = x;
    }
  }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void { this.update(state, groups, numGroups); }
  evaluate(numGroups: number): Vector { this.resize(numGroups); return Vector.from(this.type, this.best.slice(0, numGroups)); }
  state(numGroups: number): Vector[] { return [this.evaluate(numGroups)]; }
  byteSize(): number { return this.best.length * 96; }
}

/** The values of a sliding frame that can still become the extreme, best first. */
interface Candidates { values: Raw[]; at: number[]; head: number; added: number; removed: number }
/** min or max over a frame that also loses rows, which must leave in the order they arrived. */
class SlidingExtreme implements Accumulator {
  private readonly type: DataType;
  private readonly sign: number;
  private readonly groups: Candidates[] = [];
  constructor(type: DataType, max: boolean) { this.type = type; this.sign = max ? 1 : -1; }
  private resize(n: number): void { while (this.groups.length < n) this.groups.push({ values: [], at: [], head: 0, added: 0, removed: 0 }); }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups);
    const v = args[0]!, { type, sign } = this, plain = typeof v.get(0) === 'number' && !isFloat(type);
    for (let i = 0; i < v.length; i++) {
      const x = v.get(i);
      if (x === null) continue;
      const q = this.groups[groups[i]!]!, { values, at } = q;
      while (values.length > q.head) {
        const y = values[values.length - 1]!;
        if ((plain && typeof x === 'number' && typeof y === 'number' ? x - y : order(type, x, y)) * sign < 0) break;
        values.pop(); at.pop();
      }
      values.push(x); at.push(q.added++);
    }
  }
  retract(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups);
    const v = args[0]!;
    for (let i = 0; i < v.length; i++) {
      if (!v.isValid(i)) continue;
      const q = this.groups[groups[i]!]!;
      q.removed++;
      if (q.head < q.at.length && q.at[q.head]! < q.removed) q.head++;
      if (q.head > 256 && q.head * 2 > q.at.length) { q.values.splice(0, q.head); q.at.splice(0, q.head); q.head = 0; }
    }
  }
  evaluate(numGroups: number): Vector { this.resize(numGroups); return Vector.from(this.type, this.groups.slice(0, numGroups).map((q) => q.values[q.head] ?? null)); }
}

/** Input of type Null gives null. */
export class NullResult implements Accumulator {
  private readonly type: DataType;
  constructor(type: DataType) { this.type = type; }
  update(): void { /* nothing to keep */ }
  retract(): void { /* nothing to keep */ }
  merge(): void { /* nothing to keep */ }
  evaluate(numGroups: number): Vector { return Vector.nulls(this.type, numGroups); }
  state(numGroups: number): Vector[] { return [this.evaluate(numGroups)]; }
}

function create(a: AggregateArgs, max: boolean, sliding: boolean): Accumulator {
  const t = valueType(a.argTypes[0]!), s = storageOf(t);
  if (s === 'null') return new NullResult(t);
  if (s === 'union' || t.kind === 'Map' || t.kind === 'ListView' || t.kind === 'LargeListView') throw internalErr(`Min/Max accumulator not implemented for type ${typeToString(t)}`);
  if (sliding) return new SlidingExtreme(t, max);
  return s === 'str' ? new StringExtreme(t, max) : s === 'bin' || s === 'interval' || s === 'list' || s === 'struct' ? new RawExtreme(t, max) : new NumberExtreme(t, max);
}
/** An accumulator that also supports `retract`, for frames whose start moves. */
export const createSlidingMinMax = (name: 'min' | 'max', a: AggregateArgs): Accumulator => create(a, name === 'max', true);

const extreme = (name: 'min' | 'max', word: string): AggregateFunction => ({
  name,
  signature: signature(sig.userDefined),
  coerceTypes(types) {
    if (types.length !== 1) throw execErr(`min/max was called with ${types.length} arguments. It requires only 1.`);
    return types.map(valueType);
  },
  returnType: ([t]) => t!,
  returnField: ([f]) => f!.withNullable(true).withName(name),
  create: (a) => create(a, name === 'max', false),
  stateTypes: (a) => [a.returnField.type],
  ignoresDistinct: true,
  doc: doc('General', `Returns the ${word} value in the specified column.`, `${name}(expression)`),
});
export const min = extreme('min', 'minimum');
export const max = extreme('max', 'maximum');
