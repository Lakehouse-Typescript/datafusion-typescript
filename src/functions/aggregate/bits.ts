/* bit_and, bit_or, bit_xor, bool_and and bool_or. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, type DataType } from '../../arrow/datatype.ts';
import { Vector, allocNum, storageOf, type NumData, type Raw } from '../../arrow/vector.ts';
import { exactly, sig, signature } from '../signature.ts';
import type { Accumulator, AggregateFunction } from '../types.ts';
import { norm } from '../../util/num.ts';
import { cls, perKey } from '../../util/specialize.ts';
import { NullResult } from './minmax.ts';
import { widthOf } from '../../arrow/size.ts';
import { doc, fit, whereNonZero } from './state.ts';

type BitOp = '&' | '|' | '^';
/** Combines the 32-bit words of `d`, taking every `step`-th. */
const combine = perKey((op: BitOp, d: ArrayLike<number>, offset: number, step: number, valid: Uint8Array | null, groups: Int32Array, n: number, one: boolean, m: Int32Array): void => {
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    const g = one ? 0 : groups[i]!, x = d[i * step + offset]! | 0;
    m[g] = op === '&' ? m[g]! & x : op === '|' ? m[g]! | x : m[g]! ^ x;
  }
});
/** Works on 32-bit halves, so 64-bit integers need no bigints until the end. */
class Bits implements Accumulator {
  private readonly type: DataType;
  private readonly op: BitOp;
  private readonly wide: boolean;
  private lo = new Int32Array(0);
  private hi = new Int32Array(0);
  private cnt = new Float64Array(0);
  readonly retract?: Accumulator['retract'];
  constructor(type: DataType, op: BitOp) {
    this.type = type;
    this.op = op;
    this.wide = storageOf(type) === 'wide';
    // Exclusive or undoes itself.
    if (op === '^') this.retract = (args, groups, numGroups) => this.add(args[0]!, groups, numGroups, -1);
  }
  private resize(n: number): void {
    const from = this.lo.length, unit = this.op === '&' ? -1 : 0;
    if (n <= from) return;
    this.lo = fit(this.lo, n); this.lo.fill(unit, from);
    this.cnt = fit(this.cnt, n);
    if (this.wide) { this.hi = fit(this.hi, n); this.hi.fill(unit, from); }
  }
  private add(v0: Vector, groups: Int32Array, numGroups: number, by: number): void {
    const v = v0.plain(), n = v.length, valid = v.nullCount === 0 ? null : v.validity, one = numGroups === 1, d = v.data as NumData, op = this.op;
    this.resize(numGroups);
    if (one) { let k = n; if (valid !== null) { k = 0; for (let i = 0; i < n; i++) k += valid[i]!; } this.cnt[0]! += by * k; }
    else for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) this.cnt[groups[i]!]! += by;
    if (!this.wide) { combine(op + cls(d))(op, d, 0, 1, valid, groups, n, one, this.lo); return; }
    if (d instanceof Float64Array) {
      const h = new Int32Array(n);
      for (let i = 0; i < n; i++) h[i] = Math.floor(d[i]! / 4294967296);
      combine(op + 'lo')(op, d, 0, 1, valid, groups, n, one, this.lo);
      combine(op + 'words')(op, h, 0, 1, valid, groups, n, one, this.hi);
    } else {
      const b = v.big() as BigInt64Array, w = new Int32Array(b.buffer, b.byteOffset, n * 2);
      combine(op + 'words')(op, w, 0, 2, valid, groups, n, one, this.lo);
      combine(op + 'words')(op, w, 1, 2, valid, groups, n, one, this.hi);
    }
  }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void { this.add(args[0]!, groups, numGroups, 1); }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void { this.add(state[0]!, groups, numGroups, 1); }
  evaluate(numGroups: number): Vector {
    this.resize(numGroups);
    const { lo, hi, type } = this, valid = whereNonZero(this.cnt, numGroups);
    if (!this.wide) {
      // Storing into the narrower array keeps the low bits.
      const out = allocNum(storageOf(type), numGroups);
      for (let i = 0; i < numGroups; i++) out[i] = lo[i]!;
      return new Vector(type, numGroups, out, valid);
    }
    const signed = type.kind === 'Int64', out = new Array<Raw>(numGroups);
    for (let i = 0; i < numGroups; i++) {
      const h = signed ? hi[i]! : hi[i]! >>> 0, x = h * 4294967296 + (lo[i]! >>> 0);
      out[i] = valid !== null && valid[i] === 0 ? null : Number.isSafeInteger(x) ? x : norm((BigInt(h) << 32n) | BigInt(lo[i]! >>> 0));
    }
    return Vector.from(type, out);
  }
  state(numGroups: number): Vector[] { return [this.evaluate(numGroups)]; }
  byteSize(): number { return this.lo.length * widthOf(this.type)!; }
}
const bit = (name: string, op: BitOp, word: string): AggregateFunction => ({
  name,
  signature: signature(sig.coercible(exactly('Integer'))),
  returnType: ([t]) => t!,
  create: (a) => (a.returnField.type.kind === 'Null' ? new NullResult(D.Null) : new Bits(a.returnField.type, op)),
  stateTypes: (a) => [a.returnField.type],
  ignoresDistinct: op !== '^',
  doc: doc('General', `Computes the bitwise ${word} of all non-null input values.`, `${name}(expression)`),
});
export const bitAnd = bit('bit_and', '&', 'AND');
export const bitOr = bit('bit_or', '|', 'OR');
export const bitXor = bit('bit_xor', '^', 'exclusive OR');

class Bools implements Accumulator {
  private readonly and: boolean;
  /** Bit 1: saw false, bit 2: saw true. */
  private seen = new Uint8Array(0);
  constructor(and: boolean) { this.and = and; }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    const v = args[0]!.plain(), d = v.data as Uint8Array, valid = v.validity, seen = (this.seen = fit(this.seen, numGroups)), one = numGroups === 1;
    for (let i = 0; i < v.length; i++) if (valid === null || valid[i] === 1) seen[one ? 0 : groups[i]!]! |= 1 + d[i]!;
  }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void { this.update(state, groups, numGroups); }
  evaluate(numGroups: number): Vector {
    const seen = (this.seen = fit(this.seen, numGroups)), out = new Uint8Array(numGroups);
    for (let i = 0; i < numGroups; i++) out[i] = this.and ? (seen[i] === 2 ? 1 : 0) : seen[i]! >> 1;
    return new Vector(D.Boolean, numGroups, out, whereNonZero(seen, numGroups));
  }
  state(numGroups: number): Vector[] { return [this.evaluate(numGroups)]; }
  byteSize(): number { return this.seen.length / 4; }
}
const bool = (name: string, and: boolean, text: string): AggregateFunction => ({
  name,
  signature: signature(sig.exact(D.Boolean)),
  returnType: () => D.Boolean,
  create: () => new Bools(and),
  stateTypes: () => [D.Boolean],
  ignoresDistinct: true,
  doc: doc('General', text, `${name}(expression)`),
});
export const boolAnd = bool('bool_and', true, 'Returns true if all non-null input values are true, otherwise false.');
export const boolOr = bool('bool_or', false, 'Returns true if any non-null input value is true, otherwise false.');
