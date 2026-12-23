import { type DataType, DataType as D } from '../../arrow/datatype.ts';
import { Vector, andValidity, storageOf, allocNum } from '../../arrow/vector.ts';
import type { AggregateArgs, FunctionDoc } from '../types.ts';
import { f16round } from '../../util/num.ts';
import { notImpl } from '../../util/errors.ts';
import { room } from '../../arrow/size.ts';

type Growable = Float64Array | Int32Array | Uint32Array | Uint8Array | BigInt64Array | BigUint64Array;

/** `a` with room for `n` entries: itself when large enough, otherwise a larger copy. New entries are zero. */
export function fit<T extends Growable>(a: T, n: number): T {
  if (n <= a.length) return a;
  const out = new (a.constructor as new (n: number) => T)(Math.max(n, a.length * 2, 4));
  out.set(a as never);
  return out;
}
/** Like `fit` with another value for new entries. */
export function fitWith(a: Float64Array, n: number, fill: number): Float64Array {
  if (n <= a.length) return a;
  const out = fit(a, n);
  out.fill(fill, a.length);
  return out;
}

/** Validity of a result that is null where a count or flag is zero. */
export function whereNonZero(c: ArrayLike<number>, n: number): Uint8Array | null {
  let i = 0;
  while (i < n && c[i] !== 0) i++;
  if (i === n) return null;
  const out = new Uint8Array(n);
  for (i = 0; i < n; i++) out[i] = c[i] === 0 ? 0 : 1;
  return out;
}

/** Validity of rows that are used only when every argument is present. */
export function allValid(args: readonly Vector[]): Uint8Array | null {
  let v: Uint8Array | null = null;
  for (const a of args) v = andValidity(v, a.nullCount === 0 ? null : a.validBytes());
  return v;
}

/** Turns doubles into a column of any type stored as numbers. */
export function fromDoubles(type: DataType, d: Float64Array, n: number, validity: Uint8Array | null): Vector {
  const s = storageOf(type), exact = s === 'f64' || s === 'wide', out = exact ? d.slice(0, n) : allocNum(s, n);
  if (s === 'f16') for (let i = 0; i < n; i++) out[i] = f16round(d[i]!);
  else if (!exact) for (let i = 0; i < n; i++) out[i] = d[i]!;
  if (validity !== null) for (let i = 0; i < n; i++) if (validity[i] === 0) out[i] = 0;
  return new Vector(type, n, out, validity);
}
export const counts = (c: Float64Array, n: number, type: DataType = D.UInt64): Vector => new Vector(type, n, c.slice(0, n));
/** A Float64 column of the first `n` entries. */
export const doubles = (d: Float64Array, n: number): Vector => new Vector(D.Float64, n, d.slice(0, n));

/** Bytes that DataFusion takes for functions of which it keeps an object per group, with a list of the group's rows in a batch. */
export class ObjectBytes {
  groups = 0;
  private rows = 0;
  private most = 1;
  /** A batch of `rows` was added. */
  note(rows: number, groups: number): void {
    this.groups = groups;
    if (rows > this.rows) this.rows = rows;
    if (rows / groups > this.most) this.most = rows / groups;
  }
  /** `own` is the size of one object. */
  of(own: number): number { const { groups, rows, most } = this; return groups * (own + 40 + 4 * room(most)) + room(groups) * 40 + 4 * rows + 16 * room(Math.min(rows, groups)); }
}

export const doc = (section: 'General' | 'Statistical' | 'Approximate', description: string, syntax: string, args?: readonly string[]): FunctionDoc => ({ description, syntax, section: `${section} Functions`, ...(args !== undefined && { args }) });
export const noDistinct = (a: AggregateArgs, name: string): void => { if (a.distinct) throw notImpl(`${name.toUpperCase()}(DISTINCT) aggregations are not available`); };
