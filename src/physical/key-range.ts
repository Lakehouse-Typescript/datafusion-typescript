// Ported from Apache DataFusion's physical-plan/joins/key_range_bitmap.rs (Apache-2.0).
/* Which parts of a range of integers hold join keys, to skip files and row groups that lie between them. */
import { DataType as D, isInteger } from '../arrow/datatype.ts';
import { type Scalar, Vector } from '../arrow/vector.ts';

const MAX_BUCKETS = 1 << 20;
/** What a part of the keys is known by: its own bitmap, the keys themselves, or only the smallest and the largest one. */
export type KeyRangePart = KeyRangeBitmap | { readonly keys: Vector } | { readonly min: Scalar; readonly max: Scalar };
const small = (v: Scalar): number | null => (isInteger(v.type) && typeof v.value === 'number' && Number.isSafeInteger(v.value) ? v.value : null);

export class KeyRangeBitmap {
  readonly offset: number;
  readonly span: number;
  /** Bucket `(key - offset) >> shift` is set if it holds a key. */
  readonly shift: number;
  readonly bits: Uint8Array;
  /** What has not been added to `bits` yet. */
  private parts: readonly KeyRangePart[] | null = null;
  private constructor(offset: number, span: number, shift: number, bits: Uint8Array) { this.offset = offset; this.span = span; this.shift = shift; this.bits = bits; }
  private static empty(min: Scalar, max: Scalar): KeyRangeBitmap | null {
    const lo = small(min), hi = small(max);
    if (lo === null || hi === null || hi < lo || !Number.isSafeInteger(hi - lo)) return null;
    const span = hi - lo, buckets = 2 ** Math.ceil(Math.log2(Math.min(span + 1, MAX_BUCKETS)));
    let shift = 0;
    while (Math.floor(span / 2 ** shift) >= buckets) shift++;
    return new KeyRangeBitmap(lo, span, shift, new Uint8Array(buckets));
  }
  private bucket(key: number): number { return Math.min(Math.floor((key - this.offset) / 2 ** this.shift), this.bits.length - 1); }
  private get isFull(): boolean { return this.bits.indexOf(0) < 0 || this.bits.indexOf(0) > this.bucket(this.offset + this.span); }
  private add(keys: Vector): void {
    const v = keys.plain(), valid = v.validBytes(), d = v.data as ArrayLike<number | bigint>, { bits, offset } = this, scale = 2 ** -this.shift, top = bits.length - 1;
    for (let i = 0; i < v.length; i++) if (valid === null || valid[i] !== 0) bits[Math.min(Math.floor((Number(d[i]!) - offset) * scale), top)] = 1;
  }
  /** Adds the keys of a part. Its buckets are not larger than those here, so each of them lies in one or two. */
  private addAll(p: KeyRangeBitmap): void {
    const { bits } = this, from = p.bits, width = 2 ** p.shift, scale = 2 ** -this.shift, top = bits.length - 1, start = p.offset - this.offset, last = start + p.span;
    for (let i = 0; i < from.length; i++) {
      if (from[i] === 0) continue;
      const lo = start + i * width;
      bits[Math.min(Math.floor(lo * scale), top)] = 1;
      bits[Math.min(Math.floor(Math.min(lo + width - 1, last) * scale), top)] = 1;
    }
  }
  private addRange(lo: number, hi: number): void { if (lo <= hi) this.bits.fill(1, this.bucket(Math.max(lo, this.offset)), this.bucket(Math.min(hi, this.offset + this.span)) + 1); }
  /** Null if the keys are too close together for the bitmap to say more than their range. */
  static of(keys: Vector, min: Scalar, max: Scalar, distinct: number): KeyRangeBitmap | null {
    if (!isInteger(keys.type)) return null;
    const b = KeyRangeBitmap.empty(min, max);
    if (b === null || distinct * 2 > Math.min(b.span, b.bits.length)) return null;
    b.add(keys);
    return b.isFull ? null : b;
  }
  /** All parts together. They are only added up if somebody wants to see how many buckets are set. */
  static union(min: Scalar, max: Scalar, parts: readonly KeyRangePart[], shown = false): KeyRangeBitmap | null {
    const b = KeyRangeBitmap.empty(min, max);
    if (b === null || !parts.every((p) => p instanceof KeyRangeBitmap || ('keys' in p ? isInteger(p.keys.type) : small(p.min) !== null && small(p.max) !== null))) return null;
    b.parts = parts;
    if (shown) b.addUp();
    return shown && b.isFull ? null : b;
  }
  mayContainRange(lo: number | bigint, hi: number | bigint): boolean {
    const { offset, span, bits, parts } = this, a = Number(lo) - offset, z = Number(hi) - offset;
    if (z < 0 || a > span) return false;
    const first = this.bucket(offset + Math.max(a, 0)), last = this.bucket(offset + Math.min(z, span));
    if (parts === null) { const i = bits.indexOf(1, first); return i >= 0 && i <= last; }
    // Asking the parts about the whole of these buckets gives the same answer, and they need not be added up for a few ranges.
    const width = 2 ** this.shift, from = offset + first * width, to = Math.max(offset + (last + 1) * width - 1, last === bits.length - 1 ? offset + span : -Infinity);
    return parts.some((p) => {
      if (p instanceof KeyRangeBitmap) return p.mayContainRange(from, to);
      if (!('keys' in p)) return small(p.min)! <= to && small(p.max)! >= from;
      for (const k of p.keys) if (k !== null && Number(k) >= from && Number(k) <= to) return true;
      return false;
    });
  }
  /** The same for a column of lower and one of upper ends; null where one is missing. */
  mayContainRanges(min: Vector, max: Vector): Vector {
    return Vector.from(D.Boolean, Array.from({ length: min.length }, (_, i) => { const lo = min.get(i), hi = max.get(i); return typeof lo === 'string' || typeof hi === 'string' || lo === null || hi === null ? null : this.mayContainRange(lo as number | bigint, hi as number | bigint); }));
  }
  private addUp(): void {
    for (const p of this.parts ?? []) if (p instanceof KeyRangeBitmap) this.addAll(p); else if ('keys' in p) this.add(p.keys); else this.addRange(small(p.min)!, small(p.max)!);
    this.parts = null;
  }
  /** How many buckets are set, and how many there are. */
  get fill(): readonly [number, number] {
    this.addUp();
    let n = 0;
    for (const b of this.bits) n += b;
    return [n, this.bits.length];
  }
}
