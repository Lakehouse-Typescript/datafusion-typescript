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
    const v = keys.plain(), valid = v.validBytes(), d = v.data as ArrayLike<number | bigint>;
    for (let i = 0; i < v.length; i++) if (valid === null || valid[i] !== 0) this.bits[this.bucket(Number(d[i]!))] = 1;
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
  static union(min: Scalar, max: Scalar, parts: readonly KeyRangePart[]): KeyRangeBitmap | null {
    const b = KeyRangeBitmap.empty(min, max);
    if (b === null) return null;
    for (const p of parts) {
      if (p instanceof KeyRangeBitmap) {
        const width = 2 ** p.shift, last = p.offset + p.span;
        for (let i = p.bits.indexOf(1); i >= 0; i = p.bits.indexOf(1, i + 1)) { const lo = p.offset + i * width; b.addRange(lo, Math.min(lo + width - 1, last)); }
      } else if ('keys' in p) {
        if (!isInteger(p.keys.type)) return null;
        b.add(p.keys);
      } else {
        const lo = small(p.min), hi = small(p.max);
        if (lo === null || hi === null) return null;
        b.addRange(lo, hi);
      }
      if (b.isFull) return null;
    }
    return b;
  }
  mayContainRange(lo: number | bigint, hi: number | bigint): boolean {
    const { offset, span, bits } = this, a = Number(lo) - offset, z = Number(hi) - offset;
    if (z < 0 || a > span) return false;
    const i = bits.indexOf(1, this.bucket(offset + Math.max(a, 0)));
    return i >= 0 && i <= this.bucket(offset + Math.min(z, span));
  }
  /** The same for a column of lower and one of upper ends; null where one is missing. */
  mayContainRanges(min: Vector, max: Vector): Vector {
    return Vector.from(D.Boolean, Array.from({ length: min.length }, (_, i) => { const lo = min.get(i), hi = max.get(i); return typeof lo === 'string' || typeof hi === 'string' || lo === null || hi === null ? null : this.mayContainRange(lo as number | bigint, hi as number | bigint); }));
  }
  /** How many buckets are set, and how many there are. */
  get fill(): readonly [number, number] { let n = 0; for (const b of this.bits) n += b; return [n, this.bits.length]; }
}
