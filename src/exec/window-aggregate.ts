// Ported from Apache DataFusion's physical-expr/window/{aggregate,sliding_aggregate}.rs (Apache-2.0).
/* Aggregates over frames. Rows enter and leave the state one after the other, so that no frame is computed from scratch. */
import { KeyTable } from '../arrow/intern.ts';
import { DataType as D, type DataType, isDecimal, isFloat, typeToString, valueType } from '../arrow/datatype.ts';
import { type Raw, Vector, concat, maskToIndices } from '../arrow/vector.ts';
import { aggregateFunctions, createSliding } from '../functions/aggregate/index.ts';
import { avg, count, sum } from '../functions/aggregate/numeric.ts';
import { max, min } from '../functions/aggregate/minmax.ts';
import { meanError, pairStatistics, type PairStatistic } from '../functions/aggregate/stats.ts';
import { constantFraction, interpolate, median, percentileCont } from '../functions/aggregate/collect.ts';
import { allValid, fit, fromDoubles, whereNonZero } from '../functions/aggregate/state.ts';
import type { Accumulator, FunctionSession, WindowEvaluator, WindowRows } from '../functions/types.ts';
import { notImpl } from '../util/errors.ts';
import { MAX_SAFE, norm } from '../util/num.ts';
import { SortedNumbers } from '../util/sorted-numbers.ts';
import { cmpStr, cmpTotal } from '../arrow/compare.ts';
import { numbersOf } from './topk.ts';
import type { AggregateWindow } from './window-expr.ts';

/** Bounds of the frames of some rows, all within one partition. Entry 0 belongs to row `base`. */
interface Bounds { readonly start: Int32Array; readonly end: Int32Array; readonly base: number }
/** The state of one aggregate as its frame moves on. Rows before `from` have left it, those before `to` have entered it. */
abstract class Moving {
  protected from = 0;
  protected to = 0;
  /** Whether arguments may come dictionary-coded. */
  readonly coded: boolean = false;
  /** Starts a partition at row `at`. */
  begin(at: number): void { this.from = this.to = at; this.clear(); }
  protected abstract clear(): void;
  /** Takes new rows, of which the first `dropped` before `to` are no longer there. Results go to a new column of `n`. */
  bind(args: readonly Vector[], to: number, n: number): void { const by = this.to - to; this.from -= by; this.to = to; this.moved(by); this.load(args, n); }
  protected moved(_by: number): void { /* nothing refers to rows */ }
  protected abstract load(args: readonly Vector[], n: number): void;
  abstract run(b: Bounds, from: number, to: number): void;
  abstract result(): Vector;
}

class MovingCount extends Moving {
  private readonly type: DataType;
  constructor(type: DataType) { super(); this.type = type; }
  private valid: Uint8Array | null = null;
  private count = 0;
  private out = new Float64Array(0);
  protected clear(): void { this.count = 0; }
  protected load(args: readonly Vector[], n: number): void { this.valid = allValid(args); this.out = new Float64Array(n); }
  run({ start, end, base }: Bounds, from: number, to: number): void {
    const { valid, out } = this;
    let { count: c, from: s, to: e } = this;
    for (let i = from; i < to; i++) {
      const a = start[i]!, b = end[i]!;
      if (valid === null) { if (b > e) c += b - e; if (a > s) c -= a - s; }
      else { for (let j = e; j < b; j++) c += valid[j]!; for (let j = s; j < a; j++) c -= valid[j]!; }
      if (a > s) s = a;
      if (b > e) e = b;
      out[i - base] = c;
    }
    this.count = c; this.from = s; this.to = e;
  }
  result(): Vector { return new Vector(this.type, this.out.length, this.out); }
}

/** Adds up a slice the way Arrow does: in four lanes, or two when there are nulls. */
function sliceSum(d: Float64Array, valid: Uint8Array | null, from: number, to: number): number {
  if (to - from === 1) return valid === null || valid[from] === 1 ? d[from]! : 0;
  let nulls = false;
  if (valid !== null) for (let i = from; i < to && !nulls; i++) nulls = valid[i] === 0;
  if (nulls) {
    let a = 0, b = 0;
    for (let i = from; i < to; i++) if (valid![i] === 1) { if (((i - from) & 1) === 0) a += d[i]!; else b += d[i]!; }
    return a + b;
  }
  const whole = from + ((to - from) & ~3);
  let a = 0, b = 0, c = 0, e = 0, i = from;
  for (; i < whole; i += 4) { a += d[i]!; b += d[i + 1]!; c += d[i + 2]!; e += d[i + 3]!; }
  if (i < to) a += d[i]!;
  if (i + 1 < to) b += d[i + 1]!;
  if (i + 2 < to) c += d[i + 2]!;
  return a + c + (b + e);
}
function countValid(valid: Uint8Array | null, from: number, to: number): number {
  if (valid === null) return to - from;
  let n = 0;
  for (let i = from; i < to; i++) n += valid[i]!;
  return n;
}
/** sum and avg of Float64. */
class MovingFloatSum extends Moving {
  private readonly average: boolean;
  private d: Float64Array = new Float64Array(0);
  private valid: Uint8Array | null = null;
  private sum = 0;
  private count = 0;
  private nans = 0;
  private positiveInfs = 0;
  private negativeInfs = 0;
  private out = new Float64Array(0);
  private counts = new Float64Array(0);
  constructor(average: boolean) { super(); this.average = average; }
  protected clear(): void { this.sum = this.count = this.nans = this.positiveInfs = this.negativeInfs = 0; }
  protected load([v]: readonly Vector[], n: number): void { this.d = v!.data as Float64Array; this.valid = v!.validBytes(); this.out = new Float64Array(n); this.counts = new Float64Array(n); }
  /** Non-finite values cannot be subtracted out of a sum. Count each kind as it enters or leaves. */
  private contribution(from: number, to: number, by: 1 | -1): number {
    const { d, valid } = this, total = sliceSum(d, valid, from, to);
    if (Number.isFinite(total)) return total;
    // Only revisit the changed slice, never the rest of the frame.
    let finite = 0;
    for (let i = from; i < to; i++) if (valid === null || valid[i] === 1) {
      const x = d[i]!;
      if (Number.isNaN(x)) this.nans += by;
      else if (x === Infinity) this.positiveInfs += by;
      else if (x === -Infinity) this.negativeInfs += by;
      else finite += x;
    }
    return finite;
  }
  run({ start, end, base }: Bounds, from: number, to: number): void {
    const { d, valid, out, counts } = this;
    let { sum: x, count: c, from: s, to: e } = this;
    let i = from;
    // Dense running and sliding frames usually add one finite row at a time.
    if (valid === null && !this.nans && !this.positiveInfs && !this.negativeInfs) {
      for (; i < to; i++) {
        const a = start[i]!, b = end[i]!;
        if (b !== e + 1 || a >= b || a > s + 1 || !Number.isFinite(d[e]!)) break;
        if (a >= e) { x = 0; c = 0; s = a; }
        x += d[e++]!;
        c++;
        if (a > s) { x -= d[s++]!; c--; }
        out[i - base] = x;
        counts[i - base] = c;
      }
    }
    for (; i < to; i++) {
      const a = start[i]!, b = end[i]!;
      // Start afresh when no non-null value survives, even if the frames share null rows.
      const leaving = a >= e || a >= b ? c : a > s ? countValid(valid, s, a) : 0;
      if (leaving === c) {
        this.clear();
        x = c = 0;
        if (a > s) s = a;
        if (a > e) e = a;
      }
      if (b > e) { x += this.contribution(e, b, 1); c += countValid(valid, e, b); }
      if (a > s) { x -= this.contribution(s, a, -1); c -= leaving; s = a; }
      e = b;
      out[i - base] = this.nans || (this.positiveInfs && this.negativeInfs) ? NaN
        : this.positiveInfs ? Infinity : this.negativeInfs ? -Infinity : x;
      counts[i - base] = c;
    }
    this.sum = x; this.count = c; this.from = s; this.to = e;
  }
  result(): Vector {
    const { out, counts } = this, n = out.length, valid = whereNonZero(counts, n);
    if (valid !== null) for (let i = 0; i < n; i++) if (valid[i] === 0) { out[i] = 0; counts[i] = 1; }
    if (this.average) for (let i = 0; i < n; i++) out[i]! /= counts[i]!;
    return new Vector(D.Float64, n, out, valid);
  }
}

const bitsOf = (t: DataType): number => (t.kind === 'Decimal32' ? 32 : t.kind === 'Decimal128' ? 128 : t.kind === 'Decimal256' ? 256 : 64);
/** Exact sums of integers and decimals, which wrap around at the width of `type`. */
class MovingSum extends Moving {
  private readonly type: DataType;
  /** Turns counts and sums into results, for averages. */
  private readonly finish: ((counts: Vector, sums: Vector) => Vector) | null;
  private v: Vector = Vector.empty(D.Int64);
  private d: Float64Array | null = null;
  private valid: Uint8Array | null = null;
  private sum = 0;
  /** The sum while a double cannot hold it. */
  private big: bigint | null = null;
  private count = 0;
  private out = new Float64Array(0);
  private counts = new Float64Array(0);
  /** All results, once some do not fit into doubles. */
  private raw: (number | bigint)[] | null = null;
  constructor(type: DataType, finish: ((counts: Vector, sums: Vector) => Vector) | null) { super(); this.type = type; this.finish = finish; }
  protected clear(): void { this.sum = 0; this.big = null; this.count = 0; }
  protected load([v]: readonly Vector[], n: number): void {
    this.v = v!; this.d = numbersOf(v!); this.valid = v!.validBytes();
    this.out = new Float64Array(n); this.counts = new Float64Array(n); this.raw = null;
  }
  run(b: Bounds, from: number, to: number): void {
    const at = this.big === null && this.d !== null ? this.exact(this.d, b, from, to) : from;
    // Another partition of these rows may have needed more than doubles.
    if (this.raw !== null) for (let i = from - b.base; i < at - b.base; i++) this.raw[i] = this.out[i]!;
    if (at < to) this.wide(b, at, to);
  }
  /** Adds as long as doubles are exact. Returns the first row that needs more. */
  private exact(d: Float64Array, { start, end, base }: Bounds, from: number, to: number): number {
    const { valid, out, counts } = this, limit = bitsOf(this.type) === 32 ? 2147483647 : MAX_SAFE;
    let { sum: x, count: c, from: s, to: e } = this, i = from;
    for (; i < to; i++) {
      const a = start[i]!, b = end[i]!;
      let y = x, k = c, most = 0;
      if (valid === null) {
        for (let j = e; j < b; j++) { y += d[j]!; most = Math.max(most, Math.abs(y)); }
        for (let j = s; j < a; j++) { y -= d[j]!; most = Math.max(most, Math.abs(y)); }
        if (b > e) k += b - e;
        if (a > s) k -= a - s;
      } else {
        for (let j = e; j < b; j++) if (valid[j] === 1) { y += d[j]!; k++; most = Math.max(most, Math.abs(y)); }
        for (let j = s; j < a; j++) if (valid[j] === 1) { y -= d[j]!; k--; most = Math.max(most, Math.abs(y)); }
      }
      if (most > limit) break;
      x = y; c = k;
      if (a > s) s = a;
      if (b > e) e = b;
      out[i - base] = x;
      counts[i - base] = c;
    }
    this.sum = x; this.count = c; this.from = s; this.to = e;
    return i;
  }
  private wide({ start, end, base }: Bounds, from: number, to: number): void {
    const { v, type, counts } = this, raw = (this.raw ??= Array.from(this.out)), bits = bitsOf(type), signed = type.kind !== 'UInt64';
    let x = this.big ?? BigInt(this.sum);
    for (let i = from; i < to; i++) {
      const a = start[i]!, b = end[i]!;
      for (; this.to < b; this.to++) { const y = v.get(this.to); if (y !== null) { x += BigInt(y as number | bigint); this.count++; } }
      for (; this.from < a; this.from++) { const y = v.get(this.from); if (y !== null) { x -= BigInt(y as number | bigint); this.count--; } }
      x = signed ? BigInt.asIntN(bits, x) : BigInt.asUintN(bits, x);
      raw[i - base] = norm(x);
      counts[i - base] = this.count;
    }
    const small = norm(x);
    this.big = typeof small === 'number' ? null : small;
    this.sum = typeof small === 'number' ? small : 0;
  }
  result(): Vector {
    const { out, counts, raw, type, finish } = this, n = out.length, valid = whereNonZero(counts, n);
    let sums: Vector;
    if (raw === null) { if (valid !== null) for (let i = 0; i < n; i++) if (valid[i] === 0) out[i] = 0; sums = new Vector(type, n, out, valid); }
    else sums = Vector.from(type, valid === null ? raw : raw.map((x, i) => (valid[i] === 0 ? null : x)));
    return finish === null ? sums : finish(new Vector(D.UInt64, n, counts, valid), sums);
  }
}

/** min and max of anything that is stored as numbers or strings. */
class MovingExtreme extends Moving {
  private readonly type: DataType;
  private readonly sign: number;
  /** Frames only grow, so the best value so far is all there is to know. */
  private readonly grows: boolean;
  private v: Vector = Vector.empty(D.Null);
  private d: Float64Array | null = null;
  private valid: Uint8Array | null = null;
  private best: Raw = null;
  /** Rows that are the best of all from there to the end of the frame. */
  private queue: Int32Array = new Int32Array(64);
  private head = 0;
  private tail = 0;
  private out: Raw[] | Float64Array = [];
  private outValid = new Uint8Array(0);
  constructor(type: DataType, largest: boolean, grows: boolean) { super(); this.type = type; this.sign = largest ? 1 : -1; this.grows = grows; }
  protected clear(): void { this.best = null; this.head = this.tail = 0; }
  protected override moved(by: number): void { const { queue, head, tail } = this; for (let i = head; i < tail; i++) queue[i]! -= by; }
  protected load([v]: readonly Vector[], n: number): void {
    const d = numbersOf(v!), doubles = d === null || d instanceof Float64Array ? d : Float64Array.from(d as ArrayLike<number>);
    this.v = v!; this.valid = v!.validBytes();
    this.d = doubles !== null && v!.type.kind !== 'Boolean' && !(isFloat(v!.type) && hasOdd(doubles)) && (this.best === null || (typeof this.best === 'number' && !isOdd(this.best))) ? doubles : null;
    this.out = this.d === null ? new Array<Raw>(n) : new Float64Array(n);
    this.outValid = new Uint8Array(n);
  }
  run(b: Bounds, from: number, to: number): void {
    if (this.d === null) (this.grows ? this.growAny(b, from, to) : this.slideAny(b, from, to));
    else if (this.grows) this.growNumbers(this.d, b, from, to);
    else this.slideNumbers(this.d, b, from, to);
  }
  private growNumbers(d: Float64Array, { end, base }: Bounds, from: number, to: number): void {
    const { sign, valid, outValid } = this, out = this.out as Float64Array;
    let e = this.to, x = (this.best as number | null) ?? NaN, any = x === x;
    x *= sign;
    for (let i = from; i < to; i++) {
      for (const b = end[i]!; e < b; e++) if (valid === null || valid[e] === 1) { const y = d[e]! * sign; if (!any || y > x) { x = y; any = true; } }
      if (any) { out[i - base] = x * sign; outValid[i - base] = 1; }
    }
    this.to = e;
    this.best = any ? x * sign : null;
  }
  /** Room for one more in the queue. */
  private room(): Int32Array {
    const { queue, head, tail } = this, n = tail - head;
    const to = n * 2 > queue.length ? new Int32Array(queue.length * 2) : queue;
    to.set(queue.subarray(head, tail));
    this.head = 0; this.tail = n;
    return (this.queue = to);
  }
  private slideNumbers(d: Float64Array, { start, end, base }: Bounds, from: number, to: number): void {
    const { sign, valid, outValid } = this, out = this.out as Float64Array;
    let { queue: q, head: h, tail: t, to: e } = this;
    for (let i = from; i < to; i++) {
      const a = start[i]!, b = end[i]!;
      for (; e < b; e++) {
        if (valid !== null && valid[e] === 0) continue;
        const y = d[e]! * sign;
        while (t > h && d[q[t - 1]!]! * sign <= y) t--;
        if (t === q.length) { this.head = h; this.tail = t; q = this.room(); h = 0; t = this.tail; }
        q[t++] = e;
      }
      while (h < t && q[h]! < a) h++;
      if (h < t && a < b) { out[i - base] = d[q[h]!]!; outValid[i - base] = 1; }
    }
    this.head = h; this.tail = t; this.to = e;
  }
  private compare(x: Raw, y: Raw): number { return (typeof x === 'string' ? cmpStr(x, y as string) : typeof x === 'number' && typeof y === 'number' ? cmpTotal(x, y) : x! < y! ? -1 : x! > y! ? 1 : 0) * this.sign; }
  private growAny({ end, base }: Bounds, from: number, to: number): void {
    const out = this.out as Raw[], { v } = this;
    for (let i = from; i < to; i++) {
      for (const b = end[i]!; this.to < b; this.to++) { const x = v.get(this.to); if (x !== null && (this.best === null || this.compare(x, this.best) > 0)) this.best = x; }
      out[i - base] = this.best;
    }
  }
  private slideAny({ start, end, base }: Bounds, from: number, to: number): void {
    const out = this.out as Raw[], { v } = this;
    for (let i = from; i < to; i++) {
      const a = start[i]!, b = end[i]!;
      for (; this.to < b; this.to++) {
        const x = v.get(this.to);
        if (x === null) continue;
        while (this.tail > this.head && this.compare(v.get(this.queue[this.tail - 1]!), x) <= 0) this.tail--;
        if (this.tail === this.queue.length) this.room();
        this.queue[this.tail++] = this.to;
      }
      while (this.head < this.tail && this.queue[this.head]! < a) this.head++;
      out[i - base] = this.head < this.tail && a < b ? v.get(this.queue[this.head]!) : null;
    }
  }
  result(): Vector {
    const { out, outValid, type } = this;
    return out instanceof Float64Array ? fromDoubles(type, out, out.length, whereNonZero(outValid, out.length)) : Vector.from(type, out);
  }
}
/** Values that plain comparisons do not order: NaN and -0.0. */
const isOdd = (x: number): boolean => x !== x || (x === 0 && Object.is(x, -0));
function hasOdd(d: Float64Array): boolean { for (let i = 0; i < d.length; i++) if (isOdd(d[i]!)) return true; return false; }

/** Numbers equal values alike, over all partitions. -0.0 is not equal to 0.0. */
class Numbering {
  private readonly table: KeyTable;
  private readonly signed: boolean;
  constructor(type: DataType) { const t = valueType(type); this.signed = isFloat(t); this.table = new KeyTable(this.signed ? [t, D.Boolean] : [t]); }
  get size(): number { return this.table.size; }
  of(v: Vector): Int32Array {
    const { length: n } = v;
    if (!this.signed) return this.table.intern([v], n) as Int32Array;
    const d = v.data as Float64Array, minus = new Uint8Array(n);
    for (let i = 0; i < n; i++) if (d[i] === 0 && Object.is(d[i], -0)) minus[i] = 1;
    return this.table.intern([v, new Vector(D.Boolean, n, minus)], n) as Int32Array;
  }
}
/** count(DISTINCT …): how often each value is in the frame. */
class MovingDistinct extends Moving {
  private readonly numbers: Numbering;
  private ids: Int32Array = new Int32Array(0);
  private valid: Uint8Array | null = null;
  private uses = new Int32Array(0);
  /** The partition that a value was last used in, as a running number. */
  private seen = new Int32Array(0);
  private part = 0;
  private count = 0;
  private out = new Float64Array(0);
  constructor(type: DataType) { super(); this.numbers = new Numbering(type); }
  protected clear(): void { this.part++; this.count = 0; }
  protected load([v]: readonly Vector[], n: number): void {
    this.ids = this.numbers.of(v!);
    this.valid = v!.validBytes();
    this.uses = fit(this.uses, this.numbers.size); this.seen = fit(this.seen, this.numbers.size);
    this.out = new Float64Array(n);
  }
  run({ start, end, base }: Bounds, from: number, to: number): void {
    const { ids, valid, uses, seen, part, out } = this;
    let { count: c, from: s, to: e } = this;
    for (let i = from; i < to; i++) {
      for (const b = end[i]!; e < b; e++) {
        if (valid !== null && valid[e] === 0) continue;
        const k = ids[e]!;
        if (seen[k] !== part) { seen[k] = part; uses[k] = 0; }
        if (uses[k]!++ === 0) c++;
      }
      for (const a = start[i]!; s < a; s++) if ((valid === null || valid[s] === 1) && --uses[ids[s]!]! === 0) c--;
      out[i - base] = c;
    }
    this.count = c; this.from = s; this.to = e;
  }
  result(): Vector { return new Vector(D.Int64, this.out.length, this.out); }
}

/**
 * Subtracting a departing outlier can erase the variation of all remaining
 * rows. Merge summaries of the shrinking front and the growing tail instead.
 * Each row enters the tail once and moves to the front at most once.
 */
abstract class MovingMoments extends Moving {
  private readonly width: number;
  /** One summary per suffix of the front, shortest first. */
  private suffixes = new Float64Array(0);
  private front = 0;
  private valid: Uint8Array | null = null;
  private out = new Float64Array(0);
  private present: Uint8Array | null = null;
  constructor(width: number) { super(); this.width = width; }
  protected abstract columns(args: readonly Vector[]): void;
  protected abstract reset(): void;
  protected abstract add(i: number): void;
  protected abstract save(suffixes: Float64Array, at: number): void;
  /** Combine the tail with the suffix starting at `at`. A negative offset means an empty front. */
  protected abstract value(suffixes: Float64Array, at: number): number | undefined;
  protected clear(): void { this.front = 0; this.reset(); }
  protected load(args: readonly Vector[], n: number): void {
    this.columns(args);
    this.valid = allValid(args);
    this.out = new Float64Array(n);
    this.present = null;
  }
  private transfer(start: number): void {
    this.reset();
    this.front = Math.max(0, this.to - start);
    this.suffixes = fit(this.suffixes, this.width * this.front);
    for (let i = this.to - 1, at = 0; i >= start; i--, at += this.width) {
      if (this.valid === null || this.valid[i] === 1) this.add(i);
      this.save(this.suffixes, at);
    }
    this.reset();
  }
  run({ start, end, base }: Bounds, from: number, to: number): void {
    for (let i = from; i < to; i++) {
      const b = end[i]!, a = Math.min(start[i]!, b);
      if (a > this.from) {
        this.front -= a - this.from;
        if (this.front < 0) this.transfer(a);
        this.from = a;
        if (a > this.to) this.to = a;
      }
      for (; this.to < b; this.to++) if (this.valid === null || this.valid[this.to] === 1) this.add(this.to);
      const value = this.value(this.suffixes, (this.front - 1) * this.width);
      if (value === undefined) {
        this.present ??= new Uint8Array(this.out.length).fill(1);
        this.present[i - base] = 0;
      } else this.out[i - base] = value;
    }
  }
  result(): Vector { return new Vector(D.Float64, this.out.length, this.out, this.present); }
}

/** Variance and standard deviation. */
class MovingVariance extends MovingMoments {
  private readonly less: 0 | 1;
  private readonly root: boolean;
  private d: Float64Array = new Float64Array(0);
  private n = 0;
  private mean = 0;
  private low = 0;
  private m2 = 0;
  constructor(less: 0 | 1, root: boolean) { super(4); this.less = less; this.root = root; }
  protected columns([v]: readonly Vector[]): void { this.d = v!.data as Float64Array; }
  protected reset(): void { this.n = this.mean = this.low = this.m2 = 0; }
  protected add(i: number): void {
    const x = this.d[i]!, delta = (x - this.mean) - this.low;
    this.n++;
    // Two finite values with opposite signs can overflow their difference.
    if (!Number.isFinite(delta) && Number.isFinite(x) && Number.isFinite(this.mean)) {
      this.mean += x / this.n - this.mean / this.n;
      this.low = 0;
      this.m2 = Infinity;
      return;
    }
    const step = this.low + delta / this.n, next = this.mean + step;
    this.low = meanError(this.mean, step, next);
    this.mean = next;
    this.m2 += delta * ((x - next) - this.low);
  }
  protected save(s: Float64Array, at: number): void {
    s[at] = this.n; s[at + 1] = this.mean; s[at + 2] = this.m2; s[at + 3] = this.low;
  }
  protected value(s: Float64Array, at: number): number | undefined {
    const left = at < 0 ? 0 : s[at]!, n = left + this.n;
    if (n <= this.less) return undefined;
    if (n === 1) return 0;
    let m2 = this.m2;
    if (left > 0) {
      m2 += s[at + 2]!;
      if (this.n > 0) {
        const delta = (s[at + 1]! - this.mean) + (s[at + 3]! - this.low);
        m2 += delta * (delta * (left / n) * this.n);
      }
    }
    const variance = m2 / (n - this.less);
    return this.root ? Math.sqrt(variance) : variance;
  }
}

/** Correlation, covariance and regression over complete pairs. */
class MovingPairs extends MovingMoments {
  private readonly x: 0 | 1;
  private readonly finish: NonNullable<PairStatistic['result']>;
  private xs: Float64Array = new Float64Array(0);
  private ys: Float64Array = new Float64Array(0);
  private n = 0;
  private mx = 0;
  private my = 0;
  private ex = 0;
  private ey = 0;
  private sxx = 0;
  private syy = 0;
  private sxy = 0;
  constructor(x: 0 | 1, finish: NonNullable<PairStatistic['result']>) { super(8); this.x = x; this.finish = finish; }
  protected columns(args: readonly Vector[]): void {
    this.xs = args[this.x]!.data as Float64Array;
    this.ys = args[1 - this.x]!.data as Float64Array;
  }
  protected reset(): void { this.n = this.mx = this.my = this.ex = this.ey = this.sxx = this.syy = this.sxy = 0; }
  protected add(i: number): void {
    const x = this.xs[i]!, y = this.ys[i]!, dx = (x - this.mx) - this.ex, dy = (y - this.my) - this.ey;
    const n = ++this.n;
    // Divide first when the difference of two finite inputs overflows.
    const sx = this.ex + (Number.isFinite(dx) ? dx / n : x / n - this.mx / n);
    const sy = this.ey + (Number.isFinite(dy) ? dy / n : y / n - this.my / n);
    const mx = this.mx + sx, my = this.my + sy;
    this.ex = meanError(this.mx, sx, mx); this.ey = meanError(this.my, sy, my);
    this.mx = mx; this.my = my;
    const rx = (x - mx) - this.ex, ry = (y - my) - this.ey;
    this.sxx += dx * rx;
    this.syy += dy * ry;
    this.sxy += Number.isFinite(dx) ? dx * ry : dy * rx;
  }
  protected save(s: Float64Array, at: number): void {
    s[at] = this.n; s[at + 1] = this.mx; s[at + 2] = this.my;
    s[at + 3] = this.sxx; s[at + 4] = this.syy; s[at + 5] = this.sxy;
    s[at + 6] = this.ex; s[at + 7] = this.ey;
  }
  protected value(s: Float64Array, at: number): number | undefined {
    const a = at < 0 ? 0 : s[at]!, b = this.n;
    if (!a) return this.finish(b, this.mx, this.my, this.sxx, this.syy, this.sxy, this.ex, this.ey);
    const mx = s[at + 1]!, my = s[at + 2]!, sxx = s[at + 3]!, syy = s[at + 4]!, sxy = s[at + 5]!;
    const n = a + b, ex = s[at + 6]!, ey = s[at + 7]!;
    if (!b) return this.finish(a, mx, my, sxx, syy, sxy, ex, ey);
    const dx = (this.mx - mx) + (this.ex - ex), dy = (this.my - my) + (this.ey - ey);
    const rx = Number.isFinite(dx) ? dx * (b / n) : this.mx * (b / n) - mx * (b / n);
    const ry = Number.isFinite(dy) ? dy * (b / n) : this.my * (b / n) - my * (b / n);
    const x = mx + (ex + rx), y = my + (ey + ry);
    return this.finish(n, x, y,
      sxx + this.sxx + dx * (rx * a), syy + this.syy + dy * (ry * a),
      sxy + this.sxy + (Number.isFinite(dx) ? dx * (ry * a) : dy * (rx * a)),
      meanError(mx, ex + rx, x), meanError(my, ey + ry, y));
  }
}
/** median and percentile_cont of floats. */
class MovingPercentile extends Moving {
  private readonly type: DataType;
  private readonly fraction: number;
  private readonly sorted = new SortedNumbers();
  private d: Float64Array = new Float64Array(0);
  private valid: Uint8Array | null = null;
  private out = new Float64Array(0);
  private counts = new Float64Array(0);
  constructor(type: DataType, fraction: number) { super(); this.type = type; this.fraction = fraction; }
  protected clear(): void { this.sorted.clear(); }
  protected load([v]: readonly Vector[], n: number): void { this.d = v!.data as Float64Array; this.valid = v!.validBytes(); this.out = new Float64Array(n); this.counts = new Float64Array(n); }
  run({ start, end, base }: Bounds, from: number, to: number): void {
    const { d, valid, out, counts, sorted, fraction } = this;
    for (let i = from; i < to; i++) {
      const a = start[i]!, b = end[i]!, empty = a >= b, leave = empty ? this.to : a;
      if (!empty) for (; this.to < b; this.to++) if (valid === null || valid[this.to] === 1) sorted.add(d[this.to]!);
      for (; this.from < leave; this.from++) if (valid === null || valid[this.from] === 1) sorted.remove(d[this.from]!);
      if (a > this.from) this.from = a;
      this.to = b;
      const n = (counts[i - base] = sorted.size);
      if (n === 0) continue;
      const at = fraction * (n - 1), k = Math.floor(at), low = sorted.at(k);
      out[i - base] = at === k ? low : interpolate(low, sorted.at(k + 1), at - k);
    }
  }
  result(): Vector { const n = this.out.length; return fromDoubles(this.type, this.out, n, whereNonZero(this.counts, n)); }
}

/** Any other aggregate, by way of its accumulator. */
class MovingAny extends Moving {
  override readonly coded = true;
  private readonly call: AggregateWindow;
  private readonly session: FunctionSession;
  private readonly slides: boolean;
  private acc: Accumulator | null = null;
  private args: readonly Vector[] = [];
  private results: Vector[] = [];
  private at = new Int32Array(0);
  private last: Vector | null = null;
  constructor(call: AggregateWindow, session: FunctionSession, slides: boolean) { super(); this.call = call; this.session = session; this.slides = slides; }
  private create(): Accumulator { return this.slides ? sliding(this.call, this.session)! : this.call.aggregate.createAccumulator(this.session); }
  protected clear(): void { this.acc = null; this.last = null; }
  protected load(args: readonly Vector[], n: number): void { this.args = args; this.results = this.last === null ? [] : [this.last]; this.at = new Int32Array(n); }
  private slice(from: number, to: number): { args: Vector[]; groups: Int32Array } { return { args: this.args.map((v) => v.slice(from, to - from)), groups: new Int32Array(to - from) }; }
  run({ start, end, base }: Bounds, from: number, to: number): void {
    const acc = (this.acc ??= this.create()), { emptyValue } = this.call.aggregate;
    for (let i = from; i < to; i++) {
      const a = Math.max(start[i]!, this.from), b = end[i]!, empty = a >= b, leave = empty ? this.to : a;
      if (this.last === null || (empty ? this.to > this.from : b > this.to || a > this.from)) {
        if (!empty && b > this.to) { const { args, groups } = this.slice(this.to, b); acc.update(args, groups, 1); }
        if (this.slides && leave > this.from) { const { args, groups } = this.slice(this.from, leave); acc.retract!(args, groups, 1); }
        this.last = empty ? emptyValue.toVector(1) : acc.evaluate(1);
        this.results.push(this.last);
      }
      this.from = a; this.to = b;
      this.at[i - base] = this.results.length - 1;
    }
  }
  result(): Vector { return concat(this.results, this.call.field.type).take(this.at); }
}
/** Computes each frame by itself, for aggregates that cannot take rows out again. */
class EachFrame extends Moving {
  override readonly coded = true;
  private readonly call: AggregateWindow;
  private readonly session: FunctionSession;
  private args: readonly Vector[] = [];
  private out: Vector[] = [];
  constructor(call: AggregateWindow, session: FunctionSession) { super(); this.call = call; this.session = session; }
  protected clear(): void { /* no state */ }
  protected load(args: readonly Vector[]): void { this.args = args; this.out = []; }
  run({ start, end }: Bounds, from: number, to: number): void {
    const { aggregate } = this.call;
    for (let i = from; i < to;) {
      let rows = 0, j = i;
      while (j < to && (j === i || rows < 65536)) { rows += Math.max(0, end[j]! - start[j]!); j++; }
      const at = new Int32Array(rows), groups = new Int32Array(rows), acc = aggregate.createAccumulator(this.session);
      for (let g = 0, k = 0; g < j - i; g++) for (let r = start[i + g]!; r < end[i + g]!; r++) { at[k] = r; groups[k++] = g; }
      acc.update(this.args.map((v) => v.take(at)), groups, j - i);
      this.out.push(acc.evaluate(j - i));
      i = j;
    }
    this.from = start[to - 1]!; this.to = end[to - 1]!;
  }
  result(): Vector { return concat(this.out, this.call.field.type); }
}

const FROM_SCRATCH = new Set(['arg_min', 'arg_max', 'mode', 'median', 'percentile_cont', 'array_agg', 'corr', 'covar_samp', 'covar_pop', 'stddev', 'stddev_pop', 'var', 'var_pop', 'bit_xor', 'count', 'sum', 'min', 'max', 'avg']);
const builtIn = new Set(aggregateFunctions);
/** What to take off the count, and whether the result is a root. */
const VARIANCES = new Map(([['var', 1, false], ['var_pop', 0, false], ['stddev', 1, true], ['stddev_pop', 0, true]] as const).map(([name, less, root]) => [aggregateFunctions.find((f) => f.name === name)!, { less, root }]));
const cannotSlide = ({ aggregate: { func, distinct } }: AggregateWindow): boolean => func.rejectsSliding === true || builtIn.has(func) && !func.name.startsWith('regr_') && (!FROM_SCRATCH.has(func.name) || (distinct && ['avg', 'bit_xor', 'stddev', 'stddev_pop', 'var', 'var_pop'].includes(func.name)));
function sliding(call: AggregateWindow, session: FunctionSession): Accumulator | null { const { aggregate: a } = call; return a.distinct ? null : createSliding(a.func, a.accumulatorArgs(session)); }

function stateOf(call: AggregateWindow, session: FunctionSession): Moving {
  const { aggregate: a, grows } = call, { func, distinct } = a, type = a.argFields[0]!.type, to = a.returnField.type, input = valueType(type);
  if (func === count && !distinct) return new MovingCount(to);
  if (func === count) { if (a.argFields.length > 1) throw notImpl('COUNT DISTINCT with multiple arguments'); return new MovingDistinct(type); }
  if ((func === min || func === max) && (numbersOf(Vector.empty(input)) !== null || ['Utf8', 'LargeUtf8', 'Utf8View'].includes(input.kind))) return new MovingExtreme(to, func === max, grows);
  if (func === avg && type.kind === 'Null') a.createAccumulator(session, false); // which refuses
  if (!distinct && (func === sum || func === avg) && to.kind === 'Float64') return new MovingFloatSum(func === avg);
  if (!distinct && func === sum && (isDecimal(to) || to.kind === 'Int64' || to.kind === 'UInt64' || to.kind === 'Duration')) return new MovingSum(to, null);
  if (!distinct && func === avg) {
    const finish = (counts: Vector, sums: Vector): Vector => {
      const acc = a.createAccumulator(session, true), n = counts.length, each = Int32Array.from({ length: n }, (_, i) => i);
      acc.merge!([counts, sums], each, n);
      return acc.evaluate(n);
    };
    return new MovingSum(func.stateTypes!(a.accumulatorArgs(session))[1]!, finish);
  }
  const variance = distinct ? undefined : VARIANCES.get(func);
  if (variance !== undefined) return new MovingVariance(variance.less, variance.root);
  if (!distinct && (func === median || func === percentileCont) && isFloat(input)) {
    const args = a.accumulatorArgs(session), fraction = constantFraction(func, args);
    if (fraction !== null) return new MovingPercentile(input, fraction);
  }
  if (grows) return new MovingAny(call, session, false);
  const pair = distinct ? undefined : pairStatistics.find(f => f === func);
  if (pair) return pair.result === null ? new MovingCount(to) : new MovingPairs(pair.x, pair.result);
  if (distinct && func === sum && to.kind !== 'Int64') throw notImpl(`SUM(DISTINCT) over sliding window frames is only supported for Int64, got ${typeToString(type)}`);
  if (cannotSlide(call)) a.createAccumulator(session, false); // it may have more to complain about
  if (cannotSlide(call)) throw notImpl(`Aggregate can not be used as a sliding accumulator because \`retract_batch\` is not implemented: ${a.name}`);
  return sliding(call, session) === null ? new EachFrame(call, session) : new MovingAny(call, session, true);
}

/** A start that no row has left behind yet. */
const NEVER = -(2 ** 31);
/** Rows a filter lets through: their positions, and how many there are before each row. */
function filtered(mask: Vector): { kept: Int32Array; before: Int32Array } {
  const kept = maskToIndices(mask), before = new Int32Array(mask.length + 1);
  for (let i = 0, k = 0; i < mask.length; i++) { before[i] = k; if (kept[k] === i) k++; before[i + 1] = k; }
  return { kept, before };
}
/** The arguments of the call come first, then its filter. */
export function aggregateEvaluator(call: AggregateWindow, session: FunctionSession): WindowEvaluator {
  const values = call.args.length, isFiltered = call.filter !== null;
  let state: Moving | null = null, entered = 0;
  return {
    evaluate(rows: WindowRows, from, to) {
      state ??= stateOf(call, session);
      const { partStart, partEnd } = rows;
      let args = rows.args.slice(0, values), start = rows.frameStart, end = rows.frameEnd, before: Int32Array | null = null;
      if (isFiltered) {
        const f = filtered(rows.args[values]!);
        before = f.before;
        args = args.map((v) => v.take(f.kept));
        const map = (a: Int32Array): Int32Array => { const out = new Int32Array(rows.n); for (let i = from; i < to; i++) out[i] = before![Math.max(0, a[i]!)]!; return out; };
        start = rows.anchored ? new Int32Array(rows.n).fill(NEVER) : map(start); end = map(end);
      }
      if (!state.coded) args = args.map((v) => v.plain());
      state.bind(args, before === null ? entered : before[Math.max(0, entered)]!, to - from);
      const bounds: Bounds = { start, end, base: from };
      for (let i = from; i < to;) {
        const stop = Math.min(to, partEnd[i]!);
        if (partStart[i] === i) state.begin(before === null ? i : before[i]!);
        state.run(bounds, i, stop);
        i = stop;
      }
      if (to > from) entered = rows.frameEnd[to - 1]!;
      return state.result();
    },
    shift(n) { entered -= n; },
  };
}
