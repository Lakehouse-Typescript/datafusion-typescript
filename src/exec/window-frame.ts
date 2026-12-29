// Ported from Apache DataFusion's expr/window_state.rs (Apache-2.0).
/* Where partitions, peers and frames start and end among the rows that a window currently holds. */
import { arith } from '../arrow/arith.ts';
import { cmpTotal } from '../arrow/compare.ts';
import { isUnsigned } from '../arrow/datatype.ts';
import { Scalar, Vector } from '../arrow/vector.ts';
import type { WindowRows } from '../functions/types.ts';
import type { Bound, WindowFrame } from '../logical/expr.ts';
import type { PhysicalSortKey } from '../physical/expr.ts';
import { numbersOf, rawOrder } from './topk.ts';
import { isUnbounded } from './window-expr.ts';

/** Bits of a row's mark: it differs from the row before in ORDER BY, or in PARTITION BY (which sets both). */
export const PEER = 1, PART = 2;
/** Position of the partition and the peers that the first held row belongs to, if they started before it. */
export interface Origin { readonly part: number; readonly peer: number; readonly index: number }
export const ORIGIN: Origin = { part: 0, peer: 0, index: 0 };

const NO_ARGS: readonly Vector[] = [];
/** The held rows, seen from one call when it comes with arguments and a frame. */
export class HeldRows implements WindowRows {
  readonly n: number;
  readonly closed: number;
  /** Rows before this one have all their peers here. */
  readonly settled: number;
  readonly args: readonly Vector[] = NO_ARGS;
  readonly anchored: boolean = true;
  private readonly marks: Uint8Array;
  private readonly origin: Origin;
  private readonly known: { partStart?: Int32Array; partEnd?: Int32Array; peerStart?: Int32Array; peerEnd?: Int32Array; peerIndex?: Int32Array } = {};
  /** `more` tells what can still follow: rows of the last partition, rows of only its other peers, or nothing. */
  constructor(marks: Uint8Array, origin: Origin, more: 'rows' | 'peers' | 'nothing') {
    const n = marks.length;
    this.n = n;
    this.marks = marks;
    this.origin = origin;
    this.closed = more === 'nothing' ? n : Math.max(0, lastMark(marks, PART, n));
    this.settled = more === 'rows' ? Math.max(0, lastMark(marks, PEER, n)) : n;
  }
  get partStart(): Int32Array { return (this.known.partStart ??= starts(this.marks, PART, this.origin.part)); }
  get peerStart(): Int32Array { return (this.known.peerStart ??= starts(this.marks, PEER, this.origin.peer)); }
  get partEnd(): Int32Array { return (this.known.partEnd ??= ends(this.marks, PART)); }
  get peerEnd(): Int32Array { return (this.known.peerEnd ??= ends(this.marks, PEER)); }
  get peerIndex(): Int32Array {
    if (this.known.peerIndex !== undefined) return this.known.peerIndex;
    const { marks, n } = this, out = new Int32Array(n);
    let k = this.origin.index;
    for (let i = 0; i < n; i++) { const m = marks[i]!; if (m >= PART) k = 0; else k += m; out[i] = k; }
    return (this.known.peerIndex = out);
  }
  get frameStart(): Int32Array { return NO_ROWS; }
  get frameEnd(): Int32Array { return NO_ROWS; }
  /** Whether row `i`, which may be one past the last, belongs to the same partition as the row before it. */
  continues(i: number): boolean { return i > 0 && (i < this.n ? this.marks[i]! < PART : this.closed < this.n); }
  /** Origin of the rows from `k` on. */
  from(k: number): Origin {
    const { marks, origin } = this;
    if (k === 0) return origin;
    const part = lastMark(marks, PART, k), peer = lastMark(marks, PEER, k);
    let index = part < 0 ? origin.index : 0;
    for (let i = Math.max(part + 1, 0); i < k; i++) index += marks[i]! & PEER;
    return { part: (part < 0 ? origin.part : part) - k, peer: (peer < 0 ? origin.peer : peer) - k, index };
  }
  /** The same rows with the arguments and the frames of one call. */
  as(args: readonly Vector[], frames: Frames | null): WindowRows {
    return Object.create(this, {
      args: { value: args }, anchored: { value: frames === null || frames.anchored }, frameStart: { value: frames?.start ?? NO_ROWS }, frameEnd: { value: frames?.end ?? NO_ROWS },
    }) as WindowRows;
  }
}
const NO_ROWS = new Int32Array(0);
/** Last row before `end` with the mark, or -1. */
function lastMark(marks: Uint8Array, bit: number, end: number): number { let i = end - 1; while (i >= 0 && (marks[i]! & bit) === 0) i--; return i; }
function starts(marks: Uint8Array, bit: number, first: number): Int32Array {
  const out = new Int32Array(marks.length);
  for (let i = 0; i < out.length; i++) { if ((marks[i]! & bit) !== 0) first = i; out[i] = first; }
  return out;
}
function ends(marks: Uint8Array, bit: number): Int32Array {
  const out = new Int32Array(marks.length);
  for (let i = out.length - 1, end = out.length; i >= 0; i--) { out[i] = end; if ((marks[i]! & bit) !== 0) end = i; }
  return out;
}

const FAR = 2 ** 31 - 1;
/** Rows or peer groups that a bound is away from the current row, after it if positive. */
const offsetOf = (b: Bound): number => (b.kind === 'current' ? 0 : Math.min(FAR, Number(b.value.value ?? FAR)) * (b.kind === 'preceding' ? -1 : 1));

/** Finds the frames of rows, which only move forward within a partition. */
export abstract class Frames {
  /** Bounds of the frames found last, by row. */
  start: Int32Array = NO_ROWS;
  end: Int32Array = NO_ROWS;
  /** Frames start with their partition. */
  readonly anchored: boolean;
  /** Bounds of the frame of the last answered row. */
  protected lastStart = 0;
  protected lastEnd = 0;
  protected readonly frame: WindowFrame;
  constructor(frame: WindowFrame) { this.frame = frame; this.anchored = isUnbounded(frame.start); }
  /** Finds the frames of the rows from `from` on, and returns the first row whose frame is not certain yet. */
  find(rows: HeldRows, from: number, next: readonly Vector[] | null): number {
    this.start = this.anchored ? rows.partStart : new Int32Array(rows.n);
    this.end = isUnbounded(this.frame.end) ? rows.partEnd : new Int32Array(rows.n);
    return Math.max(from, this.locate(rows, from, next));
  }
  protected abstract locate(rows: HeldRows, from: number, next: readonly Vector[] | null): number;
  /** The rows before `to` were answered. Returns the first row that frames of later rows can need. */
  answered(rows: HeldRows, to: number): number {
    if (to === 0) return 0;
    this.lastStart = this.start[to - 1]!;
    this.lastEnd = this.end[to - 1]!;
    return rows.continues(to) ? Math.max(0, Math.min(to, this.anchored ? this.lastEnd : Math.min(this.lastStart, this.lastEnd))) : to;
  }
  drop(count: number): void { this.lastStart -= count; this.lastEnd -= count; }
}

class RowFrames extends Frames {
  protected locate(rows: HeldRows, from: number): number {
    const { frame: { start, end }, start: s, end: e } = this, { n, closed, partStart, partEnd } = rows, a = offsetOf(start), b = offsetOf(end) + 1;
    if (!this.anchored) {
      if (a <= 0) for (let i = from; i < n; i++) { const x = i + a, first = partStart[i]!; s[i] = x > first ? x : first; }
      else for (let i = from; i < n; i++) { const x = i + a, last = partEnd[i]!; s[i] = x < last ? x : last; }
    }
    if (isUnbounded(end)) return closed;
    if (b <= 0) for (let i = from; i < n; i++) { const x = i + b, first = partStart[i]!; e[i] = x > first ? x : first; }
    else if (b === 1) for (let i = from; i < n; i++) e[i] = i + 1;
    else for (let i = from; i < n; i++) { const x = i + b, last = partEnd[i]!; e[i] = x < last ? x : last; }
    return Math.max(closed, b <= 1 ? n : n - b + 1);
  }
}

/** Bounds counted in groups of peers. */
class GroupFrames extends Frames {
  protected locate(rows: HeldRows, from: number): number {
    const { frame, start: s, end: e } = this, { n, closed, partStart, partEnd, peerStart, peerIndex } = rows;
    const first: number[] = [], at = new Int32Array(n);
    for (let i = 0; i < n; i++) { if (i === 0 || peerStart[i] === i) first.push(peerStart[i]!); at[i] = first.length - 1; }
    const groups = first.length;
    /** Start of the group `by` groups away, within the partition. */
    const bound = (i: number, by: number): number => {
      if (by < 0) return peerIndex[i]! + by < 0 ? partStart[i]! : first[at[i]! + by]!;
      const g = at[i]! + by;
      return g < groups ? Math.min(first[g]!, partEnd[i]!) : partEnd[i]!;
    };
    if (!this.anchored) for (let i = from, by = offsetOf(frame.start); i < n; i++) s[i] = bound(i, by);
    if (isUnbounded(frame.end)) return closed;
    const by = offsetOf(frame.end) + 1;
    for (let i = from; i < n; i++) e[i] = bound(i, by);
    if (by <= 0) return n;
    // The end is certain once the group that starts there has been seen.
    return Math.max(closed, by === 1 ? rows.settled : first[groups - by] ?? 0);
  }
}

/** For each row the value that a bound of its frame stands for. Past the ends of the type there is none, marked in `over`. */
interface Targets { readonly values: Vector; readonly over: Uint8Array | null }
function targetsOf(v: Vector, by: Scalar, op: '+' | '-'): Targets {
  const { type, length: n } = v, d = numbersOf(v);
  if (op === '-' && isUnsigned(type)) {
    // DataFusion clamps unsigned RANGE targets to zero in both storage layouts.
    if (v.data instanceof BigUint64Array) {
      const x = BigInt(by.value as number | bigint), out = new BigUint64Array(n);
      for (let i = 0; i < n; i++) out[i] = v.data[i]! < x ? 0n : v.data[i]! - x;
      return { values: new Vector(type, n, out, v.validity), over: null };
    }
    if (d !== null) {
      const x = Number(by.value), out = d.slice(0, n);
      for (let i = 0; i < n; i++) out[i] = d[i]! < x ? 0 : d[i]! - x;
      return { values: new Vector(type, n, out, v.validity), over: null };
    }
  }
  try { return { values: arith(op, v, by, n, true) as Vector, over: null }; } catch { /* some value is out of range */ }
  const over = new Uint8Array(n), values = new Array<Scalar>(n);
  for (let i = 0; i < n; i++) {
    values[i] = Scalar.fromVector(v, i);
    try { values[i] = arith(op, values[i]!, by, 1, true) as Scalar; } catch { over[i] = 1; }
  }
  return { values: Vector.from(type, values.map((x) => x.value)), over };
}
const comesBefore = (a: number, b: number): boolean => a < b || (a !== b || a === 0 ? cmpTotal(a, b) < 0 : false);
/** The number of rows from `j` to `limit` whose value is before the target, or up to it if `through`. */
type Skip = (target: number, j: number, limit: number, through: boolean) => number;

/** Bounds given by distances between values of the ORDER BY key. */
class RangeFrames extends Frames {
  private readonly key: PhysicalSortKey | undefined;
  private readonly values: () => Vector;
  constructor(frame: WindowFrame, key: PhysicalSortKey | undefined, values: () => Vector) { super(frame); this.key = key; this.values = values; }
  protected locate(rows: HeldRows, from: number, next: readonly Vector[] | null): number {
    const { frame: { start, end } } = this;
    if (!this.anchored) { if (start.kind === 'current') this.start = rows.peerStart; else this.search(rows, start, this.start, from, false, null); }
    if (isUnbounded(end)) return rows.closed;
    if (end.kind === 'current') { this.end = rows.peerEnd; return Math.max(rows.closed, rows.settled); }
    const ready = this.search(rows, end, this.end, from, true, next?.[0] ?? null);
    return Math.max(rows.closed, end.kind === 'preceding' ? Math.min(ready, rows.settled) : ready);
  }
  /** Fills in one bound and returns the first row for which later rows could still move it. */
  private search(rows: HeldRows, b: Bound, out: Int32Array, from: number, isEnd: boolean, next: Vector | null): number {
    const { n, partStart, partEnd, peerStart, peerEnd } = rows, key = this.key!, preceding = b.kind === 'preceding', delta = (b as { value: Scalar }).value;
    if (from === n) return n;
    const v = this.values().plain(), { values, over } = targetsOf(v.slice(from, n - from), delta, preceding === key.descending ? '+' : '-');
    const valid = v.validBytes(), skip = this.skipper(v, values, next), nullsBefore = key.nullsFirst, before = isEnd ? this.lastEnd : this.lastStart;
    let ready = n, at = rows.continues(from) ? Math.max(before, 0) : from, part = -1, stop = n;
    for (let i = from; i < n; i++) {
      if (i > from && partStart[i] === i) at = i;
      const limit = partEnd[i]!, overflow = over !== null && over[i - from] === 1;
      if (valid !== null && valid[i] === 0) at = isEnd ? peerEnd[i]! : Math.max(at, peerStart[i]!);
      else {
        if (valid !== null && nullsBefore) while (at < limit && valid[at] === 0) at++;
        if (part !== limit) { part = limit; stop = valid === null || nullsBefore ? limit : firstNull(valid, i, limit); }
        // A finite offset past the key type still ends at the edge of the non-null keys.
        if (overflow) { if (!preceding) at = stop; }
        else at = skip.rows(i - from, at, stop, isEnd);
      }
      out[i] = at;
      if (at === n && ready === n && rows.closed < n && limit === n) {
        // A key in another partition can pass the current value but never an overflowing target.
        const passed = overflow ? !nullsBefore && next?.isNull(0) : skip.seen?.(i - from);
        if (!passed) ready = i;
      }
    }
    return ready;
  }
  private skipper(v: Vector, targets: Vector, next: Vector | null): { rows(i: number, j: number, limit: number, through: boolean): number; seen: ((i: number) => boolean) | null } {
    const key = this.key!, { descending } = key, a = numbersOf(v), t = numbersOf(targets), order = rawOrder(key, v.type);
    const seen = next === null ? null : (i: number): boolean => order(next.get(0), targets.get(i)) > 0;
    if (a === null || t === null) return { rows(i, j, limit, through) { const x = targets.get(i); while (j < limit) { const c = order(v.get(j), x); if (c < 0 || (through && c === 0)) j++; else break; } return j; }, seen };
    const forward: Skip = descending
      ? (x, j, limit, through) => { while (j < limit && (through ? !comesBefore(a[j]!, x) : comesBefore(x, a[j]!))) j++; return j; }
      : (x, j, limit, through) => { while (j < limit && (through ? !comesBefore(x, a[j]!) : comesBefore(a[j]!, x))) j++; return j; };
    return { rows: (i, j, limit, through) => forward(t[i]!, j, limit, through), seen };
  }
}
/** Nulls that are sorted last end the values. */
function firstNull(valid: Uint8Array, from: number, to: number): number { while (from < to && valid[from] === 1) from++; return from; }

export function framesOf(frame: WindowFrame, orderBy: readonly PhysicalSortKey[], values: () => Vector): Frames {
  if (frame.units === 'ROWS') return new RowFrames(frame);
  return frame.units === 'GROUPS' ? new GroupFrames(frame) : new RangeFrames(frame, orderBy[0], values);
}
