// Ported from Apache DataFusion's physical-expr/partitioning.rs (Apache-2.0).
/* How the rows of a plan are spread over partitions, and what plans ask of their inputs. */
import { Schema, typeEquals } from '../arrow/datatype.ts';
import { RecordBatch } from '../arrow/batch.ts';
import { cmpScalar, neighbour, scalarEq } from '../arrow/scalar.ts';
import { Scalar, Vector } from '../arrow/vector.ts';
import { scalarText } from '../logical/expr.ts';
import { planErr } from '../util/errors.ts';
import { type EquivalenceProperties, type Ordering, orderingEquals, orderingText, ordering } from './equivalence.ts';
import { Literal, type PhysicalExpr, UnknownColumn, isVolatile, mapUp } from './expr.ts';
import type { SortOptions } from './order.ts';
import type { ProjectionMapping } from './projection.ts';

/** The first sort key values of a partition. */
export type SplitPoint = readonly Scalar[];
const splitText = (p: SplitPoint): string => `(${p.map(scalarText).join(', ')})`;

export class RoundRobin {
  readonly kind = 'roundRobin';
  readonly count: number;
  constructor(count: number) { this.count = count; }
  toString(): string { return `RoundRobinBatch(${this.count})`; }
}
export class HashPartitioning {
  readonly kind = 'hash';
  readonly exprs: readonly PhysicalExpr[];
  readonly count: number;
  constructor(exprs: readonly PhysicalExpr[], count: number) { this.exprs = exprs; this.count = count; }
  toString(): string { return `Hash([${this.exprs.join(', ')}], ${this.count})`; }
}
export class UnknownPartitioning {
  readonly kind = 'unknown';
  readonly count: number;
  constructor(count: number) { this.count = count; }
  toString(): string { return `UnknownPartitioning(${this.count})`; }
}
/** Partition `i` holds the rows from split point `i - 1`, included, up to split point `i`. */
export class RangePartitioning {
  readonly kind = 'range';
  readonly ordering: Ordering;
  /** Every split point known, of which `splits` uses an evenly spaced part. */
  readonly samples: readonly SplitPoint[];
  readonly splits: readonly SplitPoint[];
  constructor(o: Ordering, samples: readonly SplitPoint[], splits: readonly SplitPoint[]) { this.ordering = o; this.samples = samples; this.splits = splits; }
  static of(o: Ordering, samples: readonly SplitPoint[], count = samples.length + 1): RangePartitioning {
    checkSplits(samples, o);
    if (count === 0) throw planErr('Range partitioning partition count must be at least 1');
    if (count > samples.length + 1) throw planErr(`Range partitioning partition count ${count} exceeds maximum ${samples.length + 1}`);
    return new RangePartitioning(o, samples, thin(samples, count));
  }
  get count(): number { return this.splits.length + 1; }
  get maxCount(): number { return this.samples.length + 1; }
  sameLayout(o: RangePartitioning): boolean { return orderingEquals(this.ordering, o.ordering) && sameSplits(this.splits, o.splits); }
  scale(target: number): RangePartitioning | null {
    return target === 0 || target > this.maxCount ? null : target === this.count ? this : new RangePartitioning(this.ordering, this.samples, thin(this.samples, target));
  }
  withExprs(exprs: readonly (PhysicalExpr | null)[]): RangePartitioning | null {
    if (exprs.some((e) => e === null)) return null;
    const o = ordering(this.ordering.map((k, i) => k.withExpr(exprs[i]!)));
    return o === null || o.length !== this.ordering.length ? null : new RangePartitioning(o, this.samples, this.splits);
  }
  accepts(exprs: readonly PhysicalExpr[], s: Schema): boolean {
    const first = this.samples[0];
    return this.ordering.length === exprs.length && (first === undefined || exprs.every((e, i) => typeEquals(e.typeOf(s), first[i]!.type)));
  }
  toString(): string { return `Range([${orderingText(this.ordering)}], [${this.splits.map(splitText).join(', ')}], ${this.count}${this.maxCount === this.count ? '' : `, max ${this.maxCount}`})`; }
}
const thin = (samples: readonly SplitPoint[], count: number): readonly SplitPoint[] => (count === samples.length + 1 ? samples : Array.from({ length: count - 1 }, (_, i) => samples[Math.floor(((i + 1) * samples.length) / count)]!));
export const sameSplits = (a: readonly SplitPoint[], b: readonly SplitPoint[]): boolean => a.length === b.length && a.every((p, i) => p.length === b[i]!.length && p.every((v, j) => scalarEq(v, b[i]![j]!)));
/** Order of two rows of sort key values. */
export function compareKeys(a: SplitPoint, b: SplitPoint, options: readonly SortOptions[]): number {
  for (let i = 0; i < options.length; i++) {
    const x = a[i]!, y = b[i]!, o = options[i]!;
    if (x.isNull || y.isNull) { if (x.isNull && y.isNull) continue; return x.isNull === o.nullsFirst ? -1 : 1; }
    const c = cmpScalar(x, y) ?? 0;
    if (c !== 0) return o.descending ? -c : c;
  }
  return 0;
}
export function checkSplits(splits: readonly SplitPoint[], options: readonly SortOptions[]): void {
  splits.forEach((p, i) => { if (p.length !== options.length) throw planErr(`Range partitioning split point ${i} has width ${p.length}, but ordering has width ${options.length}`); });
  for (let i = 1; i < splits.length; i++) {
    if (compareKeys(splits[i - 1]!, splits[i]!, options) >= 0) throw planErr(`Range partitioning split points must be strictly ordered: split point ${i - 1} (${splitText(splits[i - 1]!)}) must be less than split point ${i} (${splitText(splits[i]!)})`);
  }
}
/** How the rows of a plan are divided into partitions that can be read independently. */
export type Partitioning = RoundRobin | HashPartitioning | RangePartitioning | UnknownPartitioning;

/** What a plan asks of an input: anything, one partition, or equal keys together. */
export type Distribution = 'unspecified' | 'single' | { readonly keys: readonly PhysicalExpr[] };
export const distributionText = (d: Distribution): string => (d === 'unspecified' ? 'Unspecified' : d === 'single' ? 'SinglePartition' : `KeyPartitioned[[${d.keys.join(', ')}]])`);
export const createPartitioning = (d: Distribution, count: number): Partitioning => (d === 'unspecified' ? new UnknownPartitioning(count) : d === 'single' ? new UnknownPartitioning(1) : new HashPartitioning(d.keys, count));
/** Whether a distribution holds. `subset`: rows are together by fewer keys than asked for, which is just as good. */
export type Satisfaction = 'no' | 'exact' | 'subset';

const sameExprs = (a: readonly PhysicalExpr[], b: readonly PhysicalExpr[]): boolean => a.length === b.length && a.every((e, i) => e.equals(b[i]!));
export function satisfaction(p: Partitioning, d: Distribution, eq: EquivalenceProperties, allowSubset: boolean): Satisfaction {
  if (d === 'unspecified' || p.count === 1) return 'exact';
  if (d === 'single' || p.kind === 'roundRobin' || p.kind === 'unknown') return 'no';
  const have = p.kind === 'hash' ? p.exprs : p.ordering.map((k) => k.expr);
  if (have.length === 0 || d.keys.length === 0) return 'no';
  if (sameExprs(have, d.keys)) return 'exact';
  const n = (e: PhysicalExpr): PhysicalExpr => eq.group.normalize(e), a = have.map(n), b = d.keys.map(n);
  if (sameExprs(a, b)) return 'exact';
  return allowSubset && a.length < b.length && a.every((x) => b.some((y) => x.equals(y))) ? 'subset' : 'no';
}
/** Whether rows with equal keys are certain to be in the same partition. */
export function keepsKeysLocal(p: Partitioning, keys: readonly PhysicalExpr[], eq: EquivalenceProperties, allowSubset: boolean): boolean {
  if (satisfaction(p, { keys }, eq, allowSubset) !== 'no') return true;
  if (p.kind !== 'range' || p.ordering.length !== 1 || keys.length === 0) return false;
  return (keys.length === 1 || allowSubset) && keys.some((k) => transformKeepsKeysLocal(k, p, eq));
}
/** Such as `date_trunc('day', ts)` for partitions of `ts` that all start at midnight. */
function transformKeepsKeysLocal(e: PhysicalExpr, p: RangePartitioning, eq: EquivalenceProperties): boolean {
  const key = p.ordering[0]!, range = key.expr, s = eq.schema;
  if (e.kind !== 'call' || isVolatile(e)) return false;
  const ok = e.func.ordering?.keepsRangesApart?.(e.args.map((a) => a.typeOf(s)), e.args.map((a) => (a.kind === 'literal' ? a.value : null)));
  if (ok !== true || !eq.increasesWith(e, range)) return false;
  let uses = 0;
  for (const a of e.args) { if (eq.group.exprsEqual(a, range)) uses++; else if (a.kind !== 'literal') return false; }
  if (uses !== 1) return false;
  const type = range.typeOf(s), one = new RecordBatch(Schema.empty(), [], 1);
  const at = (v: Scalar): Scalar | null => {
    let hit = false;
    const x = mapUp(e, (n) => { if (!n.equals(range)) return n; hit = true; return new Literal(v); });
    if (!hit) return null;
    try { const r = x.evaluate(one); return r instanceof Vector ? Scalar.fromVector(r, 0) : r; } catch { return null; }
  };
  return p.splits.every((split) => {
    const v = split[0]!;
    if (!typeEquals(v.type, type) || v.type.kind !== 'Timestamp' || v.type.tz !== null || v.isNull) return false;
    const next = neighbour(v, key.descending);
    if (next.isNull) return false;
    const a = at(v), b = at(next);
    return a !== null && b !== null && !a.isNull && !b.isNull && typeEquals(a.type, b.type) && !scalarEq(a, b);
  });
}
export function projectPartitioning(p: Partitioning, m: ProjectionMapping, input: EquivalenceProperties): Partitioning {
  if (p.kind === 'hash') return new HashPartitioning(input.projectExprs(p.exprs, m).map((e, i) => e ?? new UnknownColumn(p.exprs[i]!.toString())), p.count);
  if (p.kind === 'range') return p.withExprs(input.projectExprs(p.ordering.map((k) => k.expr), m)) ?? new UnknownPartitioning(p.count);
  return p;
}
/** The same partitioning for another input, whose keys are those of `d`. */
export function adaptPartitioning(p: Partitioning, d: Distribution, child: Schema): Partitioning | null {
  if (typeof d === 'string') return null;
  if (p.kind === 'hash') return new HashPartitioning(d.keys, p.count);
  return p.kind === 'range' && p.accepts(d.keys, child) ? p.withExprs(d.keys) : null;
}
export function partitioningEquals(a: Partitioning, b: Partitioning): boolean {
  if (a.kind === 'hash' && b.kind === 'hash') return a.count === b.count && sameExprs(a.exprs, b.exprs);
  if (a.kind === 'range' && b.kind === 'range') return a.sameLayout(b) && sameSplits(a.samples, b.samples);
  return a.kind === b.kind && a.count === b.count;
}
/** What a plan with several inputs asks of them. With `together`, equal keys must have the same partition number in every input. */
export interface InputDistributions { readonly each: readonly Distribution[]; readonly together?: boolean }
