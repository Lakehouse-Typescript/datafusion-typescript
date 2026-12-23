// Ported from Apache DataFusion's common/stats.rs and physical-plan/statistics.rs (Apache-2.0).
/* What is known about the rows of a plan before it runs. */
import { DataType as D, type DataType, type Schema, isFloat, typeEquals } from '../arrow/datatype.ts';
import { cast } from '../arrow/cast.ts';
import { arith } from '../arrow/arith.ts';
import { cmpScalar, distance, scalarEq } from '../arrow/scalar.ts';
import type { Scalar } from '../arrow/vector.ts';
import { scalarDebug } from '../logical/expr.ts';
import { DataFusionError, internalErr, planErr } from '../util/errors.ts';
import type { ExecutionPlan } from './plan.ts';

/** A value that is certain (`exact`) or estimated; null when nothing is known. */
export type Precision<T> = { readonly value: T; readonly exact: boolean } | null;
export const exactly = <T>(value: T): Precision<T> & object => ({ value, exact: true });
export const roughly = <T>(value: T): Precision<T> & object => ({ value, exact: false });
export const inexact = <T>(p: Precision<T>): Precision<T> => (p === null || !p.exact ? p : roughly(p.value));
export const mapPrecision = <T, U>(p: Precision<T>, f: (v: T) => U): Precision<U> => (p === null ? null : { value: f(p.value), exact: p.exact });
const MAX = Number.MAX_SAFE_INTEGER;
const both = <T>(a: Precision<T>, b: Precision<T>, f: (x: T, y: T) => T): Precision<T> => (a === null || b === null ? null : { value: f(a.value, b.value), exact: a.exact && b.exact });
function counted(a: Precision<number>, b: Precision<number>, f: (x: number, y: number) => number): Precision<number> {
  const r = both(a, b, f);
  return r !== null && (r.value < 0 || r.value > MAX) ? roughly(r.value < 0 ? 0 : MAX) : r;
}
export const plus = (a: Precision<number>, b: Precision<number>): Precision<number> => counted(a, b, (x, y) => x + y);
export const minus = (a: Precision<number>, b: Precision<number>): Precision<number> => counted(a, b, (x, y) => x - y);
export const times = (a: Precision<number>, b: Precision<number>): Precision<number> => counted(a, b, (x, y) => x * y);
export const least = (a: Precision<number>, b: Precision<number>): Precision<number> => both(a, b, Math.min);
export const most = (a: Precision<number>, b: Precision<number>): Precision<number> => both(a, b, Math.max);
export const scaled = (p: Precision<number>, selectivity: number): Precision<number> => (p === null || (p.exact && p.value === 0) ? p : roughly(Math.ceil(p.value * selectivity)));
export const minScalar = (a: Precision<Scalar>, b: Precision<Scalar>): Precision<Scalar> => both(a, b, (x, y) => ((cmpScalar(x, y) ?? 1) <= 0 ? x : y));
export const maxScalar = (a: Precision<Scalar>, b: Precision<Scalar>): Precision<Scalar> => both(a, b, (x, y) => ((cmpScalar(x, y) ?? -1) >= 0 ? x : y));
export function precisionEquals<T>(a: Precision<T>, b: Precision<T>, same: (x: T, y: T) => boolean = Object.is): boolean { return a === null || b === null ? a === b : a.exact === b.exact && same(a.value, b.value); }
function scalarMath(op: '+' | '-' | '*', a: Precision<Scalar>, b: Precision<Scalar>): Precision<Scalar> {
  if (a === null || b === null) return null;
  try { return { value: arith(op, a.value, b.value, 1, true) as Scalar, exact: a.exact && b.exact }; } catch { return null; }
}
export const plusScalar = (a: Precision<Scalar>, b: Precision<Scalar>): Precision<Scalar> => scalarMath('+', a, b);
export const timesScalar = (a: Precision<Scalar>, b: Precision<Scalar>): Precision<Scalar> => scalarMath('*', a, b);
export function castPrecision(p: Precision<Scalar>, to: DataType): Precision<Scalar> { return mapPrecision(p, (v) => cast(v, to) as Scalar); }
const sumType = (t: DataType): DataType => (t.kind === 'Int8' || t.kind === 'Int16' || t.kind === 'Int32' ? D.Int64 : t.kind === 'UInt8' || t.kind === 'UInt16' || t.kind === 'UInt32' ? D.UInt64 : t);
export function toSumType(p: Precision<Scalar>): Precision<Scalar> {
  if (p === null) return null;
  const t = sumType(p.value.type);
  try { return typeEquals(t, p.value.type) ? p : { value: cast(p.value, t) as Scalar, exact: p.exact }; } catch { return null; }
}

/** What is known about a column before it is read. Null means unknown. */
export interface ColumnStatistics {
  readonly nulls: Precision<number>;
  readonly max: Precision<Scalar>;
  readonly min: Precision<Scalar>;
  readonly sum: Precision<Scalar>;
  readonly distinct: Precision<number>;
  readonly bytes: Precision<number>;
}
/** What is known about the rows of a plan before it runs. Null means unknown. */
export interface Statistics { readonly rows: Precision<number>; readonly bytes: Precision<number>; readonly columns: readonly ColumnStatistics[] }
export const UNKNOWN_COLUMN: ColumnStatistics = Object.freeze({ nulls: null, max: null, min: null, sum: null, distinct: null, bytes: null });
export const unknownColumns = (s: Schema): ColumnStatistics[] => s.fields.map(() => UNKNOWN_COLUMN);
export const unknownStatistics = (s: Schema): Statistics => ({ rows: null, bytes: null, columns: unknownColumns(s) });
export const isKnownEmpty = (s: Statistics): boolean => s.rows !== null && s.rows.exact && s.rows.value === 0;
export const isSingleton = (c: ColumnStatistics): boolean => c.min !== null && c.max !== null && c.min.exact && c.max.exact && !c.min.value.isNull && !c.max.value.isNull && scalarEq(c.min.value, c.max.value);
export const inexactColumn = (c: ColumnStatistics): ColumnStatistics => ({ nulls: inexact(c.nulls), max: inexact(c.max), min: inexact(c.min), sum: inexact(c.sum), distinct: inexact(c.distinct), bytes: inexact(c.bytes) });
export const inexactStatistics = (s: Statistics): Statistics => ({ rows: inexact(s.rows), bytes: inexact(s.bytes), columns: s.columns.map(inexactColumn) });
export const projectStatistics = (s: Statistics, columns: readonly number[] | null): Statistics => (columns === null ? s : { ...s, columns: columns.map((i) => s.columns[i]!) });

const WIDTH: Partial<Record<DataType['kind'], number>> = { Int8: 1, Int16: 2, Int32: 4, Int64: 8, UInt8: 1, UInt16: 2, UInt32: 4, UInt64: 8, Float16: 2, Float32: 4, Float64: 8, Timestamp: 8, Date32: 4, Date64: 8, Time32: 4, Time64: 8, Duration: 8, Decimal32: 4, Decimal64: 8, Decimal128: 16, Decimal256: 32 };
/** Bytes per value of a fixed-size type, else null. */
export const primitiveWidth = (t: DataType): number | null => (t.kind === 'Interval' ? { YearMonth: 4, DayTime: 8, MonthDayNano: 16 }[t.unit] : WIDTH[t.kind] ?? null);
export function withByteSize(s: Statistics, schema: Schema): Statistics {
  let row: number | null = 0;
  for (const f of schema.fields) { const w = primitiveWidth(f.type); if (w === null) { row = null; break; } row += w; }
  return { ...s, bytes: row === null || s.rows === null ? inexact(s.bytes) : times(s.rows, exactly(row)) };
}
/** After leaving out `skip` rows and keeping at most `fetch`. */
export function limitStatistics(s: Statistics, fetch: number | null, skip = 0, partitions = 1): Statistics {
  if (fetch === null && skip === 0) return s;
  const most = fetch ?? Infinity, before = s.rows;
  let rows: Precision<number>;
  const sized = (n: number, exact: boolean): Precision<number> => (n > MAX ? null : { value: n, exact });
  if (before === null) rows = fetch === null ? null : sized(fetch * partitions, false);
  else if (before.value <= skip) rows = { value: 0, exact: before.exact };
  else if (before.value <= most && skip === 0) return s;
  else rows = sized(Math.min(before.value - skip, most) * partitions, before.exact);
  const ratio = before === null || rows === null ? null : before.value === 0 ? 0 : rows.value / before.value;
  const shrink = (p: Precision<number>): Precision<number> => (p === null || ratio === null ? null : roughly(Math.trunc(p.value * ratio)));
  const columns = s.columns.map((c) => ({ ...inexactColumn(c), bytes: shrink(c.bytes), distinct: rows === null ? inexact(c.distinct) : least(c.distinct, roughly(rows.value)) }));
  const known = columns.every((c) => c.bytes !== null);
  return { rows, bytes: known ? roughly(columns.reduce((n, c) => n + c.bytes!.value, 0)) : shrink(s.bytes), columns };
}
/** After every partition kept at most `fetch` rows. */
export function limitEach(s: Statistics, fetch: number | null, partitions: number, partition: number | null): Statistics {
  if (fetch === null) return s;
  if (partition !== null || partitions <= 1) return limitStatistics(s, fetch);
  if (s.rows !== null && s.rows.exact && s.rows.value <= fetch) return s;
  return inexactStatistics(limitStatistics(s, fetch * partitions));
}
/** Statistics of several sets of rows put together. */
export function mergeStatistics(all: readonly Statistics[], schema: Schema, unknownOverlap: 'max' | 'sum' = 'max'): Statistics {
  if (all.length === 0) return unknownStatistics(schema);
  if (all.length === 1) return all[0]!;
  let { rows, bytes } = all[0]!;
  const n = all[0]!.columns.length, columns = all[0]!.columns.map((c) => ({ ...c, sum: toSumType(c.sum) }));
  all.slice(1).forEach((s, k) => {
    if (s.columns.length !== n) throw planErr(`Cannot merge statistics with different number of columns: ${n} vs ${s.columns.length} (item ${k + 1})`);
    rows = plus(rows, s.rows);
    bytes = plus(bytes, s.bytes);
    s.columns.forEach((d, i) => {
      const c = columns[i]!, l = c.distinct?.value, r = d.distinct?.value;
      const distinct = l === undefined || r === undefined ? null : roughly(distinctOfBoth(c, d, l, r) ?? (unknownOverlap === 'max' ? Math.max(l, r) : l + r));
      columns[i] = { nulls: plus(c.nulls, d.nulls), distinct, min: minScalar(c.min, d.min), max: maxScalar(c.max, d.max), sum: plusScalar(c.sum, toSumType(d.sum)), bytes: plus(c.bytes, d.bytes) };
    });
  });
  return { rows, bytes, columns };
}
/** Distinct values of two columns together, judged by how much their ranges overlap. */
export function distinctOfBoth(l: ColumnStatistics, r: ColumnStatistics, nl: number, nr: number): number | null {
  if (l.min === null || l.max === null || r.min === null || r.max === null) return null;
  const a = distance(l.max.value, l.min.value), b = distance(r.max.value, r.min.value);
  if (a === null || b === null) return null;
  const le = (x: Scalar, y: Scalar): boolean => (cmpScalar(x, y) ?? 1) <= 0;
  if (a === 0n || b === 0n) return le(l.min.value, r.max.value) && le(r.min.value, l.max.value) ? Math.max(nl, nr) : nl + nr;
  const lo = le(r.min.value, l.min.value) ? l.min.value : r.min.value, hi = le(l.max.value, r.max.value) ? l.max.value : r.max.value;
  if (!le(lo, hi)) return nl + nr;
  const o = distance(hi, lo);
  if (o === null) return null;
  const x = Number(o) / Number(a), y = Number(o) / Number(b);
  return Math.round(Math.max(x * nl, y * nr) + (1 - x) * nl + (1 - y) * nr);
}
const shown = <T>(p: Precision<T>, f: (v: T) => string): string => (p === null ? 'Absent' : `${p.exact ? 'Exact' : 'Inexact'}(${f(p.value)})`);
export function statisticsText(s: Statistics): string {
  const cols = s.columns.map((c, i) => {
    const part = <T>(name: string, p: Precision<T>, f: (v: T) => string): string => (p === null ? '' : ` ${name}=${shown(p, f)}`);
    return `(Col[${i}]:${part('Min', c.min, scalarDebug)}${part('Max', c.max, scalarDebug)}${part('Sum', c.sum, scalarDebug)}${part('Null', c.nulls, String)}${part('Distinct', c.distinct, String)}${part('ScanBytes', c.bytes, String)})`;
  });
  return `Rows=${shown(s.rows, String)}, Bytes=${shown(s.bytes, String)}, [${cols.join(',')}]`;
}
/** Whether a column can hold NaN, which min and max say nothing about. */
export const mayHoldNaN = (t: DataType): boolean => isFloat(t);

/** Computes statistics of plans; `partition` null means all of them together. */
export type StatisticsOf = (plan: ExecutionPlan, partition?: number | null) => Statistics;
/** Replaces the statistics of plans it knows better; null leaves a plan to itself. */
export type StatisticsProvider = (plan: ExecutionPlan, partition: number | null, of: StatisticsOf) => Statistics | null;
const cache = new WeakMap<ExecutionPlan, Map<number | null, Statistics>>();
export function statisticsWith(providers: readonly StatisticsProvider[] = []): StatisticsOf {
  const seen = providers.length === 0 ? cache : new WeakMap<ExecutionPlan, Map<number | null, Statistics>>();
  const of: StatisticsOf = (plan, partition = null) => {
    const n = plan.partitioning.count;
    if (partition !== null && partition >= n) throw internalErr(`Assertion failed: idx < partition_count: Invalid partition index: ${partition}, the partition count is ${n}`);
    let m = seen.get(plan);
    if (m === undefined) seen.set(plan, (m = new Map()));
    let s = m.get(partition);
    if (s !== undefined) return s;
    const child: StatisticsOf = (c, p = null) => {
      try { return of(c, p); } catch (e) {
        throw e instanceof DataFusionError ? e.context(`computing statistics for child ${plan.children.indexOf(c)} (${c.name}) of ${plan.name} at partition ${p === null ? 'None' : `Some(${p})`}`) : e;
      }
    };
    for (const p of providers) { s = p(plan, partition, child) ?? undefined; if (s !== undefined) break; }
    s ??= plan.statistics(partition, child);
    m.set(partition, s);
    return s;
  };
  return of;
}
export const statisticsOf: StatisticsOf = statisticsWith();
