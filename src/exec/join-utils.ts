// Ported from Apache DataFusion's physical-plan/joins/utils.rs, joins/join_filter.rs and projection.rs (Apache-2.0).
/* What all joins have in common: their output columns, filters, estimates and metrics. */
import { RecordBatch } from '../arrow/batch.ts';
import { DataType as D, Field, Schema, debugStr } from '../arrow/datatype.ts';
import { cmpScalar, scalarEq } from '../arrow/scalar.ts';
import { type Datum, Scalar, Vector, maskToIndices } from '../arrow/vector.ts';
import { Interval } from '../logical/interval.ts';
import type { JoinType } from '../logical/plan.ts';
import { internalErr, planErr } from '../util/errors.ts';
import { type Ordering, extendOrdering, joinProperties } from '../physical/equivalence.ts';
import { Column, type PhysicalExpr, columnsOf, mapUp, reindex } from '../physical/expr.ts';
import type { Metric } from '../physical/metrics.ts';
import { sameOptions } from '../physical/order.ts';
import { HashPartitioning, type Partitioning, type RangePartitioning, UnknownPartitioning, projectPartitioning } from '../physical/partitioning.ts';
import { type Emission, type ExecutionPlan, PlanProperties, type TaskContext, boundednessOf } from '../physical/plan.ts';
import { ProjectionMapping } from '../physical/projection.ts';
import { type ColumnStatistics, type Precision, type Statistics, UNKNOWN_COLUMN, exactly, inexact, inexactColumn, least, most, plus, roughly, times, unknownStatistics } from '../physical/statistics.ts';
import { ProjectionExec, asColumns } from './project.ts';
import { asyncPredicate } from './async.ts';

export type JoinOn = readonly (readonly [left: PhysicalExpr, right: PhysicalExpr])[];
export type Side = 'left' | 'right';
/** Where a column comes from. `none` is the column that says whether a mark join found a match. */
export interface ColumnIndex { readonly side: Side | 'none'; readonly index: number }
const other = (s: ColumnIndex['side']): ColumnIndex['side'] => (s === 'left' ? 'right' : s === 'right' ? 'left' : 'none');

/** A condition on pairs of rows. Its expression reads columns of `schema`, each taken from one of the inputs. */
export class JoinFilter {
  readonly expr: PhysicalExpr;
  readonly columns: readonly ColumnIndex[];
  readonly schema: Schema;
  readonly evaluateAsync: ReturnType<typeof asyncPredicate>;
  constructor(expr: PhysicalExpr, columns: readonly ColumnIndex[], schema: Schema) {
    this.expr = expr; this.columns = columns; this.schema = schema;
    this.evaluateAsync = asyncPredicate(expr, schema);
  }
  /** The same condition for a join with its inputs exchanged. */
  swap(): JoinFilter { return new JoinFilter(this.expr, this.columns.map((c) => ({ side: other(c.side), index: c.index })), this.schema); }
  evaluate(columns: readonly Vector[], n: number): Datum { return this.expr.evaluate(new RecordBatch(this.schema, columns, n)); }
}

const SWAPPED: Record<JoinType, JoinType> = { Inner: 'Inner', Full: 'Full', Left: 'Right', Right: 'Left', LeftSemi: 'RightSemi', RightSemi: 'LeftSemi', LeftAnti: 'RightAnti', RightAnti: 'LeftAnti', LeftMark: 'RightMark', RightMark: 'LeftMark' };
export const swapType = (t: JoinType): JoinType => SWAPPED[t];
export const isExistence = (t: JoinType): boolean => t.endsWith('Semi') || t.endsWith('Anti') || t.endsWith('Mark');
/** Whether rows of the left input wait for the end: only then it is known what they matched. */
export const emitsLeftAtEnd = (t: JoinType): boolean => t === 'Left' || t === 'LeftAnti' || t === 'LeftSemi' || t === 'LeftMark' || t === 'Full';
/** Whether the right input can be left alone when the left one has no rows. */
export const emptyLeftEndsJoin = (t: JoinType): boolean => t === 'Inner' || t === 'Left' || t === 'LeftSemi' || t === 'LeftAnti' || t === 'LeftMark' || t === 'RightSemi';
/** The same when the left input has rows, but none with a key that can match. */
export const noKeysEndJoin = (t: JoinType): boolean => t === 'Inner' || t === 'LeftSemi' || t === 'RightSemi';

function columnSetText(cs: Iterable<Column>): string { return `{${[...cs].map((c) => `Column { name: ${debugStr(c.name)}, index: ${c.index} }`).join(', ')}}`; }
/** Join keys may only use columns that their input has. */
export function checkJoin(left: Schema, right: Schema, on: JoinOn): void {
  const missing = (s: Schema, side: 0 | 1): Column[] => [...new Map(on.flatMap((p) => columnsOf(p[side])).filter((c) => s.fields[c.index]?.name !== c.name).map((c) => [c.key, c])).values()];
  const l = missing(left, 0), r = missing(right, 1);
  if (l.length + r.length > 0) throw planErr(`The left or right side of the join does not have all columns on "on": \nMissing on the left: ${columnSetText(l)}\nMissing on the right: ${columnSetText(r)}`);
}

export interface JoinShape { readonly schema: Schema; readonly columns: readonly ColumnIndex[] }
/** The output columns of a join and where each comes from. */
export function joinShape(left: Schema, right: Schema, type: JoinType): JoinShape {
  const l = left.fields.map((_, index): ColumnIndex => ({ side: 'left', index })), r = right.fields.map((_, index): ColumnIndex => ({ side: 'right', index }));
  const loose = (s: Schema): Field[] => s.fields.map((f) => f.withNullable(true)), mark = new Field('mark', D.Boolean, true), at: ColumnIndex = { side: 'none', index: 0 };
  const metadata = type.startsWith('Right') ? { ...left.metadata, ...right.metadata } : { ...right.metadata, ...left.metadata };
  const shape = (fields: readonly Field[], columns: readonly ColumnIndex[]): JoinShape => ({ schema: new Schema(fields, metadata), columns });
  switch (type) {
    case 'Inner': return shape([...left.fields, ...right.fields], [...l, ...r]);
    case 'Left': return shape([...left.fields, ...loose(right)], [...l, ...r]);
    case 'Right': return shape([...loose(left), ...right.fields], [...l, ...r]);
    case 'Full': return shape([...loose(left), ...loose(right)], [...l, ...r]);
    case 'LeftSemi': case 'LeftAnti': return shape(left.fields, l);
    case 'RightSemi': case 'RightAnti': return shape(right.fields, r);
    case 'LeftMark': return shape([...left.fields, mark], [...l, at]);
    case 'RightMark': return shape([...right.fields, mark], [...r, at]);
  }
}
/** The columns that remain after a projection. */
export const chosen = (columns: readonly ColumnIndex[], projection: readonly number[] | null): readonly ColumnIndex[] => (projection === null ? columns : projection.map((i) => columns[i]!));
export function checkProjection(s: Schema, projection: readonly number[] | null): void {
  const n = s.fields.length, max = projection === null || projection.length === 0 ? -1 : Math.max(...projection);
  if (max >= n) throw internalErr(`project index ${max} out of bounds, max field ${n}`);
}

/** Partitioning by columns of the right input, whose positions move by `n` in the output. */
function shifted(p: Partitioning, n: number): Partitioning {
  if (p.kind === 'hash') return new HashPartitioning(p.exprs.map((e) => reindex(e, (i) => i + n)), p.count);
  if (p.kind === 'range') return p.withExprs(p.ordering.map((k) => reindex(k.expr, (i) => i + n)))!;
  return p;
}
/** Partitioning of a join that reads all of the left input for each partition of the right one. */
export function broadcastPartitioning(left: ExecutionPlan, right: ExecutionPlan, type: JoinType): Partitioning {
  const p = right.partitioning;
  switch (type) {
    case 'Inner': case 'Right': return shifted(p, left.schema.fields.length);
    case 'RightSemi': case 'RightAnti': case 'RightMark': return p;
    default: return new UnknownPartitioning(p.count);
  }
}
/** Partitioning of a join that combines partitions of the same number. */
export function pairedPartitioning(left: ExecutionPlan, right: ExecutionPlan, type: JoinType): Partitioning {
  switch (type) {
    case 'Left': case 'LeftSemi': case 'LeftAnti': case 'LeftMark': return left.partitioning;
    case 'RightSemi': case 'RightAnti': case 'RightMark': return right.partitioning;
    case 'Inner': case 'Right': return shifted(right.partitioning, left.schema.fields.length);
    case 'Full': return new UnknownPartitioning(right.partitioning.count);
  }
}
/** When a join that reads the left input first can produce rows. */
export function broadcastEmission(left: ExecutionPlan, right: ExecutionPlan, type: JoinType): Emission {
  if (left.isUnbounded || type === 'LeftSemi') return 'final';
  const { emission } = right.properties;
  return emission === 'incremental' && emitsLeftAtEnd(type) ? 'both' : emission;
}
/** Whether two inputs are split at the same values, so that equal keys are in partitions of the same number. */
export function sameSplits(a: RangePartitioning, b: RangePartitioning): boolean {
  if (a.count === 1 && b.count === 1) return true;
  return a.splits.length === b.splits.length && a.ordering.length === b.ordering.length && a.ordering.every((k, i) => sameOptions(k, b.ordering[i]!)) && a.splits.every((p, i) => p.every((v, j) => scalarEq(v, b.splits[i]![j]!)));
}
export interface JoinOutput {
  readonly keeps: readonly [boolean, boolean];
  readonly probe: Side | null;
  readonly on: JoinOn;
  readonly partitioning: Partitioning;
  readonly emission: Emission;
  readonly projection?: readonly number[] | null;
}
export function joinOutput(left: ExecutionPlan, right: ExecutionPlan, type: JoinType, schema: Schema, o: JoinOutput): PlanProperties {
  let eq = joinProperties(left.equivalence, right.equivalence, type, schema, o.keeps, o.probe, o.on), { partitioning } = o;
  const { projection = null } = o;
  if (projection !== null) {
    const m = ProjectionMapping.ofIndices(projection, schema);
    partitioning = projectPartitioning(partitioning, m, eq);
    eq = eq.project(m, schema.project(projection));
  }
  return new PlanProperties(eq, partitioning, { emission: o.emission, boundedness: boundednessOf([left, right]) });
}

/** The order of a join's output, given which input's order it keeps. */
export function joinOrdering(left: Ordering | null, right: Ordering | null, type: JoinType, leftColumns: number, keeps: readonly boolean[], probe: Side | null): Ordering | null {
  if (keeps[0] === keeps[1]) return null;
  const moved = right !== null && !isExistence(type) ? right.map((k) => k.withExpr(reindex(k.expr, (i) => i + leftColumns))) : right;
  if (type !== 'Inner' || probe !== (keeps[0] ? 'left' : 'right')) return keeps[0] ? left : moved;
  return moved === null || left === null ? left ?? moved : keeps[0] ? extendOrdering(left, moved) : extendOrdering(moved, left);
}

// ---- exchanging inputs ----
export const swapOn = (on: JoinOn): JoinOn => on.map(([l, r]) => [r, l]);
/** Positions of the projected columns once the inputs are exchanged. */
export const swapProjection = (left: number, right: number, projection: readonly number[] | null, type: JoinType): readonly number[] | null => (projection === null || isExistence(type) ? projection : projection.map((i) => (i < left ? i + right : i - left)));
/** Puts the columns of a join with exchanged inputs back in their old order. */
export function restoreOrder(swapped: ExecutionPlan, left: Schema, right: Schema): ExecutionPlan {
  const n = right.fields.length;
  return new ProjectionExec([...left.fields.map((f, i) => ({ expr: new Column(f.name, n + i), name: f.name })), ...right.fields.map((f, i) => ({ expr: new Column(f.name, i), name: f.name }))], swapped);
}

// ---- moving projections below joins ----
export interface ProjectedInputs { readonly left: ExecutionPlan; readonly right: ExecutionPlan; readonly on: JoinOn; readonly filter: JoinFilter | null }
interface Kept { readonly column: Column; readonly name: string }
/** Splits a projection of plain columns into one for each input. Null if the join needs a column that is dropped, or columns are mixed. */
export function projectInputs(p: ProjectionExec, left: ExecutionPlan, right: ExecutionPlan, on: JoinOn, filter: JoinFilter | null, columns: readonly ColumnIndex[]): ProjectedInputs | null {
  const kept = asColumns(p);
  if (kept === null || kept.length >= columns.length) return null;
  const l: Kept[] = [], r: Kept[] = [];
  for (const { column, name } of kept) {
    const from = columns[column.index]!;
    if (from.side === 'none' || (from.side === 'left' && r.length > 0)) return null;
    (from.side === 'left' ? l : r).push({ column: new Column(column.name, from.index), name });
  }
  if (l.length === 0 || r.length === 0) return null;
  let moved = filter;
  if (filter !== null) {
    const to = filter.columns.map((c) => ({ side: c.side, index: (c.side === 'left' ? l : r).findIndex((k) => k.column.index === c.index) }));
    if (to.some((c) => c.index < 0)) return null;
    moved = new JoinFilter(filter.expr, to, filter.schema);
  }
  const key = (e: PhysicalExpr, from: readonly Kept[]): PhysicalExpr | null => {
    const at = (c: Column): number => from.findIndex((k) => k.column.equals(c));
    return columnsOf(e).some((c) => at(c) < 0) ? null : mapUp(e, (x) => { if (x.kind !== 'column') return x; const i = at(x); return new Column(from[i]!.name, i); });
  };
  const keys: [PhysicalExpr, PhysicalExpr][] = [];
  for (const [a, b] of on) { const x = key(a, l), y = key(b, r); if (x === null || y === null) return null; keys.push([x, y]); }
  const over = (ks: readonly Kept[], input: ExecutionPlan): ExecutionPlan => new ProjectionExec(ks.map((k) => ({ expr: k.column, name: k.name })), input);
  return { left: over(l, left), right: over(r, right), on: keys, filter: moved };
}

// ---- text ----
export const onText = (on: JoinOn): string => `[${on.map(([l, r]) => `(${l}, ${r})`).join(', ')}]`;
export const onTree = (on: JoinOn): string => on.map(([l, r]) => `(${l.sql()} = ${r.sql()})`).join(', ');
export const projectionList = (s: Schema, projection: readonly number[] | null): string => (projection === null ? '' : `, projection=[${projection.map((i) => `${s.fields[i]!.name}@${i}`).join(', ')}]`);
export const filterText = (f: JoinFilter | null): string => (f === null ? '' : `, filter=${f.expr}`);

// ---- estimates ----
const value = <T>(p: Precision<T>): T | null => (p === null ? null : p.value);
const isZero = (p: Precision<number>): boolean => p !== null && p.exact && p.value === 0;
const SAFE = Number.MAX_SAFE_INTEGER;
/** `a * b / c`, rounded down or up, also where the product is too large for a double. */
function ratio(a: number, b: number, c: number, up: boolean): number {
  const p = a * b;
  if (p <= SAFE) return up ? Math.ceil(p / c) : Math.floor(p / c);
  const n = BigInt(a) * BigInt(b), d = BigInt(c);
  return Number(up ? (n + d - 1n) / d : n / d);
}
/** Whether the ranges of two key columns have nothing in common; then the exactness of that. */
function disjoint(l: readonly ColumnStatistics[], r: readonly ColumnStatistics[]): Precision<number> {
  for (let i = 0; i < l.length; i++) {
    const a = l[i]!, b = r[i]!;
    for (const [lo, hi] of [[a.min, b.max], [b.min, a.max]] as const) if (lo !== null && hi !== null && (cmpScalar(lo.value, hi.value) ?? 0) > 0) return { value: 0, exact: lo.exact && hi.exact };
  }
  return null;
}
function rangeSize(c: ColumnStatistics): Precision<number> {
  if (c.min === null || c.max === null) return null;
  try { const n = Interval.of(c.min.value, c.max.value).cardinality(); return n === null ? null : { value: Number(n), exact: c.min.exact && c.max.exact }; } catch { return null; }
}
/** An upper limit for the number of distinct values. */
function maxDistinct(rows: Precision<number>, c: ColumnStatistics): Precision<number> {
  if (c.distinct !== null) return rows === null || c.distinct.value <= rows.value ? c.distinct : inexact(rows);
  const left: Precision<number> = rows === null ? null : { value: Math.max(0, rows.value - (value(c.nulls) ?? 0)), exact: rows.exact && c.nulls?.exact === true };
  const range = rangeSize(c);
  return range !== null && (left === null || range.value < left.value) ? range : left;
}
function innerRows(lr: Precision<number>, rr: Precision<number>, l: readonly ColumnStatistics[], r: readonly ColumnStatistics[]): number | null {
  if (disjoint(l, r) !== null || isZero(lr) || isZero(rr) || lr?.value === 0 || rr?.value === 0) return 0;
  let distinct: Precision<number> = null;
  for (let i = 0; i < l.length; i++) { const d = most(maxDistinct(lr, l[i]!), maxDistinct(rr, r[i]!)); if (d !== null) distinct = distinct === null ? d : most(distinct, d); }
  return lr === null || rr === null || distinct === null || distinct.value <= 0 ? null : ratio(lr.value, rr.value, distinct.value, false);
}
/** How many rows of the outer input have a match in the inner one. */
function semiRows(outerRows: Precision<number>, innerRowCount: Precision<number>, outer: readonly ColumnStatistics[], inner: readonly ColumnStatistics[], nullsMatch: boolean): number | null {
  if (outerRows === null) return null;
  if (outerRows.value === 0) return 0;
  if (innerRowCount === null) return null;
  if (innerRowCount.value === 0) return 0;
  const known = (c: ColumnStatistics): boolean => c.distinct !== null || (c.min !== null && c.max !== null);
  let share = 1, found = false;
  for (let i = 0; i < outer.length; i++) {
    const a = outer[i]!, b = inner[i]!;
    if (!known(a) || !known(b)) continue;
    const x = value(maxDistinct(outerRows, a)), y = value(maxDistinct(innerRowCount, b));
    if (x === null || y === null || x <= 0) continue;
    const nulls = nullsMatch ? 0 : value(a.nulls) ?? 0;
    share *= (Math.min(x, y) / x) * (1 - (nulls > outerRows.value ? 0 : nulls / outerRows.value));
    found = true;
  }
  return found ? Math.ceil(outerRows.value * share) : null;
}
function unmatchedRows(rows: Precision<number>, others: Precision<number>, mine: readonly ColumnStatistics[], theirs: readonly ColumnStatistics[], inner: number, nullsMatch: boolean): number | null {
  if (rows === null) return null;
  const nullsMatched = nullsMatch && mine.length === 1 && (value(theirs[0]!.nulls) ?? 0) > 0 ? value(mine[0]!.nulls) ?? 0 : 0;
  const matched = Math.min(Math.max(semiRows(rows, others, mine, theirs, nullsMatch) ?? inner, nullsMatched), inner);
  let nulls = 0;
  mine.forEach((c, i) => { if (!nullsMatch || isZero(theirs[i]!.nulls)) nulls = Math.max(nulls, value(c.nulls) ?? 0); });
  return Math.max(0, rows.value - matched, Math.min(nulls, rows.value));
}
const subset = (n: Precision<number>, rows: number, kept: number): Precision<number> => (n === null ? null : roughly(rows === 0 ? 0 : ratio(n.value, kept, rows, true)));
interface SideRows { readonly rows: number | null; readonly own: number; readonly padded: number | null; readonly preserved: boolean }
interface KeyNulls { readonly index: number; readonly opposite: Precision<number> }
/** Null counts after an inner or outer join: nulls of rows that are left, plus the rows filled up with nulls. */
function joinedNulls(columns: readonly ColumnStatistics[], side: SideRows, keys: readonly KeyNulls[], nullsMatch: boolean, nullMatches: Precision<number>): ColumnStatistics[] {
  return columns.map((c, i) => {
    const n = c.nulls, mine = keys.filter((k) => k.index === i);
    let own: Precision<number>;
    if (mine.some((k) => !nullsMatch || isZero(k.opposite))) own = side.preserved && !isZero(n) ? inexact(n) : exactly(0);
    else if (isZero(n)) own = n;
    else if (mine.length > 0) own = side.preserved ? inexact(most(nullMatches, n)) : nullMatches;
    else own = side.rows === null ? null : subset(n, side.rows, side.own);
    return { ...c, nulls: side.padded === null ? own : plus(own, roughly(side.padded)) };
  });
}
/** What can be said about the output of a join on equal keys. */
export function joinStatistics(l: Statistics, r: Statistics, on: JoinOn, nullsMatch: boolean, type: JoinType, schema: Schema): Statistics {
  const pairs = on.map(([a, b]) => (a.kind === 'column' && b.kind === 'column' ? { l: a.index, r: b.index } : null));
  const lk = pairs.map((p) => (p === null ? UNKNOWN_COLUMN : l.columns[p.l]!)), rk = pairs.map((p) => (p === null ? UNKNOWN_COLUMN : r.columns[p.r]!)), unknown = unknownStatistics(schema);
  if (type === 'LeftMark' || type === 'RightMark') {
    const s = type === 'LeftMark' ? l : r;
    return s.rows === null ? unknown : { rows: inexact(s.rows), bytes: null, columns: [...s.columns, UNKNOWN_COLUMN] };
  }
  if (isExistence(type)) {
    const left = type.startsWith('Left'), anti = type.endsWith('Anti'), [outer, inner, ok, ik] = left ? [l, r, lk, rk] : [r, l, rk, lk];
    if (outer.rows === null) return unknown;
    const n = outer.rows.value, semi = disjoint(ok, ik) !== null ? 0 : semiRows(outer.rows, inner.rows, ok, ik, nullsMatch);
    const rows = semi === null ? n : anti ? Math.max(0, n - semi) : semi, keys = new Set(pairs.map((p) => (p === null ? -1 : left ? p.l : p.r)));
    const columns = outer.columns.map((c0, i): ColumnStatistics => {
      const c = inexactColumn(c0);
      const nulls = keys.has(i) && !nullsMatch ? (anti ? least(c.nulls, roughly(rows)) : exactly(0)) : least(subset(c.nulls, n, rows), roughly(rows));
      return { ...c, nulls, distinct: least(c.distinct, roughly(Math.max(0, rows - (value(nulls) ?? 0)))), bytes: subset(c.bytes, n, rows), sum: null };
    });
    return { rows: roughly(rows), bytes: columns.every((c) => c.bytes !== null) ? roughly(columns.reduce((a, c) => a + c.bytes!.value, 0)) : null, columns };
  }
  const nullMatches = nullsMatch && on.length === 1 ? inexact(times(lk[0]!.nulls, rk[0]!.nulls)) : null, joined = innerRows(l.rows, r.rows, lk, rk);
  if (joined === null) return unknown;
  const inner = Math.max(joined, value(nullMatches) ?? 0), keepsLeft = type === 'Left' || type === 'Full', keepsRight = type === 'Right' || type === 'Full';
  const ul = keepsLeft ? unmatchedRows(l.rows, r.rows, lk, rk, inner, nullsMatch) : 0, ur = keepsRight ? unmatchedRows(r.rows, l.rows, rk, lk, inner, nullsMatch) : 0;
  if (ul === null || ur === null) return unknown;
  const plain = pairs.filter((p) => p !== null);
  const columns = [
    ...joinedNulls(l.columns, { rows: value(l.rows), own: inner + ul, padded: keepsRight ? ur : null, preserved: keepsLeft }, plain.map((p) => ({ index: p.l, opposite: r.columns[p.r]!.nulls })), nullsMatch, nullMatches),
    ...joinedNulls(r.columns, { rows: value(r.rows), own: inner + ur, padded: keepsLeft ? ul : null, preserved: keepsRight }, plain.map((p) => ({ index: p.r, opposite: l.columns[p.l]!.nulls })), nullsMatch, nullMatches),
  ];
  return { rows: roughly(inner + ul + ur), bytes: null, columns };
}

// ---- running ----
/** What joins with a build and a probe side record. */
export interface JoinMetrics {
  readonly joinTime: Metric; readonly buildTime: Metric;
  readonly buildBatches: Metric; readonly buildRows: Metric; readonly buildMemory: Metric;
  readonly inputBatches: Metric; readonly inputRows: Metric;
  readonly hitRate: Metric; readonly fanout: Metric;
}
export function joinMetrics(plan: ExecutionPlan, partition: number, ctx: TaskContext): JoinMetrics | null {
  if (!ctx.analyze) return null;
  const m = ctx.metrics(plan), rows = { category: 'rows' } as const;
  return {
    joinTime: m.time('join_time', partition), buildTime: m.time('build_time', partition),
    buildBatches: m.count('build_input_batches', partition, rows), buildRows: m.count('build_input_rows', partition, rows), buildMemory: m.peak('build_mem_used', partition),
    inputBatches: m.count('input_batches', partition, rows), inputRows: m.count('input_rows', partition, rows),
    hitRate: m.ratio('probe_hit_rate', partition, { level: 'summary' }), fanout: m.ratio('avg_fanout', partition, { level: 'summary' }),
  };
}
/** Puts together output rows: row `li[k]` of the left with `ri[k]` of the right; -1 stands for nulls. */
export function combine(schema: Schema, columns: readonly ColumnIndex[], left: RecordBatch, li: Int32Array | null, right: RecordBatch, ri: Int32Array | null, n: number, nulls: { readonly left?: boolean; readonly right?: boolean } = {}, mark: Vector | null = null): RecordBatch {
  return new RecordBatch(schema, columns.map((c, i) => {
    if (c.side === 'none') return mark!;
    const from = c.side === 'left' ? left : right, idx = c.side === 'left' ? li : ri, missing = (c.side === 'left' ? nulls.left : nulls.right) ?? false;
    if (missing && idx === null) return Vector.nulls(schema.fields[i]!.type, n);
    const v = from.columns[c.index]!;
    return idx === null ? v : v.take(idx, missing);
  }), n);
}
/** Positions of the pairs of rows for which the filter is true; null for all of them. */
export function passingPairs(f: JoinFilter, left: RecordBatch, li: Int32Array, right: RecordBatch, ri: Int32Array): Int32Array | null {
  return li.length === 0 ? null : passing(f.evaluate(f.columns.map((c) => (c.side === 'left' ? left.columns[c.index]!.take(li) : right.columns[c.index]!.take(ri))), li.length));
}
/** Keeps the pairs of rows for which the filter is true. */
export function filterPairs(f: JoinFilter, left: RecordBatch, li: Int32Array, right: RecordBatch, ri: Int32Array): Pairs {
  return keepPairs(li, ri, passingPairs(f, left, li, right, ri));
}
interface Pairs { readonly li: Int32Array; readonly ri: Int32Array }
function keepPairs(li: Int32Array, ri: Int32Array, rows: Int32Array | null): Pairs {
  return rows === null || rows.length === li.length ? { li, ri } : { li: pick(li, rows), ri: pick(ri, rows) };
}
/** Only suspend the caller when a filter needs an asynchronous function. */
export function matchPairs(f: JoinFilter, left: RecordBatch, li: Int32Array, right: RecordBatch, ri: Int32Array, ctx: TaskContext): Pairs | Promise<Pairs> {
  if (f.evaluateAsync === null || li.length === 0) { return filterPairs(f, left, li, right, ri); }
  const batch = combine(f.schema, f.columns, left, li, right, ri, li.length);
  return f.evaluateAsync(batch, ctx).then((d) => keepPairs(li, ri, passing(d)));
}
const NO_ROWS = new Int32Array(0);
/** Positions where a condition is true; null for all of them. */
export function passing(d: Datum): Int32Array | null { return d instanceof Scalar ? (d.value === true ? null : NO_ROWS) : maskToIndices(d); }
export function pick(a: Int32Array, at: Int32Array): Int32Array { const out = new Int32Array(at.length); for (let i = 0; i < at.length; i++) out[i] = a[at[i]!]!; return out; }
export function samePartitions(name: string, l: number, r: number): void {
  if (l !== r) throw internalErr(`Assertion failed: left_partitions == right_partitions (left: ${l}, right: ${r}): Invalid ${name}, partition count mismatch ${l}!=${r},consider using RepartitionExec`);
}
export function oneLeftPartition(name: string, l: number, mode = ''): void {
  if (l !== 1) throw internalErr(`Assertion failed: ${mode === '' ? 'self.left.output_partitioning().partition_count()' : 'left_partitions'} == 1 (left: ${l}, right: 1): Invalid ${name}, the output partition count of the left child must be 1${mode},consider using CoalescePartitionsExec or the EnforceDistribution rule`);
}
