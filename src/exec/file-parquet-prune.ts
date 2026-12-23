// Ported from Apache DataFusion's datasource-parquet/{row_group_filter,page_filter,bloom_filter,pruning,sort}.rs (Apache-2.0).
/* Which row groups and pages of a Parquet file may hold rows that pass a predicate. */
import { type DataType, DataType as D, type Schema, isBinary, isString, typeEquals, valueType } from '../arrow/datatype.ts';
import { cmpScalar } from '../arrow/scalar.ts';
import { type Scalar, Vector } from '../arrow/vector.ts';
import type { ColumnStatistics, PageStatistics, ParquetFile, RowGroup, RowRange } from '../datasource/parquet/index.ts';
import type { Ordering } from '../physical/equivalence.ts';
import { Binary, type Column, IsNull, Not, type PhysicalExpr, columnsOf, conjunctsOf } from '../physical/expr.ts';
import { PruningPredicate, type PruningStats } from '../physical/pruning.ts';
import { simplifyExpr } from '../physical/simplify.ts';
import { DataFusionError } from '../util/errors.ts';
import type { ParquetMetrics } from './file-parquet-metrics.ts';

/** What to read of a row group. */
export interface GroupAccess {
  readonly group: RowGroup;
  /** Null for all rows. */
  readonly ranges: readonly RowRange[] | null;
  /** Set when statistics show that every row passes the predicate. */
  readonly full: boolean;
}
const countOf = (rs: readonly RowRange[]): number => rs.reduce((n, [a, b]) => n + b - a, 0);
const rowsOf = ({ group, ranges }: GroupAccess): number => (ranges === null ? group.numRows : countOf(ranges));
function intersect(a: readonly RowRange[], b: readonly RowRange[]): RowRange[] {
  const out: RowRange[] = [];
  for (let i = 0, j = 0; i < a.length && j < b.length; ) {
    const start = Math.max(a[i]![0], b[j]![0]), end = Math.min(a[i]![1], b[j]![1]);
    if (start < end) out.push([start, end]);
    if (a[i]![1] < b[j]![1]) i++; else j++;
  }
  return out;
}
/** Ranges of rows for the pages that are kept. */
function rangesOf(keep: readonly boolean[], firstRows: readonly number[]): RowRange[] {
  const out: [number, number][] = [];
  keep.forEach((k, i) => { if (!k) return; const last = out.at(-1), start = firstRows[i]!, end = firstRows[i + 1]!; if (last !== undefined && last[1] === start) last[1] = end; else out.push([start, end]); });
  return out;
}

// ---- row groups ----
class GroupStats implements PruningStats {
  private readonly file: ParquetFile;
  private readonly groups: readonly RowGroup[];
  constructor(file: ParquetFile, groups: readonly RowGroup[]) { this.file = file; this.groups = groups; }
  get count(): number { return this.groups.length; }
  private values(name: string, type: DataType | null, f: (s: ColumnStatistics) => Scalar | number | null): Vector | null {
    const i = this.file.schema.indexOf(name), leaf = i < 0 ? -1 : this.file.leafOf(i);
    return leaf < 0 ? null : Vector.from(type ?? valueType(this.file.leafType(leaf)), this.groups.map((g) => { const v = f(g.statistics(leaf)); return typeof v === 'object' ? (v?.value ?? null) : v; }));
  }
  min(name: string): Vector | null { return this.values(name, null, (s) => s.min); }
  max(name: string): Vector | null { return this.values(name, null, (s) => s.max); }
  nullCounts(name: string): Vector | null { return this.values(name, D.UInt64, (s) => s.nullCount); }
  rowCounts(): Vector { return Vector.from(D.UInt64, this.groups.map((g) => g.numRows)); }
}
/** Whether each group may hold rows that pass, or null if that cannot be found out. */
function mayPass(p: PruningPredicate, s: PruningStats, m: ParquetMetrics | null): boolean[] | null {
  try { return p.prune(s); } catch (e) { if (!(e instanceof DataFusionError)) throw e; m?.evaluationErrors.add(1); return null; }
}
/** True only where every row passes `p`, when used for pruning: there the opposite is never true. */
function inverted(p: PruningPredicate, s: Schema, maxInList: number): PruningPredicate | null {
  if (!p.canProveFullMatch) return null;
  const nullable = new Map<string, Column>();
  for (const c of columnsOf(p.source)) if (s.fields[c.index]!.nullable) nullable.set(c.key, c);
  const all = [...nullable.values()].sort((a, b) => a.index - b.index).reduce<PhysicalExpr>((e, c) => new Binary(e, 'OR', new IsNull(c)), new Not(p.source));
  try { return new PruningPredicate(simplifyExpr(all, s), s, maxInList); } catch (e) { if (!(e instanceof DataFusionError)) throw e; return null; }
}
/** Leaves out the row groups whose statistics rule them out, and finds those where all rows pass. */
export function pruneByStatistics(file: ParquetFile, groups: readonly RowGroup[], p: PruningPredicate | null, maxInList: number, m: ParquetMetrics): GroupAccess[] {
  const whole = (group: RowGroup, full = false): GroupAccess => ({ group, ranges: null, full });
  if (p === null) { m.groups.addPruned(0, groups.length); return groups.map((g) => whole(g)); }
  const stop = m.statisticsTime.time();
  try {
    const keep = mayPass(p, new GroupStats(file, groups), m);
    if (keep === null) return groups.map((g) => whole(g));
    const left = groups.filter((_, i) => keep[i]), opposite = left.length === 0 ? null : inverted(p, file.schema, maxInList), some = opposite === null ? null : mayPass(opposite, new GroupStats(file, left), null);
    m.groups.addPruned(groups.length - left.length, left.length, some?.filter((x) => !x).length ?? 0);
    return left.map((g, i) => whole(g, some !== null && !some[i]));
  } finally { stop(); }
}
/** Finds row groups that a dynamic filter rules out by now. */
export function ruledOut(file: ParquetFile, groups: readonly RowGroup[], predicate: PhysicalExpr, maxInList: number, m: ParquetMetrics): boolean[] {
  const p = PruningPredicate.build(predicate, file.schema, m.creationErrors, maxInList);
  return (p === null ? null : mayPass(p, new GroupStats(file, groups), m))?.map((k) => !k) ?? groups.map(() => false);
}
/** With enough rows in row groups where all pass, the others are not needed to fill the limit. */
export function pruneByLimit(all: readonly GroupAccess[], limit: number, m: ParquetMetrics): readonly GroupAccess[] {
  const enough: GroupAccess[] = [];
  let rows = 0;
  for (const g of all) if (g.full && rows < limit) { enough.push(g); rows += rowsOf(g); }
  if (rows < limit) return all;
  m.limited.addPruned(all.length - enough.length, 0);
  return enough;
}
/** Leaves out row groups whose bloom filters show that they do not hold the constants a column must equal. */
export async function pruneByBloomFilters(file: ParquetFile, all: readonly GroupAccess[], p: PruningPredicate, m: ParquetMetrics): Promise<readonly GroupAccess[]> {
  const leaves = new Map(p.literalColumns.map((name) => { const i = file.schema.indexOf(name); return [name, i < 0 ? -1 : file.leafOf(i)] as const; })), out: GroupAccess[] = [];
  const stop = m.bloomTime.time();
  try {
    for (const g of all) {
      const { index } = g.group, absent = new Map<readonly Scalar[], boolean | null>();
      let any = false;
      if (!g.full) for (const { column, values } of p.guarantees) {
        const leaf = leaves.get(column) ?? -1;
        if (leaf < 0 || !file.hasBloomFilter(index, leaf)) continue;
        any = true;
        try { absent.set(values, (await mayHold(file, index, leaf, values)) ? null : false); } catch (e) { if (!(e instanceof DataFusionError)) throw e; m.evaluationErrors.add(1); }
      }
      const keep = !any || (mayPass(p, { count: 1, min: () => null, max: () => null, nullCounts: () => null, rowCounts: () => null, contained: (_, v) => [absent.get(v) ?? null] }, m)?.[0] ?? true);
      if (any) m.blooms.addPruned(keep ? 0 : 1, keep ? 1 : 0);
      if (keep) out.push(g);
    }
    return out;
  } finally { stop(); }
}
async function mayHold(file: ParquetFile, group: number, leaf: number, values: readonly Scalar[]): Promise<boolean> {
  const type = valueType(file.leafType(leaf)), like = (t: DataType): boolean => typeEquals(t, type) || (isString(t) && isString(type)) || (isBinary(t) && isBinary(type));
  for (const v of values) if (v.isNull || !like(valueType(v.type)) || (await file.mightContain(group, leaf, v.value))) return true;
  return false;
}
/** Sorts row groups so that those with the first rows of an order come first, as far as their minimums tell. */
export function sortByStatistics(file: ParquetFile, all: readonly GroupAccess[], keys: Ordering): readonly GroupAccess[] {
  const back = keys[0]!.descending, by: { readonly min: readonly (Scalar | null)[]; readonly descending: boolean; readonly nullsFirst: boolean }[] = [];
  for (const { expr, descending, nullsFirst } of keys) {
    const i = expr.kind === 'column' ? file.schema.indexOf(expr.name) : -1;
    if (i < 0) break;
    const leaf = file.leafOf(i);
    by.push({ min: all.map(({ group }) => (leaf < 0 ? null : group.statistics(leaf).min)), descending: descending !== back, nullsFirst: nullsFirst !== back });
  }
  if (by.length === 0 || all.length < 2) return all;
  const order = all.map((_, i) => i).sort((a, b) => {
    for (const { min, descending, nullsFirst } of by) {
      const x = min[a]!, y = min[b]!, c = x === null || y === null ? (x === y ? 0 : (x === null) === nullsFirst ? -1 : 1) : (cmpScalar(x, y) ?? 0) * (descending ? -1 : 1);
      if (c !== 0) return c;
    }
    return a - b;
  });
  return order.map((i) => all[i]!);
}

// ---- pages ----
class PageStats implements PruningStats {
  private readonly pages: PageStatistics;
  constructor(pages: PageStatistics) { this.pages = pages; }
  get count(): number { return this.pages.firstRows.length - 1; }
  min(): Vector { return this.pages.min; }
  max(): Vector { return this.pages.max; }
  nullCounts(): Vector { return Vector.from(D.UInt64, this.pages.nullCounts); }
  rowCounts(): Vector { const { firstRows: f } = this.pages; return Vector.from(D.UInt64, Array.from({ length: this.count }, (_, i) => f[i + 1]! - f[i]!)); }
}
/** The parts of a predicate that each read a single column, whose pages can be tested one by one. */
export class PagePredicate {
  private readonly parts: readonly PruningPredicate[];
  /** Whether these parts are the whole predicate. */
  private readonly complete: boolean;
  private readonly maxInList: number;
  constructor(predicate: PhysicalExpr, s: Schema, maxInList: number) {
    const all = conjunctsOf(predicate).map((c) => { const p = PruningPredicate.build(c, s, null, maxInList); return p === null || p.singleColumn === null ? null : p; });
    this.parts = all.filter((p) => p !== null); this.complete = this.parts.length === all.length; this.maxInList = maxInList;
  }
  get isEmpty(): boolean { return this.parts.length === 0; }
  private static leafOf(file: ParquetFile, p: PruningPredicate): number { const i = file.schema.indexOf(p.singleColumn!.name); return i < 0 ? -1 : file.leafOf(i); }
  /** Whether the file has statistics of pages that could rule out something. */
  helps(file: ParquetFile, all: readonly GroupAccess[]): boolean {
    return this.parts.some((p) => { const leaf = PagePredicate.leafOf(file, p); return leaf >= 0 && all.some(({ group: { meta } }) => meta.columns[leaf]!.columnIndexOffset !== null && meta.columns[leaf]!.offsetIndexOffset !== null); });
  }
  private async test(file: ParquetFile, group: RowGroup, p: PruningPredicate, m: ParquetMetrics): Promise<{ readonly keep: readonly boolean[]; readonly firstRows: readonly number[] } | null> {
    const leaf = PagePredicate.leafOf(file, p), pages = leaf < 0 ? null : await file.pageStatistics(group.index, leaf);
    if (pages === null) return null;
    const keep = mayPass(p, new PageStats(pages), m);
    return keep === null ? null : { keep, firstRows: pages.firstRows };
  }
  async prune(file: ParquetFile, all: readonly GroupAccess[], limit: number | null, m: ParquetMetrics): Promise<readonly GroupAccess[]> {
    if (!file.rowGroups.some((g) => g.meta.columns.some((c) => c.columnIndexOffset !== null && c.offsetIndexOffset !== null))) return all;
    const stop = m.pageTime.time();
    try {
      const opposite = limit !== null && this.complete ? this.parts.map((p) => inverted(p, file.schema, this.maxInList)) : [null], invertible = opposite.every((p) => p !== null && p.singleColumn !== null), out: GroupAccess[] = [], passing: (readonly RowRange[] | null)[] = [];
      let sure = 0, skipped = 0;
      for (const g of all) {
        const { group } = g, pages = (await file.pageStarts(group.index, 0)).length;
        if (g.full) { skipped += pages; sure += rowsOf(g); out.push(g); passing.push(null); continue; }
        const kept = await this.pruneGroup(file, group, pages, m);
        if (kept !== null && kept.length === 0) continue;
        const now: GroupAccess = kept === null ? g : { ...g, ranges: g.ranges === null ? kept : intersect(g.ranges, kept) }, pass = invertible && sure < limit! ? await this.passing(file, group, opposite as readonly PruningPredicate[], m) : null;
        if (pass !== null) sure += countOf(now.ranges === null ? pass : intersect(now.ranges, pass));
        out.push(now);
        passing.push(pass);
      }
      m.pagesOfFullGroups(skipped);
      return limit === null || !invertible ? out : enough(out, passing, limit, m);
    } finally { stop(); }
  }
  /** Ranges of the rows in pages that may matter. Null if no page index told anything. */
  private async pruneGroup(file: ParquetFile, group: RowGroup, pages: number, m: ParquetMetrics): Promise<readonly RowRange[] | null> {
    const matched = new Set(Array.from({ length: pages }, (_, i) => i));
    let ranges: readonly RowRange[] | null = null;
    for (const p of this.parts) {
      const r = await this.test(file, group, p, m);
      if (r === null) continue;
      for (const i of matched) if (!r.keep[i]) matched.delete(i);
      const own = rangesOf(r.keep, r.firstRows);
      ranges = ranges === null ? own : intersect(ranges, own);
      if (ranges.length === 0) break;
    }
    const rows = ranges === null ? group.numRows : countOf(ranges);
    m.pageRows.addPruned(group.numRows - rows, rows);
    m.pages.addPruned(pages - matched.size, matched.size);
    return ranges;
  }
  /** Ranges of rows that all pass, or null if some column has no statistics of pages. */
  private async passing(file: ParquetFile, group: RowGroup, opposite: readonly PruningPredicate[], m: ParquetMetrics): Promise<readonly RowRange[] | null> {
    let ranges: readonly RowRange[] | null = null;
    for (const p of opposite) {
      const r = await this.test(file, group, p, m);
      if (r === null) return null;
      const own = rangesOf(r.keep.map((k) => !k), r.firstRows);
      ranges = ranges === null ? own : intersect(ranges, own);
      if (ranges.length === 0) break;
    }
    return ranges;
  }
}
/** Only rows that surely pass, if there are enough of them for the limit. */
function enough(all: readonly GroupAccess[], passing: readonly (readonly RowRange[] | null)[], limit: number, m: ParquetMetrics): readonly GroupAccess[] {
  const total = all.reduce((n, g) => n + rowsOf(g), 0), out: GroupAccess[] = [];
  let rows = 0;
  for (const [i, g] of all.entries()) {
    const pass = passing[i]!, now = g.full ? g : pass === null ? null : { ...g, ranges: g.ranges === null ? pass : intersect(g.ranges, pass) }, n = now === null ? 0 : rowsOf(now);
    if (n === 0) continue;
    out.push(now!);
    rows += n;
    if (rows >= limit) break;
  }
  if (rows < limit) return all;
  if (limit === 0) out.length = rows = 0;
  m.rowsBeyondLimit(total - rows);
  m.limited.addPruned(all.length - out.length, 0);
  return out;
}
