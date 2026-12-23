// Ported from Apache DataFusion's datasource/{mod,file_groups,statistics,display}.rs (Apache-2.0).
/* The files of a scan: which partition reads which bytes of which file, and in what order they come. */
import { cmpStr } from '../arrow/compare.ts';
import { type Schema, typeEquals } from '../arrow/datatype.ts';
import { cmpScalar } from '../arrow/scalar.ts';
import { Scalar } from '../arrow/vector.ts';
import { type Ordering } from '../physical/equivalence.ts';
import { scalarKey } from '../physical/expr.ts';
import type { SortOptions } from '../physical/order.ts';
import { type SplitPoint, compareKeys } from '../physical/partitioning.ts';
import { ASC } from '../physical/order.ts';
import { type ColumnStatistics, type Statistics, exactly, inexactStatistics, isKnownEmpty, mergeStatistics, primitiveWidth, times } from '../physical/statistics.ts';

/** Bytes from `start` up to but not including `end`. A reader rounds them to whole rows. */
export interface FileRange { readonly start: number; readonly end: number }
export interface FileParts {
  /** The absolute path in its store, without the leading slash. */
  readonly path: string;
  readonly size: number;
  /** When it was last changed, in milliseconds. */
  readonly modified?: number;
  /** Values of the table's partition columns. */
  readonly partition?: readonly Scalar[];
  readonly range?: FileRange | null;
  /** About the file's columns and then the partition columns. */
  readonly statistics?: Statistics | null;
  /** How the rows of this file are sorted. */
  readonly ordering?: Ordering | null;
}
/** A file, or a range of its bytes. */
export class PartitionedFile {
  readonly path: string;
  readonly size: number;
  readonly modified: number;
  readonly partition: readonly Scalar[];
  readonly range: FileRange | null;
  readonly statistics: Statistics | null;
  readonly ordering: Ordering | null;
  constructor({ path, size, modified = 0, partition = [], range = null, statistics = null, ordering = null }: FileParts) {
    this.path = path; this.size = size; this.modified = modified; this.partition = partition; this.range = range; this.statistics = statistics; this.ordering = ordering;
  }
  with(o: Partial<FileParts>): PartitionedFile { return new PartitionedFile({ ...this, ...o }); }
  get start(): number { return this.range?.start ?? 0; }
  get end(): number { return this.range?.end ?? this.size; }
  get bytes(): number { return this.end - this.start; }
  /** With statistics of the file's own columns, to which those of the partition columns are added. */
  withStatistics(s: Statistics): PartitionedFile {
    const known = this.partition.map((v): ColumnStatistics => {
      const width = primitiveWidth(v.type), bound = v.isNull ? null : exactly(v);
      return { nulls: v.isNull ? s.rows : exactly(0), min: bound, max: bound, distinct: exactly(v.isNull ? 0 : 1), sum: null, bytes: width === null ? null : times(s.rows, exactly(width)) };
    });
    return this.with({ statistics: known.length === 0 ? s : { ...s, columns: [...s.columns, ...known] } });
  }
  get hasColumnStatistics(): boolean { return this.statistics?.columns.some((c) => c.nulls !== null || c.min !== null || c.max !== null || c.sum !== null || c.distinct !== null) ?? false; }
  get isKnownEmpty(): boolean { return this.statistics !== null && isKnownEmpty(this.statistics); }
  toString(): string { return this.range === null ? this.path : `${this.path}:${this.range.start}..${this.range.end}`; }
}

/** The files one partition reads, one after the other. */
export class FileGroup {
  readonly files: readonly PartitionedFile[];
  readonly statistics: Statistics | null;
  constructor(files: readonly PartitionedFile[], statistics: Statistics | null = null) { this.files = files; this.statistics = statistics; }
}
const SHOWN = 5;
const listed = <T>(all: readonly T[], full: boolean, f: (x: T) => string): string => (full || all.length <= SHOWN ? all.map(f).join(', ') : `${all.slice(0, SHOWN).map(f).join(', ')}, ...`);
export const groupText = (g: FileGroup, full: boolean): string => `[${listed(g.files, full, String)}]`;
export const groupsText = (gs: readonly FileGroup[], full: boolean): string => `{${gs.length} group${gs.length === 1 ? '' : 's'}: [${listed(gs, full, (g) => groupText(g, full))}]}`;

/** Splits files into groups of about the same number of files, sorted by path. */
export function splitFiles(files: readonly PartitionedFile[], n: number): FileGroup[] {
  const all = files.slice().sort((a, b) => cmpStr(a.path, b.path)), size = Math.ceil(all.length / n), out: FileGroup[] = [];
  for (let i = 0; i < all.length; i += size) out.push(new FileGroup(all.slice(i, i + size)));
  return out;
}
/** Groups files so that equal partition values stay together; also gives the values at which each group but the first starts. */
export function splitByPartition(files: readonly PartitionedFile[], n: number): { readonly groups: FileGroup[]; readonly splits: SplitPoint[] } {
  const by = new Map<string, PartitionedFile[]>();
  for (const f of files) { const k = f.partition.map(scalarKey).join('|'), g = by.get(k); if (g === undefined) by.set(k, [f]); else g.push(f); }
  const options = (files[0]?.partition ?? []).map(() => ASC), sorted = [...by.values()].sort((a, b) => compareKeys(a[0]!.partition, b[0]!.partition, options));
  const count = Math.min(sorted.length, n), groups: FileGroup[] = [], splits: SplitPoint[] = [];
  for (let i = 0; i < count; i++) {
    const mine = sorted.slice(Math.floor((i * sorted.length) / count), Math.floor(((i + 1) * sorted.length) / count));
    if (i > 0) splits.push(mine[0]![0]!.partition);
    groups.push(new FileGroup(mine.flat()));
  }
  return { groups, splits };
}

// ---- more partitions ----
/** Cuts files into byte ranges for `target` partitions, or null if there are too few bytes or no way to do it. */
export function repartitionGroups(gs: readonly FileGroup[], target: number, minSize: number, keepOrder: boolean): FileGroup[] | null {
  if (gs.length === 0) return null;
  return keepOrder ? splitLargest(gs, target, minSize) : splitEvenly(gs, target, minSize);
}
function splitEvenly(gs: readonly FileGroup[], target: number, minSize: number): FileGroup[] | null {
  const files = gs.flatMap((g) => g.files), total = files.reduce((n, f) => n + f.bytes, 0);
  if (total < minSize || total === 0) return null;
  const goal = Math.ceil(total / target), out: PartitionedFile[][] = [];
  let filled = goal;
  for (const f of files) {
    for (let start = f.start; start < f.end;) {
      if (filled >= goal) { out.push([]); filled = 0; }
      const end = Math.min(start + goal - filled, f.end);
      out.at(-1)!.push(f.with({ range: { start, end } }));
      filled += end - start;
      start = end;
    }
  }
  return out.map((x) => new FileGroup(x));
}
interface Cut { readonly at: number; readonly bytes: number; readonly into: number[] }
/** Shares the new groups among the files that are alone in theirs, always giving the next one to where ranges are longest. */
function splitLargest(gs: readonly FileGroup[], target: number, minSize: number): FileGroup[] | null {
  if (gs.length >= target) return null;
  if (gs.length === 1 && gs[0]!.files.length === 1) return splitEvenly(gs, target, minSize);
  const heap = new MaxHeap<Cut>(gs.flatMap((g, i) => (g.files.length === 1 ? [{ at: i, bytes: g.files[0]!.bytes, into: [i] }] : [])), (c) => Math.floor(c.bytes / c.into.length));
  if (heap.size === 0) return null;
  const out = Array.from({ length: target }, (_, i) => gs[i]?.files ?? []);
  out.forEach((files, i) => { if (files.length > 0) return; const c = heap.pop()!; c.into.push(i); heap.push(c); });
  for (let c = heap.pop(); c !== undefined; c = heap.pop()) {
    const f = gs[c.at]!.files[0]!, size = Math.floor(c.bytes / c.into.length);
    c.into.forEach((g, i, all) => { const start = f.start + i * size; out[g] = [f.with({ range: { start, end: i === all.length - 1 ? f.end : start + size } })]; });
  }
  return out.map((x) => new FileGroup(x));
}
/** A binary heap that takes equal entries out in the same order as Rust's, which plans depend on. */
class MaxHeap<T> {
  private readonly items: T[];
  private readonly rank: (x: T) => number;
  constructor(items: T[], rank: (x: T) => number) {
    this.items = items; this.rank = rank;
    for (let i = (items.length >> 1) - 1; i >= 0; i--) this.down(i);
  }
  get size(): number { return this.items.length; }
  private larger(i: number): number { return i + 1 < this.items.length && this.rank(this.items[i]!) <= this.rank(this.items[i + 1]!) ? i + 1 : i; }
  private down(i: number): void {
    const { items: a } = this, x = a[i]!;
    for (let c = 2 * i + 1; c < a.length; c = 2 * i + 1) {
      c = this.larger(c);
      if (this.rank(x) >= this.rank(a[c]!)) break;
      a[i] = a[c]!; i = c;
    }
    a[i] = x;
  }
  private up(i: number, x: T): void {
    const { items: a } = this;
    for (let p = (i - 1) >> 1; i > 0 && this.rank(x) > this.rank(a[p]!); p = (i - 1) >> 1) { a[i] = a[p]!; i = p; }
    a[i] = x;
  }
  push(x: T): void { this.items.push(x); this.up(this.items.length - 1, x); }
  pop(): T | undefined {
    const { items: a } = this, last = a.pop();
    if (last === undefined || a.length === 0) return last;
    const top = a[0]!;
    let i = 0;
    for (let c = 1; c < a.length; c = 2 * i + 1) { c = this.larger(c); a[i] = a[c]!; i = c; }
    this.up(i, last);
    return top;
  }
}

// ---- order of files by their statistics ----
/** The least and greatest sort keys of files, in the order given by `keys`. */
class KeyBounds {
  readonly first: readonly SplitPoint[];
  readonly last: readonly SplitPoint[];
  private readonly options: readonly SortOptions[];
  private constructor(first: readonly SplitPoint[], last: readonly SplitPoint[], options: readonly SortOptions[]) { this.first = first; this.last = last; this.options = options; }
  /** Null when some bound is not known. `indices` maps columns of `s` to those the statistics are about. */
  static of(keys: Ordering, s: Schema, indices: readonly number[] | null, files: readonly PartitionedFile[]): KeyBounds | null {
    const first: Scalar[][] = files.map(() => []), last: Scalar[][] = files.map(() => []);
    for (const k of keys) {
      const c = k.expr;
      if (c.kind !== 'column') return null;
      const field = s.fields[c.index], at = indices === null ? c.index : indices[c.index];
      if (field === undefined || at === undefined) return null;
      for (let i = 0; i < files.length; i++) {
        const st = files[i]!.statistics, col = st?.columns[at];
        if (!st || col === undefined) return null;
        const known = col.nulls?.exact === true, allNull = known && st.rows?.exact === true && st.rows.value > 0 && st.rows.value === col.nulls!.value;
        const nulls = known ? col.nulls!.value > 0 : field.nullable, none = Scalar.null(field.type);
        const low = k.descending ? col.max : col.min, high = k.descending ? col.min : col.max;
        const f = allNull || (nulls && k.nullsFirst) ? none : low?.value, l = allNull || (nulls && !k.nullsFirst) ? none : high?.value;
        if (f === undefined || l === undefined || (f !== none && f.isNull) || (l !== none && l.isNull)) return null;
        // With expressions in the projection, these can be the statistics of another column.
        if ([f, l].some((x) => (x === none ? !field.nullable : !typeEquals(x.type, field.type)))) return null;
        first[i]!.push(f); last[i]!.push(l);
      }
    }
    return new KeyBounds(first, last, keys);
  }
  /** Positions of the files, by where they start. */
  sorted(): number[] { return this.first.map((_, i) => i).sort((a, b) => compareKeys(this.first[a]!, this.first[b]!, this.options)); }
  /** Whether file `b` starts after file `a` has ended. */
  follows(b: number, a: number): boolean { return compareKeys(this.first[b]!, this.last[a]!, this.options) > 0; }
  /** Whether each file starts where the one before ends, or later. */
  get inOrder(): boolean { return this.first.every((f, i) => i === 0 || compareKeys(this.last[i - 1]!, f, this.options) <= 0); }
}
const withRows = (files: readonly PartitionedFile[]): PartitionedFile[] => files.filter((f) => !f.isKnownEmpty);
/** Whether reading the files of each group one after the other gives rows in this order. */
export function ordersGroups(gs: readonly FileGroup[], keys: Ordering, s: Schema, indices: readonly number[] | null): boolean {
  return gs.every((g) => { const files = withRows(g.files); return files.length <= 1 || KeyBounds.of(keys, s, indices, files)?.inOrder === true; });
}
/** Sorts the files within each group by where they start. `disjoint`: afterwards no two files of a group overlap. */
export function sortWithinGroups(gs: readonly FileGroup[], keys: Ordering, s: Schema, indices: readonly number[] | null): { readonly groups: FileGroup[]; readonly changed: boolean; readonly disjoint: boolean } {
  let changed = false, disjoint = true;
  const groups = gs.map((g) => {
    const files = withRows(g.files);
    if (files.length <= 1) return g;
    const b = KeyBounds.of(keys, s, indices, files);
    if (b === null) { disjoint = false; return g; }
    const order = b.sorted(), sorted = order.map((i) => files[i]!);
    if (KeyBounds.of(keys, s, indices, sorted)?.inOrder !== true) disjoint = false;
    if (order.every((x, i) => x === i)) return g;
    changed = true;
    return new FileGroup([...sorted, ...g.files.filter((f) => f.isKnownEmpty)]);
  });
  return { groups, changed, disjoint };
}
/** Whether a sort column may hold nulls in any file. */
export function mayHoldNulls(gs: readonly FileGroup[], keys: Ordering, indices: readonly number[] | null): boolean {
  const at: number[] = [];
  for (const { expr } of keys) { if (expr.kind !== 'column') return true; at.push(indices === null ? expr.index : indices[expr.index]!); }
  return gs.some((g) => g.files.some((f) => f.statistics === null || (!f.isKnownEmpty && at.some((i) => { const n = f.statistics!.columns[i]?.nulls ?? null; return n === null || !n.exact || n.value !== 0; }))));
}
/**
 * Regroups files into chains in which each file starts after the one before has ended. With a target they are spread over
 * that many groups, otherwise into as few as possible. Null when statistics are missing.
 */
export function groupByOrder(s: Schema, gs: readonly FileGroup[], keys: Ordering, target: number | null): FileGroup[] | null {
  const all = gs.flatMap((g) => g.files), files = withRows(all);
  if (all.length === 0) return [];
  if (files.length === 0) return gs.slice();
  const b = KeyBounds.of(keys, s, null, files);
  if (b === null) return null;
  const chains: number[][] = Array.from({ length: target ?? 0 }, () => []), fits = (i: number) => (c: number[]): boolean => c.length === 0 || b.follows(i, c.at(-1)!);
  for (const i of b.sorted()) {
    const open = target === null ? chains.find(fits(i)) : shortest(chains.filter(fits(i)));
    if (open === undefined) chains.push([i]); else open.push(i);
  }
  const out = chains.filter((c) => c.length > 0).map((c) => c.map((i) => files[i]!));
  for (const f of all) if (f.isKnownEmpty) shortest(out)!.push(f);
  return out.map((x) => new FileGroup(x));
}
const shortest = <T>(all: readonly T[][]): T[] | undefined => (all.length === 0 ? undefined : all.reduce((a, b) => (b.length < a.length ? b : a)));

/** Sorts files by their least values of the first sort columns, those without statistics last. */
export function sortByStart(files: readonly PartitionedFile[], keys: Ordering, reversed: boolean, s: Schema): PartitionedFile[] {
  const by: { readonly at: number; readonly down: boolean }[] = [];
  for (const { expr, descending } of keys) {
    const at = expr.kind === 'column' ? s.indexOf(expr.name) : -1;
    if (at < 0) break;
    by.push({ at, down: reversed !== (descending !== keys[0]!.descending) });
  }
  return files.slice().sort((a, b) => {
    for (const { at, down } of by) {
      const x = a.statistics?.columns[at]?.min?.value, y = b.statistics?.columns[at]?.min?.value;
      const c = x === undefined || y === undefined ? Number(x === undefined) - Number(y === undefined) : (cmpScalar(x, y) ?? 0) * (down ? -1 : 1);
      if (c !== 0) return c;
    }
    return 0;
  });
}

/** Adds up the statistics of files per group and in total. */
export function groupStatistics(gs: readonly FileGroup[], s: Schema, collect: boolean, inexact: boolean): { readonly groups: FileGroup[]; readonly total: Statistics } {
  const groups = collect ? gs.map((g) => new FileGroup(g.files, mergeStatistics(g.files.flatMap((f) => (f.statistics === null ? [] : [f.statistics])), s))) : gs.slice();
  const total = mergeStatistics(groups.flatMap((g) => (g.statistics === null ? [] : [g.statistics])), s);
  return { groups, total: inexact ? inexactStatistics(total) : total };
}
