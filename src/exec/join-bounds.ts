// Ported from Apache DataFusion's physical-plan/joins/hash_join/shared_bounds.rs (Apache-2.0).
/* The filter that a hash join gives to its right input once it knows the keys of the left one. */
import { cmpRaw } from '../arrow/compare.ts';
import { DataType as D, Field, valueType } from '../arrow/datatype.ts';
import type { StructType } from '../arrow/datatype.ts';
import { cmpScalar } from '../arrow/scalar.ts';
import { batchSize } from '../arrow/size.ts';
import { type Raw, Scalar, Vector, concat } from '../arrow/vector.ts';
import { coreFunctions } from '../functions/core.ts';
import { Binary, Case, FALSE, HashLookup, InList, IsNull, KeyRoute, type KeySet, Literal, type PhysicalExpr, ScalarCall, conjoin, disjoin } from '../physical/expr.ts';
import { KeyRangeBitmap, type KeyRangePart } from '../physical/key-range.ts';
import type { TaskContext } from '../physical/plan.ts';
import type { HashJoinExec } from './join-hash.ts';
import type { BuildMemory } from './join-memory.ts';
import { JoinTable } from './join-table.ts';
import { keyRouter } from './partition.ts';

export interface KeyRange { readonly min: Scalar; readonly max: Scalar }
/** What is known about the keys in one partition of the left input. */
export interface KeySummary {
  /** Smallest and largest value of each key column; none if there are no rows. */
  readonly ranges: readonly KeyRange[];
  /** Null if the keys are on another thread and it takes too long to bring them here. */
  readonly table: JoinTable | null;
  /** The keys themselves, if there are only a few, and the memory that they are in, which can have more. */
  readonly list: Vector | null;
  readonly listBytes: number;
  readonly bitmap: KeyRangeBitmap | null;
  /** Whether the original would look up keys by position, which it cannot do for several partitions at once. */
  readonly byPosition: boolean;
  readonly hasNull: boolean;
}
export function keyRange(column: Vector): KeyRange {
  const v = column.plain(), type = valueType(column.type), n = v.length, valid = v.validBytes();
  let min: Raw = null, max: Raw = null;
  if (n > 0 && valid === null && v.data instanceof Float64Array) {
    let low = Infinity, high = -Infinity, sum = 0;
    for (const x of v.data) { if (x < low) low = x; if (x > high) high = x; sum += x; }
    // Zeros have a sign, and NaN an order, that this does not see.
    if (sum === sum && low !== 0 && high !== 0 && low <= high) return { min: new Scalar(type, low), max: new Scalar(type, high) };
  }
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    const x = v.get(i);
    if (min === null || max === null) { min = max = x; continue; }
    if (typeof x === 'number' && typeof min === 'number' && typeof max === 'number' && x >= min && x <= max) continue;
    if (cmpRaw(v.type, x, min) < 0) min = x; else if (cmpRaw(v.type, x, max) > 0) max = x;
  }
  return { min: new Scalar(type, min), max: new Scalar(type, max) };
}
const asStruct = (keys: readonly Vector[], n: number): Vector => (keys.length === 1 ? keys[0]! : Vector.struct(D.Struct(keys.map((k, i) => new Field(`c${i}`, k.type))) as StructType, keys, n));
export function summarize(keys: readonly Vector[], n: number, table: JoinTable, ranges: readonly KeyRange[], byPosition: boolean, { config }: TaskContext, memory: BuildMemory): KeySummary {
  const few = n > 0 && table.distinct <= config.num('optimizer.hash_join_inlist_pushdown_max_distinct_values') && batchSize(keys) <= config.num('optimizer.hash_join_inlist_pushdown_max_size');
  const bitmap = few || n === 0 || keys.length > 1 ? null : KeyRangeBitmap.of(keys[0]!, ranges[0]!.min, ranges[0]!.max, table.distinct);
  // The bitmap only saves work: without memory for it there is none.
  return { ranges, table, byPosition, list: few ? asStruct(keys, n) : null, listBytes: few ? batchSize(keys) : 0, bitmap: bitmap !== null && (!memory.counts || memory.tryTake(Math.ceil(bitmap.bits.length / 8))) ? bitmap : null, hasNull: keys.some((k) => k.nullCount > 0) };
}

/** The same for another thread. */
export const portable = (s: KeySummary): KeySummary => (s.table?.isPlain === false ? { ...s, table: null } : s);

/** Whether one of several tables has a key. */
class Union implements KeySet {
  private readonly tables: readonly JoinTable[];
  constructor(tables: readonly JoinTable[]) { this.tables = tables; }
  contains(keys: readonly Vector[], n: number): Vector {
    const out = new Uint8Array(n);
    for (const t of this.tables) { const g = t.find(keys, n); for (let i = 0; i < n; i++) out[i]! |= g[i]! >= 0 ? 1 : 0; }
    return new Vector(D.Boolean, n, out);
  }
}
const STRUCT = coreFunctions.find((f) => f.name === 'struct')!;
function inList(keys: readonly PhysicalExpr[], values: Vector, ctx: TaskContext): PhysicalExpr {
  return InList.ofValues(keys.length === 1 ? keys[0]! : new ScalarCall(STRUCT, keys, new Field('struct', values.type), ctx.session), values, false);
}
/** Range of each key and then whether it is one of the keys, which costs more. */
function within(keys: readonly PhysicalExpr[], ranges: readonly KeyRange[], member: PhysicalExpr | null): PhysicalExpr {
  const each = ranges.map((r, i) => new Binary(new Binary(keys[i]!, '>=', new Literal(r.min)), 'AND', new Binary(keys[i]!, '<=', new Literal(r.max))));
  return member === null ? conjoin(each)! : conjoin([conjoin(each)!, member])!;
}
const forPartition = (keys: readonly PhysicalExpr[], s: KeySummary, ctx: TaskContext): PhysicalExpr => within(keys, s.ranges, s.list !== null ? inList(keys, s.list, ctx) : s.table === null ? null : new HashLookup(keys, s.table, s.bitmap));
const wider = (a: KeyRange, b: KeyRange): KeyRange => {
  const before = (x: Scalar, y: Scalar): boolean => !x.isNull && (y.isNull || (cmpScalar(x, y) ?? 0) < 0), after = (x: Scalar, y: Scalar): boolean => !x.isNull && (y.isNull || (cmpScalar(x, y) ?? 0) > 0);
  return { min: before(b.min, a.min) ? b.min : a.min, max: after(b.max, a.max) ? b.max : a.max };
};
function merged(keys: readonly PhysicalExpr[], parts: readonly KeySummary[], ctx: TaskContext): PhysicalExpr {
  const ranges = parts[0]!.ranges.map((r, i) => parts.slice(1).reduce((a, p) => wider(a, p.ranges[i]!), r)), lists = parts.flatMap((p) => (p.list === null ? [] : [p.list])), { config } = ctx;
  if (lists.length === parts.length && lists.reduce((n, l) => n + l.length, 0) <= config.num('optimizer.hash_join_inlist_pushdown_max_distinct_values') && parts.reduce((n, p) => n + p.listBytes, 0) <= config.num('optimizer.hash_join_inlist_pushdown_max_size')) return within(keys, ranges, inList(keys, concat(lists), ctx));
  const tables = parts.flatMap((p) => { const { table: t, list: l } = p; return t !== null ? [t] : l !== null ? [new JoinTable(keys.length === 1 ? [l] : l.children, l.length, false)] : []; });
  if (tables.length < parts.length) return within(keys, ranges, null);
  let bitmap: KeyRangeBitmap | null = null;
  if (keys.length === 1 && parts.some((p) => p.bitmap !== null || p.list !== null)) bitmap = KeyRangeBitmap.union(ranges[0]!.min, ranges[0]!.max, parts.map((p): KeyRangePart => p.bitmap ?? (p.list !== null ? { keys: p.list } : p.ranges[0]!)), ctx.analyze);
  return within(keys, ranges, new HashLookup(keys, new Union(tables), bitmap));
}
/** The filter for the right input, from all partitions of the left one that are read. Null if nothing can be said. */
export function rightFilter(plan: HashJoinExec, parts: readonly KeySummary[], ctx: TaskContext): PhysicalExpr | null {
  const { right, mode, nullAware, nullEqualsNull } = plan, keys = plan.on.map((p) => p[1]), used = parts.filter((p) => p.ranges.length > 0);
  if (mode === 'CollectLeft' && used.length === 0) return null;
  let f: PhysicalExpr;
  if (used.length === 0) f = FALSE;
  else if (used.length === 1) f = forPartition(keys, used[0]!, ctx);
  else if (used.every((p) => p.list !== null || !p.byPosition)) f = merged(keys, used, ctx);
  else {
    const { partitioning: p } = right, uint = (n: number): PhysicalExpr => new Literal(Scalar.uint64(n));
    if (p.kind !== 'hash' && p.kind !== 'range') return null;
    const by = p.kind === 'hash' ? p.exprs : p.ordering.map((k) => k.expr);
    if (!by.every((e) => keys.some((k) => k.equals(e)))) return null;
    const route = p.kind === 'range' ? new KeyRoute(by, keyRouter(p), 'range_partition') : new Binary(new KeyRoute(by, keyRouter(p), 'hash_repartition'), '%', uint(parts.length));
    f = new Case(route, parts.flatMap((s, i) => (s.ranges.length === 0 ? [] : [[uint(i), forPartition(keys, s, ctx)] as const])), FALSE);
  }
  if (!nullAware && !(nullEqualsNull && used.some((p) => p.hasNull))) return f;
  // Rows with a null key are needed too.
  const isNull = disjoin((nullAware ? keys.slice(0, plan.valueKeys) : keys).filter((k) => k.nullable(right.schema)).map((k) => new IsNull(k, false)));
  return isNull === null ? f : new Binary(isNull, 'OR', f);
}
