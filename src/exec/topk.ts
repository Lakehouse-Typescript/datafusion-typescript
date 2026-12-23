// Ported from Apache DataFusion's physical-plan/topk/mod.rs (Apache-2.0).
/* Finding the first few rows of a sort order without sorting everything. */
import { RecordBatch, concatBatches } from '../arrow/batch.ts';
import { cmpNum, cmpRaw, cmpTotal } from '../arrow/compare.ts';
import { type DataType, type Schema, isFloat, isNested, valueType } from '../arrow/datatype.ts';
import { type Raw, Scalar, type Vector, storageOf } from '../arrow/vector.ts';
import type { Ordering } from '../physical/equivalence.ts';
import { Binary, type DynamicFilter, IsNull, Literal, type PhysicalExpr, type PhysicalSortKey, FALSE } from '../physical/expr.ts';
import type { TaskContext } from '../physical/plan.ts';
import { MaxHeap } from '../util/heap.ts';
import { splitBatch } from './batches.ts';

export type RawOrder = (a: Raw, b: Raw) => number;
/** Orders values of a sort key. With `sql`, -0.0 equals 0.0 as in `<` and `=`; sorting puts it first. */
export function rawOrder(k: PhysicalSortKey, type: DataType, sql = false): RawOrder {
  const t = valueType(type), sign = k.descending ? -1 : 1, nulls = k.nullsFirst ? -1 : 1, inside = nulls === sign ? 1 : -1; // nulls inside nested values go where the outer ones go
  const values: RawOrder = isFloat(t) ? (sql ? cmpNum : cmpTotal) as RawOrder : (a, b) => cmpRaw(t, a, b, inside, !sql);
  return (a, b) => (a === null || b === null ? (a === b ? 0 : a === null ? nulls : -nulls) : sign * values(a, b));
}
export const compareRows = (orders: readonly RawOrder[], n = orders.length) => (a: readonly Raw[], b: readonly Raw[]): number => {
  for (let i = 0; i < n; i++) { const c = orders[i]!(a[i]!, b[i]!); if (c !== 0) return c; }
  return 0;
};

/** The worst row still wanted, as far as any partition knows, and the filter that tells plans below. */
export interface SharedThreshold { readonly filter: DynamicFilter; keys: readonly Raw[] | null; running: number }
export function sharedThreshold(filter: DynamicFilter, partitions: number): SharedThreshold {
  if (filter.isComplete || filter.generation > 1) filter.reset();
  return { filter, keys: null, running: partitions };
}
/** Tells whether a row comes before the row with these keys. Nested values cannot be compared, so the filter ends there. */
function thresholdFilter(keys: Ordering, values: readonly Scalar[]): PhysicalExpr | null {
  const parts: PhysicalExpr[] = [];
  let equal: PhysicalExpr | null = null;
  for (let i = 0; i < keys.length; i++) {
    const { expr, descending, nullsFirst } = keys[i]!, value = values[i]!, v = new Literal(value);
    if (isNested(value.type)) { if (equal !== null) parts.push(equal); break; }
    const better = new Binary(expr, descending ? '>' : '<', v), isNull = new IsNull(expr, false);
    const before: PhysicalExpr = nullsFirst ? (value.isNull ? FALSE : new Binary(isNull, 'OR', better)) : value.isNull ? new IsNull(expr, true) : better;
    const same: PhysicalExpr = value.isNull ? new Binary(isNull, 'OR', new Binary(expr, '=', v)) : new Binary(expr, '=', v);
    parts.push(equal === null ? before : new Binary(equal, 'AND', before));
    equal = equal === null ? same : new Binary(equal, 'AND', same);
  }
  return parts.length === 0 ? null : parts.reduce((a, b) => new Binary(a, 'OR', b));
}

/** The column's values, if it stores them as numbers. */
export function numbersOf(v: Vector): Float64Array | null {
  if (v.codes !== null) return null;
  const s = storageOf(v.type), d = v.data;
  return (s === 'wide' ? d instanceof Float64Array : ArrayBuffer.isView(d) && s !== 'list' && s !== 'struct' && s !== 'union') ? d as Float64Array : null;
}
export const CHUNK = 1024;
const HIGH = /[\ud800-\uffff]/;
/** Finds rows whose key may come before a bound. It may let through rows that do not, but never drops one that does. */
export class Scanner {
  private readonly descending: boolean;
  private readonly nullsFirst: boolean;
  private readonly order: RawOrder;
  readonly out = new Int32Array(CHUNK);
  private flags: { readonly dict: Vector; readonly bound: Raw; readonly strict: boolean; readonly pass: Uint8Array } | null = null;
  constructor(k: PhysicalSortKey, type: DataType) { this.descending = k.descending; this.nullsFirst = k.nullsFirst; this.order = rawOrder(k, type); }
  /** Puts the rows of a chunk into `out` and returns how many there are. `strict` leaves out rows equal to the bound. */
  scan(v: Vector, bound: Raw, strict: boolean, from: number, to: number): number {
    const { out } = this;
    let n = 0;
    if (v.codes !== null) {
      const pass = this.passing(v.dict!, bound, strict), { codes, validity } = v, ofNull = this.passes(null, bound, strict) ? 1 : 0;
      if (validity === null) for (let i = from; i < to; i++) { out[n] = i; n += pass[codes[i]!]!; }
      else for (let i = from; i < to; i++) { out[n] = i; n += validity[i] === 1 ? pass[codes[i]!]! : ofNull; }
      return n;
    }
    const d = typeof bound === 'number' || typeof bound === 'boolean' ? numbersOf(v) : null, b = Number(bound);
    if (d !== null && b === b) return this.numbers(d, v.validity, b, strict && b !== 0, from, to);
    if (typeof bound === 'string' && !HIGH.test(bound)) return this.strings(v.data as string[], v.validity, bound, strict, from, to);
    for (let i = from; i < to; i++) if (this.passes(v.get(i), bound, strict)) out[n++] = i;
    return n;
  }
  /** JavaScript compares strings correctly as long as one of them has no characters from the surrogate range on. */
  private strings(d: readonly string[], valid: Uint8Array | null, b: string, strict: boolean, from: number, to: number): number {
    const { out, descending, nullsFirst } = this;
    let n = 0;
    for (let i = from; i < to; i++) {
      const x = d[i]!;
      if (valid !== null && valid[i] === 0 ? nullsFirst : x === b ? !strict : descending ? x > b : x < b) out[n++] = i;
    }
    return n;
  }
  private passes(x: Raw, bound: Raw, strict: boolean): boolean { const c = this.order(x, bound); return strict ? c < 0 : c <= 0; }
  private numbers(d: Float64Array, valid: Uint8Array | null, b: number, strict: boolean, from: number, to: number): number {
    const { out, descending } = this, ofNull = this.nullsFirst ? 1 : 0;
    let n = 0;
    if (valid !== null) {
      for (let i = from; i < to; i++) { const x = d[i]!; out[n] = i; n += valid[i] === 0 ? ofNull : (strict ? (descending ? !(x <= b) : x < b) : descending ? !(x < b) : !(x > b)) ? 1 : 0; }
    } else if (strict) {
      if (descending) for (let i = from; i < to; i++) { out[n] = i; n += d[i]! <= b ? 0 : 1; } else for (let i = from; i < to; i++) { out[n] = i; n += d[i]! < b ? 1 : 0; }
    } else if (descending) for (let i = from; i < to; i++) { out[n] = i; n += d[i]! < b ? 0 : 1; } else for (let i = from; i < to; i++) { out[n] = i; n += d[i]! > b ? 0 : 1; }
    return n;
  }
  /** Which dictionary entries pass. */
  private passing(dict: Vector, bound: Raw, strict: boolean): Uint8Array {
    const f = this.flags;
    if (f !== null && f.dict === dict && f.bound === bound && f.strict === strict) return f.pass;
    const pass = new Uint8Array(dict.length);
    for (let i = 0; i < pass.length; i++) if (this.passes(dict.get(i), bound, strict)) pass[i] = 1;
    this.flags = { dict, bound, strict, pass };
    return pass;
  }
}

/** A batch from which rows are kept. */
interface Held { readonly batch: RecordBatch; uses: number }
interface Row { readonly keys: readonly Raw[]; from: Held; index: number }
export interface TopKOptions {
  readonly keys: Ordering;
  /** How many of the keys the input is sorted by already. */
  readonly prefix: number;
  readonly fetch: number;
  readonly schema: Schema;
  readonly shared: SharedThreshold;
  readonly counter: { add(n: number): void } | null;
}
/** Keeps the first rows seen so far. */
class TopK {
  private readonly o: TopKOptions;
  private readonly types: readonly DataType[];
  private readonly compare: (a: readonly Raw[], b: readonly Raw[]) => number;
  private readonly comparePrefix: (a: readonly Raw[], b: readonly Raw[]) => number;
  /** Orders rows as the filter does, which may know only some of the keys. */
  private readonly compareFilter: (a: readonly Raw[], b: readonly Raw[]) => number;
  private readonly filterKeys: number;
  private readonly scanner: Scanner;
  private heap: MaxHeap<Row>;
  private readonly held = new Set<Held>();
  private heldRows = 0;
  /** Set when no later row can be among the first ones. */
  finished = false;
  constructor(o: TopKOptions) {
    const { keys, schema } = o, types = keys.map((k) => k.expr.typeOf(schema)), orders = keys.map((k, i) => rawOrder(k, types[i]!)), nested = types.findIndex((t) => isNested(valueType(t)));
    this.o = o;
    this.types = types;
    this.compare = compareRows(orders);
    this.comparePrefix = compareRows(orders, o.prefix);
    this.filterKeys = nested < 0 ? keys.length : nested;
    this.compareFilter = compareRows(keys.map((k, i) => rawOrder(k, types[i]!, true)), this.filterKeys);
    this.scanner = new Scanner(keys[0]!, types[0]!);
    this.heap = new MaxHeap(this.compareEntries);
  }
  private readonly compareEntries = (a: Row, b: Row): number => this.compare(a.keys, b.keys);
  private get worst(): Row | null { return this.heap.size < this.o.fetch ? null : this.heap.max!; }
  insert(batch: RecordBatch): void {
    const { numRows: n } = batch;
    if (n === 0) return;
    const { keys, prefix, shared, counter } = this.o, columns = keys.map((k) => k.expr.column(batch)), from: Held = { batch, uses: 0 };
    let added = 0;
    for (let at = 0; at < n; at += CHUNK) added += this.insertChunk(columns, from, shared.keys, at, Math.min(n, at + CHUNK));
    const last = prefix === 0 ? null : columns.slice(0, prefix).map((c) => c.get(n - 1));
    if (added > 0) {
      counter?.add(added);
      if (from.uses > 0) { this.held.add(from); this.heldRows += n; }
      this.compact();
    }
    if (last !== null && ((shared.keys !== null && this.comparePrefix(last, shared.keys) > 0) || (this.worst !== null && this.comparePrefix(last, this.worst.keys) > 0))) this.finished = true;
    if (added > 0) this.updateFilter();
  }
  private insertChunk(columns: readonly Vector[], from: Held, limit: readonly Raw[] | null, at: number, to: number): number {
    const { scanner, heap, filterKeys } = this, only = columns.length === 1, first = this.worst?.keys ?? null;
    // Of the two bounds the lower one leaves fewer rows to look at.
    const bound = limit !== null && filterKeys > 0 && (first === null || this.compare(limit, first) < 0) ? limit : first;
    const n = bound === null ? to - at : scanner.scan(columns[0]!, bound[0]!, only && filterKeys > 0, at, to);
    let added = 0;
    for (let c = 0; c < n; c++) {
      const index = bound === null ? at + c : scanner.out[c]!, row = columns.map((v) => v.get(index));
      if (limit !== null && filterKeys > 0) { const d = this.compareFilter(row, limit); if (filterKeys < columns.length ? d > 0 : d >= 0) continue; }
      const { worst } = this;
      if (worst === null) heap.push({ keys: row, from, index });
      else if (this.compare(row, worst.keys) < 0) { this.release(worst.from); heap.replaceMax({ keys: row, from, index }); } else continue;
      from.uses++;
      added++;
    }
    return added;
  }
  private release(h: Held): void { if (--h.uses === 0 && this.held.delete(h)) this.heldRows -= h.batch.numRows; }
  /** Copies the wanted rows once most of what is held is not wanted any more. */
  private compact(): void {
    if (this.held.size <= 1 || this.heldRows <= this.heap.size * 2) return;
    const rows = this.heap.drain(), from: Held = { batch: this.gather(rows), uses: rows.length };
    this.held.clear();
    this.held.add(from);
    this.heldRows = rows.length;
    this.heap = new MaxHeap(this.compareEntries, rows.map(({ keys }, index) => ({ keys, from, index })));
  }
  private gather(rows: readonly Row[]): RecordBatch { return gatherRows(this.o.schema, rows.map((r) => r.from.batch), rows.map((r) => r.index)); }
  /** Lets others know once this knows better than anyone so far. */
  private updateFilter(): void {
    const { worst } = this, { shared, keys } = this.o;
    if (worst === null || (shared.keys !== null && this.compare(worst.keys, shared.keys) >= 0)) return;
    const row = worst.from.batch.slice(worst.index, 1), f = thresholdFilter(keys, keys.map((k) => Scalar.fromVector(k.expr.column(row), 0)));
    shared.keys = worst.keys;
    if (f !== null) shared.filter.update(f);
  }
  finish(): RecordBatch | null {
    const { shared } = this.o;
    if (--shared.running === 0) shared.filter.markComplete();
    return this.held.size === 0 ? null : this.gather(this.heap.drain());
  }
}
/** The rows at the given places of several batches, in that order. */
export function gatherRows(schema: Schema, batches: readonly RecordBatch[], rows: readonly number[]): RecordBatch {
  const parts = new Map<RecordBatch, number[]>();
  for (let i = 0; i < rows.length; i++) { const p = parts.get(batches[i]!); if (p === undefined) parts.set(batches[i]!, [i]); else p.push(i); }
  if (parts.size === 1) return batches[0]!.take(Int32Array.from(rows));
  const back = new Int32Array(rows.length), taken: RecordBatch[] = [];
  let n = 0;
  for (const [b, at] of parts) { taken.push(b.take(Int32Array.from(at, (i) => rows[i]!))); for (const i of at) back[i] = n++; }
  return concatBatches(schema, taken).take(back);
}
export async function* topK(rows: AsyncGenerator<RecordBatch, void, undefined>, o: TopKOptions, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  if (o.fetch === 0) { await rows.return(); return; }
  const top = new TopK(o);
  for await (const b of rows) { top.insert(b); if (top.finished) break; }
  const out = top.finish();
  if (out !== null) yield* splitBatch(out, ctx.batchSize);
}
