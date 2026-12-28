// Ported from Apache DataFusion's physical-plan/topk/mod.rs (Apache-2.0).
/* Finding the first few rows of a sort order without sorting everything. */
import { RecordBatch, concatBatches } from '../arrow/batch.ts';
import { cmpRaw, cmpStrUnits, cmpTotal } from '../arrow/compare.ts';
import { type DataType, type Schema, isFloat, isNested, valueType } from '../arrow/datatype.ts';
import { SharedBytes, rowBytes, sizeExact } from '../arrow/size.ts';
import { type Raw, Scalar, type Vector, storageOf } from '../arrow/vector.ts';
import type { Ordering } from '../physical/equivalence.ts';
import { Binary, type DynamicFilter, IsNull, Literal, type PhysicalExpr, type PhysicalSortKey, FALSE } from '../physical/expr.ts';
import type { TaskContext } from '../physical/plan.ts';
import { MaxHeap } from '../util/heap.ts';
import { splitBatch } from './batches.ts';
import type { MemoryReservation } from './memory.ts';
import { LargeTopK, MANY } from './topk-large.ts';

export type RawOrder = (a: Raw, b: Raw) => number;
/** Orders values of a sort key, with -0.0 before 0.0 in ascending order. */
export function rawOrder(k: PhysicalSortKey, type: DataType): RawOrder {
  const t = valueType(type), sign = k.descending ? -1 : 1, nulls = k.nullsFirst ? -1 : 1, inside = nulls === sign ? 1 : -1; // nulls inside nested values go where the outer ones go
  const values: RawOrder = isFloat(t) ? cmpTotal as RawOrder : (a, b) => cmpRaw(t, a, b, inside, true);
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
    // SQL equates both signs of zero. A better sign wins even when the remaining keys are worse.
    if (value.value === 0 && isFloat(valueType(value.type))) { parts.push(equal); break; }
  }
  return parts.length === 0 ? null : parts.reduce((a, b) => new Binary(a, 'OR', b));
}

/** Shares the last row that a partition still wants, if it comes before those that others know. */
export function tellOthers(shared: SharedThreshold, keys: Ordering, compare: (a: readonly Raw[], b: readonly Raw[]) => number, worst: readonly Raw[], rowOf: () => RecordBatch): void {
  if (shared.keys !== null && compare(worst, shared.keys) >= 0) return;
  const row = rowOf(), f = thresholdFilter(keys, keys.map((k) => Scalar.fromVector(k.expr.column(row), 0)));
  shared.keys = [...worst];
  if (f !== null) shared.filter.update(f);
}
/** The column's values, if it stores them as numbers. */
export function numbersOf(v: Vector): Float64Array | null {
  if (v.codes !== null) return null;
  const s = storageOf(v.type), d = v.data;
  return (s === 'wide' ? d instanceof Float64Array : ArrayBuffer.isView(d) && s !== 'list' && s !== 'struct' && s !== 'union' && s !== 'null') ? d as Float64Array : null;
}
/** Numbers that sort in ascending order like the values of a key do, also against those of other batches, where infinities stand for nulls. Null if there are none. */
export function sortNumbers(v: Vector, k: PhysicalSortKey, type: DataType): Float64Array | null {
  const d = numbersOf(v), n = v.length, valid = v.validity, float = isFloat(type);
  if (d === null) return null;
  if (float) for (let i = 0; i < n; i++) { const x = d[i]!; if (x !== x || (x === 0 && Object.is(x, -0)) || x === Infinity || x === -Infinity) return null; }
  if (valid === null && !k.descending && d instanceof Float64Array) return d;
  const out = new Float64Array(n), sign = k.descending ? -1 : 1, ofNull = k.nullsFirst ? -Infinity : Infinity;
  for (let i = 0; i < n; i++) out[i] = valid !== null && valid[i] === 0 ? ofNull : sign * d[i]!;
  return out;
}
export const CHUNK = 1024;
const HIGH = /[\ud800-\uffff]/;
/** Finds rows whose key may come before a bound. It may let through rows that do not, but never drops one that does. */
export class Scanner {
  private readonly descending: boolean;
  private readonly nullsFirst: boolean;
  private readonly order: RawOrder;
  readonly out = new Int32Array(CHUNK);
  private flags: { readonly dict: Vector; readonly bound: Raw; readonly strict: boolean; rows: number; pass: Uint8Array | null } | null = null;
  constructor(k: PhysicalSortKey, type: DataType) { this.descending = k.descending; this.nullsFirst = k.nullsFirst; this.order = rawOrder(k, type); }
  /** Puts the rows of a chunk into `out` and returns how many there are. `strict` leaves out rows equal to the bound. */
  scan(v: Vector, bound: Raw, strict: boolean, from: number, to: number): number {
    const { out } = this;
    let n = 0;
    if (v.codes !== null) {
      const { codes, validity } = v, dict = v.dict!, pass = this.passing(dict, bound, strict, to - from);
      if (pass === null) {
        if (typeof bound === 'string' && dict.codes === null && dict.validity === null) {
          return this.strings(dict.data as string[], codes, validity, bound, strict, from, to);
        }
        for (let i = from; i < to; i++) if (this.passes(v.get(i), bound, strict)) out[n++] = i;
        return n;
      }
      const ofNull = this.passes(null, bound, strict) ? 1 : 0;
      if (validity === null) for (let i = from; i < to; i++) { out[n] = i; n += pass[codes[i]!]!; }
      else for (let i = from; i < to; i++) { out[n] = i; n += validity[i] === 1 ? pass[codes[i]!]! : ofNull; }
      return n;
    }
    if (typeof bound === 'string') return this.strings(v.data as string[], null, v.validity, bound, strict, from, to);
    if (typeof bound === 'number' || typeof bound === 'boolean') {
      const d = numbersOf(v), b = Number(bound);
      if (d !== null && b === b) return this.numbers(d, v.validity, b, strict && b !== 0, from, to);
    }
    for (let i = from; i < to; i++) if (this.passes(v.get(i), bound, strict)) out[n++] = i;
    return n;
  }
  private strings(d: readonly string[], codes: Int32Array | null, valid: Uint8Array | null, b: string, strict: boolean, from: number, to: number): number {
    const { out, descending, nullsFirst } = this;
    if (b === '' && strict && !descending && (valid === null || !nullsFirst)) return 0;
    let n = 0;
    // Only a bound containing high units can disagree with JavaScript string order.
    if (HIGH.test(b)) {
      const sign = descending ? -1 : 1, limit = strict ? 0 : 1;
      for (let i = from; i < to; i++) {
        if (valid !== null && valid[i] === 0 ? nullsFirst : sign * cmpStrUnits(d[codes === null ? i : codes[i]!]!, b) < limit) out[n++] = i;
      }
    } else {
      for (let i = from; i < to; i++) {
        const x = d[codes === null ? i : codes[i]!]!;
        if (valid !== null && valid[i] === 0 ? nullsFirst : descending ? (strict ? x > b : x >= b) : (strict ? x < b : x <= b)) out[n++] = i;
      }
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
  /** Only test a whole dictionary once at least that many rows have used the same bound. */
  private passing(dict: Vector, bound: Raw, strict: boolean, rows: number): Uint8Array | null {
    let f = this.flags;
    if (f === null || f.dict !== dict || !Object.is(f.bound, bound) || f.strict !== strict) {
      this.flags = f = { dict, bound, strict, rows: 0, pass: null };
    }
    if (f.pass !== null) return f.pass;
    f.rows += rows;
    if (f.rows < dict.length) return null;
    const pass = new Uint8Array(dict.length);
    for (let i = 0; i < pass.length; i++) if (this.passes(dict.get(i), bound, strict)) pass[i] = 1;
    f.pass = pass;
    return pass;
  }
}

/** A batch from which rows are kept. */
interface Held {
  readonly batch: RecordBatch;
  uses: number;
  /** Numbers for the first keys of its rows, once they are needed, or `NONE`. */
  leads: Float64Array | null;
}
const NONE = new Float64Array(0);
/** `lead` is a number that sorts like the first key, or NaN if there is none. */
interface Row { lead: number; readonly keys: Raw[]; from: Held; index: number }
export interface TopKOptions {
  readonly keys: Ordering;
  /** How many of the keys the input is sorted by already. */
  readonly prefix: number;
  readonly fetch: number;
  readonly schema: Schema;
  readonly shared: SharedThreshold;
  readonly counter: { add(n: number): void } | null;
  readonly memory: MemoryReservation;
}
/** Bytes the original sets aside for the keys of a batch in its row format. */
export const keySpace = (columns: readonly Vector[], rows: number, batchSize: number): number => Math.max(20 * batchSize + 8 * (batchSize + 1), rowBytes(columns, rows));
/** Keeps the first rows seen so far. */
class TopK {
  private readonly o: TopKOptions;
  private readonly types: readonly DataType[];
  private readonly compare: (a: readonly Raw[], b: readonly Raw[]) => number;
  private readonly comparePrefix: (a: readonly Raw[], b: readonly Raw[]) => number;
  /** Compares the shared bound in sort order up to the first nested key. */
  private readonly compareFilter: (a: readonly Raw[], b: readonly Raw[]) => number;
  private readonly filterKeys: number;
  private readonly scanner: Scanner;
  private readonly scratch: Raw[];
  private heap: MaxHeap<Row>;
  private readonly held = new Set<Held>();
  private heldRows = 0;
  private keySpace = 0;
  private readonly batchSize: number;
  /** Set when no later row can be among the first ones. */
  finished = false;
  constructor(o: TopKOptions, batchSize: number) {
    const { keys, schema } = o, types = keys.map((k) => k.expr.typeOf(schema)), orders = keys.map((k, i) => rawOrder(k, types[i]!)), nested = types.findIndex((t) => isNested(valueType(t)));
    this.o = o;
    this.batchSize = batchSize;
    this.types = types;
    this.compare = compareRows(orders);
    this.comparePrefix = compareRows(orders, o.prefix);
    this.filterKeys = nested < 0 ? keys.length : nested;
    this.compareFilter = compareRows(orders, this.filterKeys);
    this.scanner = new Scanner(keys[0]!, types[0]!);
    this.scratch = keys.map(() => null);
    this.heap = new MaxHeap(this.compareEntries);
  }
  private readonly compareEntries = (a: Row, b: Row): number => (a.lead < b.lead ? -1 : a.lead > b.lead ? 1 : this.compare(a.keys, b.keys));
  private get worst(): Row | null { return this.heap.size < this.o.fetch ? null : this.heap.max!; }
  insert(batch: RecordBatch): void {
    const { numRows: n } = batch;
    if (n === 0) return;
    const { keys, prefix, shared, counter } = this.o, columns = keys.map((k) => k.expr.column(batch)), from: Held = { batch, uses: 0, leads: null };
    let added = 0;
    for (let at = 0; at < n; at += CHUNK) added += this.insertChunk(columns, from, shared.keys, at, Math.min(n, at + CHUNK));
    const last = prefix === 0 ? null : columns.slice(0, prefix).map((c) => c.get(n - 1));
    if (added > 0) {
      counter?.add(added);
      if (from.uses > 0) { this.held.add(from); this.heldRows += n; }
      this.compact();
      if (this.o.memory.limited) this.reserve(columns, n);
    }
    if (last !== null && ((shared.keys !== null && this.comparePrefix(last, shared.keys) > 0) || (this.worst !== null && this.comparePrefix(last, this.worst.keys) > 0))) this.finished = true;
    if (added > 0) this.updateFilter();
  }
  private insertChunk(columns: readonly Vector[], from: Held, limit: readonly Raw[] | null, at: number, to: number): number {
    const { scanner, heap, filterKeys, scratch } = this, { fetch } = this.o, only = columns.length === 1, first = this.worst?.keys ?? null;
    // Of the two bounds the lower one leaves fewer rows to look at.
    const below = limit !== null && filterKeys > 0, bound = below && (first === null || this.compare(limit, first) < 0) ? limit : first;
    const n = bound === null ? to - at : scanner.scan(columns[0]!, bound[0]!, only && filterKeys > 0, at, to);
    if (n === 0) return 0;
    // A row before the worst one is within the limit too if the local bound is tighter.
    const check = below && (first === null || this.compare(first, limit) > 0), leads = (from.leads ??= this.leads(columns[0]!));
    let added = 0;
    for (let c = 0; c < n; c++) {
      const index = bound === null ? at + c : scanner.out[c]!, lead = leads === NONE ? NaN : leads[index]!, worst = heap.size < fetch ? null : heap.max!, sure = worst === null || lead < worst.lead;
      if (!sure && lead > worst.lead) continue;
      if (check || !sure) {
        for (let k = 0; k < scratch.length; k++) scratch[k] = columns[k]!.get(index);
        if (check) { const d = this.compareFilter(scratch, limit); if (filterKeys < columns.length ? d > 0 : d >= 0) continue; }
        if (!sure && this.compare(scratch, worst.keys) >= 0) continue;
      }
      if (worst === null) heap.push({ lead, keys: columns.map((v) => v.get(index)), from, index });
      else {
        this.release(worst.from);
        worst.lead = lead;
        worst.from = from;
        worst.index = index;
        for (let k = 0; k < columns.length; k++) worst.keys[k] = columns[k]!.get(index);
        heap.maxChanged();
      }
      from.uses++;
      added++;
    }
    return added;
  }
  private leads(v: Vector): Float64Array { return sortNumbers(v, this.o.keys[0]!, valueType(this.types[0]!)) ?? NONE; }
  /** Pays for the batches that rows are kept from, and for the keys of those rows. */
  private reserve(columns: readonly Vector[], n: number): void {
    const batches = new SharedBytes(), { size } = this.heap, slots = Math.max(4, 2 ** Math.ceil(Math.log2(size)));
    let bytes = 2500 + (this.keySpace = Math.max(this.keySpace, keySpace(columns, n, this.batchSize))) + slots * 40 + size * Math.max(0, rowBytes(columns, n) / n - 8);
    for (const h of this.held) bytes += 80 + batches.add(h.batch.columns);
    this.o.memory.mustResize(Math.round(bytes));
  }
  private release(h: Held): void { if (--h.uses === 0 && this.held.delete(h)) this.heldRows -= h.batch.numRows; }
  /** Copies the wanted rows once most of what is held is not wanted any more. */
  private compact(): void {
    if (this.held.size <= 1 || this.heldRows <= this.heap.size * 2) return;
    const rows = this.heap.drain(), from: Held = { batch: this.gather(rows), uses: rows.length, leads: null };
    this.held.clear();
    this.held.add(from);
    this.heldRows = rows.length;
    this.heap = new MaxHeap(this.compareEntries, rows.map(({ lead, keys }, index) => ({ lead, keys, from, index })));
  }
  private gather(rows: readonly Row[]): RecordBatch { return gatherRows(this.o.schema, rows.map((r) => r.from.batch), rows.map((r) => r.index)); }
  /** Lets others know once this knows better than anyone so far. */
  private updateFilter(): void {
    const { worst } = this, { shared, keys } = this.o;
    if (worst !== null) tellOthers(shared, keys, this.compare, worst.keys, () => worst.from.batch.slice(worst.index, 1));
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
  try {
    let out: RecordBatch | null;
    // Input that has a part of the order already may end early, which only the other way notices.
    if (o.fetch >= MANY && o.prefix === 0) {
      const top = new LargeTopK(o, ctx);
      for await (const b of rows) await top.insert(b);
      out = await top.finish();
    } else {
      const top = new TopK(o, ctx.batchSize);
      for await (const b of rows) { top.insert(b); if (top.finished) break; }
      out = top.finish();
    }
    o.memory.free();
    if (out !== null) sizeExact(out.columns);
    if (out !== null) yield* splitBatch(out, ctx.batchSize);
  } finally { o.memory.close(); }
}
