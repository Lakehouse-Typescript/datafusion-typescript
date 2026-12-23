// Ported from Apache DataFusion's physical-plan/sorts/partitioned_topk.rs and topk/mod.rs (Apache-2.0).
/* The first few rows of each group of rows, as in `row_number() OVER (PARTITION BY … ORDER BY …) <= 3`. */
import { RecordBatch } from '../arrow/batch.ts';
import { DataType as D, type Field, Schema, valueType } from '../arrow/datatype.ts';
import { KeyTable } from '../arrow/intern.ts';
import { batchBytes, rowBytes, sizeExact } from '../arrow/size.ts';
import { sortIndices } from '../arrow/sort.ts';
import { type Raw, Vector } from '../arrow/vector.ts';
import type { Ordering } from '../physical/equivalence.ts';
import { EquivalenceProperties, orderingText } from '../physical/equivalence.ts';
import { Column, type PhysicalExpr, PhysicalSortKey } from '../physical/expr.ts';
import type { InputDistributions } from '../physical/partitioning.ts';
import { type DisplayFormat, ExecutionPlan, PlanProperties, type TaskContext } from '../physical/plan.ts';
import { MaxHeap } from '../util/heap.ts';
import type { MemoryReservation } from './memory.ts';
import { type RawOrder, compareRows, gatherRows, keySpace, rawOrder, sortNumbers } from './topk.ts';

export type RankingFunction = 'row_number' | 'rank' | 'dense_rank';
/** What errors about memory call this operator. */
const CONSUMER: Record<RankingFunction, string> = { row_number: 'PartitionedTopK', rank: 'PartitionedTopKRank', dense_rank: 'PartitionedTopKDenseRank' };

/** Keeps the rows whose rank within their partition is at most `limit`. */
export class PartitionedTopKExec extends ExecutionPlan {
  readonly name = 'PartitionedTopKExec';
  readonly input: ExecutionPlan;
  /** What to partition by, then what to order by. */
  readonly keys: Ordering;
  readonly partitionKeys: number;
  readonly limit: number;
  readonly func: RankingFunction;
  /** Set if the rank itself comes out as a last column. */
  readonly ranking: Field | null;
  constructor(input: ExecutionPlan, keys: Ordering, partitionKeys: number, limit: number, func: RankingFunction, ranking: Field | null = null) {
    super();
    this.input = input;
    this.keys = keys;
    this.partitionKeys = partitionKeys;
    this.limit = limit;
    this.func = func;
    this.ranking = ranking;
  }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new PartitionedTopKExec(c[0]!, this.keys, this.partitionKeys, this.limit, this.func, this.ranking); }
  protected computeProperties(): PlanProperties {
    const { input, ranking, keys } = this, { schema } = input;
    let eq = input.equivalence.clone();
    if (ranking !== null) { eq = new EquivalenceProperties(new Schema([...schema.fields, ranking], schema.metadata)); eq.extend(input.equivalence); }
    eq.reorder(keys);
    if (ranking !== null) eq.addOrdering([...keys.slice(0, this.partitionKeys), new PhysicalSortKey(new Column(ranking.name, schema.fields.length), false, false)]);
    return new PlanProperties(eq, input.partitioning, { emission: 'final' });
  }
  display(format: DisplayFormat): string {
    const { keys, partitionKeys: k, func, limit, ranking } = this;
    const parts = [`fn=${func}`, `fetch=${limit}`, `partition=[${keys.slice(0, k).map((x) => x.expr).join(', ')}]`, `order=[${orderingText(keys.slice(k))}]`, ...(ranking === null ? [] : [`emit=[${ranking.name}]`])];
    return format === 'tree' ? parts.map((p) => `${p}\n`).join('') : `PartitionedTopKExec: ${parts.join(', ')}`;
  }
  override inputDistribution(): InputDistributions { return { each: [{ keys: this.keys.slice(0, this.partitionKeys).map((k) => k.expr) }] }; }
  override expressions(): readonly PhysicalExpr[] { return this.keys.map((k) => k.expr); }
  protected async *run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const memory = ctx.reserve(`${CONSUMER[this.func]}[${partition}]`);
    try {
      const top = new Tops(this, ctx.analyze ? ctx.metrics(this).count('row_replacements', partition, { category: 'rows' }) : null, memory, ctx.batchSize);
      for await (const b of this.input.execute(partition, ctx)) { if (b.numRows > 0) top.insert(b); const p = ctx.breathe(); if (p !== undefined) await p; }
      for (const b of top.finish(ctx.batchSize)) { if (ctx.measures) sizeExact(b.columns); yield b; }
    } finally { memory.close(); }
  }
}
/** Rows kept from one input batch. */
interface Kept { batch: RecordBatch }
interface Slot { readonly keys: readonly Raw[]; from: Kept; index: number }
/** Rows with the same sort key, which share a dense rank. */
interface Peers { readonly keys: readonly Raw[]; readonly rows: Slot[] }
interface Top {
  readonly heap: MaxHeap<Slot>;
  /** For `rank`: more rows equal to the worst one in the heap. */
  ties: Slot[];
  readonly peers: MaxHeap<Peers>;
}
class Tops {
  private readonly plan: PartitionedTopKExec;
  private readonly counter: { add(n: number): void } | null;
  private readonly orders: readonly RawOrder[];
  private readonly compare: (a: readonly Raw[], b: readonly Raw[]) => number;
  private readonly partitions: KeyTable;
  private readonly by: Ordering;
  private readonly order: Ordering;
  private readonly tops: Top[] = [];
  /** First key of the worst row of each full partition, as a number: most rows can be skipped by looking at that. */
  private worst = new Float64Array(64).fill(Infinity);
  private live = 0;
  private stored = 0;
  private readonly memory: MemoryReservation;
  private readonly batchSize: number;
  /** Bytes of the stored rows, and of the keys of a batch. Both are only known with a memory limit. */
  private storedBytes = 0;
  private keySpace = 0;
  constructor(plan: PartitionedTopKExec, counter: { add(n: number): void } | null, memory: MemoryReservation, batchSize: number) {
    const s = plan.input.schema, { keys, partitionKeys: k } = plan;
    this.plan = plan;
    this.counter = counter;
    this.memory = memory;
    this.batchSize = batchSize;
    this.by = keys.slice(0, k);
    this.order = keys.slice(k);
    this.orders = this.order.map((o) => rawOrder(o, o.expr.typeOf(s)));
    this.compare = compareRows(this.orders);
    this.partitions = new KeyTable(this.by.map((o) => o.expr.typeOf(s)));
  }
  private top(id: number): Top {
    const { compare } = this;
    return (this.tops[id] ??= { heap: new MaxHeap<Slot>((a, b) => compare(a.keys, b.keys)), ties: [], peers: new MaxHeap<Peers>((a, b) => compare(a.keys, b.keys)) });
  }
  insert(batch: RecordBatch): void {
    const { order, by, plan } = this, n = batch.numRows, s = plan.input.schema, groups = by.map((k) => k.expr.column(batch)), ids = this.partitions.intern(groups, n), columns = order.map((k) => k.expr.column(batch));
    const first = sortNumbers(columns[0]!, order[0]!, valueType(order[0]!.expr.typeOf(s))), rows: number[] = [], from: Kept = { batch }, add = plan.func === 'row_number' ? this.addRow : plan.func === 'rank' ? this.addRanked : this.addPeer;
    if (this.partitions.size > this.worst.length) { const w = new Float64Array(Math.max(this.partitions.size, 2 * this.worst.length)).fill(Infinity); w.set(this.worst); this.worst = w; }
    const { worst } = this;
    let changed = 0;
    for (let i = 0; i < n; i++) {
      const id = ids[i]!;
      if (first !== null && first[i]! > worst[id]!) continue;
      const slot: Slot = { keys: columns.map((c) => c.get(i)), from, index: rows.length }, top = this.top(id);
      const added = add(top, slot);
      if (added < 0) continue;
      changed += added;
      rows.push(i);
      if (first !== null) { const w = this.worstOf(top); if (w !== null) worst[id] = w === slot.keys ? first[i]! : this.numberOf(w[0]!); }
    }
    if (changed > 0) this.counter?.add(changed);
    if (rows.length > 0) { from.batch = batch.take(Int32Array.from(rows)); this.stored += rows.length; if (this.memory.limited) this.storedBytes += batchBytes(from.batch.columns); this.compact(); }
    if (this.memory.limited) this.reserve(groups, columns, n);
  }
  /** Pays for the stored rows, and for the keys of the partitions and of the rows wanted. */
  private reserve(groups: readonly Vector[], columns: readonly Vector[], n: number): void {
    const keyBytes = (c: readonly Vector[]): number => rowBytes(c, n) / n - 8, { batchSize } = this;
    this.keySpace = Math.max(this.keySpace, keySpace(groups, n, batchSize) + keySpace(columns, n, batchSize));
    this.memory.mustResize(Math.round(1000 + this.keySpace + this.storedBytes + this.partitions.size * (72 + keyBytes(groups)) + this.live * (32 + keyBytes(columns))));
  }
  private numberOf(x: Raw): number { return typeof x === 'number' ? (this.order[0]!.descending ? -x : x) : Infinity; }
  private worstOf(t: Top): readonly Raw[] | null {
    const h = this.plan.func === 'dense_rank' ? t.peers : t.heap;
    return h.size < this.plan.limit ? null : h.max!.keys;
  }
  /** Each of these takes in a row and returns how much changed, or -1 if the row is not wanted. */
  private readonly addRow = ({ heap }: Top, s: Slot): number => {
    if (heap.size < this.plan.limit) { heap.push(s); this.live++; return 1; }
    if (this.compare(s.keys, heap.max!.keys) >= 0) return -1;
    heap.replaceMax(s);
    return 1;
  };
  private readonly addRanked = (t: Top, s: Slot): number => {
    const { heap } = t;
    if (heap.size < this.plan.limit) { heap.push(s); this.live++; return 1; }
    const c = this.compare(s.keys, heap.max!.keys);
    if (c > 0) return -1;
    if (c === 0) { t.ties.push(s); this.live++; return 1; }
    const out = heap.max!;
    heap.replaceMax(s);
    if (this.compare(heap.max!.keys, out.keys) === 0) { t.ties.push(out); this.live++; } else { this.live -= t.ties.length; t.ties = []; }
    return 1;
  };
  private readonly addPeer = ({ peers }: Top, s: Slot): number => {
    const known = peers.items.find((p) => this.compare(p.keys, s.keys) === 0);
    this.live++;
    if (known !== undefined) { known.rows.push(s); return 0; }
    if (peers.size < this.plan.limit) { peers.push({ keys: s.keys, rows: [s] }); return 0; }
    if (this.compare(s.keys, peers.max!.keys) > 0) { this.live--; return -1; }
    const gone = peers.max!.rows.length;
    peers.replaceMax({ keys: s.keys, rows: [s] });
    this.live -= gone;
    return gone;
  };
  private *slots(): Generator<Slot> { for (const t of this.tops) if (t !== undefined) { yield* t.heap.items; yield* t.ties; for (const p of t.peers.items) yield* p.rows; } }
  /** Copies what is still wanted once that is less than half of what is stored. */
  private compact(): void {
    if (this.stored <= this.live * 2) return;
    const all = [...this.slots()], from: Kept = { batch: gatherRows(this.plan.input.schema, all.map((s) => s.from.batch), all.map((s) => s.index)) };
    all.forEach((s, i) => { s.from = from; s.index = i; });
    this.stored = all.length;
    if (this.memory.limited) this.storedBytes = batchBytes(from.batch.columns);
  }
  /** The rows of a partition in order, each with its rank. */
  private *ranked({ heap, ties, peers }: Top): Generator<[Slot, number]> {
    const { func } = this.plan;
    if (func === 'dense_rank') { let rank = 0; for (const p of peers.drain()) { rank++; for (const s of p.rows) yield [s, rank]; } return; }
    let rank = 0, before: Slot | null = null;
    for (const [i, s] of heap.drain().entries()) {
      if (func === 'row_number' || before === null || this.compare(before.keys, s.keys) !== 0) rank = i + 1;
      before = s;
      yield [s, rank];
    }
    for (const s of ties) yield [s, rank];
  }
  *finish(batchSize: number): Generator<RecordBatch, void, undefined> {
    const { by, plan, partitions } = this, sorted = sortIndices(partitions.keys().map((values, i) => ({ values, descending: by[i]!.descending, nullsFirst: by[i]!.nullsFirst })), partitions.size);
    let slots: Slot[] = [], ranks: number[] = [];
    const flush = (): RecordBatch => {
      const b = gatherRows(plan.input.schema, slots.map((s) => s.from.batch), slots.map((s) => s.index)), r = new Vector(D.UInt64, ranks.length, Float64Array.from(ranks));
      slots = [];
      ranks = [];
      return plan.ranking === null ? b : new RecordBatch(plan.schema, [...b.columns, r], b.numRows);
    };
    for (const id of sorted) for (const [s, rank] of this.ranked(this.tops[id]!)) { slots.push(s); ranks.push(rank); if (slots.length === batchSize) yield flush(); }
    if (slots.length > 0) yield flush();
  }
}
