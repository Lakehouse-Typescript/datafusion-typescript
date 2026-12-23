// Ported from Apache DataFusion's physical-plan/sorts/merge.rs and sort_preserving_merge.rs (Apache-2.0).
/* Merging streams that are each sorted already. */
import { RecordBatch, concatBatches } from '../arrow/batch.ts';
import { type DataType, type Schema, valueType } from '../arrow/datatype.ts';
import { batchBytes, rowBytes, sizeExact } from '../arrow/size.ts';
import type { Vector } from '../arrow/vector.ts';
import { internalErr } from '../util/errors.ts';
import { type Ordering, type OrderingRequirements, hardRequirement, orderingText } from '../physical/equivalence.ts';
import type { PhysicalExpr, PhysicalSortKey } from '../physical/expr.ts';
import { UnknownPartitioning } from '../physical/partitioning.ts';
import { type Cardinality, type DisplayFormat, ExecutionPlan, type LimitBehavior, PlanProperties, type TaskContext } from '../physical/plan.ts';
import { type Statistics, type StatisticsOf, limitStatistics } from '../physical/statistics.ts';
import { mixPartitions } from './batches.ts';
import { limited } from './limit.ts';
import type { MemoryReservation } from './memory.ts';
import { type ProjectionExec, projectionOver } from './project.ts';
import { keysThroughProjection } from './sort.ts';
import { type RawOrder, rawOrder, sortNumbers } from './topk.ts';

/** A batch of one input, with its sort keys and the row to read next. */
class Head {
  readonly batch: RecordBatch;
  readonly columns: readonly Vector[];
  readonly numbers: readonly (Float64Array | null)[];
  at = 0;
  /** First row that is not in an earlier output batch. */
  from = 0;
  /** Memory for the batch, and for its keys while they are compared. */
  bytes = 0;
  keyBytes = 0;
  constructor(batch: RecordBatch, keys: readonly PhysicalSortKey[], types: readonly DataType[]) {
    this.batch = batch;
    this.columns = keys.map((k) => k.expr.column(batch));
    this.numbers = this.columns.map((c, i) => sortNumbers(c, keys[i]!, types[i]!));
  }
  reserve(m: MemoryReservation): void {
    const { batch, columns } = this, bytes = batchBytes(batch.columns), keyBytes = columns.length === 1 ? batchBytes(columns) : rowBytes(columns, batch.numRows);
    m.mustGrow(bytes + keyBytes);
    this.bytes = bytes;
    this.keyBytes = keyBytes;
  }
}
/**
 * A tournament between the inputs: `losers[0]` is the winner, and each other node holds the one who lost there. Of equal
 * rows, those of the earlier input win, except in the final, where the input that won less often during the tie does.
 */
class Tournament {
  private readonly orders: readonly RawOrder[];
  private readonly heads: (Head | null)[];
  private readonly fair: boolean;
  private readonly losers: Int32Array;
  /** The last batch each input finished, for its last key. */
  readonly before: (Head | null)[];
  private tied = false;
  private readonly wins: Int32Array;
  constructor(heads: (Head | null)[], orders: readonly RawOrder[], fair: boolean) {
    const n = heads.length;
    this.heads = heads;
    this.orders = orders;
    this.fair = fair;
    this.before = heads.map(() => null);
    this.wins = new Int32Array(n);
    this.losers = new Int32Array(n).fill(-1);
    for (let i = 0; i < n; i++) {
      let winner = i, node = (n + i) >> 1;
      while (node !== 0 && this.losers[node] !== -1) {
        const other = this.losers[node]!;
        if (this.loses(winner, other)) { this.losers[node] = winner; winner = other; }
        node >>= 1;
      }
      this.losers[node] = winner;
    }
  }
  get winner(): number { return this.losers[0]!; }
  private compare(a: Head, i: number, b: Head, j: number): number {
    const { orders } = this;
    for (let k = 0; k < orders.length; k++) {
      const p = a.numbers[k]!, q = b.numbers[k]!;
      if (p !== null && q !== null) { const x = p[i]!, y = q[j]!; if (x < y) return -1; if (x > y) return 1; } else { const c = orders[k]!(a.columns[k]!.get(i), b.columns[k]!.get(j)); if (c !== 0) return c; }
    }
    return 0;
  }
  private loses(a: number, b: number): boolean {
    const x = this.heads[a]!, y = this.heads[b]!;
    if (x === null) return true;
    if (y === null) return false;
    const c = this.compare(x, x.at, y, y.at);
    return c > 0 || (c === 0 && a > b);
  }
  /** Finds the next winner after the last one moved on. */
  next(): void {
    const { losers, heads } = this;
    let winner = losers[0]!, node = (heads.length + winner) >> 1;
    for (; node > 1; node >>= 1) { const other = losers[node]!; if (this.loses(winner, other)) { losers[node] = winner; winner = other; } }
    if (node === 1) {
      const other = losers[1]!, x = heads[winner]!, y = heads[other]!, c = x === null ? 1 : y === null ? -1 : this.compare(x, x.at, y, y.at);
      if (c === 0 ? (this.fair ? this.yields(winner, other) : winner > other) : c > 0) { losers[1] = winner; winner = other; }
      if (c !== 0) this.tied = false;
    }
    losers[0] = winner;
  }
  /** Whether the winner lets the other input go first in a tie. */
  private yields(winner: number, other: number): boolean {
    if (!this.tied) { this.tied = true; this.wins.fill(0); }
    if (winner !== this.losers[0]) return other < winner;
    const { wins } = this;
    wins[winner] = this.repeats(winner) ? wins[winner]! + 1 : 0;
    return wins[winner]! > wins[other]! || (wins[winner] === wins[other] && winner > other);
  }
  /** Whether an input's row equals the one before it. */
  private repeats(i: number): boolean {
    const h = this.heads[i]!, b = this.before[i]!;
    return h.at > 0 ? this.compare(h, h.at, h, h.at - 1) === 0 : b !== null && this.compare(h, 0, b, b.batch.numRows - 1) === 0;
  }
}
/** Collects the rows of an output batch. Those of one input batch are next to each other there. */
class Gatherer {
  private readonly schema: Schema;
  private heads: Head[] = [];
  private readonly source: Int32Array;
  private readonly row: Int32Array;
  private readonly last: (Head | null)[];
  private readonly slot: Int32Array;
  private readonly memory: MemoryReservation | null;
  size = 0;
  constructor(schema: Schema, capacity: number, inputs: number, memory: MemoryReservation | null) { this.schema = schema; this.memory = memory; this.source = new Int32Array(capacity); this.row = new Int32Array(capacity); this.last = new Array<Head | null>(inputs).fill(null); this.slot = new Int32Array(inputs); }
  push(input: number, h: Head): void {
    if (this.last[input] !== h) { this.last[input] = h; this.slot[input] = this.heads.length; this.heads.push(h); }
    this.source[this.size] = this.slot[input]!;
    this.row[this.size++] = h.at;
  }
  take(): RecordBatch {
    const { heads, size, source, row } = this, counts = new Int32Array(heads.length);
    for (let i = 0; i < size; i++) counts[source[i]!]!++;
    const parts = heads.map((h, i) => h.batch.slice(h.from, counts[i]!));
    let out = parts[0]!;
    if (parts.length > 1) {
      const shift = new Int32Array(heads.length), order = new Int32Array(size);
      for (let i = 0, at = 0; i < heads.length; i++) { shift[i] = at - heads[i]!.from; at += counts[i]!; }
      for (let i = 0; i < size; i++) order[i] = row[i]! + shift[source[i]!]!;
      out = concatBatches(this.schema, parts).take(order);
    }
    heads.forEach((h, i) => { h.from += counts[i]!; if (h.from === h.batch.numRows) this.memory?.shrink(h.bytes); });
    this.heads = [];
    this.last.fill(null);
    this.size = 0;
    return out;
  }
}

export interface MergeOptions {
  readonly fetch?: number | null;
  /** Takes turns between inputs that offer equal rows, instead of emptying the first one first. */
  readonly fair?: boolean;
  /** Rows per output batch. */
  readonly batchSize?: number;
  /** Ends an output batch early once it has about this many bytes. */
  readonly maxBytes?: number | null;
  /** Pays for the batches that are being merged, and is empty afterwards. */
  readonly memory?: MemoryReservation | null;
}
/** Merges sorted streams into one, reading a batch of each at a time. */
export async function* mergeSorted(inputs: readonly AsyncGenerator<RecordBatch, void, undefined>[], keys: readonly PhysicalSortKey[], schema: Schema, ctx: TaskContext, { fetch = null, fair = true, batchSize = ctx.batchSize, maxBytes = null, memory: m = null }: MergeOptions): AsyncGenerator<RecordBatch, void, undefined> {
  const memory = m?.limited === true ? m : null;
  try {
    if (inputs.length === 0 || fetch === 0) return;
    const types = keys.map((k) => valueType(k.expr.typeOf(schema))), heads: (Head | null)[] = inputs.map(() => null), rowSize = new Float64Array(inputs.length);
    const read = async (i: number): Promise<void> => {
      heads[i] = null;
      for (;;) {
        const r = await inputs[i]!.next();
        if (r.done) return;
        if (r.value.numRows === 0) continue;
        const h = new Head(r.value, keys, types);
        if (memory !== null) h.reserve(memory);
        if (maxBytes !== null) rowSize[i] = Math.ceil(batchBytes(r.value.columns) / r.value.numRows);
        heads[i] = h;
        return;
      }
    };
    await Promise.all(inputs.map((_, i) => read(i)));
    const t = new Tournament(heads, keys.map((k, i) => rawOrder(k, types[i]!)), fair), out = new Gatherer(schema, batchSize, inputs.length, memory), most = maxBytes ?? Infinity;
    const take = (): RecordBatch => { const b = out.take(); if (ctx.measures) sizeExact(b.columns); return b; };
    let left = fetch ?? Infinity, bytes = 0;
    for (;;) {
      const { winner } = t, h = heads[winner]!;
      if (h === null) break;
      out.push(winner, h);
      bytes += rowSize[winner]!;
      if (out.size === left) break;
      if (out.size === batchSize || bytes >= most) { left -= out.size; bytes = 0; yield take(); }
      if (++h.at === h.batch.numRows) { t.before[winner] = h; memory?.shrink(h.keyBytes); await read(winner); }
      t.next();
    }
    if (out.size > 0) yield take();
  } finally { await Promise.all(inputs.map((g) => g.return())); memory?.free(); }
}

/** Merges sorted partitions into one sorted partition. */
export class SortPreservingMergeExec extends ExecutionPlan {
  readonly name = 'SortPreservingMergeExec';
  readonly keys: Ordering;
  readonly input: ExecutionPlan;
  override readonly fetch: number | null;
  constructor(keys: Ordering, input: ExecutionPlan, fetch: number | null = null) { super(); this.keys = keys; this.input = input; this.fetch = fetch; }
  get children(): readonly ExecutionPlan[] { return [this.input]; }
  withChildren(c: readonly ExecutionPlan[]): ExecutionPlan { return new SortPreservingMergeExec(this.keys, c[0]!, this.fetch); }
  override withFetch(fetch: number | null): ExecutionPlan { return new SortPreservingMergeExec(this.keys, this.input, fetch); }
  protected computeProperties(): PlanProperties {
    const { properties: p } = this.input, eq = this.input.equivalence.clone(), many = p.partitioning.count > 1;
    if (many) eq.clearOrderings();
    eq.clearPerPartitionConstants();
    eq.addOrdering(this.keys);
    return new PlanProperties(eq, new UnknownPartitioning(1), { emission: p.emission, boundedness: p.boundedness, eager: many || p.eager, cooperative: many || p.cooperative });
  }
  display(format: DisplayFormat): string {
    const { keys, fetch } = this;
    return format === 'tree' ? `${fetch === null ? '' : `limit=${fetch}\n`}${keys.map((k) => k.sql()).join(', ')}` : `SortPreservingMergeExec: [${orderingText(keys)}]${fetch === null ? '' : `, fetch=${fetch}`}`;
  }
  override benefitsFromPartitioning(): readonly boolean[] { return [false]; }
  override inputOrdering(): readonly (OrderingRequirements | null)[] { return [hardRequirement(this.keys)]; }
  override maintainsOrder(): readonly boolean[] { return [true]; }
  override expressions(): readonly PhysicalExpr[] { return this.keys.map((k) => k.expr); }
  override get limitBehavior(): LimitBehavior { return 'merge'; }
  override get cardinality(): Cardinality { return this.fetch === null ? 'equal' : 'lowerEqual'; }
  override statistics(_partition: number | null, of: StatisticsOf): Statistics { return limitStatistics(of(this.input), this.fetch); }
  override swapWithProjection(p: ProjectionExec): ExecutionPlan | null {
    const keys = keysThroughProjection(this.keys, p);
    return keys === null ? null : new SortPreservingMergeExec(keys, projectionOver(p, this.input), this.fetch);
  }
  protected run(partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
    const { input, keys, fetch } = this, n = input.partitioning.count;
    if (n === 0) throw internalErr('SortPreservingMergeExec requires at least one input partition');
    if (n === 1) return fetch === null ? input.execute(0, ctx) : limited(input.execute(0, ctx), 0, fetch);
    mixPartitions(input, ctx);
    return mergeSorted(Array.from({ length: n }, (_, i) => input.execute(i, ctx)), keys, this.schema, ctx, { fetch, memory: ctx.reserve(`SortPreservingMergeExec[${partition}]`) });
  }
}
