// Ported from Apache DataFusion's physical-plan/joins/{symmetric_hash_join,stream_join_utils}.rs (Apache-2.0).
/* Running a symmetric hash join: batches are read from both sides in turn, and each is joined with what the other side has so far. */
import { RecordBatch, concatBatches } from '../arrow/batch.ts';
import { DataType as D, type Schema } from '../arrow/datatype.ts';
import { KeyTable } from '../arrow/intern.ts';
import { batchSize, tableBytes } from '../arrow/size.ts';
import { Scalar, Vector, andValidity } from '../arrow/vector.ts';
import { Interval } from '../logical/interval.ts';
import type { JoinType } from '../logical/plan.ts';
import type { PhysicalExpr, PhysicalSortKey } from '../physical/expr.ts';
import type { TaskContext } from '../physical/plan.ts';
import { RangeGraph } from '../physical/ranges.ts';
import { planErr } from '../util/errors.ts';
import { splitBatch } from './batches.ts';
import { keyOrder } from './join-keys.ts';
import { rowsWhere } from './join-rows.ts';
import { type SymmetricHashJoinExec, sortedPart } from './join-symmetric.ts';
import { type Side, combine, emitsLeftAtEnd, isExistence, matchPairs, swapType } from './join-utils.ts';

/** Whether rows of a side come out, or are left out, when it is known that no further match can appear. */
const emitsAtEnd = (side: Side, type: JoinType): boolean => emitsLeftAtEnd(side === 'left' ? type : swapType(type));

function grown(a: Int32Array, n: number, fill: number): Int32Array {
  if (n <= a.length) return a;
  const out = new Int32Array(Math.max(n, a.length * 2, 64)).fill(fill, a.length);
  out.set(a);
  return out;
}

/** The rows of one side that may still find a match, by key. Rows are dropped from the front. */
class Half {
  readonly side: Side;
  readonly keys: readonly PhysicalExpr[];
  private readonly nullsMatch: boolean;
  private whole: RecordBatch;
  private recent: RecordBatch[] = [];
  /** How many rows there are, and how many before them were dropped since the table was made. */
  count = 0;
  private dropped = 0;
  /** The rows that a list of them has room for, if it doubles whenever it is full. */
  private space = 0;
  /** The same for the hashes of the longest batch. */
  private hashes = 0;
  private table: KeyTable;
  /** Rows with the same key are chained in their order. All rows are numbered from the start of the table. */
  private first: Int32Array = new Int32Array(0);
  private last: Int32Array = new Int32Array(0);
  private next: Int32Array = new Int32Array(0);
  private visited: Uint8Array | null;
  private li: Int32Array = new Int32Array(0);
  private ri: Int32Array = new Int32Array(0);
  constructor(side: Side, schema: Schema, keys: readonly PhysicalExpr[], nullsMatch: boolean, tracks: boolean) {
    this.side = side; this.keys = keys; this.nullsMatch = nullsMatch;
    this.whole = RecordBatch.empty(schema);
    this.visited = tracks ? new Uint8Array(0) : null;
    this.table = this.newTable();
  }
  private newTable(): KeyTable { return new KeyTable(this.keys.map((k) => k.typeOf(this.whole.schema)), false); }
  get rows(): RecordBatch {
    if (this.recent.length > 0) { this.whole = concatBatches(this.whole.schema, this.whole.numRows === 0 ? this.recent : [this.whole, ...this.recent]); this.recent = []; }
    return this.whole;
  }
  /** Bytes of the rows, of a hash table with their keys, and of a list of those that have found a match. */
  byteSize(): number {
    let seen = 0;
    if (this.visited !== null) for (const x of this.seen(this.count)) seen += x;
    return batchSize(this.rows.columns) + tableBytes(Math.min(this.table.size, this.count), 16) + (this.space + this.hashes) * 8 + tableBytes(seen, 8) + 16 * this.keys.length;
  }
  /** One byte for each row whose key can match, null if all can. */
  private usable(keys: readonly Vector[]): Uint8Array | null { return this.nullsMatch ? null : keys.reduce<Uint8Array | null>((u, k) => andValidity(u, k.validBytes()), null); }
  add(b: RecordBatch): void {
    this.recent.push(b);
    this.index(b);
    this.count += b.numRows;
    if (this.count > this.space) this.space = Math.max(this.space * 2, this.count, 4);
    if (b.numRows > this.hashes) this.hashes = Math.max(this.hashes * 2, b.numRows, 4);
  }
  private index(b: RecordBatch): void {
    const n = b.numRows, base = this.dropped + this.count, keys = this.keys.map((k) => k.column(b)), ids = this.table.intern(keys, n), usable = this.usable(keys);
    const first = (this.first = grown(this.first, this.table.size, -1)), last = (this.last = grown(this.last, this.table.size, -1)), next = (this.next = grown(this.next, base + n, -1));
    if (this.visited !== null && base + n > this.visited.length) { const v = new Uint8Array(next.length); v.set(this.visited); this.visited = v; }
    for (let i = 0; i < n; i++) {
      if (usable !== null && usable[i] === 0) continue;
      const g = ids[i]!, row = base + i;
      if (first[g]! < 0) first[g] = row; else next[last[g]!] = row;
      last[g] = row;
    }
  }
  /** Pairs of a row of this side and one of `probe`, by the rows of `probe` first. */
  pairs(probe: readonly Vector[], n: number): { readonly own: Int32Array; readonly other: Int32Array } {
    const ids = this.table.find(probe, n), usable = this.usable(probe), { first, next, dropped } = this;
    let { li, ri } = this, m = 0;
    for (let i = 0; i < n; i++) {
      const g = ids[i]!;
      if (g < 0 || (usable !== null && usable[i] === 0)) continue;
      let row = first[g]!;
      if (row >= 0 && row < dropped) { while (row >= 0 && row < dropped) row = next[row]!; first[g] = row; }
      for (; row >= 0; row = next[row]!) {
        if (m === li.length) { li = this.li = grown(li, m + 1, 0); ri = this.ri = grown(ri, m + 1, 0); }
        li[m] = row - dropped; ri[m++] = i;
      }
    }
    return { own: li.slice(0, m), other: ri.slice(0, m) };
  }
  /** Notes that rows have found a match. They are counted from row `from` on. */
  visit(rows: Int32Array, from: number): void {
    const v = this.visited, base = this.dropped + from;
    if (v !== null) for (let k = 0; k < rows.length; k++) v[base + rows[k]!] = 1;
  }
  seen(n: number): Uint8Array { return this.visited!.subarray(this.dropped, this.dropped + n); }
  /** Removes the first rows. */
  drop(n: number): void {
    if (n === 0) return;
    this.whole = this.rows.slice(n, this.count - n);
    this.dropped += n;
    this.count -= n;
    if (this.dropped < 1024 || this.dropped < this.count) return;
    // Most of the table is about rows that are gone: make a new one.
    const count = this.count, visited = this.visited?.slice(this.dropped, this.dropped + count) ?? null;
    this.table = this.newTable();
    this.first = this.last = this.next = new Int32Array(0);
    this.visited = visited;
    this.dropped = this.count = 0;
    this.index(this.whole);
    this.count = count;
  }
}

/** Finds the rows for which the filter can no longer be true, given that both sides are sorted. */
class Pruner {
  private readonly graph: RangeGraph;
  private readonly parts: Readonly<Record<Side, { readonly key: PhysicalSortKey; readonly expr: PhysicalExpr; range: Interval }>>;
  constructor(plan: SymmetricHashJoinExec) {
    const { filter, leftOrder, rightOrder } = plan, part = (side: Side, key: PhysicalSortKey): { key: PhysicalSortKey; expr: PhysicalExpr; range: Interval } => {
      const expr = sortedPart(filter!, side, key);
      if (expr === null) throw planErr('Filter does not include the child order');
      return { key, expr, range: Interval.unbounded(expr.typeOf(filter!.schema)) };
    };
    this.parts = { left: part('left', leftOrder![0]!), right: part('right', rightOrder![0]!) };
    this.graph = new RangeGraph(filter!.expr, filter!.schema, [this.parts.left.expr, this.parts.right.expr]);
  }
  /** Every later value of a sorted side lies in this range. */
  private rangeFrom(key: PhysicalSortKey, b: RecordBatch, row: number): Interval {
    const v = Scalar.fromVector(key.expr.column(b.slice(row, 1)), 0), open = Interval.unbounded(v.type).lower;
    return key.descending ? Interval.of(open, v) : Interval.of(v, open);
  }
  /** How many rows at the start of `half` have no use after `probe`, which came from the other side. */
  outdated(half: Half, probe: RecordBatch): number {
    const own = this.parts[half.side], other = this.parts[half.side === 'left' ? 'right' : 'left'], { rows } = half;
    if (rows.numRows === 0 || probe.numRows === 0) return 0;
    own.range = this.rangeFrom(own.key, rows, 0);
    other.range = this.rangeFrom(other.key, probe, probe.numRows - 1);
    this.graph.set(own.expr, own.range);
    this.graph.set(other.expr, other.range);
    this.graph.solve(Interval.TRUE);
    const range = this.graph.get(own.expr)!;
    if (range.equals(own.range)) return 0;
    own.range = range;
    const { key } = own, order = keyOrder([key.expr.column(rows)], [(key.descending ? range.upper : range.lower).toVector(1)], [key], true);
    let low = 0, high = rows.numRows;
    while (low < high) { const at = (low + high) >>> 1; if (order(at, 0) < 0) low = at + 1; else high = at; }
    return low;
  }
}

class Join {
  private readonly plan: SymmetricHashJoinExec;
  readonly halves: Readonly<Record<Side, Half>>;
  private readonly pruner: Pruner | null;
  constructor(plan: SymmetricHashJoinExec) {
    const { left, right, on, type, nullEqualsNull, leftOrder, rightOrder, filter } = plan;
    this.plan = plan;
    this.halves = { left: new Half('left', left.schema, on.map((p) => p[0]), nullEqualsNull, emitsAtEnd('left', type)), right: new Half('right', right.schema, on.map((p) => p[1]), nullEqualsNull, emitsAtEnd('right', type)) };
    this.pruner = leftOrder !== null && rightOrder !== null && filter !== null ? new Pruner(plan) : null;
  }
  /** Joins a batch of one side with the rows of the other. */
  async add(b: RecordBatch, side: Side, ctx: TaskContext): Promise<RecordBatch | null> {
    const own = this.halves[side], other = this.halves[side === 'left' ? 'right' : 'left'], from = own.count, parts: RecordBatch[] = [];
    own.add(b);
    if (other.count > 0) {
      const { type, filter, shape } = this.plan, { rows } = other, found = other.pairs(own.keys.map((k) => k.column(b)), b.numRows), left = side === 'left' ? b : rows, right = side === 'left' ? rows : b;
      let li = side === 'left' ? found.other : found.own, ri = side === 'left' ? found.own : found.other;
      if (filter !== null) { ({ li, ri } = await matchPairs(filter, left, li, right, ri, ctx)); }
      own.visit(side === 'left' ? li : ri, from);
      other.visit(side === 'left' ? ri : li, 0);
      if (li.length > 0 && !isExistence(type)) parts.push(combine(shape.schema, shape.columns, left, li, right, ri, li.length));
    }
    if (this.pruner !== null) {
      const n = this.pruner.outdated(other, b), rest = this.settled(other, n);
      if (rest !== null) parts.push(rest);
      other.drop(n);
    }
    return this.together(parts);
  }
  /** What comes out for the first rows of a side once no more matches can appear for them. */
  private settled(half: Half, n: number): RecordBatch | null {
    const { type, shape: { schema, columns }, left, right } = this.plan, { side } = half;
    if (n === 0 || !emitsAtEnd(side, type)) return null;
    const seen = half.seen(n), isLeft = side === 'left', none = RecordBatch.empty((isLeft ? right : left).schema), { rows } = half;
    const mark = type.endsWith('Mark') ? new Vector(D.Boolean, n, seen.slice()) : null, idx = mark !== null ? null : rowsWhere(seen, type.endsWith('Semi') ? 1 : 0), count = idx?.length ?? n;
    if (count === 0) return null;
    const own = mark === null ? rows : rows.slice(0, n);
    return isLeft ? combine(schema, columns, own, idx, none, null, count, { right: true }, mark) : combine(schema, columns, none, null, own, idx, count, { left: true }, mark);
  }
  finish(): RecordBatch | null { return this.together([this.halves.left, this.halves.right].flatMap((h) => this.settled(h, h.count) ?? [])); }
  private together(parts: readonly RecordBatch[]): RecordBatch | null { return parts.length === 0 ? null : parts.length === 1 ? parts[0]! : concatBatches(this.plan.schema, parts); }
}

/** What the state of a join takes apart from its rows. */
const BASE = 1018;
export async function* runSymmetricJoin(plan: SymmetricHashJoinExec, partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  const join = new Join(plan), m = ctx.analyze ? ctx.metrics(plan) : null, rows = { category: 'rows' } as const;
  const counts = m === null ? null : { left: [m.count('left_input_batches', partition, rows), m.count('left_input_rows', partition, rows)] as const, right: [m.count('right_input_batches', partition, rows), m.count('right_input_rows', partition, rows)] as const };
  const usage = m?.gauge('stream_memory_usage', partition, { category: 'bytes' }) ?? null, memory = ctx.reserve(`SymmetricHashJoinStream[${partition}]`);
  /** Takes memory for all rows that are kept, and for a batch that is about to come out. */
  const keep = (out: RecordBatch | null): void => {
    if (usage === null && !memory.limited) return;
    const bytes = BASE + join.halves.left.byteSize() + join.halves.right.byteSize() + (out === null ? 0 : batchSize(out.columns));
    if (memory.limited) memory.mustResize(bytes);
    if (usage !== null) usage.value = bytes;
  };
  const put = function* (out: RecordBatch): Generator<RecordBatch, void, undefined> {
    keep(out);
    let left = out.numRows;
    for (const b of splitBatch(out, size)) { if ((left -= b.numRows) === 0) keep(null); yield b; }
  };
  const size = ctx.config.bool('execution.enforce_batch_size_in_joins') ? ctx.batchSize : Infinity;
  const inputs = { left: plan.left.execute(partition, ctx), right: plan.right.execute(partition, ctx) }, ended = { left: false, right: false };
  try {
    for (let side: Side = 'right'; ;) {
      const r = await inputs[side].next();
      if (r.done === true) {
        ended[side] = true;
        side = side === 'left' ? 'right' : 'left';
        if (ended[side]) break;
        continue;
      }
      if (r.value.numRows === 0) continue;
      if (counts !== null) { counts[side][0].value++; counts[side][1].value += r.value.numRows; }
      const out = await join.add(r.value, side, ctx);
      keep(null);
      if (out !== null) yield* put(out);
      const next: Side = side === 'left' ? 'right' : 'left';
      if (!ended[next]) side = next;
      await ctx.breathe();
    }
    const out = join.finish();
    if (out !== null) yield* put(out);
  } finally { await inputs.left.return(); await inputs.right.return(); memory.close(); }
}
