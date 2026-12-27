// Ported from Apache DataFusion's physical-plan/aggregates/topk (Apache-2.0).
/* The first few groups by their smallest or largest value, without keeping the others. */
import { RecordBatch } from '../arrow/batch.ts';
import { cmpRaw, cmpStr, cmpTotal } from '../arrow/compare.ts';
import { type DataType, isFloat, isInteger, isString, valueType } from '../arrow/datatype.ts';
import { keyText, withoutNegZero } from '../arrow/intern.ts';
import { type Raw, Vector } from '../arrow/vector.ts';
import type { TaskContext } from '../physical/plan.ts';
import { Timers } from './aggregate-metrics.ts';
import { type AggregateExec, type GroupLimit, readsState } from './aggregate.ts';
import { splitBatch } from './batches.ts';
import { numbersOf } from './topk.ts';

interface Group { readonly key: Raw; value: Raw; /** Position in the heap, or -1 for a group that has only nulls so far. */ at: number; /** Reused by later groups, like the memory it stands for. */ readonly slot: number }
const plain = (a: number | bigint, b: number | bigint): number => (a < b ? -1 : a > b ? 1 : 0);
/** Groups with their best values. The worst of them is at the root of a heap, to be replaced by better ones. */
class TopGroups {
  private readonly limit: number;
  private readonly descending: boolean;
  private readonly heap: Group[] = [];
  private readonly groups = new Map<unknown, Group>();
  private readonly free: number[] = [];
  private slots = 0;
  private nulls = 0;
  /** Positive if the first value is worse. */
  private readonly worse: (a: Raw, b: Raw) => number;
  /** Rows are only skipped if plain comparison says so, which NaN is never part of. */
  private readonly skips: (a: Raw, b: Raw) => boolean;
  private readonly keyOf: (k: Raw) => unknown;
  constructor(limit: number, descending: boolean, keys: DataType, values: DataType) {
    const t = valueType(values), sign = descending ? -1 : 1, order = (isFloat(t) ? cmpTotal : isString(t) ? cmpStr : isInteger(t) ? plain : (a: Raw, b: Raw) => cmpRaw(t, a, b)) as (a: Raw, b: Raw) => number;
    this.limit = limit;
    this.descending = descending;
    this.worse = (a, b) => sign * order(a, b);
    this.skips = isFloat(t) ? (a, b) => (descending ? (a as number) < (b as number) : (a as number) > (b as number)) : (a, b) => this.worse(a, b) > 0;
    this.keyOf = valueType(keys).kind === 'Interval' ? keyText : (k) => k;
  }
  get size(): number { return this.groups.size; }
  add(keys: Vector, values: Vector, from: number, to: number): void {
    const numbers = values.nullCount === 0 && this.nulls === 0 ? numbersOf(values) : null;
    if (numbers !== null) { this.addNumbers(keys, numbers, from, to); return; }
    for (let i = from; i < to; i++) {
      const v = values.get(i);
      if (v === null) this.addNull(keys.get(i));
      else if (this.heap.length >= this.limit && this.skips(v, this.heap[0]!.value)) { if (this.nulls > 0) this.forgetNull(this.keyOf(keys.get(i))); } else this.addValue(keys.get(i), v);
    }
  }
  private addNumbers(keys: Vector, d: ArrayLike<number>, from: number, to: number): void {
    const { heap, limit, descending } = this;
    let i = from;
    while (i < to && heap.length < limit) { this.addValue(keys.get(i), d[i]!); i++; }
    if (i >= to) return;
    let worst = heap[0]!.value as number;
    for (; i < to; i++) {
      const v = d[i]!;
      if (descending ? v < worst : v > worst) continue;
      this.addValue(keys.get(i), v);
      worst = heap[0]!.value as number;
    }
  }
  private addValue(key: Raw, value: Raw): void {
    const { heap, groups, limit } = this, k = this.keyOf(key), old = groups.get(k);
    if (old !== undefined) {
      if (old.at >= 0) { if (this.worse(value, old.value) < 0) { old.value = value; this.down(old.at); } return; }
      this.remove(k, old);
      this.nulls--;
    }
    if (heap.length >= limit) {
      // The numeric filters let NaN and both signs of zero through. Check the heap's total order before evicting a group.
      if (this.worse(value, heap[0]!.value) > 0) return;
      this.remove(this.keyOf(heap[0]!.key), heap[0]!);
      heap[0] = this.insert(k, key, value, 0);
      this.down(0);
      return;
    }
    heap.push(this.insert(k, key, value, heap.length));
    this.up(heap.length - 1);
  }
  /** Remembers a group without values, unless there are enough of them. */
  private addNull(key: Raw): void {
    const k = this.keyOf(key);
    if (this.groups.has(k) || this.nulls >= this.limit) return;
    this.insert(k, key, null, -1);
    this.nulls++;
  }
  private forgetNull(k: unknown): void {
    const g = this.groups.get(k);
    if (g === undefined || g.at >= 0) return;
    this.remove(k, g);
    this.nulls--;
  }
  private insert(k: unknown, key: Raw, value: Raw, at: number): Group { const g = { key, value, at, slot: this.free.pop() ?? this.slots++ }; this.groups.set(k, g); return g; }
  private remove(k: unknown, g: Group): void { this.groups.delete(k); this.free.push(g.slot); }
  private swap(a: number, b: number): void { const { heap } = this, x = heap[a]!, y = heap[b]!; heap[a] = y; heap[b] = x; y.at = a; x.at = b; }
  private up(i: number): void {
    while (i > 0) { const p = (i - 1) >> 1; if (this.worse(this.heap[i]!.value, this.heap[p]!.value) <= 0) return; this.swap(i, p); i = p; }
  }
  private down(i: number): void {
    const { heap } = this;
    for (;;) {
      let best = i;
      for (let c = 2 * i + 1; c <= 2 * i + 2 && c < heap.length; c++) if (this.worse(heap[c]!.value, heap[best]!.value) > 0) best = c;
      if (best === i) return;
      this.swap(best, i);
      i = best;
    }
  }
  /** Takes all groups out: best values first, then those that have none. */
  drain(): Group[] {
    const { heap } = this, out: Group[] = [];
    while (heap.length > 0) { this.swap(0, heap.length - 1); out.push(heap.pop()!); this.down(0); }
    return [...out.reverse(), ...[...this.groups.values()].filter((g) => g.value === null).sort((a, b) => a.slot - b.slot)];
  }
}

export async function* topGroups(plan: AggregateExec, { limit, descending }: GroupLimit & { readonly kind: 'top' }, partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  const { input, schema, aggregates: [call] } = plan, key = plan.groupBy.exprs[0]!.expr, keyType = schema.fields[0]!.type, types = schema.fields.map((f) => f.type), timers = ctx.analyze ? new Timers(plan, partition, ctx) : null;
  const value = call === undefined || readsState(plan.mode) ? null : call.args[0]!, top = new TopGroups(limit, descending, keyType, types.at(-1)!);
  let nullKey = false;
  for await (const b of input.execute(partition, ctx)) {
    const stopIds = timers?.groupIds?.time(), keys = withoutNegZero(key.column(b));
    stopIds?.();
    const all = timers?.arguments?.time(), one = timers?.calls[0]?.arguments.time(), values = call === undefined ? keys : value === null ? b.columns[1]! : value.column(b);
    one?.();
    all?.();
    const stop = timers?.topK?.time();
    if (call !== undefined || keys.nullCount === 0) top.add(keys, values, 0, b.numRows);
    else { nullKey = true; const rows = validRows(keys), some = keys.take(rows); top.add(some, some, 0, rows.length); }
    stop?.();
    await ctx.breathe();
  }
  if (top.size === 0 && !nullKey) return;
  const stop = timers?.emitting?.time(), groups = top.drain(), found = groups.map((g) => g.key);
  if (nullKey) found.push(null);
  const columns = [Vector.from(types[0]!, found), ...(call === undefined ? [] : [Vector.from(types[1]!, groups.map((g) => g.value))])];
  stop?.();
  yield* splitBatch(new RecordBatch(schema, columns, found.length), ctx.batchSize);
}
function validRows(v: Vector): Int32Array {
  const out = new Int32Array(v.length - v.nullCount);
  for (let i = 0, k = 0; i < v.length; i++) if (v.isValid(i)) out[k++] = i;
  return out;
}
