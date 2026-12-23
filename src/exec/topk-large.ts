/* Finding the first rows of a sort order when many of them are wanted. */
import { type RecordBatch, concatBatches } from '../arrow/batch.ts';
import type { DataType } from '../arrow/datatype.ts';
import { batchBytes } from '../arrow/size.ts';
import type { Raw } from '../arrow/vector.ts';
import type { TaskContext } from '../physical/plan.ts';
import { sortInSteps } from './sort-steps.ts';
import { CHUNK, Scanner, type TopKOptions, compareRows, rawOrder, tellOthers } from './topk.ts';

/** From how many wanted rows on it is faster to gather rows and sort them now and then than to keep the best ones in order all the time. */
export const MANY = 2000;
/** Rows gathered at least before those that are not wanted are thrown away. */
const GATHER = 1 << 16;

/** Keeps rows that may be among the first, and now and then only those that are. */
export class LargeTopK {
  private readonly o: TopKOptions;
  private readonly ctx: TaskContext;
  private readonly types: readonly DataType[];
  private readonly compare: (a: readonly Raw[], b: readonly Raw[]) => number;
  private readonly scanner: Scanner;
  private batches: RecordBatch[] = [];
  private rows = 0;
  private bytes = 0;
  /** Keys of the last row still wanted, once there are enough rows. */
  private worst: readonly Raw[] | null = null;
  constructor(o: TopKOptions, ctx: TaskContext) {
    this.o = o;
    this.ctx = ctx;
    this.types = o.keys.map((k) => k.expr.typeOf(o.schema));
    this.compare = compareRows(o.keys.map((k, i) => rawOrder(k, this.types[i]!)));
    this.scanner = new Scanner(o.keys[0]!, this.types[0]!);
  }
  async insert(b: RecordBatch): Promise<void> {
    const some = this.wanted(b), { memory, fetch, counter } = this.o;
    if (some.numRows === 0) return;
    counter?.add(some.numRows);
    this.batches.push(some);
    this.rows += some.numRows;
    if (memory.limited) memory.mustResize((this.bytes += batchBytes(some.columns)));
    if (this.rows >= fetch + Math.max(fetch, GATHER)) await this.cut();
  }
  /** The rows that do not come after the last one still wanted, as far as the first key tells. */
  private wanted(b: RecordBatch): RecordBatch {
    const { keys, shared } = this.o, { worst } = this, limit = shared.keys !== null && (worst === null || this.compare(shared.keys, worst) < 0) ? shared.keys : worst;
    if (limit === null || b.numRows === 0) return b;
    // Among rows that are equal in all keys the first ones win. Those of other partitions may come first too, and zeros of either sign are the same to them.
    const v = keys[0]!.expr.column(b), strict = keys.length === 1 && limit === worst, out = new Int32Array(b.numRows);
    let n = 0;
    for (let at = 0; at < b.numRows; at += CHUNK) { const k = this.scanner.scan(v, limit[0]!, strict, at, Math.min(b.numRows, at + CHUNK)); out.set(this.scanner.out.subarray(0, k), n); n += k; }
    return n === b.numRows ? b : b.take(out.subarray(0, n));
  }
  private async cut(): Promise<RecordBatch> {
    const { keys, fetch, schema, shared, memory } = this.o, all = concatBatches(schema, this.batches), columns = keys.map((k) => k.expr.column(all));
    this.batches = [];
    const order = await sortInSteps(keys.map((k, i) => ({ values: columns[i]!, descending: k.descending, nullsFirst: k.nullsFirst })), all.numRows, this.ctx), first = all.take(order.subarray(0, fetch));
    this.batches = [first];
    this.rows = first.numRows;
    if (memory.limited) memory.mustResize((this.bytes = batchBytes(first.columns)));
    if (first.numRows === fetch) {
      const last = order[fetch - 1]!;
      this.worst = columns.map((c) => c.get(last));
      tellOthers(shared, keys, this.compare, this.worst, () => first.slice(fetch - 1, 1));
    }
    return first;
  }
  async finish(): Promise<RecordBatch | null> {
    const out = this.rows === 0 ? null : await this.cut(), { shared } = this.o;
    if (--shared.running === 0) shared.filter.markComplete();
    return out;
  }
}
