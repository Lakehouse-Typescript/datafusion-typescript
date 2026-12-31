/* Finding all pairs of rows that a condition holds for by trying each row of one input with all rows of the other. */
import { RecordBatch } from '../arrow/batch.ts';
import { Schema } from '../arrow/datatype.ts';
import { Scalar, Vector } from '../arrow/vector.ts';
import { Column, type PhysicalExpr, SubqueryResults, SubqueryValue, mapUp, some } from '../physical/expr.ts';
import type { TaskContext } from '../physical/plan.ts';
import { type JoinFilter, type Side, passing } from './join-utils.ts';

/** A join condition with the values of one row filled in, tested on many rows of the other input. */
class RowTest {
  private readonly values = new SubqueryResults();
  private readonly expr: PhysicalExpr;
  private readonly fixed: readonly { readonly at: number; readonly from: number }[];
  private readonly schema: Schema;
  private readonly columns: readonly number[];
  private readonly evaluateAsync: JoinFilter['evaluateAsync'];
  /** Lambdas and extracted async calls need the original column positions. */
  private readonly repeats: boolean;
  constructor(f: JoinFilter, one: Side) {
    this.evaluateAsync = f.evaluateAsync;
    this.repeats = this.evaluateAsync !== null || some(f.expr, (x) => x.kind === 'lambda');
    if (this.repeats) { this.expr = f.expr; this.schema = f.schema; this.fixed = f.columns.flatMap((c, i) => (c.side === one ? [{ at: i, from: c.index }] : [])); this.columns = f.columns.map((c) => (c.side === one ? -1 : c.index)); return; }
    const { fields } = f.schema, position = new Map<number, number>(), fixed: { at: number; from: number }[] = [], columns: number[] = [];
    f.columns.forEach((c, i) => { if (c.side === one) fixed.push({ at: i, from: c.index }); else { position.set(i, columns.length); columns.push(c.index); } });
    this.expr = mapUp(f.expr, (x) => { if (x.kind !== 'column') return x; const at = position.get(x.index); return at === undefined ? new SubqueryValue(x.index, fields[x.index]!, this.values) : new Column(x.name, at); });
    this.fixed = fixed; this.columns = columns;
    this.schema = new Schema(f.columns.flatMap((c, i) => (c.side === one ? [] : [fields[i]!])), f.schema.metadata);
  }
  /** The columns of the many rows that the condition reads. */
  view(b: RecordBatch): RecordBatch { return new RecordBatch(this.schema, this.columns.map((i, at) => (i < 0 ? Vector.empty(this.schema.fields[at]!.type) : b.columns[i]!)), b.numRows); }
  use(b: RecordBatch, row: number): void { for (const { at, from } of this.fixed) this.values.set(at, Scalar.fromVector(b.columns[from]!, row)); }
  /** Positions of the rows that pass; null for all. */
  test(view: RecordBatch, ctx: TaskContext): Int32Array | null | Promise<Int32Array | null> {
    if (!this.repeats) return passing(this.expr.evaluate(view));
    const columns = view.columns.slice();
    for (const { at } of this.fixed) columns[at] = this.values.get(at)!.toVector(view.numRows);
    const batch = new RecordBatch(this.schema, columns, view.numRows);
    return this.evaluateAsync === null ? passing(this.expr.evaluate(batch)) : this.evaluateAsync(batch, ctx).then(passing);
  }
}
/** Receives pairs of rows in order: by left row, then by right row. The arrays are used again afterwards. */
export type PairSink = (li: Int32Array, ri: Int32Array) => void;
/** Which rows have a partner: one byte per row, null if nobody asks. */
export interface Seen { readonly left: Uint8Array | null; readonly right: Uint8Array | null }

const WINDOW = 8192;
/**
 * Tries a batch of the right input with all of the left one. The rows that are taken one at a time are those of the input
 * for which that means fewer steps, since every step handles many rows at once.
 */
export class PairFinder {
  private readonly left: RecordBatch;
  private readonly windows: readonly RecordBatch[];
  private readonly byLeft: RowTest | null;
  private readonly byRight: RowTest | null;
  private readonly li: Int32Array;
  private readonly ri: Int32Array;
  private n = 0;
  constructor(left: RecordBatch, filter: JoinFilter | null, size: number) {
    this.left = left;
    this.byLeft = filter === null ? null : new RowTest(filter, 'left');
    this.byRight = filter === null ? null : new RowTest(filter, 'right');
    this.windows = Array.from({ length: Math.ceil(left.numRows / WINDOW) }, (_, i) => left.slice(i * WINDOW, Math.min(WINDOW, left.numRows - i * WINDOW)));
    this.li = new Int32Array(size); this.ri = new Int32Array(size);
  }
  private flush(sink: PairSink): void { if (this.n > 0) sink(this.li.subarray(0, this.n), this.ri.subarray(0, this.n)); this.n = 0; }
  /** Pairs up one left row with the given right rows, `null` for all `count` of them. */
  private add(l: number, rows: Int32Array | null, count: number, sink: PairSink): void {
    const { li, ri } = this, size = li.length;
    for (let at = 0; at < count;) {
      const k = Math.min(count - at, size - this.n), to = this.n + k;
      li.fill(l, this.n, to);
      if (rows !== null) ri.set(rows.subarray(at, at + k), this.n); else for (let i = this.n, r = at; i < to; i++) ri[i] = r++;
      at += k;
      this.n = to;
      if (to === size) this.flush(sink);
    }
  }
  /** Finds all pairs with rows of `b`. Without a sink, rows are done with as soon as they have one partner. */
  async run(b: RecordBatch, { left, right }: Seen, sink: PairSink | null, ctx: TaskContext): Promise<void> {
    const l = this.left.numRows, r = b.numRows;
    if (l === 0 || r === 0) return;
    if (this.byLeft === null || this.byRight === null) {
      left?.fill(1); right?.fill(1);
      if (sink === null) return;
      for (let i = 0; i < l; i++) { this.add(i, null, r, sink); if ((i & 63) === 63) await ctx.breathe(); }
      this.flush(sink);
    } else if (l <= r * this.windows.length) await this.eachLeft(this.byLeft, b, left, right, sink, ctx);
    else await this.eachRight(this.byRight, b, left, right, sink, ctx);
  }
  private async eachLeft(t: RowTest, b: RecordBatch, left: Uint8Array | null, right: Uint8Array | null, sink: PairSink | null, ctx: TaskContext): Promise<void> {
    const view = t.view(b), l = this.left.numRows, r = b.numRows;
    let open = r;
    for (let i = 0; i < l; i++) {
      if (sink === null && left !== null && left[i] === 1) continue;
      if ((i & 15) === 15) await ctx.breathe();
      t.use(this.left, i);
      const result = t.test(view, ctx), rows = result instanceof Promise ? await result : result, n = rows === null ? r : rows.length;
      if (n === 0) continue;
      if (left !== null) left[i] = 1;
      if (right !== null) {
        if (rows === null) { right.fill(1); open = 0; } else for (let k = 0; k < n; k++) { const j = rows[k]!; open -= 1 - right[j]!; right[j] = 1; }
        if (sink === null && open === 0) return;
      }
      if (sink !== null) this.add(i, rows, n, sink);
    }
    if (sink !== null) this.flush(sink);
  }
  private async eachRight(t: RowTest, b: RecordBatch, left: Uint8Array | null, right: Uint8Array | null, sink: PairSink | null, ctx: TaskContext): Promise<void> {
    const r = b.numRows, found = new Array<Int32Array | null>(r);
    for (let w = 0; w < this.windows.length; w++) {
      const part = this.windows[w]!, base = w * WINDOW, n = part.numRows, view = t.view(part), counts = new Int32Array(n + 1);
      for (let j = 0; j < r; j++) {
        if (sink === null && right !== null && right[j] === 1) continue;
        if ((j & 15) === 15) await ctx.breathe();
        t.use(b, j);
        const result = t.test(view, ctx), rows = (found[j] = result instanceof Promise ? await result : result);
        if (rows === null || rows.length > 0) { if (right !== null) right[j] = 1; }
        if (left !== null) { if (rows === null) left.fill(1, base, base + n); else for (let k = 0; k < rows.length; k++) left[base + rows[k]!] = 1; }
        if (sink !== null) { if (rows === null) for (let i = 0; i < n; i++) counts[i + 1]!++; else for (let k = 0; k < rows.length; k++) counts[rows[k]! + 1]!++; }
      }
      if (sink !== null) { this.emitByLeft(found, base, counts, sink); }
    }
    if (sink !== null) this.flush(sink);
  }
  /** The pairs are sorted by right row. Emit them in left row order. */
  private emitByLeft(found: readonly (Int32Array | null)[], base: number, counts: Int32Array, sink: PairSink): void {
    const n = counts.length - 1;
    for (let i = 0; i < n; i++) { counts[i + 1]! += counts[i]!; }
    const ri = new Int32Array(counts[n]!), next = counts.slice();
    for (let j = 0; j < found.length; j++) {
      const rows = found[j]!;
      if (rows === null) {
        for (let i = 0; i < n; i++) { ri[next[i]!++] = j; }
      } else {
        for (let k = 0; k < rows.length; k++) { ri[next[rows[k]!]!++] = j; }
      }
    }
    for (let i = 0; i < n; i++) {
      const from = counts[i]!, to = counts[i + 1]!;
      if (to > from) { this.add(base + i, ri.subarray(from, to), to - from, sink); }
    }
  }
}
