// Ported from Apache DataFusion's physical-plan/windows/{window_agg_exec,bounded_window_agg_exec}.rs (Apache-2.0).
/* Runs window functions over a stream of rows, answering each row as soon as its frame is complete. */
import { RecordBatch } from '../arrow/batch.ts';
import { KeyTable } from '../arrow/intern.ts';
import { runMarks } from '../arrow/runs.ts';
import { Vector, concat } from '../arrow/vector.ts';
import type { FunctionSession, WindowEvaluator } from '../functions/types.ts';
import type { PhysicalExpr } from '../physical/expr.ts';
import { type ExecutionPlan, type TaskContext, executeInput } from '../physical/plan.ts';
import { aggregateEvaluator } from './window-aggregate.ts';
import { AggregateWindow, type WindowCallExpr } from './window-expr.ts';
import { type Frames, HeldRows, ORIGIN, type Origin, PART, PEER, framesOf } from './window-frame.ts';
import type { InputOrderMode } from './window.ts';

/** Columns that window functions work on: every expression is computed once per batch. Constants are not kept. */
class Columns {
  readonly exprs: PhysicalExpr[] = [];
  private readonly at = new Map<string, number>();
  add(e: PhysicalExpr): number {
    let i = this.at.get(e.key);
    if (i === undefined) { i = this.exprs.length; this.at.set(e.key, i); this.exprs.push(e); }
    return i;
  }
  of(b: RecordBatch): Vector[] { return this.exprs.map((e) => e.column(b)); }
}
/** Where an argument comes from. */
type Source = { readonly column: number } | { readonly value: (n: number) => Vector };
interface Answer {
  readonly call: WindowCallExpr;
  readonly evaluator: WindowEvaluator;
  readonly frames: Frames | null;
  readonly sources: readonly Source[];
  /** It waits for complete partitions. */
  readonly whole: boolean;
}
/** What the plan computes, for all of its runs. */
class Task {
  readonly calls: readonly WindowCallExpr[];
  readonly session: FunctionSession;
  readonly columns = new Columns();
  readonly order: readonly number[];
  readonly partition: readonly PhysicalExpr[];
  private readonly sources: readonly (readonly Source[])[];
  constructor(calls: readonly WindowCallExpr[], session: FunctionSession) {
    const { columns } = this, { orderBy, partitionBy } = calls[0]!;
    this.calls = calls;
    this.session = session;
    this.partition = partitionBy;
    this.order = orderBy.map((k) => columns.add(k.expr));
    const source = (e: PhysicalExpr): Source => { if (e.kind !== 'literal') return { column: columns.add(e) }; const s = e.value; return { value: (n) => Vector.constant(s.type, s.value, n) }; };
    this.sources = calls.map((c) => [...c.args.map(source), ...(c.filter === null ? [] : [{ column: columns.add(c.filter) }])]);
  }
  answers(held: () => readonly Vector[]): Answer[] {
    const { orderBy } = this.calls[0]!, shared = new Map<string, Frames>(), values = (): Vector => held()[this.order[0]!]!;
    return this.calls.map((call, i) => {
      const isAggregate = call instanceof AggregateWindow, usesFrame = isAggregate || call.func.usesFrame === true, key = String(call.frame);
      let frames = usesFrame ? shared.get(key) ?? null : null;
      if (usesFrame && frames === null) { frames = framesOf(call.frame, orderBy, values); shared.set(key, frames); }
      return { call, evaluator: isAggregate ? aggregateEvaluator(call, this.session) : call.evaluator(), frames, sources: this.sources[i]!, whole: !isAggregate && call.func.streams !== true };
    });
  }
}

/** Rows of consecutive partitions, of which those are kept that later results can need. */
class Lane {
  private readonly answers: readonly Answer[];
  private readonly frames: readonly Frames[];
  private readonly peersMatter: boolean;
  private readonly wholeOnly: boolean;
  private readonly task: Task;
  private held: Vector[] = [];
  private marks: Uint8Array = new Uint8Array(0);
  private origin: Origin = ORIGIN;
  /** Held rows that are answered already. */
  private done = 0;
  private waiting: { readonly columns: readonly Vector[]; readonly marks: Uint8Array }[] = [];
  private waitingRows = 0;
  private startsPartition = false;
  /** ORDER BY values of the last row, to tell where new peers start. */
  private last: readonly Vector[] | null = null;
  constructor(task: Task) {
    this.task = task;
    this.answers = task.answers(() => this.held);
    this.frames = [...new Set(this.answers.flatMap((a) => (a.frames === null ? [] : [a.frames])))];
    this.peersMatter = task.order.length > 0;
    this.wholeOnly = this.answers.some((a) => a.whole || (a.frames !== null && a.call.frame.end.kind === 'following' && a.call.frame.end.value.isNull));
  }
  /** Adds rows. `parts` marks those that start a partition. */
  add(columns: readonly Vector[], parts: Uint8Array): void {
    const n = parts.length, order = this.task.order.map((i) => columns[i]!), peers = this.peersMatter ? runMarks(order, n) : null, marks = new Uint8Array(n);
    for (let i = 0; i < n; i++) marks[i] = parts[i] === 1 ? PART | PEER : peers === null ? 0 : peers[i]!;
    if (marks[0]! < PART) marks[0] = this.last !== null && peers !== null && runMarks(order.map((v, k) => concat([this.last![k]!, v.slice(0, 1)], v.type)), 2)[1] === 1 ? PEER : 0;
    this.last = order.map((v) => v.slice(n - 1, 1));
    this.waiting.push({ columns, marks });
    this.waitingRows += n;
    this.startsPartition ||= parts.includes(1);
  }
  /**
   * Answers what can be answered. `next` holds ORDER BY values of a row that comes after all peers of the last one,
   * though perhaps not in this partition. Nothing follows if `isLast`.
   */
  advance(isLast: boolean, next: readonly Vector[] | null = null): { readonly n: number; readonly columns: Vector[] } | null {
    // Joining rows costs time in proportion to those that are held, so it has to be worth it.
    if (!isLast && next === null && (this.waitingRows * 8 < this.held.length || (this.wholeOnly && !this.startsPartition))) return null;
    if (this.waitingRows > 0) this.join();
    if (this.marks.length === 0) return null;
    const after = next !== null && this.marks.length > 0 && this.isAfter(next) ? next : null;
    const rows = new HeldRows(this.marks, this.origin, isLast ? 'nothing' : after === null ? 'rows' : 'peers'), from = this.done;
    let to = rows.n;
    for (const f of this.frames) to = Math.min(to, f.find(rows, from, after));
    const views = this.answers.map((a) => rows.as(a.sources.map((s) => ('column' in s ? this.held[s.column]! : s.value(rows.n))), a.frames));
    this.answers.forEach((a, i) => { to = Math.min(to, a.whole ? rows.closed : a.evaluator.ready?.(views[i]!) ?? rows.n); });
    if (to <= from) return null;
    const columns = this.answers.map((a, i) => a.evaluator.evaluate(views[i]!, from, to));
    let keep = to;
    for (const f of this.frames) keep = Math.min(keep, f.answered(rows, to));
    this.answers.forEach((a, i) => { keep = Math.min(keep, a.evaluator.needs?.(views[i]!, to) ?? to); });
    this.done = to;
    if (keep > 0) this.drop(rows, keep);
    return { n: to - from, columns };
  }
  private join(): void {
    const { waiting, held, marks } = this, kept = marks.length;
    const n = kept + this.waitingRows, all = new Uint8Array(n);
    all.set(marks);
    let at = kept;
    for (const w of waiting) { all.set(w.marks, at); at += w.marks.length; }
    this.held = this.task.columns.exprs.map((_, i) => {
      const parts = waiting.map((w) => w.columns[i]!);
      if (kept > 0) parts.unshift(held[i]!);
      return parts.length === 1 ? parts[0]! : concat(parts, parts[0]!.type);
    });
    this.marks = all;
    this.waiting = [];
    this.waitingRows = 0;
    this.startsPartition = false;
  }
  private isAfter(next: readonly Vector[]): boolean { return this.peersMatter && runMarks(this.last!.map((v, k) => concat([v, next[k]!], v.type)), 2)[1] === 1; }
  private drop(rows: HeldRows, count: number): void {
    this.origin = rows.from(count);
    this.held = this.held.map((v) => v.slice(count, v.length - count));
    this.marks = this.marks.subarray(count);
    this.done -= count;
    for (const f of this.frames) f.drop(count);
    for (const a of this.answers) a.evaluator.shift?.(count);
  }
}

/** Puts results next to the input rows they belong to. */
class Joiner {
  private readonly plan: ExecutionPlan;
  /** Gives out rows as soon as they are answered instead of whole input batches. */
  private readonly eager: boolean;
  private batches: RecordBatch[] = [];
  private results: { n: number; columns: readonly Vector[] }[] = [];
  private available = 0;
  constructor(plan: ExecutionPlan, eager: boolean) { this.plan = plan; this.eager = eager; }
  input(b: RecordBatch): void { this.batches.push(b); }
  *output(r: { readonly n: number; readonly columns: readonly Vector[] } | null): Generator<RecordBatch, void, undefined> {
    if (r === null) return;
    this.results.push(r);
    this.available += r.n;
    while (this.available > 0) {
      const b = this.batches[0]!, n = Math.min(b.numRows, this.available);
      if (n < b.numRows && !this.eager) return;
      if (n === b.numRows) this.batches.shift(); else this.batches[0] = b.slice(n);
      yield new RecordBatch(this.plan.schema, [...(n === b.numRows ? b : b.slice(0, n)).columns, ...this.take(n)], n);
    }
  }
  private take(n: number): Vector[] {
    const parts: (readonly Vector[])[] = [];
    this.available -= n;
    while (n > 0) {
      const r = this.results[0]!, k = Math.min(n, r.n);
      parts.push(k === r.n ? r.columns : r.columns.map((v) => v.slice(0, k)));
      if (k === r.n) this.results.shift(); else this.results[0] = { n: r.n - k, columns: r.columns.map((v) => v.slice(k, r.n - k)) };
      n -= k;
    }
    return parts[0]!.map((v, i) => (parts.length === 1 ? v : concat(parts.map((p) => p[i]!), v.type)));
  }
}

/** Marks rows that start a partition, telling it from the last row of the batch before. */
class PartitionMarks {
  private readonly exprs: readonly PhysicalExpr[];
  private last: readonly Vector[] | null = null;
  constructor(exprs: readonly PhysicalExpr[]) { this.exprs = exprs; }
  of(b: RecordBatch): Uint8Array {
    const n = b.numRows, keys = this.exprs.map((e) => e.column(b)), marks = runMarks(keys, n), { last } = this;
    if (last !== null) marks[0] = keys.length === 0 ? 0 : runMarks(keys.map((v, k) => concat([last[k]!, v.slice(0, 1)], v.type)), 2)[1]!;
    this.last = keys.map((v) => v.slice(n - 1, 1));
    return marks;
  }
}

/** Partitions follow one another. */
async function* runSorted(plan: WindowPlan, partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  const task = new Task(plan.calls, ctx.session), lane = new Lane(task), marks = new PartitionMarks(task.partition), joiner = new Joiner(plan, plan.input.isUnbounded);
  for await (const b of executeInput(plan.input, plan.input.schema, partition, ctx)) {
    if (b.numRows === 0) continue;
    joiner.input(b);
    lane.add(task.columns.of(b), marks.of(b));
    yield* joiner.output(lane.advance(false));
    await ctx.breathe();
  }
  yield* joiner.output(lane.advance(true));
}

/** Results of one partition among others, in the order of its rows. */
interface Mixed { readonly lane: Lane; readonly ready: { n: number; columns: readonly Vector[] }[]; rows: number }
/** Rows of all partitions come mixed. They go out in the order they came in, up to the first that has no answer yet. */
class Mixer {
  private readonly task: Task;
  private readonly plan: WindowPlan;
  private readonly keys: KeyTable;
  private parts: Mixed[] = [];
  private batches: { batch: RecordBatch; ids: Int32Array }[] = [];
  constructor(plan: WindowPlan, task: Task) { this.plan = plan; this.task = task; this.keys = new KeyTable(task.partition.map((e) => e.typeOf(plan.input.schema))); }
  add(b: RecordBatch): void {
    const n = b.numRows, { task } = this, columns = task.columns.of(b), ids = this.keys.intern(task.partition.map((e) => e.column(b)), n).slice(0, n);
    this.batches.push({ batch: b, ids });
    const counts = new Int32Array(this.keys.size), rows = new Map<number, Int32Array>(), next = new Int32Array(this.keys.size);
    for (let i = 0; i < n; i++) counts[ids[i]!]!++;
    for (let i = 0; i < n; i++) { const g = ids[i]!; let r = rows.get(g); if (r === undefined) rows.set(g, (r = new Int32Array(counts[g]!))); r[next[g]!++] = i; }
    for (const [g, r] of rows) {
      const isNew = this.parts[g] === undefined, p = (this.parts[g] ??= { lane: new Lane(task), ready: [], rows: 0 }), marks = new Uint8Array(r.length);
      if (isNew) marks[0] = 1;
      p.lane.add(columns.map((v) => v.take(r)), marks);
    }
    const last = task.order.map((i) => columns[i]!.slice(n - 1, 1));
    for (const p of this.parts) this.collect(p, p.lane.advance(false, last));
  }
  private collect(p: Mixed, r: { readonly n: number; readonly columns: readonly Vector[] } | null): void { if (r !== null) { p.ready.push(r); p.rows += r.n; } }
  /** No more rows come for the partitions seen so far. */
  finish(): void { for (const p of this.parts) this.collect(p, p.lane.advance(true)); }
  *output(): Generator<RecordBatch, void, undefined> {
    while (this.batches.length > 0) {
      const { batch, ids } = this.batches[0]!, n = batch.numRows, used = new Int32Array(this.parts.length);
      let k = 0;
      while (k < n && used[ids[k]!]! < this.parts[ids[k]!]!.rows) used[ids[k++]!]!++;
      if (k === 0) return;
      const results = this.take(ids, k, used), whole = k === n;
      if (whole) this.batches.shift(); else this.batches[0] = { batch: batch.slice(k), ids: ids.subarray(k) };
      yield new RecordBatch(this.plan.schema, [...(whole ? batch : batch.slice(0, k)).columns, ...results], k);
    }
  }
  private take(ids: Int32Array, n: number, used: Int32Array): Vector[] {
    const { parts, plan: { calls } } = this, pools: Vector[][] = calls.map(() => []), next = new Int32Array(parts.length), at = new Int32Array(n);
    let size = 0;
    for (let g = 0; g < parts.length; g++) {
      if (used[g] === 0) continue;
      next[g] = size;
      const p = parts[g]!, columns = calls.map((c, i) => (p.ready.length === 1 ? p.ready[0]!.columns[i]! : concat(p.ready.map((r) => r.columns[i]!), c.field.type))), k = used[g]!;
      columns.forEach((v, i) => pools[i]!.push(v.slice(0, k)));
      p.rows -= k;
      p.ready.length = 0;
      if (p.rows > 0) p.ready.push({ n: p.rows, columns: columns.map((v) => v.slice(k, v.length - k)) });
      size += k;
    }
    for (let i = 0; i < n; i++) at[i] = next[ids[i]!]!++;
    return pools.map((p, i) => concat(p, calls[i]!.field.type).take(at));
  }
}
/** Partitions come mixed, though perhaps in sections that have some of the PARTITION BY values in common. */
async function* runMixed(plan: WindowPlan, sections: readonly number[], partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  const task = new Task(plan.calls, ctx.session), marks = sections.length === 0 ? null : new PartitionMarks(sections.map((i) => task.partition[i]!));
  let mixer: Mixer | null = null;
  for await (const b of executeInput(plan.input, plan.input.schema, partition, ctx)) {
    const n = b.numRows, starts = n === 0 ? null : marks?.of(b) ?? null;
    for (let from = 0; from < n;) {
      let to = n;
      if (starts !== null) { to = starts.indexOf(1, from + 1); if (to < 0) to = n; }
      if (mixer !== null && starts?.[from] === 1) { mixer.finish(); yield* mixer.output(); mixer = null; }
      mixer ??= new Mixer(plan, task);
      mixer.add(from === 0 && to === n ? b : b.slice(from, to - from));
      from = to;
    }
    if (mixer !== null) yield* mixer.output();
    await ctx.breathe();
  }
  if (mixer !== null) { mixer.finish(); yield* mixer.output(); }
}

export interface WindowPlan extends ExecutionPlan { readonly calls: readonly WindowCallExpr[]; readonly input: ExecutionPlan }
export function runWindows(plan: WindowPlan, mode: InputOrderMode, partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  return mode === 'Sorted' ? runSorted(plan, partition, ctx) : runMixed(plan, mode === 'Linear' ? [] : mode, partition, ctx);
}
