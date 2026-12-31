// Ported from Apache DataFusion's physical-plan/joins/hash_join/stream.rs and exec.rs (Apache-2.0).
/* Running a hash join: the left input is read first, then each row of the right one looks up its matches. */
import { RecordBatch } from '../arrow/batch.ts';
import { DataType as D, isInteger } from '../arrow/datatype.ts';
import { batchBytes } from '../arrow/size.ts';
import { Vector } from '../arrow/vector.ts';
import { columnsOf } from '../physical/expr.ts';
import type { Metric } from '../physical/metrics.ts';
import type { TaskContext } from '../physical/plan.ts';
import { Coalescer } from './batches.ts';
import { type KeySummary, type KeyRange, keyRange, portable, rightFilter, summarize } from './join-bounds.ts';
import { type BuildSide, readBuildSide } from './join-build.ts';
import type { HashJoinExec } from './join-hash.ts';
import { BuildMemory, bitmapBytes, hashTableBytes } from './join-memory.ts';
import { NotIn, type SeenByNotIn } from './join-not-in.ts';
import { marks, matched, range, rowsWhere, unmatched, withUnmatched } from './join-rows.ts';
import { type Cursor, JoinTable } from './join-table.ts';
import { type ColumnIndex, type JoinMetrics, combine, emitsLeftAtEnd, emptyLeftEndsJoin, isExistence, joinMetrics, matchPairs, noKeysEndJoin } from './join-utils.ts';
import { gatherMarks, leaveMarks, mergeMarks, partitionsHere } from './parallel/marks.ts';

interface Metrics extends JoinMetrics { readonly byPosition: Metric }
function metricsOf(plan: HashJoinExec, partition: number, ctx: TaskContext): Metrics | null {
  const byPosition = ctx.analyze ? ctx.metrics(plan).count('array_map_created_count', partition, { category: 'rows' }) : null, m = joinMetrics(plan, partition, ctx);
  return m === null || byPosition === null ? null : { ...m, byPosition };
}

/** How many positions the original would have for the keys, null if it looks them up by hash. */
function positions(key: Vector, { min, max }: KeyRange, nullsMatch: boolean, { config }: TaskContext): number | null {
  if (!isInteger(key.type) || min.isNull || (nullsMatch && key.nullCount > 0)) return null;
  const span = Number(max.value) - Number(min.value);
  return span < config.num('execution.perfect_hash_join_small_build_threshold') || key.length / (span + 1) > config.num('execution.perfect_hash_join_min_key_density') ? span + 1 : null;
}
/** The left input in memory, or one partition of it, and which of its rows have found a match. */
class Build {
  readonly batch: RecordBatch;
  readonly table: JoinTable;
  readonly notIn: NotIn | null;
  readonly summary: KeySummary | null;
  /** One byte per row, or per group if all rows with the same key match together. Null if nobody needs to know. */
  readonly visited: Uint8Array | null;
  /** How many partitions of the right input have not been read to their end, of those on this thread. */
  readers: number;
  /** How many of them may still need the rows. */
  private users: number;
  private readonly memory: BuildMemory;
  private constructor(batch: RecordBatch, readers: number, memory: BuildMemory, table: JoinTable, notIn: NotIn | null, visited: Uint8Array | null, summary: KeySummary | null) {
    this.batch = batch; this.readers = this.users = readers; this.memory = memory; this.table = table; this.notIn = notIn; this.visited = visited; this.summary = summary;
  }
  /** Looks at all rows, giving other work a turn in between. */
  static async of(plan: HashJoinExec, side: BuildSide, readers: number, ctx: TaskContext, m: Metrics | null, memory: BuildMemory): Promise<Build> {
    const { nullEqualsNull, type, filter, dynamicFilter } = plan, { batch } = side, n = batch.numRows, keys = plan.on.map(([l]) => l.column(batch));
    const ranges: KeyRange[] = [];
    if (n > 0 && (dynamicFilter !== null || (memory.counts && isInteger(keys[0]!.type)))) for (const k of keys) { ranges.push(keyRange(k)); await ctx.breathe(); }
    const span = keys.length === 1 && ranges.length === 1 ? positions(keys[0]!, ranges[0]!, nullEqualsNull, ctx) : null;
    if (memory.counts && span !== null) memory.reservation.mustGrow((span + n) * 4);
    else if (memory.counts) memory.take(hashTableBytes(n));
    if (memory.counts) {
      memory.take(side.copied);
      memory.move(side.taken + side.copied, side.size);
    }
    const table = await JoinTable.build(keys, n, nullEqualsNull, ctx);
    if (memory.counts) {
      if (m !== null && span !== null) { m.byPosition.value++; m.buildMemory.value += (span + (table.isUnique ? 0 : n)) * 4; }
      memory.take(batchBytes(keys.filter((k) => !batch.columns.includes(k))));
      if (emitsLeftAtEnd(type)) memory.take(bitmapBytes(n));
    }
    const notIn = plan.nullAware ? new NotIn(plan, batch, keys, memory) : null;
    const visited = emitsLeftAtEnd(type) ? new Uint8Array(isExistence(type) && filter === null && !table.isUnique ? table.distinct : n) : null;
    return new Build(batch, readers, memory, table, notIn, visited, dynamicFilter === null ? null : summarize(keys, n, table, ranges, span !== null, ctx, memory));
  }
  /** To be called when a partition is done with the rows. */
  release(): void { if (--this.users === 0) this.memory.reservation.close(); }
  private hasLeft = false;
  /** To be called when a partition stops before it has read all of its rows. */
  leave(plan: HashJoinExec, ctx: TaskContext): void { if (this.hasLeft) return; this.hasLeft = true; leaveMarks(plan, ctx); }
  /** To be called when all partitions of this thread are read. Whether it has to go on with rows of the left input. */
  async isLast(plan: HashJoinExec, ctx: TaskContext): Promise<boolean> {
    const { visited, notIn } = this, all = await gatherMarks<{ readonly visited: Uint8Array; readonly notIn: SeenByNotIn | null }>(plan, { visited: visited!, notIn: notIn?.seen ?? null }, ctx);
    if (all === null) return false;
    mergeMarks(visited!, all.map((m) => m.visited));
    notIn?.add(all.map((m) => m.notIn!));
    return true;
  }
  /** Which rows found a match. */
  get visitedRows(): Uint8Array {
    const v = this.visited!, { groupOf } = this.table, n = this.batch.numRows;
    if (v.length === n || groupOf === null) return v;
    const out = new Uint8Array(n);
    for (let i = 0; i < n; i++) { const g = groupOf[i]!; out[i] = g < 0 ? 0 : v[g]!; }
    return out;
  }
}
async function build(plan: HashJoinExec, partition: number, readers: number, ctx: TaskContext, m: Metrics | null): Promise<Build> {
  const { left, on, filter, columns, mode } = plan, memory = new BuildMemory(ctx, mode === 'CollectLeft' ? 'HashJoinInput' : `HashJoinInput[${partition}]`, m?.buildMemory ?? null), ofLeft = (cs: readonly ColumnIndex[]): number[] => cs.flatMap((c) => (c.side === 'left' ? [c.index] : []));
  const side = await readBuildSide(left, partition, ctx, m, memory, [...ofLeft(columns), ...ofLeft(filter?.columns ?? []), ...on.flatMap(([l]) => columnsOf(l).map((c) => c.index))]);
  await ctx.breathe();
  const stop = m?.buildTime.time(), b = await Build.of(plan, side, readers, ctx, m, memory);
  stop?.();
  return b;
}
/** The rows of the left input for one partition. If the right input waits for a filter, everything that it depends on is read. */
async function buildFor(plan: HashJoinExec, partition: number, ctx: TaskContext, m: Metrics | null): Promise<Build> {
  const { left, right, dynamicFilter } = plan, whole = plan.mode === 'CollectLeft', readers = whole ? partitionsHere(plan, right.partitioning.count, ctx) : 1;
  if (dynamicFilter === null) return whole ? ctx.shared(plan, () => build(plan, 0, readers, ctx, m), 'build') : build(plan, partition, 1, ctx, m);
  const mine = whole ? [0] : ctx.peers?.partitionsOf(plan) ?? Array.from({ length: left.partitioning.count }, (_, i) => i);
  const parts = ctx.shared(plan, () => new Map(mine.map((i) => [i, build(plan, i, readers, ctx, m)])), 'build');
  await ctx.shared(plan, async () => {
    const own = new Map((await Promise.all(parts.values())).map((b, k) => [mine[k]!, b.summary!])), all = [...own];
    // Other threads have the other partitions.
    if (!whole && ctx.peers !== null) for (const others of await ctx.peers.gather(plan, 'filter', all.map(([i, s]) => [i, portable(s)] as const))) for (const [i, s] of others) if (!own.has(i)) all.push([i, s]);
    const f = rightFilter(plan, all.sort((a, b) => a[0] - b[0]).map(([, s]) => s), ctx);
    if (f !== null) dynamicFilter.update(f);
    dynamicFilter.markComplete();
  }, 'filter');
  return parts.get(whole ? 0 : partition)!;
}
/** Reads the left input and gives the right one its filter, as far as this thread can do that. */
export async function prepareHashJoin(plan: HashJoinExec, ctx: TaskContext): Promise<void> { await buildFor(plan, plan.mode === 'CollectLeft' ? 0 : ctx.peers?.partitionsOf(plan)?.[0] ?? 0, ctx, metricsOf(plan, 0, ctx)); }

/** Looks up batches of the right input. */
class Probe {
  private readonly plan: HashJoinExec;
  private readonly build: Build;
  private readonly m: Metrics | null;
  private readonly inOrder: boolean;
  private readonly li: Int32Array;
  private readonly ri: Int32Array;
  private readonly at: Cursor = { row: 0, at: -1 };
  private batch: RecordBatch | null = null;
  private found: Int32Array = new Int32Array(0);
  /** Where the rows begin whose fate is open. */
  private from = 0;
  private lastMatched = -1;
  private unknown: Uint8Array | null = null;
  constructor(plan: HashJoinExec, b: Build, ctx: TaskContext, m: Metrics | null) {
    this.plan = plan; this.build = b; this.m = m;
    this.inOrder = plan.type === 'Right' && plan.right.ordering !== null;
    this.li = new Int32Array(ctx.batchSize); this.ri = new Int32Array(ctx.batchSize);
  }
  /** Begins with a batch. Its result comes from `next`. */
  async start(b: RecordBatch, ctx: TaskContext): Promise<void> {
    const keys = this.plan.on.map(([, r]) => r.column(b)), seen = this.build.notIn === null ? null : await this.build.notIn.see(b, keys, ctx);
    if (this.m !== null) { this.m.inputBatches.value++; this.m.inputRows.value += b.numRows; this.m.hitRate.addRatio(0, b.numRows); }
    this.batch = seen === 'skip' ? null : b;
    this.unknown = seen === 'skip' ? null : seen;
    this.at.row = 0; this.at.at = -1; this.from = 0; this.lastMatched = -1;
    if (this.batch !== null) this.found = this.build.table.find(keys, b.numRows);
  }
  get isDone(): boolean { return this.batch === null; }
  /** The next part of the result, null if it has no rows. */
  next(ctx: TaskContext): RecordBatch | null | Promise<RecordBatch | null> {
    const { type, filter } = this.plan, b = this.batch!, n = b.numRows, { batch, table } = this.build;
    if (filter === null && isExistence(type)) return this.existence(b);
    const m = table.pairs(this.found, this.at, this.li, this.ri), last = this.at.row === n;
    if (this.m !== null) this.count(this.ri.subarray(0, m));
    const li = this.li.subarray(0, m), ri = this.ri.subarray(0, m);
    if (filter === null) { return this.finishPairs(li, ri, last); }
    const kept = matchPairs(filter, batch, li, b, ri, ctx);
    return kept instanceof Promise ? kept.then((p) => this.finishPairs(p.li, p.ri, last)) : this.finishPairs(kept.li, kept.ri, last);
  }
  private finishPairs(li: Int32Array, ri: Int32Array, last: boolean): RecordBatch | null {
    const { type, schema, columns } = this.plan, b = this.batch!, n = b.numRows, { batch, visited } = this.build;
    if (visited !== null) for (let k = 0; k < li.length; k++) visited[li[k]!] = 1;
    const { from } = this, joined = ri.length === 0 ? null : ri[ri.length - 1]!, to = last ? n : (joined ?? -1) + 1;
    if (joined !== null) this.from = joined + 1;
    if (last) this.batch = null;
    switch (type) {
      case 'Inner': case 'Left': break;
      case 'Right': case 'Full': ({ li, ri } = withUnmatched({ li, ri }, from, to, this.inOrder)); break;
      case 'RightSemi': return this.rows(b, matched(ri, from));
      case 'RightAnti': return this.rows(b, this.known(unmatched(ri, from, to)));
      case 'RightMark': return to <= from ? null : combine(schema, columns, batch, null, b, from === 0 && to === n ? null : range(from, to), to - from, {}, new Vector(D.Boolean, to - from, marks(ri, from, to)));
      default: return null;
    }
    const all = ri.length;
    return all === 0 ? null : combine(schema, columns, batch, li, b, isAll(ri, n) ? null : ri, all, { left: type === 'Right' || type === 'Full' });
  }
  /** Semi, anti and mark joins without a filter only need to know whether a key exists. */
  private existence(b: RecordBatch): RecordBatch | null {
    const { type, schema, columns } = this.plan, { found } = this, { visited, table, batch } = this.build, n = b.numRows;
    this.batch = null;
    if (this.m !== null) { let hits = 0, pairs = 0; for (let i = 0; i < n; i++) if (found[i]! >= 0) { hits++; pairs += table.size(found[i]!); } this.m.hitRate.addRatio(hits, 0); this.m.fanout.addRatio(pairs, hits); }
    if (visited !== null) { for (let i = 0; i < n; i++) { const g = found[i]!; if (g >= 0) visited[g] = 1; } return null; }
    const has = new Uint8Array(n);
    for (let i = 0; i < n; i++) has[i] = found[i]! >= 0 ? 1 : 0;
    if (type === 'RightMark') return combine(schema, columns, batch, null, b, null, n, {}, new Vector(D.Boolean, n, has));
    return this.rows(b, type === 'RightSemi' ? rowsWhere(has, 1) : this.known(rowsWhere(has, 0)));
  }
  private known(rows: Int32Array): Int32Array { const u = this.unknown; return u === null ? rows : rows.filter((i) => u[i] === 0); }
  private rows(b: RecordBatch, ri: Int32Array): RecordBatch | null { return ri.length === 0 ? null : combine(this.plan.schema, this.plan.columns, this.build.batch, null, b, ri.length === b.numRows ? null : ri, ri.length); }
  private count(ri: Int32Array): void {
    let rows = 0;
    for (let k = 0; k < ri.length; k++) if (ri[k]! !== this.lastMatched) { rows++; this.lastMatched = ri[k]!; }
    this.m!.hitRate.addRatio(rows, 0);
    this.m!.fanout.addRatio(ri.length, rows);
  }
}
/** Whether `rows` are just all rows in their order. */
function isAll(rows: Int32Array, n: number): boolean {
  if (rows.length !== n || (n > 0 && rows[n - 1] !== n - 1)) return false;
  for (let i = 0; i < n; i++) if (rows[i] !== i) return false;
  return true;
}
/** Rows of the left input that had to wait for the end, `size` at a time. */
function* leftOver(plan: HashJoinExec, b: Build, size: number, m: Metrics | null): Generator<RecordBatch, void, undefined> {
  const { type, schema, columns, right } = plan, seen = b.visitedRows, unknown = b.notIn?.unknownRows() ?? null, n = b.batch.numRows, none = RecordBatch.empty(right.schema);
  if (type === 'LeftMark') {
    let valid: Uint8Array | null = null;
    if (unknown !== null) { valid = new Uint8Array(n); for (let i = 0; i < n; i++) valid[i] = seen[i] === 1 || unknown[i] === 0 ? 1 : 0; }
    if (m !== null) m.inputRows.value += n;
    if (n > 0) yield combine(schema, columns, b.batch, null, none, null, n, {}, new Vector(D.Boolean, n, seen, valid));
    return;
  }
  let rows = rowsWhere(seen, type === 'LeftSemi' ? 1 : 0);
  if (unknown !== null) rows = rows.filter((i) => unknown[i] === 0);
  if (m !== null) m.inputRows.value += rows.length;
  for (let at = 0; at < rows.length; at += size) { const part = rows.subarray(at, at + size); yield combine(schema, columns, b.batch, part.length === n ? null : part, none, null, part.length, { right: true }); }
}

export async function* runHashJoin(plan: HashJoinExec, partition: number, ctx: TaskContext): AsyncGenerator<RecordBatch, void, undefined> {
  const m = metricsOf(plan, partition, ctx), b = await buildFor(plan, partition, ctx, m);
  let done = false;
  try { yield* joined(plan, b, partition, ctx, m, () => { done = true; }); } finally { if (!done && emitsLeftAtEnd(plan.type)) b.leave(plan, ctx); b.release(); }
}
async function* joined(plan: HashJoinExec, b: Build, partition: number, ctx: TaskContext, m: Metrics | null, allRead: () => void): AsyncGenerator<RecordBatch, void, undefined> {
  const { type, schema, fetch } = plan;
  if ((b.batch.numRows === 0 && emptyLeftEndsJoin(type)) || (b.table.distinct === 0 && noKeysEndJoin(type))) return;
  const out = new Coalescer(schema, ctx.batchSize, fetch), probe = new Probe(plan, b, ctx, m);
  for await (const batch of plan.right.execute(partition, ctx)) {
    let stop = m?.joinTime.time();
    await probe.start(batch, ctx);
    while (!probe.isDone) {
      const next = probe.next(ctx), part = next instanceof Promise ? await next : next;
      stop?.();
      if (part !== null) out.push(part);
      if (plan.right.isUnbounded) out.finish();
      for (let r = out.take(); r !== null; r = out.take()) yield r;
      if (out.isFull) { out.finish(); yield* out.drain(); return; }
      await ctx.breathe();
      stop = m?.joinTime.time();
    }
    stop?.();
  }
  allRead();
  if (emitsLeftAtEnd(type) && --b.readers === 0 && (plan.mode !== 'CollectLeft' || (await b.isLast(plan, ctx)))) {
    if (m !== null) m.inputBatches.value++;
    for (const part of leftOver(plan, b, ctx.batchSize, m)) {
      out.push(part);
      for (let r = out.take(); r !== null; r = out.take()) yield r;
      if (out.isFull) break;
      await ctx.breathe();
    }
  }
  out.finish();
  yield* out.drain();
}
