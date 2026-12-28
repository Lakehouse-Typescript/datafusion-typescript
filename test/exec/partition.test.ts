import { after, test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import type { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D } from '../../src/arrow/datatype.ts';
import { RepartitionExec } from '../../src/exec/partition.ts';
import { SpillQueue } from '../../src/exec/spill-pool.ts';
import { StreamingTableExec } from '../../src/exec/stream.ts';
import { Column } from '../../src/physical/expr.ts';
import { HashPartitioning, RoundRobin } from '../../src/physical/partitioning.ts';
import { batchOf, collect, context, feed, keysOf, schemaOf } from '../support/exec.ts';

const folder = mkdtempSync(join(tmpdir(), 'partition-'));
after(() => { rmSync(folder, { recursive: true, force: true }); });
const S = schemaOf({ k: D.Int64, s: D.Utf8 }), by = (n: number): HashPartitioning => new HashPartitioning([new Column('k', 0)], n);
/** Batches of `size` rows that count up, starting at `from` in steps of `step`. */
const counting = (n: number, size: number, from = 0, step = 1, fail = false) => function* (): Iterable<RecordBatch> {
  for (let i = 0; i < n; i++) { const at = Array.from({ length: size }, (_, k) => from + (i * size + k) * step); yield batchOf(S, [at.map(BigInt), at.map((x) => (x % 7 === 0 ? null : `row ${x}`))]); }
  if (fail) throw new Error('broken input');
};
const keys = (batches: readonly RecordBatch[]): number[] => batches.flatMap((b) => [...b.columns[0]!].map(Number));
/** Without a limit, and with so little memory that most batches wait on disk. */
const WAYS: Readonly<Record<string, string | number>>[] = [{}, { 'runtime.memory_limit': '10K', 'runtime.temp_directory': folder }, { 'runtime.memory_limit': '10K', 'runtime.temp_directory': folder, 'execution.max_spill_file_size_bytes': 2000 }];
const clean = async (left: () => object): Promise<void> => { assert.deepEqual(left(), { memory: 0, files: 0, bytes: 0 }); for (let i = 0; i < 100 && readdirSync(folder).length > 0; i++) await sleep(10); assert.deepEqual(readdirSync(folder), []); };

test('each row goes to one partition, and equal keys to the same one', async () => {
  for (const settings of WAYS) for (const batchSize of [1, 50, 8192]) {
    const { ctx, left } = context({ ...settings, 'execution.batch_size': batchSize }), twice = new RepartitionExec(feed(S, [counting(20, 30), counting(20, 30), counting(0, 1)]).plan, by(3));
    const parts = (await Promise.all([0, 1, 2].map((p) => collect(twice.execute(p, ctx))))).map(keys);
    assert.deepEqual(parts.flat().sort((a, b) => a - b), Array.from({ length: 1200 }, (_, i) => i >> 1));
    assert.equal(parts.reduce((n, p) => n + new Set(p).size, 0), 600);
    ctx.end();
    await clean(left);
  }
});
test('a merge of the inputs keeps their order', async () => {
  const input = feed(S, [counting(30, 20, 0, 2), counting(30, 20, 1, 2)], { order: keysOf(S, '0') }).plan;
  for (const settings of [WAYS[0]!, { 'runtime.memory_limit': '1M', 'runtime.temp_directory': folder }]) {
    const { ctx, left } = context({ ...settings, 'execution.batch_size': 100 }), p = new RepartitionExec(input, by(2), true), parts = await Promise.all([0, 1].map(async (i) => { const out: RecordBatch[] = []; for await (const b of p.execute(i, ctx)) { out.push(b); await sleep(i); } return keys(out); }));
    for (const part of parts) assert.deepEqual(part, [...part].sort((a, b) => a - b));
    assert.deepEqual(parts.flat().sort((a, b) => a - b), Array.from({ length: 1200 }, (_, i) => i));
    ctx.end();
    await clean(left);
  }
  const { ctx, left } = context({ 'runtime.memory_limit': '1K', 'runtime.temp_directory': folder }), p = new RepartitionExec(input, by(2), true);
  await assert.rejects(Promise.all([0, 1].map((i) => collect(p.execute(i, ctx)))), /Resources exhausted: Additional allocation failed for RepartitionExec\[Merge \d\] with top memory consumers/);
  ctx.end();
  await clean(left);
});
test('one input in order stays in order, also on disk', async () => {
  for (const settings of WAYS) {
    const { ctx, left } = context({ ...settings, 'execution.batch_size': 64 }), p = new RepartitionExec(feed(S, [counting(40, 25)]).plan, by(2));
    for (const part of await Promise.all([0, 1].map((i) => collect(p.execute(i, ctx))))) assert.deepEqual(keys(part), keys(part).sort((a, b) => a - b));
    ctx.end();
    await clean(left);
  }
});
test('an output that nobody reads yet does not stop the others', async () => {
  for (const settings of WAYS) {
    const { ctx, left } = context({ ...settings, 'execution.batch_size': 10 }), { plan, log } = feed(S, [counting(50, 20), counting(50, 20)]), p = new RepartitionExec(plan, by(2));
    const first = keys(await collect(p.execute(0, ctx))), second = keys(await collect(p.execute(1, ctx)));
    assert.equal(first.length + second.length, 2000);
    assert.deepEqual(log.closed, [true, true]);
    ctx.end();
    await clean(left);
  }
});
test('inputs only run ahead while an output is empty', async () => {
  const { ctx } = context(), { plan, log } = feed(S, [counting(1e9, 100)], { infinite: true }), p = new RepartitionExec(plan, new RoundRobin(2)), a = p.execute(0, ctx), b = p.execute(1, ctx);
  await Promise.all([a.next(), b.next()]);
  await sleep(10);
  assert.ok(log.read[0]! < 1000, String(log.read[0]));
  await a.return();
  await b.return();
  await sleep(1);
  assert.deepEqual(log.closed, [true]);
  ctx.end();
});
test('errors reach every output, and readers do not hang when the query ends', async () => {
  for (const settings of WAYS) {
    const failing = context(settings), bad = new RepartitionExec(feed(S, [counting(9, 10), counting(9, 10, 0, 1, true)]).plan, by(2));
    for (const r of await Promise.allSettled([0, 1].map((i) => collect(bad.execute(i, failing.ctx))))) assert.match(String((r as PromiseRejectedResult).reason), /broken input/);
    failing.ctx.end();
    await clean(failing.left);
    let closed = false;
    const waiting = context(settings), slow = new StreamingTableExec(S, [{ schema: S, async *open() { try { yield* counting(1, 2)(); for (;;) { await sleep(1); yield* counting(1, 1)(); } } finally { closed = true; } } }], { orderings: [], infinite: true });
    const all = collect(new RepartitionExec(slow, by(1)).execute(0, waiting.ctx));
    setTimeout(() => { waiting.ctx.end(); }, 5);
    await assert.rejects(all, /the query is over/);
    for (let i = 0; i < 100 && !closed; i++) await sleep(5);
    assert.ok(closed);
    await clean(waiting.left);
  }
});
test('ending a query while a spill read is pending takes precedence over its result', async (t) => {
  const take = SpillQueue.prototype.take;
  for (const outcome of ['late batch', 'late error', 'live error']) {
    const { ctx, left } = context({ 'runtime.memory_limit': '1K', 'runtime.temp_directory': folder });
    const plan = new RepartitionExec(feed(S, [counting(1, 500)]).plan, by(1));
    const missing = Object.assign(new Error('missing spill'), { code: 'ENOENT' });
    const read = t.mock.method(SpillQueue.prototype, 'take', async function (this: SpillQueue) {
      const batch = await take.call(this);
      if (outcome !== 'live error') ctx.end();
      if (outcome !== 'late batch') throw missing;
      return batch;
    });
    try {
      await assert.rejects(plan.execute(0, ctx).next(), outcome === 'live error' ? (e: unknown) => e === missing : /the query is over/);
      assert.equal(read.mock.callCount(), 1);
    } finally { read.mock.restore(); ctx.end(); }
    await clean(left);
  }
});
test('a queue on disk can be read while it grows', async () => {
  for (const most of [1, 3000, 1e9]) {
    const { ctx, left } = context({ 'runtime.temp_directory': folder, 'execution.max_spill_file_size_bytes': most }), q = new SpillQueue(ctx.spiller(feed(S, []).plan, S, 0)), all = [...counting(12, 20)()], got: RecordBatch[] = [];
    await q.push(all[0]!);
    got.push(await q.take());
    await Promise.all(all.slice(1, 8).map((b) => q.push(b)));
    for (let i = 1; i < 6; i++) got.push(await q.take());
    for (const b of all.slice(8)) await q.push(b);
    for (let i = 6; i < 11; i++) got.push(await q.take());
    assert.deepEqual(keys(got), Array.from({ length: 220 }, (_, i) => i));
    const taking = q.take();
    await q.close();
    assert.deepEqual(keys([await taking]), Array.from({ length: 20 }, (_, i) => 220 + i));
    await q.push(all[0]!);
    assert.deepEqual(left(), { memory: 0, files: 0, bytes: 0 });
    ctx.end();
  }
  assert.deepEqual(readdirSync(folder), []);
});
