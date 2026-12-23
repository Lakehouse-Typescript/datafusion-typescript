import { after, test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D } from '../../src/arrow/datatype.ts';
import { mergeSpills } from '../../src/exec/merge-spills.ts';
import { SortExec } from '../../src/exec/sort.ts';
import { TestSession } from '../support/engine.ts';
import { batchOf, collect, context, feed, keysOf, schemaOf, text } from '../support/exec.ts';

const folder = mkdtempSync(join(tmpdir(), 'spill-test-'));
after(() => { rmSync(folder, { recursive: true }); });
const TABLE = "CREATE TABLE t AS SELECT value AS id, (value * 7919) % 20011 AS i, (value % 7)::double / 3 AS f, 'name ' || ((value * 31) % 5003) AS s, CASE WHEN value % 5 > 0 THEN [value % 3, value] END AS l FROM generate_series(1, 20000)";
/** Limited sessions, all of which must end with nothing left in memory or on disk. */
async function limited(settings: Readonly<Record<string, string | number>>): Promise<{ t: TestSession; clean: () => void }> {
  const t = new TestSession({ 'execution.target_partitions': 1, 'runtime.temp_directory': folder, 'execution.sort_spill_reservation_bytes': 50000, ...settings });
  await t.rows(TABLE);
  return { t, clean: () => { assert.deepEqual([t.state.memory.reserved, t.state.disk.files, t.state.disk.bytes, readdirSync(folder)], [0, 0, 0, []]); } };
}
const spills = async (t: TestSession, sql: string): Promise<number[]> => (await t.rows(`EXPLAIN ANALYZE ${sql}`)).flatMap((r) => [...String(r[1]).matchAll(/SortExec:.*?spill_count=(\d+)/g)].map((m) => Number(m[1])));
const LIMITS: Readonly<Record<string, string | number>>[] = [
  { 'runtime.memory_limit': '2500K' }, { 'runtime.memory_limit': '600K', 'execution.batch_size': 500 },
  { 'runtime.memory_limit': '1200K', 'execution.batch_size': 1000, 'runtime.max_spill_merge_fan_in': 2 }, { 'runtime.memory_limit': '4M', 'execution.batch_size': 1000, 'execution.target_partitions': 3 },
];

test('sorting with little memory gives the same rows', async () => {
  const plain = await limited({});
  for (const q of ['SELECT * FROM t ORDER BY i, id', 'SELECT id, s FROM t ORDER BY s DESC, id', 'SELECT f, l, id FROM t ORDER BY f, l DESC, id', 'SELECT id FROM t ORDER BY id % 100, id DESC']) {
    const want = await plain.t.rows(q);
    for (const settings of LIMITS) {
      const { t, clean } = await limited(settings);
      assert.deepEqual(await t.rows(q), want, `${q} ${JSON.stringify(settings)}`);
      clean();
    }
  }
  const { t, clean } = await limited({ 'runtime.memory_limit': '600K', 'execution.batch_size': 500 });
  assert.ok((await spills(t, 'SELECT * FROM t ORDER BY i'))[0]! > 3);
  clean();
});
test('files go away when a query is closed early, cancelled or fails', async () => {
  const S = schemaOf({ k: D.Int64, s: D.Utf8 }), keys = keysOf(S, '0'), settings = { 'runtime.memory_limit': '300K', 'execution.batch_size': 500, 'execution.sort_spill_reservation_bytes': 50000, 'runtime.temp_directory': folder };
  const some = function* (n: number, fail = false): Iterable<RecordBatch> { for (let b = 0; b < n; b++) yield batchOf(S, [Array.from({ length: 500 }, (_, i) => (i * 7919 + b) % 1000), new Array<string>(500).fill('some text')]); if (fail) throw new Error('broken'); };
  const start = (fail: boolean, signal: AbortSignal | null = null) => { const { plan, log } = feed(S, [() => some(60, fail)]), c = context(settings, signal); return { ...c, log, rows: new SortExec(keys, plan).execute(0, c.ctx) }; };
  const early = start(false);
  for await (const b of early.rows) { assert.equal(b.columns[0]!.get(0), 0); assert.ok(early.left().files > 1); break; }
  const failed = start(true);
  await assert.rejects(collect(failed.rows), /broken/);
  const stop = new AbortController(), cancelled = start(false, stop.signal);
  await cancelled.rows.next();
  stop.abort(new Error('stopped'));
  await assert.rejects(collect(cancelled.rows), /stopped/);
  for (const { ctx, left } of [early, failed, cancelled]) { assert.deepEqual(left(), { memory: 0, files: 0, bytes: 0 }); ctx.end(); }
  assert.deepEqual(readdirSync(folder), []);
});
test('files are merged in as many rounds as memory needs', async () => {
  const S = schemaOf({ k: D.Int32, s: D.Utf8 }), plan = new SortExec(keysOf(S, '0'), feed(S, []).plan);
  for (const [limit, count, fanIn, headroom] of [['200K', 40, 0, true], ['60K', 9, 0, false], ['45K', 9, 3, true], ['1G', 40, 2, false], ['1G', 1, 0, true]] as const) {
    const { ctx, left } = context({ 'execution.batch_size': 100, 'runtime.memory_limit': limit, 'runtime.max_spill_merge_fan_in': fanIn, 'runtime.temp_directory': folder });
    const spiller = ctx.spiller(plan, S, 0), memory = ctx.reserve('merge', true), all: number[] = [], files = [];
    for (let f = 0; f < count; f++) {
      const keys = Array.from({ length: 1000 }, (_, i) => (i * (f * 2 + 7919) + f) % 4999).sort((a, b) => a - b);
      all.push(...keys);
      files.push((await spiller.write(Array.from({ length: 10 }, (_, b) => batchOf(S, [keys.slice(b * 100, b * 100 + 100), keys.slice(b * 100, b * 100 + 100).map((k) => `row ${k}`)])), 'run'))!);
    }
    const out = await collect(mergeSpills(files, plan.keys, ctx, { spiller, memory, headroom }));
    assert.deepEqual(out.flatMap((b) => [...b.columns[0]!]), all.sort((a, b) => a - b), limit);
    assert.ok(out.every((b) => b.numRows <= 100));
    assert.deepEqual({ ...left(), kept: memory.size }, { memory: 0, files: 0, bytes: 0, kept: 0 });
    ctx.end();
  }
  assert.deepEqual(readdirSync(folder), []);
});
test('what cannot be written to disk needs enough memory', async () => {
  const hint = "Not enough memory to continue external sort. Consider increasing the memory limit config: 'datafusion.runtime.memory_limit', or decreasing the config: 'datafusion.execution.sort_spill_reservation_bytes'.\ncaused by\nResources exhausted: ";
  for (const [limit, q, want] of [
    ['40K', 'SELECT * FROM t ORDER BY i', `${hint}Additional allocation failed for ExternalSorterMerge[0] with top memory consumers`],
    ['100K', 'SELECT * FROM t ORDER BY i LIMIT 5000', 'Resources exhausted: Additional allocation failed for TopK[0] with top memory consumers'],
  ] as const) {
    const { t, clean } = await limited({ 'runtime.memory_limit': limit });
    await assert.rejects(t.rows(q), (e: Error) => { assert.ok(e.message.startsWith(want), e.message); return true; });
    clean();
  }
  const { t, clean } = await limited({ 'runtime.memory_limit': '1M', 'optimizer.enable_window_topn': 'true' });
  for (const f of ['row_number', 'rank', 'dense_rank']) await assert.rejects(t.rows(`SELECT * FROM (SELECT *, ${f}() OVER (PARTITION BY id ORDER BY i) r FROM t) WHERE r <= 3`), /^DataFusionError: Resources exhausted: Additional allocation failed for PartitionedTopK/);
  clean();
});
test('a limit that suffices changes nothing', async () => {
  const S = schemaOf({ k: D.Int64 }), { ctx, left } = context({ 'runtime.memory_limit': '1G' });
  assert.equal(text(await collect(new SortExec(keysOf(S, '0'), feed(S, [() => [batchOf(S, [[3, 1]]), batchOf(S, [[2]])]]).plan).execute(0, ctx))), '1 2 3');
  assert.equal(left().memory, 0);
  ctx.end();
});
