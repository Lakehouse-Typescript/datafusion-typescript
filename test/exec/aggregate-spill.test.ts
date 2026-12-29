import { after, test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import type { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D } from '../../src/arrow/datatype.ts';
import { AggregateExec } from '../../src/exec/aggregate.ts';
import type { ExecutionPlan } from '../../src/physical/plan.ts';
import { TestSession } from '../support/engine.ts';
import { batchOf, collect, context, feed, keysOf, schemaOf, text } from '../support/exec.ts';

const folder = mkdtempSync(join(tmpdir(), 'aggregate-spill-'));
after(() => { rmSync(folder, { recursive: true, force: true }); });
type Settings = Readonly<Record<string, string | number | boolean>>;
const T = `(SELECT value AS id, (value * 7919) % 5003 AS h, value / 10 AS o, value % 3 AS g, CASE WHEN value % 11 > 0 THEN 'some longer text ' || ((value * 31) % 1009) END AS s, arrow_cast('k' || (value % 97), 'Dictionary(Int32, Utf8)') AS d, (value % 101)::double / 4 AS f, (value % 77)::decimal(12, 2) AS c FROM generate_series(1, 10000))`;
const sorted = (rows: readonly unknown[]): string[] => rows.map(String).sort();
/** Runs a query with limited memory. Nothing may be left of it. */
async function limited(settings: Settings, sql: string): Promise<string[]> {
  const t = new TestSession({ 'runtime.temp_directory': folder, ...settings });
  try { return sorted(await t.rows(sql)); } finally {
    // Files that were being written when the query ended go away a moment later.
    for (let i = 0; i < 100 && (t.state.disk.files > 0 || readdirSync(folder).length > 0); i++) await sleep(10);
    assert.deepEqual([t.state.memory.reserved, t.state.disk.files, t.state.disk.bytes, readdirSync(folder)], [0, 0, 0, []], sql);
  }
}
const LIMITS: Settings[] = [
  { 'execution.target_partitions': 1, 'runtime.memory_limit': '400K', 'execution.batch_size': 100 }, { 'execution.target_partitions': 1, 'runtime.memory_limit': '400K', 'execution.batch_size': 100, 'runtime.max_spill_merge_fan_in': 2, 'execution.enable_migration_aggregate': false },
  { 'execution.target_partitions': 2, 'runtime.memory_limit': '900K', 'execution.batch_size': 100, 'runtime.max_spill_merge_fan_in': 2 }, { 'execution.target_partitions': 3, 'runtime.memory_limit': '1500K', 'execution.batch_size': 300, 'optimizer.prefer_existing_sort': true },
];
test('grouping with little memory gives the same rows', async () => {
  const plain = new TestSession({ 'execution.target_partitions': 1 });
  let tight = 0;
  for (const [keys, results] of [
    ['h', 'count(*), sum(id), min(s), max(c), avg(f)'], ['s', 'count(*), max(d), sum(c), avg(f)'], ['h, g', 'sum(f), count(s) FILTER (WHERE g > 0), bool_or(id > 5000)'], ['d, h', 'min(id), approx_distinct(g)'],
    ['o, h', 'sum(id), min(s)'], ['id', 'sum(f), max(s)'], ['h', "count(DISTINCT g), sum(DISTINCT id), string_agg(s, ',' ORDER BY id)"], ['h % 700', 'median(id), first_value(id ORDER BY f, id), array_agg(id ORDER BY id)'], ['ROLLUP(g, h)', 'count(*), sum(id)'],
  ] as const) {
    const sql = `SELECT ${keys.replace(/ROLLUP\((.*)\)/, '$1, grouping(g), grouping(h)')}, ${results} FROM ${T} GROUP BY ${keys}`, want = sorted(await plain.rows(sql));
    for (const settings of LIMITS) {
      const got = await limited(settings, sql).catch((e: Error) => { assert.match(e.message, /^Resources exhausted/, sql); return null; });
      if (got === null) tight++; else assert.deepEqual(got, want, `${sql} ${JSON.stringify(settings)}`);
    }
  }
  assert.ok(tight <= 12, `${tight} of 36 queries ran out of memory`);
});
test('spilled value aggregates preserve tie-breakers and exact counts', async () => {
  const sql = `SELECT h, arg_min(s, g ORDER BY id), arg_max(s, g ORDER BY id DESC), mode(g) FROM ${T} GROUP BY h`;
  const settings = { 'execution.target_partitions': 1, 'execution.batch_size': 100, 'runtime.memory_limit': '600K' };
  const expected = await limited({ 'execution.target_partitions': 1 }, sql);
  assert.deepEqual(await limited(settings, sql), expected);
  assert.match((await limited(settings, `EXPLAIN ANALYZE ${sql}`)).join(' '), /spill_count=[1-9]/);
});
test('spilled floating sums keep the small addend until large terms cancel', async () => {
  // Each group sees 1e16 and 1 together. The opposite term arrives after the spill.
  const sql = `SELECT h, sum(x), avg(x) FROM (
    SELECT CASE WHEN value < 10006 THEN value / 2 ELSE value - 10006 END AS h,
      CASE WHEN value >= 10006 THEN -1e16 WHEN value % 2 = 0 THEN 1e16 ELSE 1.0 END AS x
    FROM generate_series(0, 15008)) t GROUP BY h`;
  const settings = { 'execution.target_partitions': 2, 'execution.batch_size': 100, 'runtime.memory_limit': '1200K', 'runtime.max_spill_merge_fan_in': 2 };
  assert.deepEqual(await limited(settings, sql), sorted(Array.from({ length: 5003 }, (_, i) => [i, 1, 1 / 3])));
  assert.match((await limited(settings, `EXPLAIN ANALYZE ${sql}`)).join(' '), /spill_count=[1-9]/);
});
test('each kind of step writes rows to disk or passes them on early', async () => {
  const of = async (settings: Settings, sql: string): Promise<string> => { const t = new TestSession({ 'runtime.temp_directory': folder, 'execution.batch_size': 128, ...settings }), r = await t.rows(`EXPLAIN ANALYZE ${sql}`); assert.equal(t.state.memory.reserved, 0); return String(r[0]![1]); };
  for (const [settings, sql, want] of [
    [{ 'execution.target_partitions': 1, 'runtime.memory_limit': '600K', 'runtime.max_spill_merge_fan_in': 2 }, `SELECT h, sum(id), count(*), min(s) FROM ${T} GROUP BY h`, /mode=Single,.*spill_count=[1-9].*spilled_rows=[1-9]/],
    [{ 'execution.target_partitions': 2, 'runtime.memory_limit': '300K', 'runtime.max_spill_merge_fan_in': 2 }, `SELECT h, sum(id) FROM ${T} GROUP BY h`, /mode=FinalPartitioned,.*spill_count=[1-9][^]*mode=Partial,.*spill_count=0.*early_emit_count=[1-9]/],
    [{ 'execution.target_partitions': 1, 'runtime.memory_limit': '300K' }, `SELECT id, sum(f), min(s) FROM ${T} GROUP BY id`, /mode=Single,.*group_clustering_mode=Full.*output_rows=10.00 K.*spill_count=0/],
  ] as const) assert.match(await of(settings, sql), want, sql);
});
test('what cannot be written to disk needs enough memory', async () => {
  for (const [settings, sql, want] of [
    [{ 'execution.target_partitions': 1, 'runtime.memory_limit': '1K' }, `SELECT id, sum(f) FROM ${T} GROUP BY id`, /Resources exhausted: Additional allocation failed for ClusteredSingleAggregateStream\[0\] with top memory consumers/],
    [{ 'execution.target_partitions': 1, 'runtime.memory_limit': '100K' }, `SELECT array_agg(id), array_agg(s) FROM ${T}`, /Resources exhausted: Additional allocation failed for AggregateStream\[0\]/],
    [{ 'execution.target_partitions': 2, 'runtime.memory_limit': '1K' }, `SELECT h, count(*) FROM ${T} GROUP BY h`, /Resources exhausted: Additional allocation failed for \w+HashAggregateStream\[\d\]/],
  ] as const) await assert.rejects(limited(settings, sql), (e: Error) => { assert.match(e.message, want); return true; });
});

const S = schemaOf({ a: D.Int64, b: D.Int64 });
const scattered = function* (n: number, fail = false): Iterable<RecordBatch> { for (let i = 0; i < n; i++) yield batchOf(S, [Array.from({ length: 100 }, (_, k) => BigInt(((i * 100 + k) * 7919) % 50021)), Array.from({ length: 100 }, (_, k) => BigInt(k))]); if (fail) throw new Error('broken input'); };
/** An aggregation in one step over some input. */
async function grouping(input: ExecutionPlan, keys = 'a'): Promise<ExecutionPlan> {
  const t = new TestSession({ 'execution.target_partitions': 1 });
  await t.rows('CREATE TABLE x(a BIGINT, b BIGINT)');
  let p = await t.plan(`SELECT ${keys}, sum(b) FROM x GROUP BY ${keys}`);
  while (!(p instanceof AggregateExec)) p = p.children[0]!;
  return p.withChildren([input]);
}
test('files go away when a query is closed early, cancelled or fails', async () => {
  const settings = { 'runtime.memory_limit': '300K', 'execution.batch_size': 100, 'runtime.temp_directory': folder };
  const run = async (how: 'close' | 'fail' | 'cancel'): Promise<void> => {
    const stop = new AbortController(), reason = new Error('stopped'), { ctx, left } = context(settings, stop.signal);
    // Trigger cancellation only once this query has real spill files, independent of machine load.
    function* batches(): Iterable<RecordBatch> {
      for (const b of scattered(300, how === 'fail')) {
        if (how === 'cancel' && left().files >= 2) stop.abort(reason);
        yield b;
      }
    }
    const { plan, log } = feed(S, [batches]), rows = (await grouping(plan)).execute(0, ctx);
    try {
      if (how === 'close') { await rows.next(); assert.ok(left().files > 0); await rows.return(); }
      else if (how === 'fail') await assert.rejects(collect(rows), /broken input/);
      else await assert.rejects(collect(rows), (e) => e === reason);
      assert.deepEqual([left(), log.closed], [{ memory: 0, files: 0, bytes: 0 }, [true]], how);
    } finally { ctx.end(); }
  };
  await Promise.all([run('close'), run('fail'), run('cancel'), run('cancel')]);
  assert.deepEqual(readdirSync(folder), []);
});
test('input that is sorted by the first key goes to disk if one of its values has many groups', async () => {
  const settings = { 'runtime.memory_limit': '300K', 'execution.batch_size': 100, 'runtime.temp_directory': folder }, { ctx, left } = context(settings);
  let most = 0;
  const batches = function* (): Iterable<RecordBatch> { for (let i = 0; i < 300; i++) { most = Math.max(most, left().files); yield batchOf(S, [Array.from({ length: 100 }, () => BigInt(Math.floor(i / 100))), Array.from({ length: 100 }, (_, k) => BigInt(((i * 100 + k) * 7919) % 5003))]); } };
  const plan = await grouping(feed(S, [batches], { order: keysOf(S, '0') }).plan, 'a, b'), rows = (await collect(plan.execute(0, ctx))).flatMap((b) => text([b]).split(' ')).map((r) => r.split(',').map(Number));
  assert.match(plan.toString(), /group_clustering_mode=Partial\(\[0\]\)/);
  assert.ok(most > 0);
  assert.deepEqual([rows.length, rows.reduce((n, r) => n + r[2]!, 0)], [15009, Array.from({ length: 30000 }, (_, i) => (i * 7919) % 5003).reduce((a, b) => a + b)]);
  assert.equal(new Set(rows.map((r) => `${r[0]},${r[1]}`)).size, 15009);
  ctx.end();
  assert.deepEqual([left(), readdirSync(folder)], [{ memory: 0, files: 0, bytes: 0 }, []]);
});
test('all partitions have their empty tables before one of them can take all memory', async () => {
  const { ctx, left } = context({ 'runtime.memory_limit': '20K', 'runtime.temp_directory': folder }), p = await grouping(feed(S, [0, 1, 2].map(() => () => scattered(1))).plan), sizes: number[] = [];
  for (let i = 0; i < 3; i++) { p.execute(i, ctx); sizes.push(left().memory); }
  assert.ok(sizes[0]! > 0);
  assert.deepEqual(sizes, [1, 2, 3].map((n) => n * sizes[0]!));
  await assert.rejects(collect(p.execute(2, context({ 'runtime.memory_limit': '1K' }).ctx)), /Failed to allocate additional 5\.4 KB for SingleHashAggregateStream\[2\]/);
  ctx.end();
  assert.equal(left().memory, 0);
});
test('a limit that suffices writes nothing', async () => {
  for (const order of [null, keysOf(S, '0')]) {
    const batches = function* (): Iterable<RecordBatch> { for (let i = 0; i < 40; i++) yield batchOf(S, [Array.from({ length: 100 }, (_, k) => BigInt(i * 10 + Math.floor(k / 10))), Array.from({ length: 100 }, () => 1n)]); };
    const { plan } = feed(S, [batches], { order }), { ctx } = context({ 'runtime.memory_limit': '50M', 'runtime.temp_directory': folder }), out = await collect((await grouping(plan)).execute(0, ctx));
    assert.equal(text(out), Array.from({ length: 400 }, (_, i) => `${i},10`).join(' '));
    assert.deepEqual(readdirSync(folder), []);
    ctx.end();
  }
});
