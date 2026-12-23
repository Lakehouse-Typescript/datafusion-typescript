import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { after, test } from 'node:test';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D, Field, Schema } from '../../src/arrow/datatype.ts';
import { Vector } from '../../src/arrow/vector.ts';
import { FairSpillPool, GreedyMemoryPool, MemoryReservation, TrackingPool, UnboundedMemoryPool } from '../../src/exec/memory.ts';
import { DiskUsage, SpillFolder, Spiller, trimDictionary } from '../../src/exec/spill.ts';
import { SessionContext } from '../../src/index.ts';
import { Config } from '../../src/session/config.ts';
import { DataFusionError } from '../../src/util/errors.ts';

const dir = mkdtempSync(join(tmpdir(), 'df-mem-'));
after(() => { rmSync(dir, { recursive: true, force: true }); });

test('a greedy pool gives memory until there is none', () => {
  const pool = new GreedyMemoryPool(100), a = new MemoryReservation(pool, 'a'), b = new MemoryReservation(pool, 'b');
  assert.equal(a.tryGrow(60), true);
  assert.equal(b.tryGrow(41), false);
  assert.equal(b.tryGrow(40), true);
  assert.equal(b.available, 0);
  a.grow(5);
  assert.deepEqual([pool.reserved, a.size, a.peak, b.available], [105, 65, 65, 0]);
  a.shrink(35);
  assert.equal(b.available, 30);
  b.mustResize(70);
  assert.throws(() => { b.mustResize(71); }, (e: unknown) => e instanceof DataFusionError && e.code === 'RESOURCES' && /Failed to allocate additional 1.0 B for b with 70.0 B already allocated/.test(e.message));
  assert.equal(b.size, 70);
  assert.equal(b.tryResize(10), true);
  assert.equal(a.free(), 30);
  a.close(); a.close(); b.close();
  assert.equal(pool.reserved, 0);
});
test('a fair pool divides memory between those that can write to disk', () => {
  const pool = new FairSpillPool(100), fixed = new MemoryReservation(pool, 'fixed'), a = new MemoryReservation(pool, 'a', true), b = new MemoryReservation(pool, 'b', true);
  assert.equal(fixed.tryGrow(20), true);
  assert.equal(a.tryGrow(41), false);
  assert.equal(a.tryGrow(40), true);
  assert.equal(b.tryGrow(40), true);
  assert.equal(fixed.tryGrow(1), false);
  b.close();
  assert.equal(a.tryGrow(40), true);
  assert.equal(a.tryGrow(1), false);
  assert.equal(pool.reserved, 100);
});
test('errors of a tracking pool name the largest users', () => {
  const pool = new TrackingPool(new GreedyMemoryPool(1000), 2), all = [300, 100, 500].map((n, i) => { const r = new MemoryReservation(pool, `r${i}`, i === 2); r.grow(n); return r; });
  assert.throws(() => { all[1]!.mustGrow(200); }, (e: unknown) => {
    assert.match((e as Error).message, /Additional allocation failed for r1 with top memory consumers \(across reservations\) as:\n {2}r2#\d+\(can spill: true\) consumed 500.0 B, peak 500.0 B,\n {2}r0#\d+\(can spill: false\) consumed 300.0 B, peak 300.0 B\.\nError: Failed to allocate/);
    return true;
  });
  assert.equal(new MemoryReservation(new UnboundedMemoryPool(), 'x').limited, false);
});

const schema = new Schema([new Field('i', D.Int64, false), new Field('s', D.Utf8, true), new Field('d', D.Dictionary(D.Int32, D.Utf8), true), new Field('l', D.List(D.Float64), true)], { made: 'here' });
const batch = (from: number, n: number): RecordBatch => {
  const at = Array.from({ length: n }, (_, k) => from + k), lists = Vector.list(D.List(D.Float64), Int32Array.from({ length: n + 1 }, (_, k) => k), Vector.from(D.Float64, at));
  return new RecordBatch(schema, [Vector.from(D.Int64, at), Vector.from(D.Utf8, at.map((x) => (x % 3 === 0 ? null : `text ${x}`))), Vector.encoded(schema.fields[2]!.type, Int32Array.from(at, (x) => x % 2), Vector.from(D.Utf8, ['even', 'odd', 'unused']), null), lists], n);
};
const text = (bs: readonly RecordBatch[]): string => bs.map((b) => b.columns.map((c) => c.toString()).join('\n')).join('\n');
test('batches written to disk come back equal, and files go away', async () => {
  const usage = new DiskUsage(), folder = new SpillFolder(new Config({ 'runtime.temp_directory': dir }), usage), spiller = new Spiller(schema, folder, null), all = [batch(0, 100), batch(100, 7), batch(107, 1)];
  assert.equal(await spiller.write([], 'nothing'), null);
  assert.equal(readdirSync(dir).length, 0);
  const file = (await spiller.write(all, 'Some Operator[0]'))!;
  assert.deepEqual([file.rows, file.longestBatch, usage.files, usage.bytes], [108, 100, 1, file.bytes]);
  for (let round = 0; round < 2; round++) { const back = []; for await (const b of file.read()) { assert(b.schema.equals(schema)); back.push(b); } assert.equal(text(back), text(all)); }
  for await (const _ of file.consume()) break;
  assert.deepEqual([usage.files, usage.bytes, existsSync(file.path)], [0, 0, false]);
  const w = spiller.start('given up');
  await w.append(all[0]!);
  assert.equal(usage.files, 1);
  await w.abort();
  assert.deepEqual([usage.files, usage.bytes, readdirSync(dirname(file.path)).length], [0, 0, 0]);
  await spiller.write(all, 'left');
  folder.remove();
  assert.equal(readdirSync(dir).length, 0);
});
test('disk space has a limit too', async () => {
  const folder = new SpillFolder(new Config({ 'runtime.temp_directory': dir, 'runtime.max_temp_directory_size': '1K' }), new DiskUsage()), spiller = new Spiller(schema, folder, null);
  await assert.rejects(spiller.write([batch(0, 1000)], 'x'), /exceeded the allowable limit of 1024.0 B/);
  folder.remove();
});
test('dictionaries lose the values that no row has', () => {
  const v = Vector.encoded(D.Dictionary(D.Int32, D.Utf8), Int32Array.from([3, 1, 0]), Vector.from(D.Utf8, ['a', 'b', 'c', 'd']), Uint8Array.from([1, 1, 0])), t = trimDictionary(v);
  assert.equal(t.dict!.length, 2);
  assert.deepEqual([0, 1, 2].map((i) => t.get(i)), ['d', 'b', null]);
});
test('queries that run out of memory give right answers from disk and leave nothing behind', async () => {
  const run = async (limit: string | null, sql: string): Promise<unknown[]> => {
    const ctx = new SessionContext({ settings: { 'runtime.temp_directory': dir, 'sql_parser.dialect': 'postgres', ...(limit !== null && { 'runtime.memory_limit': limit, 'execution.sort_spill_reservation_bytes': 200_000 }) } }), rows = await ctx.sql(sql).toRows();
    assert.equal(ctx.state.memory.reserved, 0);
    return rows;
  };
  const queries: [string, string][] = [
    ['2M', 'SELECT count(*) AS n, sum(a * b) AS s FROM (SELECT value AS a, row_number() OVER (ORDER BY value * 7919 % 100003) AS b FROM generate_series(1, 100000))'],
    ['2M', "SELECT count(*) AS n, sum(c) AS s, min(k) AS lo FROM (SELECT concat('key', value % 50000) AS k, count(*) AS c FROM generate_series(1, 200000) GROUP BY 1)"],
    ['4M', 'WITH t AS MATERIALIZED (SELECT value AS v FROM generate_series(1, 300000)) SELECT count(*) AS n, sum(v) AS s FROM t WHERE v % 2 = 0 UNION ALL SELECT max(v), min(v) FROM t ORDER BY 1'],
    ['3M', 'SELECT count(*) AS n, sum(v * r) AS s FROM (SELECT value AS v, row_number() OVER (PARTITION BY value % 10 ORDER BY value DESC) AS r FROM generate_series(1, 100000))'],
  ];
  for (const [limit, sql] of queries) assert.deepEqual(await run(limit, sql), await run(null, sql), sql);
  assert.deepEqual(readdirSync(dir), []);
});
