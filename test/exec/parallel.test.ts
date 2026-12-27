import { after, before, test } from 'node:test';
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { existsSync, mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import type { Worker } from 'node:worker_threads';
import { promisify } from 'node:util';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType, Field, Schema } from '../../src/arrow/datatype.ts';
import { Scalar, Vector, seriesOf } from '../../src/arrow/vector.ts';
import { Decoder, Encoder } from '../../src/exec/parallel/codec.ts';
import { MemoryReservation } from '../../src/exec/memory.ts';
import { SharedMemoryPool } from '../../src/exec/parallel/memory.ts';
import { Pool } from '../../src/exec/parallel/pool.ts';
import { KeyRangeBitmap, type KeyRangePart } from '../../src/physical/key-range.ts';
import { DataFusionError, SessionContext, type SessionOptions, defineTable, udf } from '../../src/index.ts';

const THREADS = 3, folder = mkdtempSync(join(tmpdir(), 'parallel-')), spills = mkdtempSync(join(tmpdir(), 'parallel-spill-')), run = promisify(execFile);
const open: SessionContext[] = [];
/** A session with the tables of the tests. Without a limit on size, so that every query that can goes to the workers. */
async function session(threads: number, settings: SessionOptions['settings'] = {}): Promise<SessionContext> {
  const ctx = new SessionContext({ threads, settings: { 'execution.target_partitions': 4, 'runtime.temp_directory': spills, ...settings } });
  if (threads > 1) ctx.state.parallel = { threads, smallest: 0, memory: 0 };
  for (const t of ['facts', 'items', 'few', 'ranges']) await ctx.sql(`CREATE EXTERNAL TABLE ${t} STORED AS PARQUET LOCATION '${folder}/${t}/'`);
  open.push(ctx);
  return ctx;
}
let one: SessionContext, many: SessionContext;
const texts = (batches: readonly RecordBatch[]): string[] => batches.flatMap((b) => Array.from({ length: b.numRows }, (_, i) => b.columns.map((c) => { const x: unknown = c.get(i); return typeof x === 'number' && !Number.isInteger(x) ? x.toPrecision(10) : Array.isArray(x) || (typeof x === 'object' && x !== null) ? JSON.stringify(x, (_k, v: unknown) => (typeof v === 'bigint' ? `${v}n` : v)) : String(x); }).join('|')));
/** Runs a query on workers. Fails if it stays on this thread. */
async function onWorkers(sql: string, ctx = many): Promise<string[]> {
  const before = Pool.count, out = texts(await ctx.sql(sql).collect());
  assert.equal(Pool.count, before + 1, `not on workers: ${sql}`);
  return out;
}
async function same(sql: string, ctx = many): Promise<string[]> {
  const expected = texts(await one.sql(sql).collect()), got = await onWorkers(sql, ctx);
  if (!/order by [^)]*$/i.test(sql)) { expected.sort(); got.sort(); }
  assert.deepEqual(got, expected, sql);
  assert.ok(expected.length > 0, `no rows: ${sql}`);
  return got;
}
before(async () => {
  const make = new SessionContext();
  const files = async (table: string, n: number, query: (from: number) => string): Promise<void> => { for (let i = 0; i < n; i++) await make.sql(`COPY (${query(i)}) TO '${folder}/${table}/${i}.parquet' STORED AS PARQUET`); };
  await files('facts', 5, (i) => `SELECT value + ${i * 20000} AS id, (value * 7919) % 5003 AS k, value % 13 AS g, 'text ' || (value % 101) AS s, CASE WHEN value % 17 = 0 THEN NULL ELSE value / 8.0 END AS x FROM generate_series(1, 20000)`);
  await files('items', 3, (i) => `SELECT value * 3 + ${i} AS k, 'item ' || value AS name, CASE WHEN value % 5 = 0 THEN NULL ELSE value % 23 END AS n FROM generate_series(0, 1500)`);
  await files('few', 1, () => "SELECT value AS k, 'few ' || value AS name FROM generate_series(1, 40)");
  await files('ranges', 2, (i) => `SELECT value * 1000 + ${i * 500} AS low, value * 1000 + ${i * 500} + 40 AS high FROM generate_series(0, 20)`);
  await make.close();
  one = await session(1);
  many = await session(THREADS);
});
after(async () => { for (const c of open) await c.close(); for (const d of [folder, spills]) rmSync(d, { recursive: true, force: true }); });

test('each kind of exchange gives the rows that one thread gives', async () => {
  // Hash, then rows of all partitions in the order of a sort.
  await same('SELECT g, count(*), sum(id), min(s), max(x) FROM facts GROUP BY g ORDER BY g');
  await same('SELECT g, arg_min(s, k ORDER BY id), arg_max(s, k ORDER BY id DESC), mode(s) FROM facts GROUP BY g ORDER BY g');
  await same('SELECT k, s, count(*) AS n, avg(x) FROM facts GROUP BY k, s ORDER BY n DESC, k, s LIMIT 50');
  await same('SELECT id, s FROM facts WHERE k < 40 ORDER BY s, id');
  await same('SELECT count(DISTINCT k), count(DISTINCT s) FROM facts');
  // Partitions as they are.
  await same('SELECT id, x FROM facts WHERE k = 17');
  await same('SELECT sum(x), count(*) FROM facts');
  // One partition divided among many, and windows over ordered input.
  await same('SELECT id, sum(x) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS w, row_number() OVER (PARTITION BY s ORDER BY id DESC) AS r FROM facts WHERE id % 50 = 3');
  await same('SELECT g, count(*) FROM (SELECT g FROM facts ORDER BY id LIMIT 500) GROUP BY g');
  await same('SELECT id FROM facts WHERE g = 3 UNION ALL SELECT k FROM items');
  await same('SELECT k FROM facts INTERSECT SELECT k FROM items');
  await same('SELECT k FROM items EXCEPT SELECT k FROM facts WHERE g < 3');
});
test('joins of every type, with one build side for all threads or one for each partition', async () => {
  for (const threshold of [0, 1_000_000]) {
    const settings = { 'optimizer.hash_join_single_partition_threshold': threshold, 'optimizer.hash_join_single_partition_threshold_rows': threshold } as const, ctx = await session(THREADS, settings);
    for (const type of ['INNER', 'LEFT', 'RIGHT', 'FULL']) {
      await same(`SELECT f.id, i.name, i.n FROM items i ${type} JOIN facts f ON f.k = i.k`, ctx);
      await same(`SELECT f.id, i.name FROM items i ${type} JOIN facts f ON f.k = i.k AND f.g < i.n`, ctx);
      await same(`SELECT f.id, i.name FROM facts f ${type} JOIN items i ON f.k = i.k AND f.id % 3 = 0`, ctx);
    }
    for (const type of ['LEFT SEMI', 'LEFT ANTI', 'RIGHT SEMI', 'RIGHT ANTI']) await same(`SELECT * FROM items i ${type} JOIN facts f ON f.k = i.k AND f.g > 3 AND f.id < 9000`, ctx);
    await same('SELECT name FROM items WHERE k NOT IN (SELECT k FROM facts WHERE g = 2)', ctx);
    await same('SELECT name, k IN (SELECT k FROM facts WHERE g = 2) OR n = 4 AS found FROM items', ctx);
    await same('SELECT f.id, a.name, b.name FROM facts f JOIN items a ON a.k = f.k JOIN few b ON b.k = f.g WHERE a.n < 5', ctx);
  }
  for (const type of ['INNER', 'LEFT', 'RIGHT', 'FULL']) await same(`SELECT r.low, f.id FROM ranges r ${type} JOIN facts f ON f.id > r.low AND f.id < r.high AND f.g < 5`);
  await same('SELECT f.id, w.name FROM facts f CROSS JOIN few w WHERE f.k = 11');
  const merge = await session(THREADS, { 'optimizer.prefer_hash_join': false });
  for (const type of ['INNER', 'LEFT', 'FULL']) await same(`SELECT f.id, i.name FROM items i ${type} JOIN facts f ON f.k = i.k`, merge);
});
test('NOT IN with nulls on either side', async () => {
  await one.sql('SELECT 1').collect();
  for (const n of ['n', 'coalesce(n, 100)']) {
    const sql = `SELECT count(*) FROM few WHERE k NOT IN (SELECT ${n} FROM items)`;
    assert.deepEqual(await onWorkers(sql), texts(await one.sql(sql).collect()));
    await same(`SELECT count(*) FROM items WHERE n NOT IN (SELECT k FROM few WHERE k > ${n === 'n' ? 5 : 30})`);
  }
});
test('subqueries and queries that are used more than once', async () => {
  await same('SELECT count(*) FROM facts WHERE x > (SELECT avg(x) FROM facts) AND k < (SELECT max(k) / 2 FROM items)');
  await same('SELECT name, (SELECT count(*) FROM facts f WHERE f.k = i.k) AS n FROM items i WHERE i.n = 7');
  const dialect = async (d: string): Promise<void> => { for (const c of [one, many]) await c.sql(`SET datafusion.sql_parser.dialect = '${d}'`); };
  await dialect('postgres');
  await same('WITH a AS MATERIALIZED (SELECT k, count(*) AS n FROM facts GROUP BY k) SELECT x.k, y.n FROM a x JOIN a y ON x.k = y.k + 1');
  await same('WITH a AS MATERIALIZED (SELECT id, k FROM facts WHERE g = 2), b AS MATERIALIZED (SELECT k, max(id) AS m FROM a GROUP BY k) SELECT a.id, b.m, (SELECT count(*) FROM b) AS n FROM a JOIN b ON a.k = b.k ORDER BY a.id LIMIT 100');
  await dialect('generic');
  await same('WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 20) SELECT r.n, f.id FROM r JOIN facts f ON f.k = r.n');
});
test('columns of all types get from one thread to another', async () => {
  const columns = [
    'CAST(v AS TINYINT) AS i8', 'CAST(v AS SMALLINT) AS i16', 'CAST(v AS INT) AS i32', 'v * 3000000000 AS i64', "arrow_cast(v, 'UInt8') AS u8", "arrow_cast(v * 4000000000000, 'UInt64') AS u64", "arrow_cast(v / 4.0, 'Float16') AS f16", 'CAST(v / 3.0 AS REAL) AS f32',
    'v / 7.0 AS f64', 'v % 2 = 0 AS b', "CAST(v AS DECIMAL(38, 10)) / 3 AS d128", "arrow_cast(v, 'Decimal256(60, 5)') AS d256", "'ä€😀' || v AS s", "arrow_cast('v' || v, 'LargeUtf8') AS ls", "arrow_cast('view ' || (v % 3), 'Utf8View') AS sv", "CAST('b' || v AS BYTEA) AS bin",
    "arrow_cast(arrow_cast('abc', 'Binary'), 'FixedSizeBinary(3)') AS fb", "arrow_cast('d' || (v % 4), 'Dictionary(Int32, Utf8)') AS dict", "DATE '2020-01-01' + CAST(v AS INT) AS d", "arrow_cast(v, 'Date64') AS d64", "TIMESTAMP '2021-05-06 01:02:03.123456789' + CAST(v || ' hours' AS INTERVAL) AS ts",
    "arrow_cast(v, 'Timestamp(Millisecond, Some(\"Europe/Paris\"))') AS tz", "arrow_cast(v, 'Time64(Nanosecond)') AS t64", "arrow_cast(v, 'Duration(Second)') AS dur", "CAST(v || ' months 2 days 3 seconds' AS INTERVAL) AS iv", '[v, v + 1, NULL] AS l', "arrow_cast([v, v], 'LargeList(Int64)') AS ll", "arrow_cast([v, 1], 'FixedSizeList(2, Int64)') AS fl",
    "named_struct('a', v, 'b', ['x' || v, NULL]) AS st", "MAP {'k' || v: v} AS m", 'NULL AS nothing',
  ].map((c) => { const [, e, n] = /^(.*) AS (\w+)$/.exec(c)!; return `CASE WHEN v % 7 = 6 THEN NULL ELSE ${e!} END AS ${n!}`; });
  for (const c of [one, many]) await c.sql(`CREATE TABLE types AS SELECT v, ${columns.join(', ')} FROM (SELECT value AS v FROM generate_series(1, 60)) q`);
  // The rows start on the thread of the session, are sorted elsewhere and come back. Then once more with other batches.
  assert.equal((await same('SELECT * FROM types ORDER BY v DESC')).length, 60);
  await many.sql('SET datafusion.execution.batch_size = 7');
  await same('SELECT t.*, f.name FROM types t JOIN few f ON t.v = f.k ORDER BY t.v');
  await many.sql('SET datafusion.execution.batch_size = 8192');
});
test('a dictionary that grows is sent once, whatever version a batch has', () => {
  const schema = new Schema([new Field('a', DataType.Utf8View), new Field('b', DataType.Utf8View)]), series = {}, words = Array.from({ length: 300 }, (_, i) => `word ${i}`);
  const version = (n: number, codes: number[]): Vector => Vector.encoded(DataType.Utf8View, Int32Array.from(codes), Vector.ofSeries(DataType.Utf8View, words.slice(0, n), series));
  const rows = Array.from({ length: 200 }, (_, i) => i), mod = (n: number): number[] => rows.map((i) => (i * 7) % n);
  const batches = [[100, 100], [130, 100], [130, 130], [300, 210], [90, 300]].map(([a, b]) => new RecordBatch(schema, [version(a!, mod(a!)), version(b!, mod(b!))], 200));
  const encoder = new Encoder(schema, false), decoder = new Decoder(schema), parcels = batches.map((b) => encoder.encode(b));
  assert.deepEqual(parcels.map((p) => (p.texts ?? []).join('|')), [words.slice(0, 100).join(''), words.slice(100, 130).join(''), '', words.slice(130).join(''), '']);
  const seen = new Set<object>();
  // All arrive before the first is read, as in a queue.
  const got = parcels.map((p) => decoder.receive(p)).map((p) => decoder.decode(p));
  got.forEach((b, i) => { b.columns.forEach((c, k) => { assert.deepEqual([...c], [...batches[i]!.columns[k]!]); assert.equal(c.dict!.length, batches[i]!.columns[k]!.dict!.length); seen.add(seriesOf(c.dict!)); }); });
  assert.equal(seen.size, 1, 'what is known about one version holds for the others');
  // A new dictionary in one batch, in two versions.
  const both = new RecordBatch(schema, [version(10, mod(10)), version(20, mod(20))], 200), there = new Decoder(schema);
  assert.deepEqual(there.decode(there.receive(new Encoder(schema, false).encode(both))).columns.map((c) => [...c]), both.columns.map((c) => [...c]));
});

test('ranges of keys on all threads answer as if they had been added up', () => {
  const at = (x: number): Scalar => new Scalar(DataType.Int64, x), part = (keys: number[]): KeyRangePart => {
    const v = Vector.from(DataType.Int64, keys.map(BigInt));
    return KeyRangeBitmap.of(v, at(Math.min(...keys)), at(Math.max(...keys)), keys.length) ?? { keys: v };
  };
  for (const step of [1, 37, 9001, 1e7]) {
    const parts = [part([5, 60, 61, 900].map((x) => x * step)), part([-70, 3, 200, 777].map((x) => x * step)), { min: at(400 * step), max: at(410 * step) }, { keys: Vector.from(DataType.Int64, [BigInt(650 * step), null]) }];
    const asks = KeyRangeBitmap.union(at(-70 * step), at(900 * step), parts)!, added = KeyRangeBitmap.union(at(-70 * step), at(900 * step), parts, true)!, found = new Set<boolean>();
    for (let lo = -80 * step; lo < 910 * step; lo += step * 0.75) for (const width of [0, 1, step, 40 * step]) {
      const from = Math.floor(lo), answer = added.mayContainRange(from, from + width);
      assert.equal(asks.mayContainRange(from, from + width), answer, `${from} to ${from + width}`);
      found.add(answer);
    }
    assert.equal(found.size, 2);
    assert.deepEqual(asks.fill, added.fill);
  }
});

test('sender and receiver forget the same dictionaries', () => {
  const schema = new Schema([new Field('a', DataType.Utf8), new Field('b', DataType.LargeUtf8), new Field('c', DataType.Utf8)]), n = 50, codes = Int32Array.from({ length: n }, (_, i) => i % 10);
  const dict = (type: DataType, k: number): Vector => Vector.ofSeries(type, Array.from({ length: 10 }, (_, i) => `${k}/${i}`), all[k]!);
  const all = Array.from({ length: 100 }, () => ({})), encoder = new Encoder(schema, false), decoder = new Decoder(schema);
  for (let i = 0; i < 400; i++) {
    // The same series under two types, and one that comes back after different numbers of others.
    const b = new RecordBatch(schema, [Vector.encoded(DataType.Utf8, codes, dict(DataType.Utf8, i % 70)), Vector.encoded(DataType.LargeUtf8, codes, dict(DataType.LargeUtf8, i % 70)), Vector.encoded(DataType.Utf8, codes, dict(DataType.Utf8, (i * i) % 100))], n);
    assert.deepEqual(decoder.decode(decoder.receive(encoder.encode(b))).columns.map((c) => [...c]), b.columns.map((c) => [...c]));
  }
});

test('queries can end early', async () => {
  assert.equal((await onWorkers('SELECT * FROM facts LIMIT 5')).length, 5);
  assert.equal((await onWorkers('SELECT f.id, i.name FROM facts f JOIN items i ON f.k = i.k LIMIT 9000')).length, 9000);
  assert.equal((await onWorkers('SELECT id FROM facts LIMIT 0 OFFSET 3').catch(() => [])).length, 0);
  let n = 0;
  for await (const row of many.sql('SELECT id, name FROM facts CROSS JOIN few').rows()) { assert.ok('id' in row); if (++n === 10) break; }
  assert.equal(n, 10);
  await idle();
});
test('errors keep their class, code and message', async () => {
  for (const sql of ['SELECT 10 / (k - 17) FROM facts', "SELECT CAST(s AS INT) FROM facts", 'SELECT g, sum(10 / (id - 77777)) FROM facts GROUP BY g', 'SELECT * FROM items i JOIN facts f ON i.k = f.k AND 5 / (f.id - 7) > 0']) {
    const failed = async (c: SessionContext): Promise<DataFusionError> => { try { await c.sql(sql).collect(); } catch (e) { assert.ok(e instanceof DataFusionError, String(e)); return e; } throw new Error(`no error: ${sql}`); };
    const count = Pool.count, a = await failed(one), b = await failed(many);
    assert.equal(Pool.count, count + 1);
    assert.deepEqual([b.name, b.code, b.message], [a.name, a.code, a.message]);
  }
  await idle();
  await same('SELECT count(*) FROM facts');
});
test('a signal stops a query, and so does closing the session', async () => {
  const slow = 'SELECT sum(a.x * b.x) FROM facts a CROSS JOIN facts b', stop = new AbortController(), started = performance.now();
  setTimeout(() => { stop.abort(new Error('enough')); }, 150);
  await assert.rejects(many.sql(slow).collect({ signal: stop.signal }), /enough|cancel/i);
  const ctx = await session(THREADS), running = ctx.sql(slow).collect();
  setTimeout(() => { void ctx.close(); }, 150);
  await assert.rejects(running, /closed/);
  assert.ok(performance.now() - started < 10_000);
  await idle();
  await same('SELECT count(*) FROM facts');
});
test('workers stop when a query is aborted while nobody reads its rows', async () => {
  // Far more rows than fit into the queues between the threads, so that the workers wait for a reader.
  const sql = 'SELECT f.id, n.name, f.s FROM facts f CROSS JOIN few n', isRunning = (): boolean => (Reflect.get(Pool.get(THREADS), 'running') as ReadonlyMap<number, unknown>).size > 0;
  const stop = new AbortController(), ctx = await session(THREADS);
  for (const [c, options, end, error] of [[many, { signal: stop.signal }, () => { stop.abort(new Error('enough')); }, /enough/], [ctx, {}, () => ctx.close(), /closed/]] as const) {
    const count = Pool.count, rows = c.sql(sql).batches(options), first = await rows.next();
    assert.ok(first.done !== true && first.value.numRows > 0);
    assert.equal(Pool.count, count + 1);
    await sleep(50);
    assert.ok(isRunning());
    const closing = end();
    // Nobody has asked for more yet.
    await idle();
    await closing;
    await assert.rejects(rows.next(), error);
  }
  // The same without a signal: leaving the generator is enough.
  const left = many.sql(sql).batches();
  await left.next();
  await left.return();
  await idle();
  await same('SELECT count(*) FROM facts');
});
test('what a worker cannot have stays on the thread of the session', async () => {
  const ctx = await session(THREADS), seen: number[] = [];
  ctx.register(udf({ name: 'twice', args: [DataType.Int64], returns: DataType.Int64, run: (x) => { seen.push(1); return Number(x) * 2; } }));
  let count = Pool.count;
  assert.equal((await ctx.sql('SELECT twice(id) AS t FROM facts WHERE k = 17').collect()).reduce((n, b) => n + b.numRows, 0) > 0, true);
  assert.equal(Pool.count, count);
  assert.ok(seen.length > 0);
  // A table written in TypeScript is read there, and the rest still runs on workers.
  ctx.register('made', defineTable({ schema: { k: DataType.Int64 }, *scan() { seen.push(2); for (let k = 1; k <= 100; k++) yield { k }; } }));
  count = Pool.count;
  assert.deepEqual(texts(await ctx.sql('SELECT count(*), min(s) FROM made JOIN facts ON made.k = facts.k').collect()), texts(await one.sql('SELECT count(*), min(s) FROM facts WHERE k BETWEEN 1 AND 100').collect()));
  assert.equal(Pool.count, count + 1);
  assert.equal(seen.at(-1), 2);
  // The same for rows in memory.
  await ctx.sql('CREATE TABLE mine AS SELECT value AS k FROM generate_series(1, 100)');
  count = Pool.count;
  assert.deepEqual(texts(await ctx.sql('SELECT count(*) FROM mine JOIN facts ON mine.k = facts.k').collect()), texts(await one.sql('SELECT count(*) FROM facts WHERE k BETWEEN 1 AND 100').collect()));
  assert.equal(Pool.count, count + 1);
});
test('several queries at once', async () => {
  const all = await Promise.all(Array.from({ length: 6 }, (_, i) => many.sql(`SELECT count(*) AS n, sum(f.id) AS s FROM facts f JOIN items i ON f.k = i.k WHERE f.g = ${i}`).collect()));
  for (let i = 0; i < 6; i++) assert.deepEqual(texts(all[i]!), texts(await one.sql(`SELECT count(*) AS n, sum(f.id) AS s FROM facts f JOIN items i ON f.k = i.k WHERE f.g = ${i}`).collect()));
});
test('with little memory rows go to disk, and nothing is left there', async () => {
  const queries = ['SELECT id, s, x FROM facts ORDER BY s, id DESC', 'SELECT id, count(*), max(s) FROM facts GROUP BY id'], done: string[] = [];
  const short = (e: unknown): void => { if (!(e instanceof DataFusionError) || e.code !== 'RESOURCES') throw e; };
  // Threads get memory first come, first served, as in the original, so a query with too little sometimes gets through and sometimes not. Its rows are right if it does.
  for (const limit of ['50K', '3M', '4M', '6M', '12M', '24M']) {
    const ctx = await session(THREADS, { 'runtime.memory_limit': limit, 'execution.sort_spill_reservation_bytes': 65536 });
    for (const sql of queries) {
      await same(sql, ctx).then(() => { done.push(limit); }, short);
    }
    await idle();
    assert.equal(ctx.state.memory.reserved, 0, limit);
  }
  assert.ok(!done.includes('50K') && done.filter((x) => x === '24M').length === 2, done.join());
  for (let i = 0; i < 100 && readdirSync(spills).length > 0; i++) await sleep(20);
  assert.deepEqual(readdirSync(spills), []);
});
test('threads share a memory limit', async () => {
  const mine = new SharedMemoryPool(10_000), other = new SharedMemoryPool(10_000, mine.used, 0), a = new MemoryReservation(mine, 'a'), b = new MemoryReservation(other, 'b');
  assert.ok(a.tryGrow(6000));
  assert.ok(!b.tryGrow(5000));
  assert.throws(() => { b.mustGrow(5000); }, /Failed to allocate additional 4.9 KB for b .* greedy\(used: 6.0 KB, pool_size: 9.8 KB\)/);
  assert.ok(b.tryGrow(3000));
  assert.ok(!a.tryGrow(1500));
  b.close();
  assert.ok(a.tryGrow(4000));
  // What a thread had that has died goes to the others.
  a.shrink(9000);
  b.tryGrow(1);
  const dead = new MemoryReservation(other, 'c');
  assert.ok(dead.tryGrow(8000) && !a.tryGrow(5000));
  mine.forget(1);
  assert.ok(a.tryGrow(8000));
  // With less than each thread needs to do anything at all, one thread does it.
  const small = new SessionContext({ threads: 2, settings: { 'runtime.memory_limit': '20M' } });
  open.push(small);
  small.state.parallel = { ...small.state.parallel, smallest: 0 };
  await small.sql(`CREATE EXTERNAL TABLE facts STORED AS PARQUET LOCATION '${folder}/facts/'`);
  const count = Pool.count;
  await small.sql('SELECT count(DISTINCT k) FROM facts').collect();
  assert.equal(Pool.count, count);
  small.set('runtime.memory_limit', '40M');
  await small.sql('SELECT count(DISTINCT k) FROM facts').collect();
  assert.equal(Pool.count, count + 1);
});
test('EXPLAIN shows the plan as ever, and EXPLAIN ANALYZE counts the rows of all threads', async () => {
  const sql = 'SELECT g, count(*) FROM facts WHERE k < 1000 GROUP BY g', plan = async (c: SessionContext, what: string): Promise<string> => texts(await c.sql(`${what} ${sql}`).collect()).join('\n');
  assert.equal(await plan(many, 'EXPLAIN'), await plan(one, 'EXPLAIN'));
  const rows = (t: string): string[] => t.split('\n').map((l) => `${/^\S*\s*(\w+)/.exec(l)?.[1] ?? ''} ${/output_rows=[^,\]]*/.exec(l)?.[0] ?? ''}`), count = Pool.count;
  assert.deepEqual(rows(await plan(many, 'EXPLAIN ANALYZE')), rows(await plan(one, 'EXPLAIN ANALYZE')));
  assert.equal(Pool.count, count + 1);
});
test('a worker that dies fails its queries, and the next ones get new workers', async () => {
  const running = many.sql('SELECT sum(a.x * b.x) FROM facts a CROSS JOIN facts b').collect(), workers = Reflect.get(Pool.get(THREADS), 'workers') as Worker[];
  setTimeout(() => { void workers[1]!.terminate(); }, 200);
  await assert.rejects(running, (e: unknown) => e instanceof DataFusionError && /worker thread has died/.test(e.message));
  await same('SELECT g, count(*) FROM facts GROUP BY g');
  assert.notEqual((Reflect.get(Pool.get(THREADS), 'workers') as Worker[])[1], workers[1]);
});
test('the number of threads', () => {
  for (const threads of [0, -1, 1.5, NaN, 1000]) assert.throws(() => new SessionContext({ threads }), /threads must be/);
  const target = (o: SessionOptions): string | null => { const c = new SessionContext(o); open.push(c); return c.state.config.get('execution.target_partitions'); };
  assert.equal(target({ threads: 3 }), '3');
  assert.equal(target({ threads: 3, settings: { 'execution.target_partitions': 5 } }), '5');
  assert.equal(target({ threads: 3, settings: { 'datafusion.execution.target_partitions': 5 } }), '5');
  assert.equal(target({}), target({ threads: 1 }));
});
/** Runs a program of its own, which has to end by itself. */
async function program(from: string, text: string): Promise<string> {
  const index = pathToFileURL(join(import.meta.dirname, '../..', from)).href;
  return (await run(process.execPath, ['--input-type=module', '-e', `import { SessionContext } from ${JSON.stringify(index)};
    const ctx = new SessionContext({ threads: 2 }); ctx.state.parallel = { threads: 2, smallest: 0, memory: 0 };
    await ctx.sql("CREATE EXTERNAL TABLE facts STORED AS PARQUET LOCATION '${folder}/facts/'");
    const { workers } = await import(${JSON.stringify(new URL('.', index).href)} + 'exec/parallel/pool${from.endsWith('.ts') ? '.ts' : '.js'}').then(({ Pool }) => ({ workers: () => Pool.count }));
    ${text}`], { timeout: 60_000 })).stdout.trim();
}
const QUERY = "const rows = await ctx.sql('SELECT count(*) AS n FROM facts WHERE g < 5').toRows();";
test('a process ends by itself, with the session closed or not', async () => {
  assert.equal(await program('src/index.ts', `${QUERY} console.log(Number(rows[0].n), workers());`), '38470 1');
  assert.equal(await program('src/index.ts', `${QUERY} await ctx.close(); console.log(Number(rows[0].n), process.getActiveResourcesInfo().filter((x) => x === 'Worker' || x === 'MessagePort').length);`), '38470 0');
  assert.equal(await program('src/index.ts', "for await (const b of ctx.sql('SELECT * FROM facts').batches()) { console.log('one'); break; }"), 'one');
});
test('the compiled package has its worker, too', { skip: !existsSync(join(import.meta.dirname, '../../dist/exec/parallel/worker.js')) }, async () => {
  assert.equal(await program('dist/index.js', `${QUERY} console.log(Number(rows[0].n), workers());`), '38470 1');
});
/** Waits until no worker has a query. */
async function idle(): Promise<void> {
  const running = Reflect.get(Pool.get(THREADS), 'running') as ReadonlyMap<number, unknown>;
  for (let i = 0; i < 250 && running.size > 0; i++) await sleep(20);
  assert.equal(running.size, 0, 'workers still have a query');
}

test('the built subpaths share Arrow classes and memory pools', { skip: !existsSync(join(import.meta.dirname, '../../dist/index.js')) }, async () => {
  const load = (name: string) => import(name);
  const root = await load('datafusion-typescript');
  const arrow = await load('datafusion-typescript/arrow');
  const engine = await load('datafusion-typescript/engine');
  assert.equal(root.RecordBatch, arrow.RecordBatch);
  assert.equal(root.Vector, arrow.Vector);
  assert.equal(root.FairSpillPool, engine.FairSpillPool);
});
