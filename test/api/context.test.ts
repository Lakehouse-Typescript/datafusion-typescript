import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, test } from 'node:test';
import { DataFrame, DataFusionError, DataType, SessionContext, asyncUdf, col, defineTable, f, notNull } from '../../src/index.ts';

const dir = mkdtempSync(join(tmpdir(), 'df-ctx-'));
after(() => { rmSync(dir, { recursive: true, force: true }); });
const rejects = (p: PromiseLike<unknown>, message: RegExp, code: string): Promise<void> => assert.rejects(async () => { await p; }, (e: unknown) => { assert(e instanceof DataFusionError, String(e)); assert.match(e.message, message); assert.equal(e.code, code); return true; });

test('SQL with values, by template and by number or name', async () => {
  const ctx = new SessionContext();
  ctx.register('t', ctx.fromRows([{ id: 1, name: "O'Hara" }, { id: 2, name: 'x' }]));
  const name = "O'Hara";
  assert.deepEqual(await ctx.sql<{ id: number }>`SELECT id FROM t WHERE name = ${name}`.toRows(), [{ id: 1 }]);
  assert.deepEqual(await ctx.sql`SELECT ${1} + ${2} AS x, ${null} IS NULL AS n, ${'$1'} AS s`.first(), { x: 3, n: true, s: '$1' });
  assert.deepEqual(await ctx.sql('SELECT id FROM t WHERE id > $1 AND name <> $2', [1, name]).toRows(), [{ id: 2 }]);
  assert.deepEqual(await ctx.sql('SELECT id FROM t WHERE name = $name', { name }).toRows(), [{ id: 1 }]);
  assert.deepEqual(await ctx.sql('SELECT $1 AS a, $2 AS d', [[1, 2], new Date(0)]).first(), { a: [1, 2], d: new Date(0) });
  assert.deepEqual(await ctx.sql`SELECT count(*) AS n FROM t LIMIT ${5}`.first(), { n: 2 });
  await rejects(ctx.sql('SELECT $2', [1]), /No value found for placeholder/, 'PLAN');
  await rejects(ctx.sql('SELEC 1'), /Expected: an SQL statement/, 'SQL_PARSE');
  await rejects(ctx.sql('SELECT 1; SELECT 2'), /single SQL statement/, 'NOT_IMPLEMENTED');
  await rejects(ctx.sql('SELECT * FROM nope'), /table 'datafusion.public.nope' not found/, 'PLAN');
});
test('statements that change something run at once', async () => {
  const ctx = new SessionContext();
  await ctx.sql('CREATE TABLE t (id INT NOT NULL, name VARCHAR)');
  const inserted = await ctx.sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')");
  assert.deepEqual(await inserted.toRows(), [{ count: 2 }]);
  assert.deepEqual(await inserted.toRows(), [{ count: 2 }]);
  assert.equal(await ctx.table('t').count(), 2);
  await ctx.sql('DELETE FROM t WHERE id = 1');
  await ctx.sql("UPDATE t SET name = 'B'");
  assert.deepEqual(await ctx.table('t').toRows(), [{ id: 2, name: 'B' }]);
  await ctx.sql(`COPY t TO '${join(dir, 'copy.csv')}'`);
  assert.deepEqual(await ctx.readCsv(join(dir, 'copy.csv')).toRows(), [{ id: 2, name: 'B' }]);
  assert.deepEqual(await ctx.script("CREATE TABLE u AS VALUES (1), (2); INSERT INTO u VALUES (3); SELECT sum(column1) AS s FROM u").toRows(), [{ s: 6 }]);
  await rejects(ctx.script(' ; '), /no statements/, 'PLAN');
});
test('settings', async () => {
  const ctx = new SessionContext({ settings: { 'execution.time_zone': 'Asia/Tokyo', 'datafusion.execution.batch_size': 2, 'catalog.information_schema': true } });
  assert.equal(ctx.get('execution.batch_size'), '2');
  assert.equal((await ctx.sql('SELECT * FROM generate_series(1, 5)').collect()).length, 3);
  assert.match(String((await ctx.sql('SELECT arrow_typeof(now()) AS t').first())!.t), /Asia\/Tokyo/);
  ctx.set('execution.time_zone', 'UTC');
  assert.deepEqual(await ctx.sql('SHOW datafusion.execution.time_zone').toRows(), [{ name: 'datafusion.execution.time_zone', value: 'UTC' }]);
  await ctx.sql("SET datafusion.execution.batch_size = '3'");
  assert.equal(ctx.get('datafusion.execution.batch_size'), '3');
  assert.throws(() => ctx.set('execution.nope' as never, 1), /not found/);
  assert.throws(() => new SessionContext({ settings: { 'execution.batch_size': 'x' } }), (e: unknown) => e instanceof DataFusionError && e.code === 'CONFIGURATION' && /batch_size/.test(e.message));
});
test('DataFrames see the functions of the session', async () => {
  const ctx = new SessionContext({ settings: { 'execution.time_zone': 'America/New_York' } }), one = ctx.fromRows([{ s: '2024-07-01T00:00:00Z' }]);
  assert.match(String((await one.select(() => ({ t: f.arrowTypeof(f.now()) })).first())!.t), /America\/New_York/);
  const spark = new SessionContext({ functions: 'spark', settings: { 'sql_parser.dialect': 'spark' } });
  assert.deepEqual(await spark.sql("SELECT substring('Spark SQL', -3) AS s, shiftleft(2, 1) AS b").toRows(), [{ s: 'SQL', b: 4 }]);
});
test('register, deregister and names', async () => {
  const ctx = new SessionContext(), df = ctx.fromRows([{ a: 1 }, { a: 2 }]);
  ctx.register('T1', df).register('"T1"', df.filter((r) => r.a.gt(1)));
  assert.deepEqual(await ctx.tableNames(), ['T1', 't1']);
  assert.deepEqual(await ctx.sql('SELECT * FROM t1 UNION ALL SELECT * FROM "T1"').toRows(), [{ a: 1 }, { a: 2 }, { a: 2 }]);
  await ctx.sql('INSERT INTO t1 VALUES (3)');
  assert.equal(await ctx.table('t1').count(), 3);
  ctx.register('t1', ctx.fromRows([{ b: 'x' }]));
  assert.deepEqual(await ctx.table('t1').toRows(), [{ b: 'x' }]);
  assert.equal(ctx.deregister('t1'), true);
  assert.equal(ctx.deregister('t1'), false);
  await rejects(ctx.table('t1'), /not found/, 'PLAN');
  await ctx.sql('CREATE SCHEMA s');
  ctx.register('s.x', df);
  assert.deepEqual(await ctx.tableNames('s'), ['x']);
  assert.throws(() => ctx.register('nope.x', df), /failed to resolve schema: nope/);
  await ctx.register('q', ctx.sql('SELECT 7 AS a'));
  assert.equal(await ctx.table('q').count(), 1);
  const joined = (await ctx.table('s.x')).join(await ctx.table('"T1"'), { on: 'a' });
  assert.deepEqual(await joined.toRows(), [{ a: 2 }, { a: 3 }]);
});
test('JSON array scans check the entire envelope even with a supplied schema or a limited sample', async () => {
  const ctx = new SessionContext({ settings: {
    'execution.batch_size': 1, 'execution.target_partitions': 4, 'optimizer.repartition_file_min_size': 0,
  } });
  const path = join(dir, 'orders.json');
  const rows = [{ id: 1, items: [{ name: 'É', qty: 1 }] }, { id: 2, items: [] }];
  writeFileSync(path, JSON.stringify(rows, null, 2));
  assert.deepEqual(await ctx.readJson(path, { layout: 'array' }).toRows(), rows);
  for (const text of ['[{"id":1},{"id":2}', '[{"id":1}] [{"id":2}]']) {
    writeFileSync(path, text);
    for (const extra of [{}, { schema: { id: DataType.Int64 } }, { inferRows: 1 }])
      await rejects(ctx.readJson(path, { layout: 'array', ...extra }).toRows(), /Invalid JSON array/, 'ARROW');
  }
});
test('files', async () => {
  const ctx = new SessionContext({ filesAsTables: true }), csv = join(dir, 'in.csv');
  writeFileSync(csv, 'id|name\n1|"a, b"\n# no\n2|\n');
  writeFileSync(join(dir, 'in.json'), '[{"x": 1, "y": {"z": [1, 2]}}, {"x": null, "y": null}]');
  const t = await ctx.registerCsv('people', csv, { delimiter: '|', comment: '#', schema: { id: notNull(DataType.Int32), name: DataType.Utf8 } });
  const names: (string | null)[] = (await t.toRows()).map((r) => r.name);
  assert.deepEqual(names, ['a, b', null]);
  assert.deepEqual(await ctx.sql('SELECT name FROM people WHERE id = 1').toRows(), [{ name: 'a, b' }]);
  assert.deepEqual(await ctx.readJson(join(dir, 'in.json'), { layout: 'array' }).toRows(), [{ x: 1, y: { z: [1, 2] } }, { x: null, y: null }]);
  assert.deepEqual((await ctx.readCsv(csv, { header: false, comment: '#', delimiter: '|', nullRegex: '^$' })).columns, ['column_1', 'column_2']);
  writeFileSync(join(dir, 'plain.csv'), 'a,b\n1,2\n');
  assert.deepEqual(await ctx.sql(`SELECT b FROM '${join(dir, 'plain.csv')}'`).toRows(), [{ b: 2 }]);
  const none = join(dir, 'none.csv'), schema = { a: DataType.Int64, b: DataType.Int64 };
  for (const p of [none, join(dir, 'none/'), join(dir, 'none/*.csv'), [join(dir, 'plain.csv'), none]]) for (const o of [{}, { schema }]) await rejects(ctx.readCsv(p, o).toRows(), /There is no file or folder ".*none/, 'IO');
  await rejects(ctx.readParquet(none, { schema }).toRows(), /There is no file or folder/, 'IO');
  await rejects(ctx.readCsv(join(dir, '*.none')), /There are no CSV files at .*\*\.none/, 'IO');
  assert.deepEqual(await ctx.readCsv(join(dir, '*.none'), { schema }).toRows(), [], 'a pattern may match nothing');
  await rejects(ctx.readCsv([]), /A path is needed/, 'PLAN');
  await rejects(ctx.readParquet(csv, { schema }).toRows(), /in\.csv[^]*Invalid Parquet file/, 'PARQUET');
  await rejects(ctx.readParquet(csv), /in\.csv[^]*Invalid Parquet file/, 'PARQUET');
  // Files that are called like patterns.
  writeFileSync(join(dir, 'r[1].csv'), 'a,b\n5,6\n');
  assert.deepEqual(await ctx.readCsv(join(dir, 'r[1].csv')).toRows(), [{ a: 5, b: 6 }]);
  // Columns of a schema go by position, which must not mix them up.
  await rejects(ctx.readCsv(join(dir, 'plain.csv'), { schema: { b: DataType.Int64, a: DataType.Int64 } }).toRows(), /Column 1 of the file is called "a", but the schema has "b" there/, 'PLAN');
  await rejects(ctx.readCsv(join(dir, 'plain.csv'), { schema: { b: DataType.Int64, a: DataType.Int64 } }).select('a').toRows(), /Column 2 of the file is called "b"/, 'PLAN');
  assert.deepEqual(await ctx.readCsv(join(dir, 'plain.csv'), { schema: { x: DataType.Int64, b: DataType.Int64 } }).toRows(), [{ x: 1, b: 2 }]);
  await rejects(ctx.readCsv(csv, { options: { nope: 1 } }), /nope/, 'CONFIGURATION');
  await rejects(new SessionContext().sql(`SELECT * FROM '${csv}'`), /not found\. To query files by name, use new SessionContext\(\{ filesAsTables: true \}\)$/, 'PLAN');
  await rejects(new SessionContext().sql('SELECT * FROM nothing'), /table 'datafusion\.public\.nothing' not found$/, 'PLAN');
});
test('columns and batches', async () => {
  const ctx = new SessionContext(), df = ctx.fromColumns({ x: new Float64Array([1, 2.5]), i: new Int32Array([1, 2]), s: ['a', null] });
  assert.deepEqual(df.schema.fields.map((x) => x.type.kind), ['Float64', 'Int32', 'Utf8']);
  const rows: { x: number; i: number; s: string | null }[] = await df.toRows();
  assert.deepEqual(rows, [{ x: 1, i: 1, s: 'a' }, { x: 2.5, i: 2, s: null }]);
  assert.deepEqual(await ctx.fromBatches(await df.collect()).toRows(), rows);
  assert.deepEqual(await ctx.fromBatches([], df.schema).toRows(), []);
  assert.throws(() => ctx.fromBatches([]), /needs a schema/);
  assert.throws(() => ctx.fromColumns({ a: [1], b: [1, 2] }), /same length|2 values|lengths/i);
  assert.throws(() => ctx.fromRows([{ a: 1 }, { a: 'x' }]), /a/);
  // @ts-expect-error null in a column without nulls
  assert.throws(() => ctx.fromRows([{ a: null }], { a: notNull(DataType.Int64) }), /null/);
});
test('queries stop when they are aborted, left early or the session closes', async () => {
  const ctx = new SessionContext(), forever = ctx.sql('SELECT count(*) AS n FROM generate_series(1, 100000000000) a');
  const c = new AbortController();
  setTimeout(() => { c.abort(); }, 50);
  await assert.rejects(forever.toRows({ signal: c.signal }), (e: unknown) => (e as Error).name === 'AbortError' || (e as DataFusionError).code === 'CANCELLED');
  await assert.rejects(forever.toRows({ signal: AbortSignal.abort() }));
  let ended = false;
  ctx.register('endless', defineTable({ schema: { x: DataType.Int64 }, async *scan() { try { for (let x = 0; ; x++) yield { x }; } finally { ended = true; } } }));
  for await (const r of ctx.table<{ x: number }>('endless')) if (r.x > 20_000) break;
  assert.equal(ended, true);
  setTimeout(() => void ctx.close(), 50);
  await assert.rejects(forever.toRows(), /closed|abort/i);
  await rejects(ctx.sql('SELECT 1'), /The session is closed/, 'CANCELLED');
  await ctx[Symbol.asyncDispose]();
});
test('nothing comes after an abort, and sources and functions that go on are not waited for', async () => {
  const ctx = new SessionContext(), t = ctx.fromRows(Array.from({ length: 20_000 }, (_, i) => ({ i }))), why = new Error('enough');
  const soon = (ms: number): AbortSignal => { const c = new AbortController(); setTimeout(() => { c.abort(why); }, ms); return c.signal; }, isWhy = (e: unknown): boolean => e === why;
  const c = new AbortController(), seen: number[] = [];
  await assert.rejects(async () => { for await (const r of t.rows({ signal: c.signal })) { seen.push(r.i); if (r.i === 5) c.abort(why); } }, isWhy);
  assert.deepEqual(seen, [0, 1, 2, 3, 4, 5]);
  // A table that does not listen.
  const deaf = defineTable({ schema: { x: DataType.Int64 }, async *scan() { yield { x: 1 }; await new Promise((r) => { setTimeout(r, 3000).unref(); }); yield { x: 2 }; } });
  let start = performance.now();
  await assert.rejects(ctx.fromTable(deaf).toRows({ signal: soon(30) }), isWhy);
  assert.ok(performance.now() - start < 1500);
  // A function that is awaited starts no more calls and hears of it.
  let calls = 0, told = 0;
  const slow = asyncUdf({ name: 'slow', args: [DataType.Int64], returns: DataType.Int64, concurrency: 4, run: async (x, { signal }) => { calls++; signal.addEventListener('abort', () => { told++; }); await new Promise((r) => { setTimeout(r, 400).unref(); }); return x; } });
  start = performance.now();
  await assert.rejects(t.select((r) => ({ y: slow(r.i) })).toRows({ signal: soon(30) }), isWhy);
  assert.ok(performance.now() - start < 350);
  await new Promise((r) => { setTimeout(r, 450); });
  assert.deepEqual([calls, told], [4, 4]);
  const failing = asyncUdf({ name: 'failing', args: [DataType.Int64], returns: DataType.Int64, run: async (x, { signal }) => { if (x === 0) throw new Error('no answer'); await new Promise((_, reject) => { signal.addEventListener('abort', () => { told++; reject(signal.reason as Error); }); }); return x; } });
  await rejects(t.select((r) => ({ y: failing(r.i) })).toRows(), /The function failing failed: no answer/, 'EXTERNAL');
  assert.equal(told, 19, 'the other 15 calls are told');
});
test('long queries leave time for other work', async () => {
  const ctx = new SessionContext();
  let ticks = 0;
  const timer = setInterval(() => { ticks++; }, 5);
  const start = performance.now();
  await ctx.sql('SELECT sum(value * 2 % 7) FROM generate_series(1, 20000000)').toRows();
  clearInterval(timer);
  const ms = performance.now() - start;
  assert(ticks > ms / 100, `${ticks} timer calls in ${ms} ms`);
});
test('tables from functions', async () => {
  const ctx = new SessionContext(), asked: unknown[] = [];
  const t = defineTable({
    schema: { id: notNull(DataType.Int64), kind: DataType.Utf8, at: DataType.Timestamp('Millisecond') },
    *scan({ columns, where, limit }) { asked.push({ columns, where, limit }); for (let id = 0; id < 10; id++) yield [{ id, kind: id % 2 === 0 ? 'even' : 'odd', at: new Date(id) }]; },
  });
  ctx.register('t', t);
  assert.deepEqual(await ctx.sql("SELECT id FROM t WHERE kind = 'odd' AND 7 > id AND id IN (1, 5, 9) AND at IS NOT NULL AND id % 5 = 0").toRows(), [{ id: 5 }]);
  assert.deepEqual(asked.pop(), { columns: ['id', 'kind', 'at'], where: [{ column: 'kind', op: '=', value: 'odd' }, { column: 'id', op: '<', value: 7 }, { column: 'id', op: 'in', values: [1, 5, 9] }, { column: 'at', op: 'is not null' }], limit: null });
  assert.deepEqual(await ctx.sql('SELECT kind FROM t LIMIT 2').toRows(), [{ kind: 'even' }, { kind: 'odd' }]);
  assert.deepEqual(asked.pop(), { columns: ['kind'], where: [], limit: 2 });
  assert.equal(await ctx.table('t').count(), 10);
  assert.deepEqual(await ctx.sql('SELECT a.id FROM t a JOIN t b ON a.id = b.id + 8 ORDER BY 1').toRows(), [{ id: 8 }, { id: 9 }]);
  const some = ctx.fromRows([{ id: 1, kind: 'k', at: null }], { id: notNull(DataType.Int64), kind: DataType.Utf8, at: DataType.Timestamp('Millisecond') });
  ctx.register('b', defineTable({ schema: some.schema, scan: () => some.batches() }));
  assert.deepEqual(await ctx.sql('SELECT kind, id FROM b').toRows(), [{ kind: 'k', id: 1 }]);
  ctx.register('bad', defineTable({ schema: { x: DataType.Int64 }, async *scan() { throw new Error('no network'); } }));
  await assert.rejects(ctx.table('bad').toRows(), /no network/);
  const endless = defineTable({ schema: { x: DataType.Int64 }, unbounded: true, *scan() { for (let x = 0; ; x++) yield { x }; } });
  ctx.register('endless', endless);
  await assert.rejects(ctx.sql('SELECT * FROM endless ORDER BY x').toRows(), /infinite|unbounded|Cannot execute pipeline breaking/i);
});
test('memory limit', async () => {
  const ctx = new SessionContext({ settings: { 'runtime.memory_limit': '1M' } });
  assert.deepEqual(await ctx.sql('SELECT count(*) AS n, min(x) AS lo FROM (SELECT value AS x FROM generate_series(1, 300000) ORDER BY value DESC)').toRows(), [{ n: 300000, lo: 1 }]);
  await rejects(ctx.sql('SELECT array_agg(value) FROM generate_series(1, 3000000)').toRows(), /Resources exhausted/, 'RESOURCES');
});
test('a DataFrame can be used in another query many times', async () => {
  const ctx = new SessionContext(), base = ctx.fromRows([{ g: 'a', v: 1 }, { g: 'b', v: 2 }]);
  let df: DataFrame<{ g: string; v: number }> = base;
  for (let i = 0; i < 200; i++) df = df.withColumns((d) => ({ v: d.v.add(1) }));
  assert.deepEqual(await df.toRows(), [{ g: 'a', v: 201 }, { g: 'b', v: 202 }]);
  assert.deepEqual(await df.filter(col('v').gt(201)).toRows(), [{ g: 'b', v: 202 }]);
});
test('a query that is stopped lets go of its sources at once, and does not look finished', async () => {
  for (const partitions of [1, 4]) for (const how of ['close', 'signal'] as const) {
    let open = 0;
    const own = new SessionContext({ settings: { 'execution.target_partitions': partitions, 'execution.batch_size': 100 } }), abort = new AbortController();
    own.register('numbers', defineTable({ schema: { n: DataType.Int32 }, async *scan() { open++; try { for (let i = 0; i < 1e6; i++) yield { n: i }; } finally { open--; } } }));
    const rows = own.sql('SELECT n FROM numbers WHERE n >= 0 UNION ALL SELECT n FROM numbers').batches({ signal: abort.signal });
    assert.equal((await rows.next()).done, false);
    assert.ok(open > 0);
    if (how === 'close') await own.close(); else abort.abort(new Error('enough'));
    await new Promise((r) => { setTimeout(r, 20); });
    assert.equal(open, 0, `${partitions} partitions, ${how}`);
    await assert.rejects(async () => { while (!(await rows.next()).done); }, how === 'close' ? /The session was closed/ : /enough/);
    await own.close();
  }
});
