import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { gunzipSync, gzipSync } from 'node:zlib';
import { after, test } from 'node:test';
import { DataFusionError, DataType, Query, SessionContext, defineTable, f, notNull } from '../../src/index.ts';

const dir = mkdtempSync(join(tmpdir(), 'datafusion-query-'));
after(() => { rmSync(dir, { recursive: true, force: true }); });
const code = (want: string, text?: RegExp) => (e: unknown): boolean => { assert.ok(e instanceof DataFusionError, String(e)); assert.equal(e.code, want, e.message); if (text !== undefined) assert.match(e.message, text); return true; };
const orders = [{ id: 1, city: 'Hanoi', price: 2.5 }, { id: 2, city: 'Paris', price: 10 }, { id: 3, city: 'Hanoi', price: 4 }];

test('steps can follow a query at once', async () => {
  const ctx = new SessionContext(), csv = join(dir, 'orders.csv');
  writeFileSync(csv, 'id,city,price\n1,Hanoi,2.5\n2,Paris,10\n3,Hanoi,4\n');
  const schema = { id: DataType.Int64, city: DataType.Utf8, price: DataType.Float64 };
  assert.deepEqual(await ctx.readCsv(csv, { schema }).filter((o) => o.price.gt(3)).select('id', 'city').sort('id').toRows(), [{ id: 2, city: 'Paris' }, { id: 3, city: 'Hanoi' }]);
  assert.deepEqual(await ctx.readCsv(csv, { schema }).aggregate('city', (o) => ({ total: f.sum(o.price) })).sort((o) => o.total.desc()).limit(1).first(), { city: 'Paris', total: 10 });
  ctx.register('cities', ctx.fromRows([{ city: 'Hanoi', country: 'VN' }, { city: 'Paris', country: 'FR' }]));
  assert.deepEqual(await ctx.readCsv(csv, { schema }).join(ctx.table('cities'), { on: 'city' }).select('id', 'country').sort('id').toColumns(), { id: [1, 2, 3], country: ['VN', 'FR', 'VN'] });
  assert.equal(await ctx.sql('SELECT 1 AS a').union(ctx.sql('SELECT 2 AS a')).count(), 2);
  assert.deepEqual(await ctx.sql('SELECT 1 AS a, 2 AS b').withColumns(() => ({ c: f.abs(-3) })).drop('b').rename({ a: 'x' }).toRows(), [{ x: 1, c: 3 }]);
  assert.deepEqual(await ctx.fromRows(orders).join(await ctx.sql<{ id: number }>('SELECT 2 AS id'), { on: 'id' }).select('city').toRows(), [{ city: 'Paris' }]);
  const both = ctx.fromRows(orders).join(ctx.table<{ city: string; country: string }>('cities'), { on: 'city' });
  assert.ok(both instanceof Query, 'a frame with a query is a query');
  assert.deepEqual(await both.select('id', 'country').sort('id').toRows(), [{ id: 1, country: 'VN' }, { id: 2, country: 'FR' }, { id: 3, country: 'VN' }]);
  assert.equal(await ctx.fromRows([{ a: 1 }]).union(ctx.sql<{ a: number }>('SELECT 2 AS a')).count(), 2);
  assert.equal(await ctx.fromRows([{ a: 1 }, { a: 2 }]).except(ctx.sql('SELECT 2 AS a')).count(), 1);
  assert.equal(await ctx.fromRows([{ a: 1 }]).crossJoin(ctx.sql<{ b: number }>('SELECT 2 AS b')).count(), 1);
  const seen: unknown[] = [];
  for await (const r of ctx.sql('SELECT * FROM generate_series(1, 3) t(x)').filter((t) => t['x']!.gt(1))) seen.push(r['x']);
  assert.deepEqual(seen, [2, 3]);
});
test('a query is a promise of a frame', async () => {
  const ctx = new SessionContext(), q = ctx.sql<{ a: number }>('SELECT 1 AS a');
  assert.ok(q instanceof Query);
  const df = await q;
  assert.equal(df, await q, 'planned once');
  assert.deepEqual(await df.toRows(), [{ a: 1 }]);
  assert.equal(await q.then((d) => d.count()), 1);
  assert.equal(await ctx.sql('SELECT x FROM nothing').catch((e: unknown) => (e as DataFusionError).code), 'PLAN');
  let last = false;
  await q.finally(() => { last = true; });
  assert.ok(last);
});
test('queries that nobody waits for do nothing, and statements that change something do not wait', async () => {
  const ctx = new SessionContext(), lost: unknown[] = [], keep = (e: unknown): void => { lost.push(e); };
  process.on('unhandledRejection', keep);
  try {
    const a = ctx.sql('SELECT * FROM missing'), b = ctx.table('missing'), c = ctx.readCsv(join(dir, 'missing.csv')).filter((x) => x['a']!.gt(1));
    await new Promise((resolve) => { setTimeout(resolve, 20); });
    assert.deepEqual(lost, []);
    const failures = await Promise.allSettled([a, b, c]);
    assert.deepEqual(failures.map((x) => x.status), ['rejected', 'rejected', 'rejected']);
  } finally { process.off('unhandledRejection', keep); }
  void ctx.sql('CREATE TABLE t AS VALUES (1), (2)');
  await new Promise((resolve) => { setTimeout(resolve, 50); });
  assert.equal(await ctx.sql('SELECT * FROM t').count(), 2);
  await assert.rejects(async () => { await ctx.sql('SELEC 1'); }, code('SQL_PARSE'));
});
test('values for parameters', async () => {
  const ctx = new SessionContext();
  ctx.register('orders', ctx.fromRows(orders));
  const ids = async (q: Query): Promise<unknown[]> => (await q.toRows()).map((r) => r['id']);
  const cities = ['Paris', 'Rome'];
  assert.deepEqual(await ids(ctx.sql`SELECT id FROM orders WHERE city IN (${cities}) ORDER BY id`), [2]);
  assert.deepEqual(await ids(ctx.sql`SELECT id FROM orders WHERE city NOT IN (${cities}) ORDER BY id`), [1, 3]);
  assert.deepEqual(await ids(ctx.sql('SELECT id FROM orders WHERE id IN ($1, 3) ORDER BY id', [[1, 2]])), [1, 2, 3]);
  assert.deepEqual(await ids(ctx.sql('SELECT id FROM orders WHERE city IN ($none)', { none: [] })), []);
  assert.deepEqual(await ids(ctx.sql('SELECT id FROM orders WHERE city NOT IN ($none) ORDER BY id', { none: [] })), [1, 2, 3]);
  assert.deepEqual(await ctx.sql`SELECT value FROM generate_series(1, ${3}) ORDER BY value`.toColumns(), { value: [1, 2, 3] });
  await assert.rejects(ctx.sql('SELECT $1 + 1', [1, 2]).toRows(), code('PLAN', /value for \$2, which the query does not have/));
  await assert.rejects(ctx.sql('SELECT $a', { a: 1, b: 2, c: 3 }).toRows(), code('PLAN', /values for \$b, \$c/));
  await assert.rejects(ctx.sql('SELECT $1, $2', [1]).toRows(), code('PLAN', /\$2/));
});
test('a Date is a point in time, whatever the time zone of the column is', async () => {
  const ctx = new SessionContext(), at = new Date('2026-07-01T10:00:00Z'), next = new Date('2026-07-02T10:00:00Z');
  await ctx.sql("CREATE TABLE t AS SELECT 1 AS id, arrow_cast('2026-07-01T10:00:00', 'Timestamp(ns, None)') AS local, arrow_cast('2026-07-01T10:00:00Z', 'Timestamp(ms, Some(\"Europe/Paris\"))') AS paris, arrow_cast('2026-07-01T10:00:00Z', 'Timestamp(s, Some(\"UTC\"))') AS utc, DATE '2026-07-01' AS day");
  const t = ctx.table<{ id: number; local: Date; paris: Date; utc: Date; day: Date | null }>('t');
  for (const c of ['local', 'paris', 'utc'] as const) {
    assert.equal(await t.filter((r) => r[c].eq(at)).count(), 1, c);
    assert.equal(await t.filter((r) => r[c].between(at, next)).count(), 1, c);
    assert.equal(await t.filter((r) => r[c].in([next, at])).count(), 1, c);
    assert.equal(await t.filter((r) => r[c].gt(at)).count(), 0, c);
    assert.equal(await ctx.sql(`SELECT id FROM t WHERE ${c} = $1 AND ${c} < $2 AND ${c} IN ($3)`, [at, next, [at, next]]).count(), 1, c);
    assert.deepEqual(await t.select((r) => ({ x: f.coalesce(r[c], next) })).toRows(), [{ x: at }], c);
    assert.equal(await ctx.fromRows([{ [c]: at }]).join(await t, { on: c }).count(), 1, c);
  }
  assert.equal(await t.filter((r) => r.day.eq(new Date('2026-07-01'))).count(), 1);
  assert.equal(await ctx.sql`SELECT id FROM t WHERE day >= ${new Date('2026-07-01')} AND day < ${next}`.count(), 1);
  assert.deepEqual(await ctx.sql("SELECT CAST(NULL AS DATE) AS d").fillNull({ d: new Date('2026-07-01') } as object).toRows(), [{ d: new Date('2026-07-01') }]);
});
test('rows of a table of your own come at once', async () => {
  const ctx = new SessionContext();
  let made = 0, closed = false;
  const pause = (): Promise<unknown> => new Promise((resolve) => { setTimeout(resolve, 40); });
  const ticks = defineTable({ schema: { n: notNull(DataType.Int64) }, unbounded: true, async *scan() { try { for (;;) { yield { n: made++ }; await new Promise((resolve) => { setTimeout(resolve, 15); }); } } finally { closed = true; } } });
  const seen: number[] = [], start = performance.now();
  for await (const r of ctx.fromTable(ticks).filter((x) => x.n.gt(0)).rows()) { seen.push(r.n); if (seen.length === 3) break; }
  assert.deepEqual(seen, [1, 2, 3]);
  await pause();
  assert.ok(closed);
  assert.ok(performance.now() - start < 2000);
  made = 0; closed = false;
  ctx.register('ticks', ticks);
  assert.deepEqual(await ctx.sql('SELECT n FROM ticks LIMIT 2').toRows(), [{ n: 0 }, { n: 1 }]);
  await pause();
  assert.ok(closed);
  await assert.rejects(ctx.sql('SELECT n FROM ticks ORDER BY n').toRows(), code('PLAN', /pipeline breaking/));
});
test('a table of your own learns when its rows are not needed any more', async () => {
  const ctx = new SessionContext();
  let why = '';
  const slow = defineTable({
    schema: { n: DataType.Int64 },
    async *scan({ signal }) { yield [{ n: 1 }, { n: 2 }]; await new Promise((_, reject) => { signal.addEventListener('abort', () => { why = 'aborted'; reject(signal.reason as Error); }); }); },
  });
  for await (const r of ctx.fromTable(slow)) { assert.equal(r.n, 1); break; }
  assert.equal(why, 'aborted');
  why = '';
  const own = new AbortController(), rows = ctx.fromTable(slow).toRows({ signal: own.signal });
  setTimeout(() => { own.abort(new Error('enough')); }, 20);
  await assert.rejects(rows, /enough/);
  assert.equal(why, 'aborted');
  const bad = defineTable({ schema: { n: DataType.Int64 }, async *scan() { yield { n: 1 }; await Promise.resolve(); throw new TypeError('no page 2'); } });
  await assert.rejects(ctx.fromTable(bad).toRows(), /no page 2/);
});
test('compression follows the names of the files', async () => {
  const ctx = new SessionContext(), csv = join(dir, 'z.csv.gz'), json = join(dir, 'z.json.gz');
  writeFileSync(csv, gzipSync('a,b\n1,x\n'));
  assert.deepEqual(await ctx.readCsv(csv).toRows(), [{ a: 1, b: 'x' }]);
  assert.equal(await ctx.fromRows([{ a: 1 }, { a: 2 }]).writeJson(json), 2);
  assert.equal(gunzipSync(readFileSync(json)).toString(), '{"a":1}\n{"a":2}\n');
  assert.deepEqual(await ctx.readJson(json).toRows(), [{ a: 1 }, { a: 2 }]);
  assert.equal(await ctx.fromRows([{ a: 1 }]).writeCsv(join(dir, 'w.csv.gz')), 1);
  assert.equal(gunzipSync(readFileSync(join(dir, 'w.csv.gz'))).toString(), 'a\n1\n');
  await ctx.sql(`CREATE EXTERNAL TABLE z STORED AS CSV LOCATION '${csv}'`);
  assert.equal(await ctx.table('z').count(), 1);
});
test('JSON export can require finite floats', async () => {
  const ctx = new SessionContext();
  const query = ctx.sql<{ value: number }>("SELECT CAST('Infinity' AS DOUBLE) AS value");
  const path = join(dir, 'float.json');
  await query.writeJson(path);
  assert.equal(readFileSync(path, 'utf8'), '{"value":null}\n');
  await assert.rejects(query.writeJson(join(dir, 'strict.json'), { rejectNonFinite: true }),
    /Non-finite number Infinity in column "value"/);
});
test('memory limits in bytes', async () => {
  for (const x of ['1048576', '1MB', '1M', '1024KB']) {
    const ctx = new SessionContext({ settings: { 'runtime.memory_limit': x } });
    await assert.rejects(ctx.sql('SELECT a.value FROM generate_series(1, 300000) a JOIN generate_series(1, 300000) b ON a.value = b.value').toRows(), code('RESOURCES'), x);
  }
});
test('a column without nulls must be in every file', async () => {
  const ctx = new SessionContext(), schema = { a: DataType.Int64, z: notNull(DataType.Int64) }, optional = { a: DataType.Int64, z: DataType.Int64 }, row = ctx.fromRows([{ a: 1 }]);
  await row.writeParquet(join(dir, 'z.parquet')); await row.writeJson(join(dir, 'z.json')); await row.writeArrow(join(dir, 'z.arrow'));
  for (const make of [(s: typeof schema | typeof optional) => ctx.readParquet(join(dir, 'z.parquet'), { schema: s }), (s: typeof schema | typeof optional) => ctx.readJson(join(dir, 'z.json'), { schema: s }), (s: typeof schema | typeof optional) => ctx.readArrow(join(dir, 'z.arrow'), { schema: s })]) {
    await assert.rejects(make(schema).toRows(), /[Nn]on-nullable/);
    assert.deepEqual(await make(optional).toRows(), [{ a: 1, z: null }]);
  }
});
test('a query that is nested too deeply is an error', async () => {
  const ctx = new SessionContext();
  await assert.rejects(ctx.sql(`SELECT ${'('.repeat(60)}1${')'.repeat(60)}`).toRows(), code('SQL_PARSE', /RecursionLimitExceeded/));
  await assert.rejects(ctx.sql(`SELECT ${Array.from({ length: 30_000 }, () => '1').join('+')}`).toRows(), code('RESOURCES', /too many steps/));
});
test('a failed statement can be awaited in a later turn and still reports the original error', async () => {
  const ctx = new SessionContext();
  const parse = ctx.sql('SELEC 1'), create = ctx.sql('CREATE TABLE t AS SELECT * FROM missing'), script = ctx.script('SELEC 1');
  await new Promise<void>((resolve) => setImmediate(resolve));
  for (const q of [parse, create, script]) {
    const error = await q.catch((e: unknown) => e);
    assert.ok(error instanceof DataFusionError);
    assert.equal(error.code, q === create ? 'PLAN' : 'SQL_PARSE');
    await assert.rejects(q.toRows(), (e) => e === error);
  }
});
