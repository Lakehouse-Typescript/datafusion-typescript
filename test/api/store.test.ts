/* Files that are somewhere else than on the disk. */
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataFusionError, type FileInfo, type FileStore, SessionContext } from '../../src/index.ts';
import { type ByteSink, type ByteSource, MemorySink, MemorySource } from '../../src/files.ts';

/** A bucket in memory that writes down what is asked of it. */
class Bucket implements FileStore {
  readonly files = new Map<string, Uint8Array>();
  readonly asked: string[] = [];
  open = (path: string): Promise<ByteSource> => { this.asked.push(`open ${path}`); const f = this.files.get(path); return f === undefined ? Promise.reject(new Error(`no ${path}`)) : Promise.resolve(new MemorySource(f)); };
  info(path: string): Promise<FileInfo | null> { const f = this.files.get(path); return Promise.resolve(f === undefined ? null : { path, size: f.length, modified: 0 }); }
  list(directory: string): Promise<FileInfo[]> {
    this.asked.push(`list ${directory}`);
    const from = directory === '' || directory.endsWith('/') ? directory : `${directory}/`;
    return Promise.resolve([...this.files].filter(([p]) => p.startsWith(from)).map(([path, f]) => ({ path, size: f.length, modified: 0 })));
  }
  create(path: string): ByteSink {
    const sink = new MemorySink();
    return { write: (b) => sink.write(b), close: () => { this.files.set(path, sink.bytes()); return Promise.resolve(); } };
  }
}
const code = (want: string, text: RegExp) => (e: unknown): boolean => { assert.ok(e instanceof DataFusionError); assert.equal(e.code, want); assert.match(e.message, text); return true; };

test('files of a store of your own', async () => {
  const s3 = new Bucket(), ctx = new SessionContext().registerStore('s3://bucket', s3);
  const orders = ctx.fromRows([{ id: 1, city: 'Rome' }, { id: 2, city: 'Oslo' }, { id: 3, city: 'Rome' }]);
  await orders.writeParquet('s3://bucket/orders/a.parquet');
  await orders.select((o) => ({ id: o.id.add(10), city: o.city })).writeParquet('s3://bucket/orders/b.parquet');
  await orders.writeCsv('s3://bucket/text/a.csv');
  await orders.writeJson('s3://bucket/by-city/', { partitionBy: ['city'] });
  assert.deepEqual([...s3.files.keys()].map((p) => p.replace(/[^/]*\.json$/, '*.json')), ['orders/a.parquet', 'orders/b.parquet', 'text/a.csv', 'by-city/city=Rome/*.json', 'by-city/city=Oslo/*.json']);

  const sum = async (path: string): Promise<unknown> => (await ctx.readParquet<{ id: number }>(path).toRows()).reduce((n, r) => n + Number(r.id), 0);
  assert.equal(await sum('s3://bucket/orders/a.parquet'), 6);
  assert.equal(await sum('s3://bucket/orders/'), 42);
  assert.equal(await sum('s3://bucket/orders/*.parquet'), 42);
  assert.equal(await sum('s3://bucket/orders/[b-z].parquet'), 36);
  assert.deepEqual(await ctx.readCsv('s3://bucket/text/a.csv').count(), 3);
  await ctx.sql("CREATE EXTERNAL TABLE t STORED AS JSON PARTITIONED BY (city) LOCATION 's3://bucket/by-city/'");
  s3.asked.length = 0;
  assert.deepEqual(await ctx.sql("SELECT id, city FROM t WHERE city = 'Rome' ORDER BY id").toRows(), [{ id: 1, city: 'Rome' }, { id: 3, city: 'Rome' }]);
  assert.deepEqual(s3.asked.filter((a) => a.startsWith('open') && a.includes('Oslo')), []);
  await ctx.sql("INSERT INTO t VALUES (4, 'Lima')");
  assert.equal(await ctx.table('t').count(), 4);
});
test('Parquet globs select hyphenated objects and skip similarly named files', async () => {
  const s3 = new Bucket(), ctx = new SessionContext().registerStore('s3://bucket', s3);
  const path = 's3://bucket/daily/';
  await ctx.fromRows([{ id: 1 }]).writeParquet(path + 'orders-01.parquet');
  await ctx.fromRows([{ id: 2 }]).writeParquet(path + 'orders-02.parquet');
  s3.files.set('daily/orders_03.parquet', new Uint8Array(0));
  assert.deepEqual((await ctx.readParquet(path + 'orders-*.parquet').toRows()).map(r => r.id).sort(), [1, 2]);
  assert.deepEqual(await ctx.readParquet(path + 'orders-0[2-9].parquet').toRows(), [{ id: 2 }]);
  assert.ok(!s3.asked.includes('open daily/orders_03.parquet'));
});
test('mistakes with stores', async () => {
  const s3 = new Bucket(), ctx = new SessionContext().registerStore('s3://bucket', s3);
  await assert.rejects(ctx.readParquet('s3://other/a.parquet').toRows(), code('CONFIGURATION', /registerStore\('s3:\/\/other'/));
  await assert.rejects(ctx.readParquet('s3://bucket/none.parquet').toRows(), code('IO', /There is no file or folder "s3:\/\/bucket\/none\.parquet"/));
  await assert.rejects(ctx.readCsv('s3://bucket/*.csv').toRows(), code('IO', /There are no CSV files at s3:\/\/bucket\/\*\.csv/));
  assert.throws(() => ctx.registerStore('bucket', s3), code('PLAN', /needs a URL such as s3:\/\/bucket/));
  // What a store throws arrives as it is.
  s3.files.set('bad.csv', new Uint8Array(3));
  s3.open = () => Promise.reject(new Error('403 Forbidden'));
  await assert.rejects(ctx.readCsv('s3://bucket/bad.csv').toRows(), /403 Forbidden/);
});

test('equal file names, sizes and modification times in different stores keep independent statistics and footers', async (t) => {
  for (const limit of ['50M', '0']) {
    const a = new Bucket(), b = new Bucket();
    const ctx = new SessionContext({ settings: { 'runtime.metadata_cache_limit': limit } });
    t.after(() => ctx.close());
    ctx.registerStore('mem://a', a).registerStore('mem://b', b);
    await ctx.fromRows([{ id: 11 }, { id: 11 }]).writeParquet('mem://a/same.parquet');
    await ctx.fromRows([{ id: 22 }, { id: 22 }]).writeParquet('mem://b/same.parquet');
    assert.deepEqual(await a.info('same.parquet'), await b.info('same.parquet'));
    await ctx.registerParquet('first_table', 'mem://a/same.parquet');
    await ctx.registerParquet('second_table', 'mem://b/same.parquet');
    assert.deepEqual(await ctx.sql('SELECT min(id) AS m FROM second_table').toRows(), [{ m: 22 }]);
    assert.deepEqual(await ctx.sql('SELECT id FROM second_table WHERE id = 22 LIMIT 1').toRows(), [{ id: 22 }]);
    assert.deepEqual(await ctx.sql('SELECT min(id) AS m FROM first_table').toRows(), [{ m: 11 }]);
  }
});
