import assert from 'node:assert/strict';
import { test } from 'node:test';
import { type ByteSource, DataType as D, Field, type RangeSource, RecordBatch, Schema, SessionContext, Vector } from '../../src/index.ts';
import { MemorySink, MemorySource, parseParquetCompression, writeParquet } from '../../src/files.ts';

const start = 9007199254740993n;
const schema = new Schema([new Field('id', D.Int64), new Field('payload', D.Utf8), new Field('city', D.Utf8), new Field('empty', D.Int16)]);
const cities = ['Paris', 'Oslo', null, '東京', 'Lima', 'Rome', 'Oslo', 'Miami'];

async function fixture() {
  const groups = [-start - 8n, start, start + 100n].map((base) => new RecordBatch(schema, [
    Vector.from(D.Int64, cities.map((_, i) => base + BigInt(i))),
    Vector.from(D.Utf8, cities.map((_, i) => String(i).repeat(8192))),
    Vector.from(D.Utf8, cities), Vector.from(D.Int16, cities.map(() => null)),
  ]));
  const sink = new MemorySink();
  const meta = await writeParquet(sink, schema, groups, { maxRowGroupSize: 8, statisticsEnabled: 'page', compression: parseParquetCompression('uncompressed') });
  const bytes = sink.bytes(), reads: [number, number][] = [];
  const source = {
    size: bytes.length,
    async readRange(offset: number, length: number, signal?: AbortSignal) {
      assert.ok(signal && !signal.aborted);
      assert.ok(offset >= 0 && length > 0 && length <= this.size - offset);
      reads.push([offset, length]);
      const view = Buffer.alloc(length + 1).subarray(1);
      view.set(bytes.subarray(offset, offset + length));
      return view;
    },
    [Symbol.asyncIterator]() { return assert.fail('A snapshot should use ranges'); },
  };
  const touched = () => meta.rowGroups.flatMap((group, g) => group.columns.flatMap((column, i) => {
    const begin = column.dictionaryPageOffset ?? column.dataPageOffset;
    return reads.some(([at, n]) => at < begin + column.compressedSize && at + n > begin) ? [[g, i]] : [];
  }));
  return { bytes, source, reads, touched };
}

test('Parquet SQL prunes row groups and skips an intervening column on a borrowed snapshot', async (t) => {
  const { source, reads, touched } = await fixture(), ctx = new SessionContext();
  t.after(() => ctx.close());
  const stores = ctx.state.stores.size;
  await ctx.registerParquet('logs', source);
  assert.deepEqual(reads[0], [source.size - 8, 8]);
  assert.deepEqual(touched(), []);
  assert.equal(ctx.state.stores.size, stores);
  const query = ctx.sql('SELECT city, id, empty FROM logs WHERE id >= 9007199254740995 AND id < 9007199254741000 LIMIT 2');
  assert.deepEqual(await query.toRows({ integers: 'bigint' }), [
    { city: null, id: start + 2n, empty: null }, { city: '東京', id: start + 3n, empty: null },
  ]);
  assert.deepEqual(touched(), [[1, 0], [1, 2]]);
  assert.equal(new Set(reads.map(String)).size, reads.length, 'each page index is fetched once');
  assert.ok(reads.reduce((sum, [, n]) => sum + n, 0) < source.size / 10);
  assert.equal((await query).schema.field('empty')?.type.kind, 'Int16');
  reads.length = 0;
  assert.equal(await ctx.table('logs').count(), 24);
  assert.deepEqual(reads, []);
  assert.deepEqual(await ctx.sql('SELECT city FROM logs WHERE id < -9007199254740993 LIMIT 1').toRows(), [{ city: 'Paris' }]);
  assert.deepEqual(touched(), [[0, 0], [0, 2]]);
});

test('typed Parquet reads accept bytes and borrowed files, with missing fields filled by typed nulls', async () => {
  const { bytes, source } = await fixture(), ctx = new SessionContext();
  let closes = 0;
  const file: ByteSource = { size: bytes.length, read: (o, n) => new MemorySource(bytes).read(o, n), close: async () => { closes++; } };
  try {
    for (const input of [source, bytes, bytes.slice().buffer, file]) {
      const q = ctx.readParquet(input, { schema: { id: D.Int64, city: D.Utf8, extra: D.Int32 } });
      const rows = await q.select('extra', 'id').limit(2).toRows({ integers: 'bigint' });
      assert.deepEqual(rows, [{ extra: null, id: -start - 8n }, { extra: null, id: -start - 7n }]);
      assert.equal((await q).schema.field('extra')?.type.kind, 'Int32');
      await assert.rejects(q.select('id').limit(1).toRows(), /integers: 'bigint'/);
    }
  } finally { await ctx.close(); }
  assert.equal(closes, 0);
});

test('a range scan is lazy, respects footer hints and stops at the first group for a limit', async (t) => {
  const { source, reads, touched } = await fixture();
  const ctx = new SessionContext({ settings: { 'execution.parquet.metadata_size_hint': 16 } });
  t.after(() => ctx.close());
  const q = ctx.readParquet(source).select('city').limit(1);
  assert.deepEqual(reads, []);
  assert.deepEqual(await q.toRows(), [{ city: 'Paris' }]);
  assert.equal(reads[0]?.[1], 16);
  assert.deepEqual(touched(), [[0, 2]]);
  reads.length = 0;
  await ctx.readParquet(source, { options: { metadata_size_hint: 24 } });
  assert.equal(reads[0]?.[1], 24);
});

test('range inputs validate size, byte views and exact lengths', async (t) => {
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  for (const size of [-1, 1.1, 2 ** 53, NaN]) {
    await assert.rejects(ctx.readParquet({ size, readRange: () => assert.fail() }).toRows(), /source size/);
  }
  for (const result of [new Uint8Array(7), new Uint8Array(9), 'not bytes']) {
    const input = { size: 128, readRange: () => result } as RangeSource;
    await assert.rejects(ctx.readParquet(input).toRows(), /Expected exactly 8 bytes/);
  }
});

test('query cancellation reaches pending Parquet data reads and the next scan can reuse the source', async (t) => {
  const { source } = await fixture(), ctx = new SessionContext();
  t.after(() => ctx.close());
  let started!: () => void;
  const active = new Promise<void>((resolve) => { started = resolve; }), controller = new AbortController();
  let blocked = false;
  const input: RangeSource = {
    size: source.size,
    async readRange(offset, length, signal) {
      if (!blocked) { return source.readRange(offset, length, signal); }
      started();
      assert.ok(signal);
      signal.throwIfAborted();
      return new Promise<Uint8Array>((_, reject) => signal.addEventListener('abort', () => reject(signal.reason), { once: true }));
    },
  };
  const df = (await ctx.readParquet(input)).select('city').limit(1);
  blocked = true;
  const result = df.toRows({ signal: controller.signal });
  await active;
  controller.abort(new Error('stop scan'));
  await assert.rejects(result, /stop scan/);
  blocked = false;
  assert.deepEqual(await df.toRows(), [{ city: 'Paris' }]);
});

test('zero-byte inputs fail while Parquet files with zero rows keep their schema', async (t) => {
  const ctx = new SessionContext();
  t.after(() => ctx.close());
  await assert.rejects(ctx.readParquet(new Uint8Array()).toRows(), /Parquet source/);
  await assert.rejects(ctx.readParquet({ size: 0, readRange: () => assert.fail() }, { schema: { id: D.Int32 } }).toRows(), /Parquet source/);
  const sink = new MemorySink();
  await writeParquet(sink, schema, []);
  const empty = await ctx.readParquet(sink.bytes());
  assert.equal(empty.schema.field('id')?.type.kind, 'Int64');
  assert.deepEqual(await empty.toRows(), []);
});

test('a failed range releases concurrent reads from the same scan', async (t) => {
  const { source } = await fixture(), ctx = new SessionContext();
  t.after(() => ctx.close());
  let blocked = false, pending = 0;
  const input: RangeSource = {
    size: source.size,
    async readRange(offset, length, signal) {
      if (!blocked) { return source.readRange(offset, length, signal); }
      assert.ok(signal);
      if (pending > 0) { throw new Error('range failed'); }
      pending++;
      return new Promise<Uint8Array>((_, reject) => signal.addEventListener('abort', () => {
        pending--;
        reject(signal.reason);
      }, { once: true }));
    },
  };
  const df = (await ctx.readParquet(input)).select('id', 'city');
  blocked = true;
  await assert.rejects(df.toRows({ signal: AbortSignal.timeout(1000), integers: 'bigint' }), /range failed/);
  assert.equal(pending, 0);
  blocked = false;
  assert.equal((await df.toRows({ integers: 'bigint' })).length, 24);
});

test('cancelling a reader before or during footer planning preserves the shared query', async (t) => {
  const { source, reads } = await fixture(), ctx = new SessionContext();
  t.after(() => ctx.close());
  const reason = new Error('reader left'), signal = AbortSignal.abort(reason);
  const q = ctx.readParquet(source).select('city').limit(1);
  for (const operation of [q.toRows({ signal }), q.count({ signal }), q.batches({ signal }).next(), q.toArrow({ signal })]) {
    await assert.rejects(operation, (e) => e === reason);
  }
  assert.deepEqual(reads, []);
  assert.deepEqual(await q.first(), { city: 'Paris' });

  let release!: () => void, start!: () => void;
  const wait = new Promise<void>((resolve) => { release = resolve; }), started = new Promise<void>((resolve) => { start = resolve; });
  const controller = new AbortController();
  const query = ctx.readParquet({
    size: source.size,
    async readRange(offset, length, signal) {
      start();
      await wait;
      return source.readRange(offset, length, signal);
    },
  }).select('city');
  const result = query.toRows({ signal: controller.signal }).catch((error: unknown) => error);
  const other = query.first();
  await started;
  controller.abort(reason);
  try {
    assert.equal(await Promise.race([result, new Promise((resolve) => setImmediate(resolve, 'pending'))]), reason);
  } finally { release(); }
  assert.deepEqual(await other, { city: 'Paris' });
});
