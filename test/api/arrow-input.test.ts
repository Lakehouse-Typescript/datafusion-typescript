import assert from 'node:assert/strict';
import { test } from 'node:test';
import { type ArrowReadOptions, type ByteSource, DataType as D, Field, RecordBatch, Schema, SessionContext, Vector } from '../../src/index.ts';
import { IpcWriter } from '../../src/datasource/ipc.ts';

async function* fragments(input: Uint8Array, width: number): AsyncGenerator<Uint8Array> {
  const bytes = Buffer.concat([Buffer.alloc(7), input]).subarray(7);
  yield bytes.subarray(0, 0);
  for (let i = 0; i < bytes.length; i += width) yield bytes.subarray(i, i + width);
}

test('file and stream readers handle split prefixes, compressed dictionaries and exact int64 projections', async () => {
  const ctx = new SessionContext(), type = D.Dictionary(D.Int8, D.Utf8);
  const schema = new Schema([new Field('id', D.Int64), new Field('skip', D.Utf8), new Field('city', type)]);
  const batch = (cities: string[], ids: (bigint | null)[]): RecordBatch => new RecordBatch(schema, [
    Vector.from(D.Int64, ids), Vector.from(D.Utf8, ['x', 'y']),
    Vector.encoded(type, Int32Array.of(1, 0), Vector.from(D.Utf8, cities)),
  ], 2);
  const batches = [batch(['a', '東京'], [-(1n << 63n), null]), batch(['東京', 'b'], [(1n << 63n) - 1n, -1n])];
  const expected = await ctx.fromBatches(batches).toRows({ integers: 'bigint' });
  const opts: ArrowReadOptions = { columns: ['city', 'id'] };
  for (const format of ['file', 'stream'] as const) {
    for (const compression of ['uncompressed', 'lz4_frame', 'zstd'] as const) {
      const writer = new IpcWriter(schema, { format, compression });
      const bytes = Buffer.concat([...batches.map((b) => writer.encode(b)), writer.finish()]);
      for (const width of [1, 3, 7, bytes.length]) {
        const frame = await ctx.fromArrow(fragments(bytes, width), opts);
        assert.deepEqual(frame.columns, opts.columns);
        assert.deepEqual(await frame.toRows({ integers: 'bigint' }), expected.map(({ city, id }) => ({ city, id })));
      }
      assert.deepEqual(await (await ctx.fromArrow(fragments(bytes, 5))).toRows({ integers: 'bigint' }), expected);
    }
  }
});

test('a seekable file skips the large unused column and the caller retains the source', async () => {
  const ctx = new SessionContext(), df = ctx.fromColumns({ id: [1, 2], padding: ['x'.repeat(250_000), ''] }, { id: D.Int32, padding: D.Utf8 });
  for (const format of ['file', 'stream'] as const) {
    const bytes = await df.toArrow({ format });
    let read = 0, closed = false;
    const source: ByteSource = {
      size: bytes.length,
      async read(offset, length) {
        assert.ok(offset >= 0 && offset + length <= bytes.length);
        read += length;
        return bytes.subarray(offset, offset + length);
      },
      async close() { closed = true; },
    };
    const ids = await ctx.fromArrow(source, { columns: ['id'] });
    assert.deepEqual(await ids.toRows(), [{ id: 1 }, { id: 2 }]);
    if (format === 'file') assert.ok(read < 4096, `read ${read} bytes`);
    const empty = await ctx.fromArrow(source, { columns: [] });
    assert.deepEqual(empty.columns, []);
    assert.deepEqual(await empty.toRows(), [{}, {}]);
    assert.equal(closed, false);
    await source.close?.();
    assert.equal(closed, true);
  }
});

test('projection validates the schema even for empty inputs and releases a rejected stream once', async () => {
  const ctx = new SessionContext(), query = ctx.sql('select 1 as a, 2 as b limit 0');
  for (const format of ['file', 'stream'] as const) {
    const bytes = await query.toArrow({ format });
    const empty = await ctx.fromArrow(fragments(bytes, 3), { columns: ['b'] });
    assert.deepEqual(empty.columns, ['b']);
    assert.deepEqual(await empty.toRows(), []);
    await assert.rejects(ctx.fromArrow(bytes, { columns: ['a', 'a'] }), /Repeated Arrow field a/);
    await assert.rejects(ctx.fromArrow(bytes, { columns: ['B'] }), /No Arrow field named B/);
  }
  const schema = new Schema([new Field('a', D.Int32), new Field('a', D.Utf8)]);
  await assert.rejects(ctx.fromArrow(new IpcWriter(schema).finish(), { columns: ['a'] }), /Ambiguous Arrow field a/);
  let closed = 0;
  async function* stream() {
    try {
      yield (await query.arrowStream().next()).value as Uint8Array;
      assert.fail('read past the schema');
    } finally { closed++; throw new Error('cleanup'); }
  }
  await assert.rejects(ctx.fromArrow(stream(), { columns: ['missing'] }), /No Arrow field named missing/);
  assert.equal(closed, 1);
});

test('input stops at end markers and preserves a failed prefix read', async () => {
  const ctx = new SessionContext();
  let closes = 0;
  async function* stream() {
    try {
      yield await ctx.sql('select 1 as n').toArrow();
      assert.fail('read past the stream');
    } finally { closes++; }
  }
  assert.deepEqual(await (await ctx.fromArrow(stream())).toRows(), [{ n: 1 }]);
  assert.equal(closes, 1);
  const reason = new Error('input failed');
  async function* broken() { yield Uint8Array.of(65); throw reason; }
  await assert.rejects(ctx.fromArrow(broken()), (error) => error === reason);
  await assert.rejects(ctx.fromArrow(fragments(Buffer.from('ARROW1'), 1)), /footer/);
});

test('a majority projection merges adjacent buffers and skips large intervening fields', async () => {
  const n = 65536, ctx = new SessionContext();
  const v = Int32Array.from({ length: n }, (_, i) => i);
  const schema = new Schema(['a', 'b', 'unused', 'c'].map((name) => new Field(name, D.Int32)));
  const batch = new RecordBatch(schema, schema.fields.map((_, j) => Vector.from(D.Int32, Array.from(v, (n) => n + j))), n);
  const writer = new IpcWriter(schema, { format: 'file' });
  const bytes = Buffer.concat([writer.encode(batch), writer.finish()]);
  const ranges: number[] = [];
  const source: ByteSource = {
    size: bytes.length,
    async read(at, length) { ranges.push(length); return bytes.subarray(at, at + length); },
  };
  const projected = await ctx.fromArrow(source, { columns: ['c', 'b', 'a'] });
  assert.deepEqual(projected.columns, ['c', 'b', 'a']);
  assert.deepEqual(await projected.limit(1, n - 1).toRows(), [{ c: n + 2, b: n, a: n - 1 }]);
  assert.ok(ranges.reduce((n, length) => n + length, 0) < bytes.length * 0.8);
  assert.deepEqual(ranges.filter((n) => n >= v.byteLength), [2 * v.byteLength, v.byteLength]);
});
