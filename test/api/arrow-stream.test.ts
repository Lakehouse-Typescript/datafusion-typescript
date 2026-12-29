import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, Field, Query, RecordBatch, Schema, SessionContext, Vector, defineTable } from '../../src/index.ts';
import { IpcWriter, decodeSchemaMessage } from '../../src/datasource/ipc.ts';

const end = Uint8Array.of(255, 255, 255, 255, 0, 0, 0, 0);

async function take(it: AsyncGenerator<Uint8Array, void, undefined>): Promise<Uint8Array> {
  const result = await it.next();
  assert.equal(result.done, false);
  return result.value;
}

test('IPC schema arrives before a scan, and stopping after a batch closes the source', async () => {
  const ctx = new SessionContext({ settings: { 'execution.batch_size': 1 } });
  let scans = 0, pulls = 0, closes = 0;
  const source = defineTable({
    schema: { n: D.Int32 }, unbounded: true,
    *scan() {
      scans++;
      try { while (true) yield { n: ++pulls }; } finally { closes++; }
    },
  });
  ctx.register('ticks', source);
  const query = ctx.sql('SELECT n FROM ticks'), it = query.arrowStream();
  const schema = await take(it), view = new DataView(schema.buffer, schema.byteOffset, schema.byteLength);
  assert.equal(view.getInt32(0, true), -1);
  assert.equal(view.getInt32(4, true) + 8, schema.length);
  assert.ok(decodeSchemaMessage(schema).equals((await query).schema));
  assert.equal(scans, 0);
  await it.return();
  assert.equal(scans, 0);

  const stream = ctx.fromTable(source).arrowStream();
  assert.deepEqual(await take(stream), schema);
  assert.equal(scans, 0);
  const first = await take(stream);
  assert.equal(pulls, 1);
  assert.deepEqual(await (await ctx.fromArrow(Buffer.concat([schema, first, end]))).toRows(), [{ n: 1 }]);
  await stream.return();
  assert.equal(closes, 1);
  assert.equal(pulls, 1);
});

test('empty IPC streams contain exactly a schema and an end marker', async () => {
  const ctx = new SessionContext(), query = ctx.sql('SELECT 1 AS n LIMIT 0'), stream = query.arrowStream();
  const header = await take(stream);
  assert.ok(decodeSchemaMessage(header).equals((await query).schema));
  assert.deepEqual(await take(stream), end);
  assert.equal((await stream.next()).done, true);
  assert.deepEqual(Buffer.concat([header, end]), await query.toArrow());
  const empty = await ctx.fromArrow(query.arrowStream());
  assert.deepEqual(await empty.toRows(), []);
  assert.deepEqual(empty.columns, ['n']);
});

test('each IPC batch carries its dictionary changes and preserves stream and file bytes', async () => {
  const ctx = new SessionContext(), type = D.Dictionary(D.Int8, D.Utf8);
  const schema = new Schema([new Field('name', type)]);
  const batch = (names: string[], codes: number[]): RecordBatch =>
    new RecordBatch(schema, [Vector.encoded(type, Int32Array.from(codes), Vector.from(D.Utf8, names))], codes.length);
  const batches = [batch(['a', 'b'], [0, 1]), batch(['b', 'c'], [0, 1]), batch(['a', 'c'], [1, 0])];
  const df = ctx.fromBatches(batches), chunks: Uint8Array[] = [];
  for await (const chunk of df.arrowStream()) chunks.push(chunk);
  assert.equal(chunks.length, 2 + batches.length);
  assert.deepEqual(chunks.at(-1), end);
  for (const format of ['stream', 'file'] as const) {
    const writer = new IpcWriter(schema, { format });
    const bytes = Buffer.concat([...batches.map((b) => writer.encode(b)), writer.finish()]);
    assert.deepEqual(await df.toArrow({ format }), bytes);
    if (format === 'stream') assert.deepEqual(Buffer.concat(chunks), bytes);
  }
  assert.deepEqual(await (await ctx.fromArrow(df.arrowStream())).toRows(), ['a', 'b', 'b', 'c', 'c', 'a'].map((name) => ({ name })));
});

test('floating dictionaries preserve both signs of zero across batches and deltas', async () => {
  const ctx = new SessionContext();
  for (const value of [D.Float16, D.Float32, D.Float64]) {
    const type = D.Dictionary(D.Int8, value), schema = new Schema([new Field('x', type)]);
    const batch = (values: number[]): RecordBatch => new RecordBatch(schema, [
      Vector.encoded(type, Int32Array.from(values, (_, i) => i), Vector.from(value, values)),
    ], values.length);
    for (const groups of [[[0], [-0], [0]], [[-0, 0], [0, -0], [-0, 1, 0]]]) {
      const df = ctx.fromBatches(groups.map(batch)), expected = groups.flat().map((x) => ({ x }));
      assert.deepEqual(await df.toRows(), expected);
      for (const input of [df.arrowStream(), await df.toArrow({ format: 'stream' }), await df.toArrow({ format: 'file' })]) {
        assert.deepEqual(await (await ctx.fromArrow(input)).toRows(), expected);
      }
    }
  }
});

test('aborting one IPC reader leaves a pending shared plan available to other readers', async () => {
  const ctx = new SessionContext(), controller = new AbortController(), reason = new Error('reader left');
  let release!: () => void, plans = 0;
  const wait = new Promise<void>((resolve) => { release = resolve; });
  const query = new Query(async () => { plans++; await wait; return ctx.fromRows([{ n: 7 }]); });
  const stream = query.arrowStream({ signal: controller.signal }), other = query.arrowStream();
  const pending = stream.next().then(() => 'resolved', (error: unknown) => error), header = take(other);
  assert.equal(plans, 1);
  controller.abort(reason);
  try {
    assert.equal(await Promise.race([pending, new Promise((resolve) => setImmediate(resolve, 'pending'))]), reason);
    assert.equal((await stream.next()).done, true);
  } finally { release(); }
  assert.ok(decodeSchemaMessage(await header).equals((await query).schema));
  await other.return();
  assert.deepEqual(await (await ctx.fromArrow(query.arrowStream())).toRows(), [{ n: 7 }]);
  assert.equal(plans, 1);
});

test('IPC cancellation preserves the reason before planning, after the schema and between batches', async () => {
  const ctx = new SessionContext({ settings: { 'execution.batch_size': 1 } });
  let plans = 0, scans = 0, closes = 0;
  const query = new Query(async () => {
    plans++;
    return ctx.fromTable(defineTable({
      schema: { n: D.Int32 }, unbounded: true,
      *scan() { scans++; try { yield { n: 1 }; yield { n: 2 }; } finally { closes++; } },
    }));
  });
  for (let count = 0; count <= 2; count++) {
    const controller = new AbortController(), reason = new Error('stop');
    const stream = query.arrowStream({ signal: controller.signal });
    for (let i = 0; i < count; i++) await take(stream);
    controller.abort(reason);
    await assert.rejects(stream.next(), (e) => e === reason);
    assert.equal((await stream.next()).done, true);
    assert.equal(plans, count === 0 ? 0 : 1);
    assert.equal(scans, count === 2 ? 1 : 0);
    assert.equal(closes, scans);
  }
});

test('a failing source ends the stream with an error after the last good batch', async () => {
  const ctx = new SessionContext({ settings: { 'execution.batch_size': 1 } });
  const stream = ctx.fromTable(defineTable({
    schema: { n: D.Int32 }, unbounded: true,
    *scan() { yield { n: 1 }; throw new Error('page failed'); },
  })).arrowStream();
  await take(stream);
  await take(stream);
  await assert.rejects(stream.next(), /page failed/);
  assert.equal((await stream.next()).done, true);
});

test('an abort closes a pending IPC read and reaches the table', async () => {
  const ctx = new SessionContext(), controller = new AbortController(), reason = new Error('disconnected');
  let reading!: () => void;
  const ready = new Promise<void>((resolve) => { reading = resolve; });
  let closed = false;
  const stream = ctx.fromTable(defineTable({
    schema: { n: D.Int32 },
    async *scan({ signal }) {
      try {
        await new Promise<void>((resolve) => {
          signal.addEventListener('abort', () => { resolve(); }, { once: true });
          reading();
        });
      } finally { closed = true; }
    },
  })).arrowStream({ signal: controller.signal });
  await take(stream);
  const next = stream.next();
  await ready;
  controller.abort(reason);
  await assert.rejects(next, (e) => e === reason);
  assert.ok(closed);
});

test('an IPC encoding error closes the scan and leaves the stream unfinished', async () => {
  const ctx = new SessionContext(), type = D.Dictionary(D.Int8, D.Utf8), schema = new Schema([new Field('name', type)]);
  let closed = false;
  const stream = ctx.fromTable(defineTable({
    schema, unbounded: true,
    *scan() {
      try {
        for (const start of [0, 128]) {
          const names = Vector.from(D.Utf8, Array.from({ length: 128 }, (_, i) => String(i + start)));
          yield new RecordBatch(schema, [Vector.encoded(type, Int32Array.of(0), names)], 1);
        }
      } finally { closed = true; }
    },
  })).arrowStream();
  await take(stream);
  await take(stream);
  await assert.rejects(stream.next(), /Dictionary key bigger than the key type/);
  assert.ok(closed);
  assert.equal((await stream.next()).done, true);
});
