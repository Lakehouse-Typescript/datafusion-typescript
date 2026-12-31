import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { DataType as D, Field, Schema } from '../../src/arrow/datatype.ts';
import { Vector, concat } from '../../src/arrow/vector.ts';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { IpcFileReader, IpcStreamReader, IpcWriter, decodeSchemaMessage, encodeSchemaMessage, isIpcFile, type IpcReadOptions, type IpcWriteOptions } from '../../src/datasource/ipc.ts';
import { MemorySource, type ByteSource } from '../../src/datasource/source.ts';
import { DataFusionError } from '../../src/util/errors.ts';
import { python } from '../support/oracle.ts';
import { TYPES, batchTexts, random, randomBatch, schemaOf, split, texts } from './helpers.ts';

const write = (schema: Schema, batches: readonly RecordBatch[], options?: IpcWriteOptions): Uint8Array => {
  const w = new IpcWriter(schema, options), parts = batches.map((b) => w.encode(b));
  return Buffer.concat([...parts, w.finish()]);
};
async function read(b: Uint8Array, format: 'file' | 'stream', options?: IpcReadOptions, chunk = 1 << 20): Promise<{ schema: Schema; batches: RecordBatch[] }> {
  const r = format === 'file' ? await IpcFileReader.open(new MemorySource(b)) : await IpcStreamReader.open(split(b, chunk)), batches: RecordBatch[] = [];
  for await (const x of r.batches(options)) batches.push(x);
  return { schema: r.schema, batches };
}
const fixture = (name: string): Uint8Array => readFileSync(new URL(`../fixtures/ipc/${name}`, import.meta.url));
const schema = schemaOf(TYPES), r = random(1), sample = randomBatch(schema, 61, r);
const batches = [sample, randomBatch(schema, 0, r), randomBatch(schema, 9, r, 0), new RecordBatch(schema, sample.columns.map((c) => c.slice(13, 30)), 30), randomBatch(schema, 1, r, 1)];

for (const format of ['file', 'stream'] as const) for (const compression of ['uncompressed', 'lz4_frame', 'zstd'] as const) test(`${format} round trip of every type, ${compression}`, async () => {
  for (const alignment of [8, 64] as const) {
    const back = await read(write(schema, batches, { format, compression, alignment }), format, {}, 1013);
    assert.ok(back.schema.equals(schema));
    assert.deepEqual(back.schema.metadata, schema.metadata);
    assert.deepEqual(back.schema.fields.map((f) => f.metadata), schema.fields.map((f) => f.metadata));
    assert.deepEqual(batchTexts(back.batches), batchTexts(batches));
  }
});

test('stream cleanup retains the first error after a valid schema', async () => {
  for (const malformed of [true, false]) {
    let closed = 0;
    async function* chunks() {
      try {
        yield encodeSchemaMessage(schema);
        yield malformed ? Uint8Array.of(254, 255, 255, 255) : new Uint8Array(4);
      } finally { closed++; throw new Error('cleanup'); }
    }
    const reader = await IpcStreamReader.open(chunks());
    await assert.rejects(reader.batches().next(), malformed ? /unexpected end of the stream/ : /cleanup/);
    assert.equal(closed, 1);
  }
});

test('buffers are aligned as asked', () => {
  for (const alignment of [8, 16, 32, 64] as const) assert.equal(write(schema, batches, { format: 'stream', alignment }).length % alignment, 8 % alignment);
  assert.throws(() => new IpcWriter(schema, { alignment: 4 as 8 }), DataFusionError);
});

test('projection reads only what it needs', async () => {
  for (const format of ['file', 'stream'] as const) {
    const bytes = write(schema, batches, { format, compression: 'lz4_frame' });
    for (const projection of [[], [3], [40, 13, 13], [TYPES.length - 1, 0], TYPES.map((_, i) => i).reverse()]) {
      const back = await read(bytes, format, { projection });
      assert.deepEqual(batchTexts(back.batches), batches.map((b) => projection.map((i) => texts(b.columns[i]!))));
      assert.deepEqual(back.batches.map((b) => b.numRows), batches.map((b) => b.numRows));
    }
  }
  const big = new Schema([new Field('a', D.Int64), new Field('b', D.Utf8)]), n = 50000;
  const bytes = write(big, [new RecordBatch(big, [Vector.from(D.Int64, Array.from({ length: n }, (_, i) => i)), Vector.from(D.Utf8, Array.from({ length: n }, (_, i) => `text number ${i}`))], n)]);
  let read_ = 0;
  const inner = new MemorySource(bytes), source: ByteSource = { size: inner.size, read: (o, k) => { read_ += k; return inner.read(o, k); } };
  const file = await IpcFileReader.open(source);
  assert.equal(await file.batchRows(0), n);
  assert.equal((await file.batch(0, { projection: [0] })).columns[0]!.get(n - 1), n - 1);
  assert.ok(read_ < n * 8 + 5000);
});

test('wide integers stay exact', async () => {
  const values = [0, 1, -1, 2n ** 53n, -(2n ** 53n), 2n ** 53n - 1n, -(2n ** 53n) + 1n, 2n ** 63n - 1n, -(2n ** 63n), 4294967296, -4294967296, 4294967295, null], s = new Schema([new Field('a', D.Int64), new Field('b', D.Int64), new Field('c', D.UInt64)]);
  const small = values.map((v) => (typeof v === 'bigint' ? 7 : v)), big = values.map((v) => (v === null ? null : BigInt(v) < 0n ? 2n ** 64n - 1n : v));
  const batch = new RecordBatch(s, [Vector.from(D.Int64, values), Vector.from(D.Int64, small), Vector.from(D.UInt64, big)], values.length);
  const [back] = (await read(write(s, [batch]), 'file')).batches;
  assert.deepEqual([...back!.columns[0]!], [...batch.columns[0]!]);
  assert.deepEqual([...back!.columns[2]!], [...batch.columns[2]!]);
  assert.ok(back!.columns[1]!.data instanceof Float64Array);
  assert.ok(back!.columns[0]!.data instanceof BigInt64Array);
});

test('a late wide integer preserves earlier rows and skips null payloads', async () => {
  const n = 4097, last = (1n << 64n) - 1n;
  const data = BigUint64Array.from({ length: n }, (_, i) => BigInt(i));
  data[0] = last;
  data[n - 1] = last;
  const valid = new Uint8Array(n).fill(1);
  valid[0] = 0;
  const s = new Schema([new Field('id', D.UInt64)]);
  const column = new Vector(D.UInt64, n, data, valid);
  const bytes = write(s, [new RecordBatch(s, [column])], { format: 'stream' });
  const [back] = (await read(bytes, 'stream', {}, 127)).batches;
  const ids = back!.columns[0]!;
  assert.ok(ids.data instanceof BigUint64Array);
  assert.equal(ids.data[0], 0n);
  assert.deepEqual([...ids], [...column]);
});

test('growing dictionaries are sent as deltas', async () => {
  const s = new Schema([new Field('d', D.Dictionary(D.Int8, D.Utf8))]), dict = (...x: string[]): Vector => Vector.from(D.Utf8, x), type = s.fields[0]!.type;
  const a = dict('x', 'y'), col = (codes: number[], d: Vector): RecordBatch => new RecordBatch(s, [Vector.encoded(type, Int32Array.from(codes), d)], codes.length);
  const parts = [col([0, 1, 1], a), col([1, 0], a), col([0, 1, 2], dict('y', 'z', 'x')), col([0], dict('z'))], want = [['x', 'y', 'y'], ['y', 'x'], ['y', 'z', 'x'], ['z']];
  for (const format of ['file', 'stream'] as const) {
    const back = await read(write(s, parts, { format }), format);
    assert.deepEqual(back.batches.map((b) => texts(b.columns[0]!)), want);
  }
  assert.throws(() => write(s, [col([0], dict(...Array.from({ length: 200 }, (_, i) => `${i}`)))]), /Dictionary key bigger than the key type/);
});

test('columns that are encoded in memory are written plain', async () => {
  const s = new Schema([new Field('a', D.Utf8), new Field('b', D.Int64), new Field('c', D.Utf8View), new Field('d', D.Binary)]), codes = Int32Array.from([2, 0, 1, 2, 2]), ok = Uint8Array.of(1, 1, 0, 1, 1);
  const enc = (t: Vector): Vector => Vector.encoded(t.type, codes, t, ok);
  const batch = new RecordBatch(s, [enc(Vector.from(D.Utf8, ['é', null, 'long enough for a view'])), enc(Vector.from(D.Int64, [1, 2, 2n ** 60n])), enc(Vector.from(D.Utf8View, ['é', null, 'long enough for a view'])), enc(Vector.from(D.Binary, [Uint8Array.of(1), Uint8Array.of(), Uint8Array.of(2, 3)]))], 5);
  const back = await read(write(s, [batch, new RecordBatch(s, batch.columns.map((c) => c.slice(1, 3)), 3)]), 'file');
  assert.deepEqual(texts(back.batches[0]!.columns[0]!), ['long enough for a view', 'é', null, 'long enough for a view', 'long enough for a view']);
  assert.deepEqual(batchTexts(back.batches), batchTexts([batch]).concat([batch.columns.map((c) => texts(c).slice(1, 4))]));
});

test('surrogate pairs split over two strings do not join', async () => {
  const s = new Schema([new Field('a', D.Utf8)]);
  const back = await read(write(s, [new RecordBatch(s, [Vector.from(D.Utf8, ['a\ud83d', '\ude00b', 'c'])], 3)]), 'file');
  assert.deepEqual(texts(back.batches[0]!.columns[0]!), ['a\ufffd', '\ufffdb', 'c']);
});

test('null lists of a fixed size without elements in memory', async () => {
  const s = new Schema([new Field('a', D.FixedSizeList(D.Int32, 2))]), t = s.fields[0]!.type;
  const col = concat([Vector.from(t, [[1, 2]]), Vector.nulls(t, 3), Vector.from(t, [[3, null]])]);
  const back = await read(write(s, [new RecordBatch(s, [col], 5)]), 'file');
  assert.deepEqual(texts(back.batches[0]!.columns[0]!), ['[1, 2]', null, null, null, '[3, NULL]']);
});

test('schema messages', () => {
  const m = encodeSchemaMessage(schema), back = decodeSchemaMessage(m);
  assert.ok(back.equals(schema));
  assert.deepEqual(back.metadata, schema.metadata);
  // Written by pyarrow, as found under ARROW:schema in Parquet files.
  const theirs = Buffer.from('/////3gAAAAQAAAAAAAKAAwABgAFAAgACgAAAAABBAAMAAAACAAIAAAABAAIAAAABAAAAAEAAAAUAAAAEAAUAAgABgAHAAwAAAAQABAAAAAAAAECEAAAABwAAAAEAAAAAAAAAAEAAABhAAAACAAMAAgABwAIAAAAAAAAAUAAAAAAAAAA', 'base64');
  assert.deepEqual(decodeSchemaMessage(theirs).fields.map((f) => [f.name, f.type.kind, f.nullable]), [['a', 'Int64', true]]);
  assert.throws(() => decodeSchemaMessage(new Uint8Array(3)), DataFusionError);
});

test('reads files of pyarrow', async () => {
  const want = JSON.parse(readFileSync(new URL('../fixtures/ipc/expected.json', import.meta.url), 'utf8')) as Record<string, (string | null)[]>;
  for (const [name, format] of [['zstd.arrows', 'stream'], ['lz4.arrow', 'file'], ['delta.arrow', 'file']] as const) {
    const { schema: s, batches: bs } = await read(fixture(name), format);
    assert.ok(s.fields.length === 1 || s.fields.length > 50);
    for (const [i, f] of s.fields.entries()) assert.deepEqual(bs.flatMap((b) => texts(b.columns[i]!)), want[f.name], `${name} ${f.name}`);
  }
});

test('formats are told apart', async () => {
  assert.equal(await isIpcFile(new MemorySource(write(schema, batches))), true);
  assert.equal(await isIpcFile(new MemorySource(write(schema, batches, { format: 'stream' }))), false);
  assert.equal(await isIpcFile(new MemorySource(new Uint8Array(2))), false);
});

test('corrupt input raises regular errors', async () => {
  const q = random(99);
  let errors = 0;
  for (const format of ['file', 'stream'] as const) for (const compression of ['uncompressed', 'lz4_frame', 'zstd'] as const) {
    const good = write(schema, batches, { format, compression, alignment: 8 });
    for (let k = 0; k < 150; k++) {
      let bad = Uint8Array.from(good);
      const at = q(2) === 0 ? q(bad.length) : format === 'file' ? bad.length - 1 - q(12000) : q(12000);
      bad[at] = [0, 255, 128, bad[at]! ^ (1 << q(8))][q(4)]!;
      if (q(10) === 0) bad = bad.subarray(0, q(bad.length));
      try { batchTexts((await read(bad, format)).batches); } catch (e) { errors++; assert.ok(e instanceof DataFusionError, `${(e as Error).stack}`); }
    }
  }
  assert.ok(errors > 300);
  for (const b of [new Uint8Array(0), Buffer.from('ARROW1'), Buffer.from('ARROW1\0\0ARROW1ARROW1ARROW1')]) {
    await assert.rejects(read(b, 'file'), DataFusionError);
    await assert.rejects(read(b, 'stream'), DataFusionError);
  }
});

test('pyarrow reads what we write', { skip: python === '' }, () => {
  // pyarrow writes the batches back, so that our reader can compare them. It does so without compression, as it crashes on empty unions otherwise.
  const script = `
import sys, pyarrow as pa, pyarrow.ipc as ipc
r = ipc.open_stream(sys.stdin.buffer)
with ipc.new_stream(sys.stdout.buffer, r.schema) as w:
    for b in r:
        b.validate(full=True)
        w.write_batch(b)
`;
  return Promise.all((['uncompressed', 'lz4_frame', 'zstd'] as const).map(async (c) => {
    const back = await read(execFileSync(python, ['-I', '-c', script], { input: write(schema, batches, { format: 'stream', compression: c }), maxBuffer: 1 << 28 }), 'stream');
    assert.ok(back.schema.equals(schema));
    assert.deepEqual(batchTexts(back.batches), batchTexts(batches));
  })).then(() => undefined);
});
