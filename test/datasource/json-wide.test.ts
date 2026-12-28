import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { DataType as D, SessionContext } from '../../src/index.ts';
import { Field, Schema } from '../../src/arrow/datatype.ts';
import { inferJsonSchema, readJson } from '../../src/datasource/json.ts';
import { formatSettings, type JsonReadOptions } from '../../src/api/files.ts';
import { textOptions } from '../../src/datasource/options.ts';
import { split, toArray } from './helpers.ts';

const min = -(1n << 127n), max = -min - 1n, int64 = 1n << 63n, decimal = D.Decimal256(39, 0);
const wide = { wideIntegers: true };
function directory(t: TestContext): string {
  const dir = mkdtempSync(join(tmpdir(), 'df-json-wide-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

test('wide integer JSON inference preserves both signed limits, including across chunk and batch boundaries', async () => {
  const values = [0n, -int64, int64 - 1n, int64, -int64 - 1n, min, max];
  const records = values.map(x => `{"id":${x},"small":${x < 0n ? -int64 : int64 - 1n},"mixed":${x === 0n ? '1.25' : x},"exp":1e10,"label":"${x}"}`);
  for (const newlineDelimited of [true, false]) {
    const bytes = Buffer.from(newlineDelimited ? records.join('\n') : '[\n' + records.join(',\n') + '\n]');
    const options = { newlineDelimited, strictArray: true };
    assert.deepEqual((await inferJsonSchema([bytes], options)).schema.fields[0]!.type, D.Float64);
    for (const chunkSize of [1, 13, bytes.length]) {
      const chunks = split(bytes, chunkSize), settings = { ...options, ...wide };
      const { schema } = await inferJsonSchema(chunks, settings);
      assert.deepEqual(schema.fields.map(f => f.type), [decimal, D.Int64, D.Float64, D.Float64, D.Utf8]);
      const batches = await toArray(readJson(chunks, schema, { ...settings, batchSize: 1 }));
      assert.deepEqual(batches.map(b => BigInt(b.columns[0]!.get(0) as number | bigint)), values);
      assert.deepEqual(batches.map(b => b.columns[4]!.get(0)), values.map(String));
    }
  }
});

test('overflow is checked during inference and after the sample, including projected and nested reads', async () => {
  for (const value of [min - 1n, max + 1n, '9'.repeat(500)]) {
    const data = Buffer.from(`{"id":1,"items":[{"x":${max}}]}\n{"id":2,"items":[{"x":${value}}]}`);
    await assert.rejects(inferJsonSchema([data], wide), /signed 128-bit/);
    const { schema } = await inferJsonSchema([data], wide, 1);
    for (const projection of [[0], [1]]) {
      await assert.rejects(toArray(readJson(split(data, 3), schema, { ...wide, projection })), /signed 128-bit/);
    }
  }
  const schema = new Schema([new Field('id', D.Int64)]);
  for (const x of [-int64 - 1n, int64]) {
    const bytes = Buffer.from(`{"id":${x}}`);
    await assert.rejects(toArray(readJson([bytes], schema, wide)), /as Int64/);
  }
});

test('wide JSON options and default settings reach session scans', async t => {
  const ctx = new SessionContext(), file = join(directory(t), 'orders.json');
  assert.equal(textOptions('json', {}).wideIntegers, false);
  const options: JsonReadOptions = wide;
  assert.equal(textOptions('json', formatSettings(options)).wideIntegers, true);
  assert.throws(() => textOptions('json', { 'format.wide_integers': 'maybe' }), /true/);
  writeFileSync(file, `[{"id":-0},{"id":${max}},{"id":${min}}]`);
  assert.deepEqual(await ctx.readJson(file, { layout: 'array', ...wide }).toRows(), [{ id: '0' }, { id: String(max) }, { id: String(min) }]);
  assert.deepEqual((await ctx.readJson(file, { layout: 'array', wideIntegers: false })).schema.fields[0]!.type, D.Float64);
  await assert.rejects(ctx.readJson(file, { layout: 'array', ...wide, inferRows: 1 }).toRows(), /as Int64/);
  writeFileSync(file, `[{"id":${min}},{"id":${min - 1n}}]`);
  await assert.rejects(ctx.readJson(file, { layout: 'array', ...wide, inferRows: 1 }).toRows(), /signed 128-bit/);
});

test('file globs and explicit paths promote nested integer fields in either order', async t => {
  const ctx = new SessionContext(), dir = directory(t), a = join(dir, 'a.json'), b = join(dir, 'b.json');
  writeFileSync(a, '{"id":1,"items":[{"x":1}],"values":[null,2],"price":1.25}\n');
  writeFileSync(b, `{"id":2,"items":[null,{"x":${max}}],"values":[${min}],"price":2}\n`);
  const expected = [
    { id: 1, items: [{ x: '1' }], values: [null, '2'], price: 1.25 },
    { id: 2, items: [null, { x: String(max) }], values: [String(min)], price: 2 },
  ];
  for (const paths of [join(dir, '*.json'), [a, b], [b, a]]) {
    const result = await ctx.readJson<{ id: number }>(paths, wide).toRows();
    assert.deepEqual(result.sort((x, y) => x.id - y.id), expected);
  }
});
