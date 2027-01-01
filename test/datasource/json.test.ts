import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType as D, Field, Schema, typeToString } from '../../src/arrow/datatype.ts';
import { Vector } from '../../src/arrow/vector.ts';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { JsonWriter, inferJsonSchema, readJson, type JsonWriteOptions } from '../../src/datasource/json.ts';
import { DataFusionError } from '../../src/util/errors.ts';
import { IntervalValue } from '../../src/util/time.ts';
import { python } from '../support/oracle.ts';
import { TYPES, batchTexts, caseBytes, caseSchema, copies, fileCases, fixture, plainError, table, random, randomBatch, randomCases, schemaOf, split, toArray, type FileCase } from './helpers.ts';

async function check(cases: readonly FileCase[]): Promise<void> {
  for (const c of cases) {
    const bytes = caseBytes('json', c), options = { newlineDelimited: c.options?.['newline_delimited'] !== 'false' }, limit = Number(c.options?.['schema_infer_max_rec'] ?? 1000), name = JSON.stringify([c.file ?? c.data, c.options]);
    if (c.inferError !== undefined) { await assert.rejects(inferJsonSchema(split(bytes, 5), options, limit), { message: plainError(c.inferError) }, name); continue; }
    const expected = caseSchema(c);
    if (c.columns === undefined) {
      const { schema } = await inferJsonSchema(split(bytes, 7), options, limit);
      assert.deepEqual(schema.fields.map((f) => [f.name, typeToString(f.type), f.nullable]), expected.fields.map((f) => [f.name, typeToString(f.type), f.nullable]), name);
    }
    for (const size of [1, 13, 1 << 20]) {
      const read = toArray(readJson(split(bytes, size), expected, options));
      if (c.error !== undefined) await assert.rejects(read, { message: c.error }, name);
      else assert.equal(table(await read, expected), c.table!.trimEnd(), name);
    }
  }
}
test('files read like DataFusion reads them', () => check(fileCases('json')));
test('random files read like DataFusion reads them', { skip: python === '' }, () => check(randomCases('json', 1, 400)));

test('checked arrays preserve multi-line records, escaped delimiters and exact integers across chunks', async () => {
  const options = { newlineDelimited: false, strictArray: true };
  const label = '北,"[]{}\\\n"';
  const data = [{ id: 1, nested: { items: [label, 'a'] } }, { id: 2, nested: null }];
  const bytes = Buffer.from('\uFEFF \r\n' + JSON.stringify(data, null, 2).replace(/\n/g, '\r\n').replace('"id": 1', '"id": 9007199254740993') + '\n');
  for (const size of [1, 2, 7, bytes.length]) {
    const chunks = split(bytes, size);
    const { schema, rows } = await inferJsonSchema(chunks, options);
    assert.equal(rows, 2);
    const batches = await toArray(readJson(chunks, schema, { ...options, batchSize: 1 }));
    assert.deepEqual(batches.map(b => b.columns[0]!.get(0)), [9007199254740993n, 2]);
    const back = new JsonWriter(schema, { newlineDelimited: false, explicitNulls: true });
    const text = Buffer.concat([...batches.map(b => back.encode(b)), back.finish()]).toString();
    assert.deepEqual(JSON.parse(text.replace('9007199254740993', '1')), data);
  }
  assert.equal((await inferJsonSchema([Buffer.from('[\n ]')], options)).rows, 0);
});

test('checked arrays reject incomplete envelopes and extra records with inferred and supplied schemas', async () => {
  const options = { newlineDelimited: false, strictArray: true, batchSize: 1 };
  const schema = new Schema([new Field('id', D.Int64)]);
  for (const text of [
    '', ' ', '[', '[{}', '[{},', '[] []', 'x[{}]', '[{}]x', '[{},]', '[,{}]', '[{},,{}]', '[{}{}]',
    '[{"a":1} {"a":2}]', '[{"a":[1,2}]', '[{"a":"x\nx"}]', '[{"a":"x', '[null]', '\uFEFFx[]',
  ]) {
    for (const size of [1, 1024]) {
      const chunks = split(Buffer.from(text), size);
      await assert.rejects(inferJsonSchema(chunks, options), /Invalid JSON array/, text);
      await assert.rejects(toArray(readJson(chunks, schema, options)), /Invalid JSON array/, text);
    }
  }
});

test('checked arrays validate fields outside the sample and projection', async () => {
  const options = { newlineDelimited: false, strictArray: true, batchSize: 1 };
  const schema = new Schema([new Field('id', D.Int64), new Field('rest', D.Utf8)]);
  for (const record of [
    '{"id":2,}', '{,"id":2}', '{"id":2 "ignored":3}', '{"id":2,,"ignored":3}',
    '{"id":2,"rest":[1 2]}', '{"id":2,"rest":[1,]}', '{"id":2,"rest":[,1]}',
    '{"id":02}', '{"id":2,"rest":1e}', '{"id":2,"rest":1.}', '{"id":2,"rest":-.5}',
  ]) {
    const bytes = Buffer.from('[{"id":1},' + record + ']');
    for (const size of [1, 7, bytes.length]) {
      const chunks = split(bytes, size);
      await assert.rejects(inferJsonSchema(chunks, options), DataFusionError, record);
      assert.equal((await inferJsonSchema(chunks, options, 1)).rows, 1);
      await assert.rejects(toArray(readJson(chunks, schema, { ...options, projection: [0] })), DataFusionError, record);
    }
  }
  const valid = Buffer.from('[{"id":1,"rest":[[],{},-0,0.3,1e-4,2E+10,{"a":[],"b":[true,false,null]}]}]');
  const rows = await toArray(readJson(split(valid, 1), schema, { ...options, projection: [0] }));
  assert.equal(rows[0]!.columns[0]!.get(0), 1);
});

test('array sampling reads exactly the requested prefix at every chunk boundary', async () => {
  const options = { newlineDelimited: false, strictArray: true, batchSize: 1 };
  for (const suffix of [',null]', ',{"bad":]}]', ',]', '] []', '']) {
    const bytes = Buffer.from('[{"id":1}' + suffix);
    for (let size = 1; size <= bytes.length; size++) {
      const chunks = split(bytes, size);
      const { rows, schema } = await inferJsonSchema(chunks, options, 1);
      assert.equal(rows, 1);
      const batches = readJson(chunks, schema, options);
      assert.equal((await batches.next()).value.columns[0].get(0), 1);
      await assert.rejects(batches.next(), /Invalid JSON array/);
    }
  }
});

test('array sampling and early return close the source without waiting for the rest of the file', async () => {
  let closed = 0;
  async function* input() {
    try { yield Buffer.from('[{"id":1},'); assert.fail('read past requested input'); }
    finally { closed++; }
  }
  const options = { newlineDelimited: false, strictArray: true };
  const { schema, rows } = await inferJsonSchema(input(), options, 1);
  assert.equal(rows, 1);
  for await (const batch of readJson(input(), schema, { ...options, batchSize: 1 })) {
    assert.equal(batch.numRows, 1);
    break;
  }
  assert.equal(closed, 2);
});

const write = (batches: readonly RecordBatch[], schema: Schema, options?: JsonWriteOptions): string => { const w = new JsonWriter(schema, options); return Buffer.concat([...batches.map((b) => w.encode(b)), w.finish()]).toString(); };

// The text of the first check is what `COPY ... STORED AS JSON` of DataFusion writes; it has no options for the others.
test('writer', () => {
  const list = D.List(D.Int32), struct = D.Struct([new Field('x', D.Int32), new Field('y', D.Utf8)]), t = 1577934245123;
  const schema = new Schema(([['i', D.Int64], ['f', D.Float64], ['g', D.Float32], ['s', D.Utf8], ['b', D.Binary], ['d', D.Decimal128(10, 2)], ['day', D.Date32], ['ts', D.Timestamp('Millisecond', '+02:00')], ['dur', D.Duration('Millisecond')], ['iv', D.Interval('MonthDayNano')], ['l', list], ['o', struct], ['m', D.Map(D.Utf8, D.Int32)]] as const).map(([n, ty]) => new Field(n, ty)));
  const rows = [[9007199254740993n, 0.1, Math.fround(0.1), 'a"b\n\u0001é', Uint8Array.of(1, 255), -5, 18263, t, 61500, new IntervalValue(14, 3, 0n), [1, null], [1, null], [['k', 1], ['l', null]]], [1, 1e10, 16777216, '', new Uint8Array(0), 100, -1, 0, -500, new IntervalValue(0, 0, 0n), [], [null, ''], []], Array.from({ length: 13 }, () => null), [-1, NaN, 1e-7, 'x', null, 0, 0, 0, 0, null, null, null, null]];
  const batch = new RecordBatch(schema, schema.fields.map((f, i) => Vector.from(f.type, rows.map((r) => r[i]!))), rows.length);
  assert.deepEqual(write([batch], schema).split('\n'), [
    '{"i":9007199254740993,"f":0.1,"g":0.1,"s":"a\\"b\\n\\u0001é","b":"01ff","d":-0.05,"day":"2020-01-02","ts":"2020-01-02T05:04:05.123+02:00","dur":"PT61.5S","iv":"14 mons 3 days","l":[1,null],"o":{"x":1},"m":{"k":1}}',
    '{"i":1,"f":1.0e10,"g":16777216.0,"s":"","b":"","d":1.00,"day":"1969-12-31","ts":"1970-01-01T02:00:00+02:00","dur":"-PT0.5S","iv":"0 secs","l":[],"o":{"y":""},"m":{}}',
    '{}', '{"i":-1,"f":null,"g":1.0e-7,"s":"x","d":0.00,"day":"1970-01-01","ts":"1970-01-01T02:00:00+02:00","dur":"P0D"}', '']);
  const two = schema.project([0, 11, 6]), small = new RecordBatch(two, [batch.columns[0]!, batch.columns[11]!, batch.columns[6]!].map((v) => v.slice(1, 3)), 2);
  assert.equal(write([small], two, { explicitNulls: true, dateFormat: '%d.%m.%Y' }), '{"i":1,"o":{"x":null,"y":""},"day":"31.12.1969"}\n{"i":null,"o":null,"day":null}\n');
  assert.equal(write([small, small], two, { newlineDelimited: false }), '[{"i":1,"o":{"y":""},"day":"1969-12-31"},{},{"i":1,"o":{"y":""},"day":"1969-12-31"},{}]');
  assert.equal(write([], two, { newlineDelimited: false }), '[]');
  assert.equal(write([], two), '');
  assert.throws(() => write([randomBatch(schemaOf([TYPES.at(-1)!]), 1, random(1))], schemaOf([TYPES.at(-1)!])), /Json error: Unsupported data type for JSON encoding: Union/);
});

test('strict JSON checks nested floats before starting an array and honors null parents', () => {
  for (const type of [D.Float16, D.Float32, D.Float64]) {
    const list = D.List(type), schema = new Schema([new Field('samples', list)]);
    const writer = new JsonWriter(schema, { rejectNonFinite: true, newlineDelimited: false, explicitNulls: true });
    for (const value of [NaN, Infinity, -Infinity]) {
      const column = Vector.from(list, [[1, null], [value]]);
      assert.throws(() => writer.encode(new RecordBatch(schema, [column], 2)), /Non-finite number .* in column "samples", batch row 2/);
    }
    const valid = Vector.from(list, [[1, null], [NaN]]).withValidity(Uint8Array.of(1, 0));
    const bytes = writer.encode(new RecordBatch(schema, [valid], 2));
    assert.equal(Buffer.concat([bytes, writer.finish()]).toString(), '[{"samples":[1.0,null]},{"samples":null}]');
  }
});

test('what is written can be read back', async () => {
  const types = [...TYPES.filter((t) => !['Null', 'Float16', 'Union', 'Interval', 'Duration', 'FixedSizeBinary', 'Dictionary', 'RunEndEncoded', 'Map', 'Date64'].includes(t.kind) && !(t.kind === 'List' && ['Struct', 'Dictionary'].includes(t.item.type.kind)) && !(t.kind === 'FixedSizeList' && t.size === 0) && !(t.kind === 'Decimal128' && t.scale < 0)), D.Map(D.Utf8, D.Int64), D.List(D.Struct([new Field('a', D.List(D.Int32)), new Field('b', D.Utf8)]))];
  const schema = schemaOf(types), r = random(5), batch = randomBatch(schema, 150, r);
  for (const options of [{ explicitNulls: true }, { explicitNulls: true, newlineDelimited: false }]) {
    const back = await toArray(readJson(split(Buffer.from(write([batch], schema, options)), 997), schema, options));
    assert.deepEqual(batchTexts(back), batchTexts([batch]));
    const projection = [5, 0, types.length - 1], some = await toArray(readJson([Buffer.from(write([batch], schema, options))], schema, { ...options, projection, batchSize: 40 }));
    assert.deepEqual(some.map((b) => b.numRows), [40, 40, 40, 30]);
    assert.deepEqual(projection.map((_, k) => some.flatMap((b) => batchTexts([b])[0]![k]!)), projection.map((i) => batchTexts([batch])[0]![i]!));
  }
});

test('writes what COPY writes', { skip: python === '' }, () => {
  const batch = randomBatch(schemaOf(TYPES.filter((t) => t.kind !== 'Union' && !typeToString(t).includes('"key": non-null Int32'))), 60, random(19)), [theirs] = copies('json', [{ batch }]);
  assert.deepEqual(write([batch], batch.schema).split('\n'), theirs!.toString().split('\n'));
});

test('deep nesting and damaged files give errors of the engine', async () => {
  const fail = async (text: string | Buffer): Promise<void> => { const b = Buffer.from(text as string); try { await inferJsonSchema([b]); await toArray(readJson(split(b, 999), schema)); } catch (e) { assert.ok(e instanceof DataFusionError, String((e as Error).stack)); } };
  const schema = new Schema([new Field('a', D.List(D.Int32)), new Field('c', D.Struct([new Field('d', D.Utf8)]))]);
  for (const open of ['[', '{"a":']) for (const n of [100, 5000, 200000]) await fail(`{"a":${open.repeat(n)}`);
  const r = random(13), source = Buffer.concat([fixture('json/2.json'), fixture('json/4.json'), fixture('json/unnest.json'), Buffer.from('{"a":[1,2,null],"c":{"d":"x\\u00e9\\n"}}\n')]);
  for (let k = 0; k < 500; k++) {
    const b = Buffer.from(source.subarray(r(20), 1 + r(source.length)));
    for (let j = 0; j < 3 && b.length > 0; j++) b[r(b.length)] = [34, 44, 10, 92, 123, 125, 91, 93, 0, 255, r(256)][r(11)]!;
    await fail(b);
  }
});
