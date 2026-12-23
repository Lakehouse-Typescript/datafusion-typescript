import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType as D, Field, Schema, isNested, typeToString } from '../../src/arrow/datatype.ts';
import { UnionValue, Vector } from '../../src/arrow/vector.ts';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { AvroReader, AvroWriter, inferAvroSchema, readAvro, type AvroCodec } from '../../src/datasource/avro.ts';
import { DataFusionError } from '../../src/util/errors.ts';
import { python } from '../support/oracle.ts';
import { TYPES, batchTexts, caseBytes, caseSchema, copies, fileCases, fixture, random, randomBatch, randomCases, schemaOf, split, table, texts, toArray, type FileCase } from './helpers.ts';

const describe = (s: Schema): unknown => s.fields.map((f) => [f.name, typeToString(f.type), f.nullable]);
async function check(cases: readonly FileCase[]): Promise<void> {
  for (const c of cases) {
    const bytes = caseBytes('avro', c), name = c.file ?? JSON.stringify(c.data), expected = caseSchema(c);
    assert.deepEqual(describe(await inferAvroSchema([bytes])), describe(expected), name);
    for (const size of [1, 61, 1 << 20]) assert.equal(table(await toArray(readAvro(split(bytes, size))), expected), c.table!.trimEnd(), name);
  }
}
test('files read like DataFusion reads them', () => check(fileCases('avro')));
test('random files read like DataFusion reads them', { skip: python === '' }, () => check(randomCases('avro', 1, 300)));

const CODECS: AvroCodec[] = ['null', 'deflate', 'snappy', 'zstandard', 'bzip2', 'xz'];
/** Types that Avro has too, so that they come back unchanged. */
const SAME = [D.Null, D.Boolean, D.Int32, D.Int64, D.Float32, D.Float64, D.Utf8, D.Binary, D.FixedSizeBinary(5), D.Decimal128(10, 2), D.Decimal128(38, 10), D.Decimal256(70, 5), D.Date32, D.Time32('Millisecond'), D.Time64('Microsecond'),
  D.Timestamp('Millisecond', null), D.Timestamp('Microsecond', '+00:00'), D.Timestamp('Nanosecond', null), D.List(D.Int32), D.Map(D.Utf8, D.Int64), D.Struct([new Field('a', D.Int32), new Field('b', D.List(D.Struct([new Field('c', D.Utf8, false)])))])];
const write = (batches: readonly RecordBatch[], schema: Schema, codec?: AvroCodec): Buffer => { const w = new AvroWriter(schema, codec === undefined ? {} : { codec }); return Buffer.concat([...batches.map((b) => w.encode(b)), w.finish()]); };

test('round trip with every codec', async () => {
  const schema = new Schema(SAME.map((t, i) => new Field(`c${i}`, t))), r = random(23);
  const batches = [70, 0, 3, 200].map((n) => new RecordBatch(schema, schema.fields.map((f) => (f.type.kind === 'Struct' ? Vector.from(f.type, Array.from({ length: n }, (_, i) => (i % 5 === 0 ? null : [i, i % 3 === 0 ? null : [[`x${i}`], ['']]]))) : randomBatch(new Schema([f]), n, r).columns[0]!)), n));
  const all = batchTexts(batches), expected = schema.fields.map((_, i) => all.flatMap((b) => b[i]!));
  for (const codec of CODECS) {
    const bytes = write(batches, schema, codec), reader = await AvroReader.open(split(bytes, 1009));
    assert.deepEqual([describe(reader.schema), reader.codec], [describe(schema), codec]);
    for (const batchSize of [50, 8192]) {
      const back = await toArray(readAvro([bytes], { batchSize }));
      assert.ok(back.every((b) => b.numRows <= batchSize));
      assert.deepEqual(schema.fields.map((_, i) => back.flatMap((b) => texts(b.columns[i]!))), expected);
    }
    for (const projection of [[], [4], [20, 0, 18, 18]]) {
      const back = await toArray(readAvro([bytes], { projection }));
      assert.equal(back.reduce((a, b) => a + b.numRows, 0), 273);
      assert.deepEqual(projection.map((_, k) => back.flatMap((b) => texts(b.columns[k]!))), projection.map((i) => expected[i]!));
    }
  }
  assert.equal((await inferAvroSchema([write([], schema)])).fields.length, SAME.length);
});

/** A file made by hand: a header with `schema` and one block of `rows` records. */
function file(schema: unknown, rows: number, body: readonly number[], codec = 'null'): Buffer {
  const long = (n: number): number[] => { const out: number[] = []; let x = n < 0 ? -n * 2 - 1 : n * 2; for (; x > 127; x = Math.floor(x / 128)) out.push((x % 128) | 128); return [...out, x]; };
  const text = (s: string): number[] => [...long(Buffer.byteLength(s)), ...Buffer.from(s)], sync = Array.from({ length: 16 }, (_, i) => i);
  return Buffer.from([79, 98, 106, 1, ...long(2), ...text('avro.schema'), ...text(typeof schema === 'string' ? schema : JSON.stringify(schema)), ...text('avro.codec'), ...text(codec), 0, ...sync, ...long(rows), ...long(body.length), ...body, ...sync]);
}
const record = (...types: unknown[]): unknown => ({ type: 'record', name: 'r', fields: types.map((type, i) => ({ name: `f${i}`, type })) });

test('unions, named types and blocks with sizes', async () => {
  const only = async (b: Buffer): Promise<Vector> => (await toArray(readAvro([b])))[0]!.columns[0]!;
  const union = await only(file(record(['null', 'int', 'string', { type: 'long', logicalType: 'timestamp-micros' }]), 4, [2, 10, 0, 4, 2, 120, 6, 2]));
  assert.equal(typeToString(union.type), 'Union(Dense, 0: ("null": non-null Null), 1: ("int": non-null Int32), 2: ("string": non-null Utf8), 3: ("timestamp_micros_utc": non-null Timestamp(µs, "+00:00")))');
  assert.deepEqual([...union], [new UnionValue(1, 5), new UnionValue(0, null), new UnionValue(2, 'x'), new UnionValue(3, 1)]);
  // Null at any level of nested unions is a null.
  assert.deepEqual([...await only(file(record(['null', ['int', 'null']]), 3, [0, 2, 2, 2, 0, 10]))], [null, null, 5]);
  assert.deepEqual([...await only(file(record({ type: 'array', items: 'int' }), 2, [3, 4, 10, 12, 2, 14, 0, 0]))].map((v) => [...v as Vector]), [[5, 6, 7], []]);
  const schema = await inferAvroSchema([file({ type: 'record', name: 'a.r', fields: [{ name: 'x', type: { type: 'fixed', name: 'f', size: 2 } }, { name: 'y', type: ['null', 'f'] }, { name: 'z', type: 'a.f' }] }, 0, [])]);
  assert.deepEqual(describe(schema), [['x', 'FixedSizeBinary(2)', false], ['y', 'FixedSizeBinary(2)', true], ['z', 'FixedSizeBinary(2)', false]]);
});

test('errors', async () => {
  const bytes = fixture('avro/alltypes_plain.avro'), fails = async (b: Uint8Array, message: string | RegExp): Promise<void> => { await assert.rejects(toArray(readAvro([b])), typeof message === 'string' ? { message, name: 'DataFusionError' } : message); };
  await fails(Buffer.from('Obk\u0001 and more'), 'Arrow error: Avro error: Parser error: Incorrect avro magic');
  await fails(bytes.subarray(0, 40), 'Arrow error: Avro error: EOF: Unexpected EOF while reading Avro header');
  await fails(bytes.subarray(0, -1), 'Arrow error: Avro error: EOF: Unexpected EOF while reading Avro block');
  await fails(Buffer.concat([bytes.subarray(0, -1), Buffer.from([7])]), 'Arrow error: Avro error: Parser error: Avro block sync marker does not match file header');
  await fails(file(record('int'), 0, [], 'lz4'), "Arrow error: Avro error: Parser error: Unrecognized compression codec 'lz4'");
  await fails(file('{"a"', 0, []), /Failed to parse Avro schema JSON/);
  await fails(file(record('foo'), 0, []), 'Arrow error: Parser error: Failed to resolve .foo');
  await fails(file(record(['int', { type: 'int', logicalType: 'date' }]), 0, []), 'Arrow error: Schema error: Avro union contains duplicate branch type: primitive int');
  await fails(file(record({ type: 'bytes', logicalType: 'decimal', precision: 80 }), 0, []), 'Arrow error: Parser error: Decimal precision 80 exceeds maximum supported by Arrow (76)');
  await fails(file(record({ type: 'record', name: 'q', fields: [{ name: 'q', type: ['null', 'q'] }] }), 0, []), 'Arrow error: Parser error: Failed to resolve .q');
  await fails(file(record('int'), 1, [255, 255, 255, 255, 255, 1]), 'Arrow error: Avro error: Parser error: varint overflow');
  await fails(file(record('long'), 1, Array<number>(11).fill(255)), 'Arrow error: Avro error: Parser error: bad varint');
  await fails(file(record('string'), 1, [100, 1]), 'Arrow error: Avro error: EOF: Unexpected EOF reading bytes');
  await fails(file(record('string'), 1, [4, 255, 254]), /Encountered non UTF-8 data/);
  await fails(file(record(['null', 'int', 'string']), 1, [14]), 'Arrow error: Avro error: Parser error: Union branch index 7 out of range (3 branches)');
  await fails(file(record({ type: 'enum', name: 'e', symbols: ['A'] }), 1, [8]), /Invalid dictionary key 4/);
  await fails(file(record('int'), 1, [8, 5]), /1 bytes left over/);
  // Values without any bytes must not let a short file ask for endless work.
  await fails(file(record({ type: 'array', items: { type: 'array', items: 'null' } }), 1, [200, 1, ...Array.from({ length: 100 }, () => [254, 255, 255, 63, 0]).flat(), 0]), /Unexpected EOF reading a block/);
  assert.throws(() => new AvroWriter(new Schema([new Field('m', D.Map(D.Int32, D.Utf8))])), /Avro map requires string keys/);
});

test('damaged files give errors of the engine', async () => {
  const r = random(29), files = fileCases('avro').map((c) => fixture(`avro/${c.file!}`));
  for (const source of files) for (let k = 0; k < 60; k++) {
    const b = Buffer.from(source), from = k % 2 === 0 ? 0 : b.lastIndexOf('avro.');
    for (let j = 0; j < 3; j++) b[from + r(b.length - from)] = [0, 1, 2, 127, 128, 255, r(256)][r(7)]!;
    try { await toArray(readAvro([b])); } catch (e) { assert.ok(e instanceof DataFusionError, String((e as Error).stack)); }
  }
});

test('writes the values that COPY writes', { skip: python === '' }, async () => {
  const types = TYPES.filter((t) => !['Decimal32', 'Decimal64', 'Interval', 'Dictionary', 'Union'].includes(t.kind) && !(t.kind === 'Decimal128' && t.scale < 0) && !(isNested(t) && t.kind === 'List' && t.item.type.kind !== 'Int32') && !(t.kind === 'FixedSizeBinary' && t.size === 0));
  const batch = randomBatch(schemaOf(types), 80, random(31), 4), [theirs] = copies('avro', [{ batch }]), ours = write([batch], batch.schema);
  const header = (b: Buffer): string => b.toString('utf8', b.indexOf('{'), b.indexOf('\u0014avro.codec'));
  assert.equal(header(ours), header(theirs!));
  assert.deepEqual(batchTexts(await toArray(readAvro([ours]))), batchTexts(await toArray(readAvro([theirs!]))));
});
