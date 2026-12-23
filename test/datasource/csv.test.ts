import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType as D, Field, Schema, isNested, typeToString } from '../../src/arrow/datatype.ts';
import { Vector } from '../../src/arrow/vector.ts';
import { RecordBatch, formatBatches } from '../../src/arrow/batch.ts';
import { CsvWriter, inferCsvSchema, readCsv, type CsvInferOptions, type CsvWriteOptions } from '../../src/datasource/csv.ts';
import { DataFusionError } from '../../src/util/errors.ts';
import { IntervalValue } from '../../src/util/time.ts';
import { python } from '../support/oracle.ts';
import { TYPES, batchTexts, caseBytes, caseSchema, copies, fileCases, fixture, plainError, table, random, randomBatch, randomCases, schemaOf, split, toArray, type FileCase } from './helpers.ts';

const optionsOf = (o: Readonly<Record<string, string>> = {}): CsvInferOptions => ({
  hasHeader: o['has_header'] !== 'false', truncatedRows: o['truncated_rows'] === 'true',
  delimiter: o['delimiter'], quote: o['quote'], escape: o['escape'], terminator: o['terminator'], comment: o['comment'], nullRegex: o['null_regex'],
});
const limit = (c: FileCase): number => Number(c.options?.['schema_infer_max_rec'] ?? 1000);

async function check(cases: readonly FileCase[]): Promise<void> {
  for (const c of cases) {
    const bytes = caseBytes('csv', c), options = optionsOf(c.options), name = JSON.stringify([c.file ?? c.data, c.options]);
    if (c.inferError !== undefined) {
      // Duplicate names are an error of the table, not of the file.
      if (!c.inferError.includes('duplicate unqualified')) await assert.rejects(inferCsvSchema([bytes], options, limit(c)), { message: plainError(c.inferError) }, name);
      continue;
    }
    const expected = caseSchema(c);
    if (c.columns === undefined) {
      const { schema } = await inferCsvSchema(split(bytes, 7), options, limit(c));
      assert.deepEqual(schema.fields.map((f) => [f.name, typeToString(f.type), f.nullable]), expected.fields.map((f) => [f.name, typeToString(f.type), f.nullable]), name);
    }
    for (const size of [1, 13, 1 << 20]) {
      const read = toArray(readCsv(split(bytes, size), expected, options));
      if (c.error !== undefined) await assert.rejects(read, { message: c.error }, name);
      else assert.equal(table(await read, expected), c.table!.trimEnd(), name);
    }
  }
}
test('files read like DataFusion reads them', () => check(fileCases('csv')));
test('random files read like DataFusion reads them', { skip: python === '' }, () => check(randomCases('csv', 1, 400)));

test('projection and batch size', async () => {
  const bytes = fixture('csv/aggregate_test_100_with_dates.csv'), { schema, rows } = await inferCsvSchema([bytes], {}, 1000), all = await toArray(readCsv([bytes], schema));
  assert.deepEqual([rows, all.length, all[0]!.numRows], [100, 1, 100]);
  for (const projection of [[], [2], [12, 0, 5, 0], schema.fields.map((_, i) => i).reverse()]) for (const batchSize of [1, 33, 100]) {
    const some = await toArray(readCsv(split(bytes, 501), schema, { projection, batchSize }));
    assert.deepEqual(some.map((b) => b.numRows), Array.from({ length: Math.ceil(100 / batchSize) }, (_, i) => Math.min(batchSize, 100 - i * batchSize)));
    if (projection.length > 0) assert.equal(formatBatches(some, schema.project(projection)), formatBatches([new RecordBatch(schema.project(projection), projection.map((i) => all[0]!.columns[i]!), 100)], schema.project(projection)));
  }
});

test('columns with few distinct values share a dictionary', async () => {
  const text = `a,b\n${Array.from({ length: 20000 }, (_, i) => `v${i % 5},id ${i}`).join('\n')}`, schema = new Schema([new Field('a', D.Utf8), new Field('b', D.Utf8)]);
  const batches = await toArray(readCsv(split(Buffer.from(text), 4099), schema));
  assert.deepEqual(batches.map((b) => b.numRows), [8192, 8192, 3616]);
  assert.equal(batches[2]!.columns[0]!.dict!.length, 5);
  assert.equal(batches[0]!.columns[0]!.dict, batches[2]!.columns[0]!.dict);
  assert.equal(batches[1]!.columns[1]!.codes, null);
  assert.equal(batches[1]!.columns[1]!.get(0), 'id 8192');
});

const write = (schema: Schema, rows: readonly Vector[], options?: CsvWriteOptions): string => {
  const w = new CsvWriter(schema, options), n = rows[0]?.length ?? 0;
  return Buffer.concat([w.encode(new RecordBatch(schema, rows, n)), w.finish()]).toString();
};

// The expected texts are what `COPY ... STORED AS CSV` of DataFusion writes.
test('writer', () => {
  const t = 1577934245123, schema = new Schema([
    new Field('s', D.Utf8), new Field('f', D.Float64), new Field('d', D.Date32), new Field('ts', D.Timestamp('Millisecond', null)), new Field('tz', D.Timestamp('Millisecond', '+02:00')),
    new Field('t', D.Time32('Second')), new Field('x', D.Decimal128(10, 2)), new Field('b', D.Boolean), new Field('bin', D.Binary), new Field('dur', D.Duration('Millisecond')), new Field('iv', D.Interval('MonthDayNano')),
  ]);
  const values = [['a,b', 1.5, 18263, t, t, 3661, 12345, true, Uint8Array.of(1, 255), 61500, new IntervalValue(14, 3, 5_000_000_000n)], ['say "hi"', 1e20, -1, 0, 0, 0, -5, false, new Uint8Array(0), -500, new IntervalValue(0, 0, 0n)], [null, null, null, null, null, null, null, null, null, null, null], ['', NaN, 0, 0, 0, 0, 0, true, null, 0, null]] as const;
  const rows = schema.fields.map((f, i) => Vector.from(f.type, values.map((v) => v[i]!)));
  assert.equal(write(schema, rows), `s,f,d,ts,tz,t,x,b,bin,dur,iv
"a,b",1.5,2020-01-02,2020-01-02T03:04:05.123,2020-01-02T05:04:05.123+02:00,01:01:01,123.45,true,01ff,PT61.5S,14 mons 3 days 5.000000000 secs
"say ""hi""",1e20,1969-12-31,1970-01-01T00:00:00,1970-01-01T02:00:00+02:00,00:00:00,-0.05,false,,-PT0.5S,0 secs
,,,,,,,,,,
,NaN,1970-01-01,1970-01-01T00:00:00,1970-01-01T02:00:00+02:00,00:00:00,0.00,true,,P0D,
`);
  const three = schema.project([0, 2, 3]), some = [rows[0]!, rows[2]!, rows[3]!], formats = { dateFormat: '%d/%m/%Y', timestampFormat: '%H-%M', delimiter: ';' };
  assert.equal(write(three, some, { ...formats, nullValue: 'NULL' }), 's;d;ts\na,b;02/01/2020;03-04\n"say ""hi""";31/12/1969;00-00\nNULL;NULL;NULL\n;01/01/1970;00-00\n');
  assert.equal(write(three, some, { ...formats, hasHeader: false }), 'a,b;02/01/2020;03-04\n"say ""hi""";31/12/1969;00-00\n;;\n;01/01/1970;00-00\n');
  assert.equal(write(three, some, { doubleQuote: false, escape: '\\', quote: "'" }), "s,d,ts\n'a,b',2020-01-02,2020-01-02T03:04:05.123\nsay \"hi\",1969-12-31,1970-01-01T00:00:00\n,,\n,1970-01-01,1970-01-01T00:00:00\n");
  assert.equal(write(three, some, { quoteStyle: 'Always' }), '"s","d","ts"\n"a,b","2020-01-02","2020-01-02T03:04:05.123"\n"say ""hi""","1969-12-31","1970-01-01T00:00:00"\n"","",""\n"","1970-01-01","1970-01-01T00:00:00"\n');
  assert.equal(Buffer.from(new CsvWriter(three).finish()).toString(), 's,d,ts\n');
  assert.equal(new CsvWriter(three, { hasHeader: false }).finish().length, 0);
  assert.throws(() => write(new Schema([new Field('l', D.List(D.Int32))]), [Vector.from(D.List(D.Int32), [[1]])]), /Csv error: Nested type List\(Int32\) is not supported in CSV/);
});

test('what is written can be read back', async () => {
  const types = TYPES.filter((t) => ['Boolean', 'Int8', 'Int16', 'Int32', 'Int64', 'UInt8', 'UInt16', 'UInt32', 'UInt64', 'Float32', 'Float64', 'Date32', 'Time32', 'Time64', 'Timestamp', 'Decimal128', 'Decimal256'].includes(t.kind) && !(t.kind === 'Decimal128' && t.scale < 0));
  const schema = schemaOf(types), r = random(3), batches = [randomBatch(schema, 200, r), randomBatch(schema, 0, r), randomBatch(schema, 50, r)];
  for (const options of [{}, { delimiter: '|', quote: "'" }]) {
    const w = new CsvWriter(schema, options), bytes = Buffer.concat([...batches.map((b) => w.encode(b)), w.finish()]);
    const back = await toArray(readCsv(split(bytes, 997), schema, options));
    assert.deepEqual(batchTexts(back)[0], batchTexts(batches)[0]!.map((c, i) => [...c, ...batchTexts(batches)[2]![i]!]));
  }
});

test('writes what COPY writes', { skip: python === '' }, () => {
  const plain = TYPES.filter((t) => !isNested(t) && t.kind !== 'Dictionary' && t.kind !== 'RunEndEncoded'), r = random(17), batch = randomBatch(schemaOf(plain), 60, r);
  const text = randomBatch(schemaOf([D.Utf8, D.Int32, D.Utf8View]), 200, r);
  const formats = { dateFormat: '%d/%m/%Y', datetimeFormat: '%Y%m%d %H%M%S', timestampFormat: '%Y %j %H:%M:%S%.3f', timestampTzFormat: '%Y-%m-%d %z', timeFormat: '%H-%M' };
  const jobs: { batch: RecordBatch; ours: CsvWriteOptions; options: Record<string, string> }[] = [
    { batch, ours: {}, options: {} },
    { batch, ours: { ...formats, nullValue: 'NULL' }, options: { null_value: 'NULL', date_format: formats.dateFormat, datetime_format: formats.datetimeFormat, timestamp_format: formats.timestampFormat, timestamp_tz_format: formats.timestampTzFormat, time_format: formats.timeFormat } },
    { batch: text, ours: { delimiter: ';', quote: "'", doubleQuote: false, escape: '\\', hasHeader: false }, options: { delimiter: ';', quote: "'", double_quote: 'false', escape: '\\', has_header: 'false' } },
    { batch: text, ours: { ignoreLeadingWhitespace: true, ignoreTrailingWhitespace: true, nullValue: ' x ' }, options: { ignore_leading_whitespace: 'true', ignore_trailing_whitespace: 'true', null_value: ' x ' } },
    ...(['Always', 'NonNumeric', 'Never'] as const).map((quoteStyle) => ({ batch: text, ours: { quoteStyle }, options: { quote_style: quoteStyle } })),
  ];
  for (const [i, theirs] of copies('csv', jobs).entries()) assert.deepEqual(write(jobs[i]!.batch.schema, jobs[i]!.batch.columns, jobs[i]!.ours).split('\n'), theirs.toString().split('\n'), JSON.stringify(jobs[i]!.options));
});

test('damaged files give errors of the engine', async () => {
  const source = fixture('csv/aggregate_test_100_with_dates.csv'), { schema } = await inferCsvSchema([source], {}, 1000), r = random(11);
  for (let k = 0; k < 300; k++) {
    const b = Buffer.from(source.subarray(0, 1 + r(source.length)));
    for (let j = 0; j < 4; j++) b[r(b.length)] = [34, 44, 10, 13, 0, 255, r(256)][r(7)]!;
    try { await toArray(readCsv(split(b, 1 + r(5000)), schema)); await inferCsvSchema([b], {}, 1000); } catch (e) { assert.ok(e instanceof DataFusionError, String((e as Error).stack)); }
  }
});
