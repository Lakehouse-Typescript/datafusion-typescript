import { test } from 'node:test';
import { decodeValues } from '../../src/datasource/parquet/values.ts';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D, Field, Schema, typeToString } from '../../src/arrow/datatype.ts';
import { Scalar, Vector, type Raw } from '../../src/arrow/vector.ts';
import { DataFusionError } from '../../src/util/errors.ts';
import { MemorySink, MemorySource, type ByteSource } from '../../src/datasource/source.ts';
import { openParquet, ParquetWriter, parseCompression, parseWriteOptions, writeParquet, type ParquetWriteOptions } from '../../src/datasource/parquet/index.ts';
import { canon, canonBatches, fieldStrings, openBytes, random, randomBatches, readAll, writeBytes } from './parquet-util.ts';

const fixture = (name: string): Uint8Array => new Uint8Array(readFileSync(new URL(`../fixtures/parquet/${name}`, import.meta.url)));
const expected = JSON.parse(Buffer.from(fixture('expected.json')).toString()) as Record<string, Record<string, string[]>>;
const settings = (s: string): ParquetWriteOptions => parseWriteOptions(s.split(';').filter(Boolean).map((x) => x.split('=') as [string, string]));
const batchOf = (columns: Record<string, Vector>, nullable = true): RecordBatch => new RecordBatch(new Schema(Object.entries(columns).map(([k, v]) => new Field(k, v.type, nullable))), Object.values(columns));
const rejects = (p: Promise<unknown>, message: RegExp): Promise<void> => assert.rejects(p, (e: unknown) => { assert.ok(e instanceof DataFusionError, String(e)); assert.match(e.message, message); return true; });

// ---- files written by pyarrow, with the values pyarrow reads from them ----

for (const [name, columns] of Object.entries(expected)) test(`reads ${name}`, async () => {
  const f = await openBytes(fixture(name), { verifyChecksums: true }), got = canonBatches(await readAll(f), f.schema.fields.length);
  assert.deepEqual(f.schema.names(), Object.keys(columns));
  f.schema.fields.forEach((x, i) => {
    const [type, ...rows] = columns[x.name]!;
    if (x.type.kind !== 'Map') assert.equal(typeToString(x.type), type, x.name);
    assert.deepEqual(got[i], rows, x.name);
  });
});

test('retains a leading U+FEFF in Parquet and embedded Arrow field names', async () => {
  const name = '\uFEFFid';
  const batch = batchOf({ [name]: new Vector(D.Int32, 1, Int32Array.of(42)) });
  const data = await writeBytes(batch.schema, [batch]);
  for (const skipArrowSchema of [true, false]) {
    const file = await openBytes(data, { skipArrowSchema });
    assert.deepEqual(file.schema.names(), [name]);
    assert.deepEqual(canonBatches(await readAll(file), 1), [['42']]);
  }
});

test('reader options change types', async () => {
  const types = async (name: string, o: object): Promise<string> => fieldStrings((await openParquet(new MemorySource(fixture(name)), o)).schema).filter((s) => /^(str|lstr|bin|dict|ts_ns): /.test(s)).join('; ');
  assert.equal(await types('types.parquet', {}), 'str: Utf8View; lstr: Utf8View; bin: BinaryView; ts_ns: Timestamp(ns); dict: Dictionary(Int32, Utf8)');
  assert.equal(await types('types.parquet', { forceViewTypes: false }), 'str: Utf8; lstr: LargeUtf8; bin: Binary; ts_ns: Timestamp(ns); dict: Dictionary(Int32, Utf8)');
  assert.equal(await types('types.parquet', { binaryAsString: true, skipArrowSchema: true }), 'str: Utf8View; lstr: Utf8View; bin: Utf8View; ts_ns: Timestamp(ns); dict: Utf8View');
  assert.equal(await types('int96.parquet', { coerceInt96: 'us' }), 'ts_ns: Timestamp(µs)');
  assert.equal(await types('int96.parquet', { coerceInt96: 'ms', coerceInt96Tz: 'UTC' }), 'ts_ns: Timestamp(ms, "UTC")');
  const f = await openParquet(new MemorySource(fixture('int96.parquet')), { coerceInt96: 'us' });
  assert.deepEqual(canonBatches(await readAll(f), 1)[0], ['0', '-1', 'null', '1700000000000000', '0', '0']);
});

test('INT96 coercion agrees across day splits and preserves distant microseconds', async () => {
  const file = await openBytes(fixture('int96.parquet'));
  const leaf = file.metadata.leaves[0]!;
  const day = 86_400_000_000_000n;
  const read = (ticks: bigint[], normalized: boolean, unit: 'Second' | 'Millisecond' | 'Microsecond') => {
    const bytes = Buffer.alloc(12 * ticks.length);
    ticks.forEach((value, i) => {
      const remainder = normalized ? (value % day + day) % day : value % day;
      bytes.writeBigInt64LE(remainder, 12 * i);
      bytes.writeInt32LE(Number((value - remainder) / day) + 2440588, 12 * i + 8);
    });
    const data = decodeValues(leaf, D.Timestamp(unit), 'PLAIN', bytes, 0, ticks.length, ticks.length, false);
    return Array.from(data as ArrayLike<bigint | number>, BigInt);
  };
  const small = [-day - 1n, -1001n, -1000n, -1n, 0n, 1001n];
  for (const normalized of [true, false]) {
    for (const [unit, scale] of [['Second', 1000000000n], ['Millisecond', 1000000n], ['Microsecond', 1000n]] as const) {
      for (const ticks of [small, [...small, -30610224000000001000n, 32503680000000001000n]]) {
        const expected = ticks.map(n => n / scale - (n % scale < 0n ? 1n : 0n));
        assert.deepEqual(read(ticks, normalized, unit), expected);
      }
    }
  }
});

// ---- round trips ----

const VARIANTS = [
  '', 'compression=uncompressed;dictionary_enabled=false', 'writer_version=2.0;compression=snappy;data_page_row_count_limit=30;write_batch_size=7;dictionary_page_size_limit=60;max_row_group_size=170',
  'writer_version=2.0;compression=lz4_raw;dictionary_enabled=false', 'compression=lz4;data_pagesize_limit=300;write_batch_size=20', 'compression=gzip(1);max_row_group_bytes=5000', 'compression=brotli(2);statistics_enabled=none;skip_arrow_metadata=false',
];
for (const [k, v] of VARIANTS.entries()) test(`random nested columns round trip with ${v === '' ? 'defaults' : v}`, async () => {
  for (let i = 0; i < 25; i++) {
    const r = random(1000 * k + i), { schema, batches } = randomBatches(r, [r(3) * r(200), r(300), 1], 1 + r(4), r(4)), f = await openBytes(await writeBytes(schema, batches, settings(v)));
    assert.deepEqual(fieldStrings(f.schema), fieldStrings(schema));
    assert.equal(f.numRows, batches.reduce((n, b) => n + b.numRows, 0));
    assert.deepEqual(canonBatches(await readAll(f), schema.fields.length), canonBatches(batches, schema.fields.length), `seed ${1000 * k + i}: ${fieldStrings(schema).join('; ')}`);
  }
});

test('a validity mask without nulls is the same as none', async () => {
  for (const valid of [null, new Uint8Array(2).fill(1)]) {
    const item = Vector.from(D.Int32, [1, 2, 3, 4]), s = Vector.struct(D.Struct([new Field('x', D.Int32, true)]), [new Vector(D.Int32, 2, Int32Array.of(5, 6), valid)], 2, valid);
    const b = batchOf({ list: Vector.list(D.List(D.Int32), Int32Array.of(0, 2, 4), item, valid), fixed: Vector.list(D.FixedSizeList(D.Int32, 2), Int32Array.of(0, 2, 4), item, valid), s, flat: new Vector(D.Int32, 2, Int32Array.of(7, 8), valid) });
    assert.deepEqual(canonBatches(await readAll(await openBytes(await writeBytes(b.schema, [b]))), 4), [['[1,2]', '[3,4]'], ['[1,2]', '[3,4]'], ['{5}', '{6}'], ['7', '8']]);
  }
});

test('value encodings round trip', async () => {
  const n = 3000, r = random(5), noise = (): bigint => BigInt.asIntN(64, (BigInt(r(2 ** 31)) << 33n) ^ BigInt(r(2 ** 31)));
  const i32 = new Vector(D.Int32, n, Int32Array.from({ length: n }, (_, i) => (i % 700 < 300 ? r(2 ** 31) * 2 : i * 3))), i64 = Vector.from(D.Int64, Array.from({ length: n }, (_, i): Raw => i * 1000 + r(50)));
  const big = Vector.from(D.Int64, Array.from({ length: n }, (_, i) => (i === 0 ? -(2n ** 63n) : i === 1 ? 2n ** 63n - 1n : noise()))), u64 = Vector.from(D.UInt64, Array.from({ length: n }, () => BigInt.asUintN(64, noise())));
  const f64 = new Vector(D.Float64, n, Float64Array.from({ length: n }, (_, i) => [NaN, -0, 1e300, Math.PI, r(1e6) / 100, r(1e6) / 100, r(100)][i % 7]!)), f32 = new Vector(D.Float32, n, Float32Array.from({ length: n }, () => r(1000) / 10));
  const str = Vector.from(D.Utf8, Array.from({ length: n }, (_, i) => `prefix ${'€'.repeat(r(3))}${i >> 2}`)), bin = Vector.from(D.Binary, Array.from({ length: n }, () => Uint8Array.from({ length: r(9) }, () => r(4)))), fsb = Vector.from(D.FixedSizeBinary(5), Array.from({ length: n }, () => Uint8Array.from({ length: 5 }, () => r(3))));
  const bool = Vector.from(D.Boolean, Array.from({ length: n }, (_, i) => i % 100 < 50 || r(2) === 1));
  const cases: [string, Record<string, Vector>][] = [
    ['PLAIN', { i32, i64, big, u64, f64, f32, str, bin, fsb, bool }], ['DELTA_BINARY_PACKED', { i32, i64, big, u64 }], ['BYTE_STREAM_SPLIT', { i32, i64, big, f64, f32, fsb }], ['ALP', { f64, f32 }], ['DELTA_LENGTH_BYTE_ARRAY', { str, bin }],
    ['DELTA_BYTE_ARRAY', { str, bin, fsb }], ['RLE', { bool }],
  ];
  for (const [encoding, columns] of cases) {
    const b = batchOf(columns, false), f = await openBytes(await writeBytes(b.schema, [b], { ...settings(`encoding=${encoding.toLowerCase()};dictionary_enabled=false;data_page_row_count_limit=1100;write_batch_size=100`) }));
    assert.ok(f.metadata.rowGroups[0]!.columns.every((c) => c.encodings.includes(encoding as 'PLAIN')), encoding);
    assert.deepEqual(canonBatches(await readAll(f), b.columns.length), b.columns.map(canon), encoding);
  }
  await rejects(writeBytes(batchOf({ str }).schema, [batchOf({ str })], settings('encoding=delta_binary_packed')), /Encoding DELTA_BINARY_PACKED is not supported for type BYTE_ARRAY/);
});

// ---- what a read gives ----

const table = (n: number): RecordBatch => batchOf({
  id: new Vector(D.Int64, n, Float64Array.from({ length: n }, (_, i) => i)), tag: Vector.from(D.Utf8, Array.from({ length: n }, (_, i) => (i % 5 === 4 ? null : `t${i % 3}`))),
  list: Vector.from(D.List(D.Int32), Array.from({ length: n }, (_, i) => (i % 4 === 0 ? null : Vector.from(D.Int32, Array.from({ length: i % 3 }, (_, k) => i + k))))),
  s: Vector.struct(D.Struct([new Field('x', D.Int32, true), new Field('y', D.Utf8, true)]), [Vector.from(D.Int32, Array.from({ length: n }, (_, i) => i * 2)), Vector.from(D.Utf8, Array.from({ length: n }, (_, i) => String(i)))], n),
});

test('strings with few distinct values stay dictionary-encoded, integers are plain numbers', async () => {
  const [b] = await readAll(await openBytes(await writeBytes(table(1000).schema, [table(1000)])));
  assert.equal(b!.columns[1]!.type.kind, 'Utf8');
  assert.equal(b!.columns[1]!.dict!.length, 3);
  assert.ok(b!.columns[0]!.data instanceof Float64Array);
});

test('reads parts of a file', async () => {
  const t = table(1000), bytes = await writeBytes(t.schema, [t], settings('max_row_group_size=400;data_page_row_count_limit=50;write_batch_size=10')), all = t.columns.map(canon);
  let read = 0;
  const source: ByteSource = { size: bytes.length, read: async (at, n) => { read += n; return bytes.subarray(at, at + n); } }, f = await openParquet(source, { forceViewTypes: false, metadataSizeHint: 64 });
  assert.deepEqual(f.rowGroups.map((g) => g.numRows), [400, 400, 200]);
  const rows = async (o: Parameters<typeof f.read>[0]): Promise<string[][]> => { const bs = await readAll(f, o); return canonBatches(bs, bs[0]?.columns.length ?? 0); };
  assert.deepEqual(await rows({ columns: [2, 0], batchSize: 77 }), [all[2], all[0]]);
  assert.deepEqual(await rows({ columns: [1], rowGroups: [2, 0] }), [[...all[1]!.slice(800), ...all[1]!.slice(0, 400)]]);
  assert.deepEqual(await rows({ limit: 450, columns: [0] }), [all[0]!.slice(0, 450)]);
  assert.deepEqual(await rows({ columns: [], rowGroups: [0] }), []);
  assert.deepEqual((await readAll(f, { columns: [], batchSize: 300 })).map((b) => b.numRows), [300, 100, 300, 100, 200]);
  const ranges = [[3, 5], [5, 6], [120, 260], [399, 400]] as const, pick = (c: string[], g: number): string[] => ranges.flatMap(([a, b]) => c.slice(g * 400 + a, g * 400 + b));
  assert.deepEqual(await rows({ rowGroups: [0, 1], rowRanges: (g) => (g === 0 ? ranges : null), batchSize: 33 }), all.map((c) => [...pick(c, 0), ...c.slice(400, 800)]));
  assert.deepEqual(await rows({ rowGroups: [1], rowRanges: () => [] }), []);
  const leaf = f.metadata.leaves.find((l) => l.path.join('.') === 's.y')!.index;
  assert.equal(fieldStrings(f.projectedSchema({ leaves: [leaf] })).join(), 's: Struct("y": Utf8)');
  assert.deepEqual((await rows({ leaves: [leaf], limit: 2 }))[0], ['{"0"}', '{"1"}']);
  await rejects(readAll(f, { columns: [9] }), /Column 9 does not exist/);
  await rejects(readAll(f, { rowRanges: () => [[5, 9], [2, 3]] }), /must be in order/);
});

test('fetches only the pages of the wanted rows', async () => {
  const t = table(1000), bytes = await writeBytes(t.schema, [t], settings('max_row_group_size=400;data_page_row_count_limit=50;write_batch_size=10;dictionary_enabled=false'));
  let read = 0;
  const f = await openParquet({ size: bytes.length, read: async (at, n) => { read += n; return bytes.subarray(at, at + n); } });
  // The first read also loads the page index.
  await readAll(f, { rowRanges: () => [[0, 1]], columns: [0] });
  read = 0;
  assert.deepEqual(canonBatches(await readAll(f, { rowGroups: [1], rowRanges: () => [[100, 110]], columns: [0] }), 1)[0], canon(t.columns[0]!).slice(500, 510));
  assert.ok(read > 0 && read < f.rowGroups[1]!.compressedSize([0]) / 6, `${read} bytes`);
});

// ---- statistics, page index and bloom filters ----

test('statistics', async () => {
  const text = 'ä'.repeat(40), n = 4;
  const b = batchOf({
    i: Vector.from(D.Int32, [3, null, -7, 5]), u: Vector.from(D.UInt64, [2n ** 64n - 1n, 1, null, 3]), f: Vector.from(D.Float64, [NaN, 0, -0, null]), nan: Vector.from(D.Float64, [NaN, NaN, null, NaN]), s: Vector.from(D.Utf8, ['b', text, null, 'a']), none: Vector.nulls(D.Int32, n),
    dec: Vector.from(D.Decimal128(30, 2), [-5, 10n ** 25n, null, 0]), bin: Vector.from(D.Binary, [new Uint8Array(70).fill(255), new Uint8Array(1), null, new Uint8Array(70).fill(1)]), bool: Vector.from(D.Boolean, [true, true, null, true]), when: Vector.from(D.Timestamp('Second', null), [5, 6, null, 7]),
  });
  const f = await openBytes(await writeBytes(b.schema, [b])), stat = (name: string) => f.rowGroups[0]!.statistics(f.leafOf(b.schema.indexOf(name)))!;
  const show = (x: Scalar | null): string => (x === null ? 'none' : `${typeToString(x.type)} ${canon(x.toVector(1))[0]!}`);
  const line = (name: string): string => { const s = stat(name); return `${show(s.min)} .. ${show(s.max)}, ${s.nullCount} nulls${s.minExact && s.maxExact ? '' : `, exact ${s.minExact}/${s.maxExact}`}${s.nanCount === null ? '' : `, ${s.nanCount} NaN`}`; };
  assert.equal(line('i'), 'Int32 -7 .. Int32 5, 1 nulls');
  assert.equal(line('u'), 'UInt64 1 .. UInt64 18446744073709551615, 1 nulls');
  assert.equal(line('f'), 'Float64 8000000000000000 .. Float64 0000000000000000, 1 nulls, 1 NaN');
  assert.equal(stat('nan').nanCount, 3);
  // The largest value is cut to 64 bytes and its last character raised.
  assert.equal(line('s'), `Utf8 "a" .. Utf8 "${'ä'.repeat(31)}å", 1 nulls, exact true/false`);
  assert.equal(line('none'), 'none .. none, 4 nulls, exact false/false');
  assert.equal(line('dec'), 'Decimal128(30, 2) -5 .. Decimal128(30, 2) 10000000000000000000000000, 1 nulls');
  // No larger value of 64 bytes exists, so all 70 stay.
  assert.equal(line('bin'), `Binary x00 .. Binary x${'ff'.repeat(70)}, 1 nulls`);
  assert.equal(line('bool'), 'Boolean true .. Boolean true, 1 nulls');
  assert.equal(line('when'), 'Timestamp(s) 5 .. Timestamp(s) 7, 1 nulls');
  const off = await openBytes(await writeBytes(b.schema, [b], { statisticsEnabled: 'none' }));
  assert.equal(off.rowGroups[0]!.statistics(0)?.min ?? null, null);
  assert.equal(await off.pageStatistics(0, 0), null);
});

test('does not trust statistics of old writers that compared bytes as signed numbers', async () => {
  // Written by parquet-mr 1.8.2 (from apache/parquet-testing). It claims a minimum of 2.00 although 1.00 is in it.
  const f = await openBytes(fixture('decimal_old_stats.parquet')), s = f.rowGroups[0]!.statistics(0)!;
  assert.equal(canonBatches(await readAll(f), 1)[0]![0], '100');
  assert.deepEqual([s.min, s.max, s.nullCount], [null, null, 0]);
});

test('page statistics', async () => {
  const n = 100, b = batchOf({ i: new Vector(D.Int64, n, Float64Array.from({ length: n }, (_, i) => i)), s: Vector.from(D.Utf8, Array.from({ length: n }, (_, i) => (i < 40 ? null : `k${100 - i}`))) });
  const f = await openBytes(await writeBytes(b.schema, [b], settings('data_page_row_count_limit=20;write_batch_size=10'))), i = (await f.pageStatistics(0, 0))!, s = (await f.pageStatistics(0, 1))!;
  assert.deepEqual([...i.firstRows], [0, 20, 40, 60, 80, 100]);
  assert.deepEqual([canon(i.min), canon(i.max)], [['0', '20', '40', '60', '80'], ['19', '39', '59', '79', '99']]);
  assert.deepEqual(canon(s.min), ['null', 'null', '"k41"', '"k21"', '"k1"']);
  assert.deepEqual(Array.from(s.nullCounts!), [20, 20, 0, 0, 0]);
});

test('bloom filters', async () => {
  const n = 2000, b = batchOf({ i: new Vector(D.Int64, n, Float64Array.from({ length: n }, (_, i) => i * 7)), s: Vector.from(D.Utf8, Array.from({ length: n }, (_, i) => `v${i % 50}`)), f: new Vector(D.Float64, n, Float64Array.from({ length: n }, (_, i) => i / 2)), d: Vector.from(D.Decimal128(25, 1), Array.from({ length: n }, (_, i) => i)) });
  for (const o of ['bloom_filter_on_write=true;bloom_filter_ndv=2000;bloom_filter_fpp=0.01', 'bloom_filter_ndv::i=2000;bloom_filter_enabled::s=true;bloom_filter_enabled::f=true;bloom_filter_enabled::d=true;dictionary_enabled=false']) {
    const f = await openBytes(await writeBytes(b.schema, [b], settings(o)));
    for (let c = 0; c < 4; c++) {
      assert.ok(f.hasBloomFilter(0, c));
      for (let i = 0; i < n; i += 37) assert.ok(await f.mightContain(0, c, b.columns[c]!.get(i)));
      let wrong = 0;
      for (let i = 0; i < 200; i++) if (await f.mightContain(0, c, c === 1 ? `w${i}` : 1000001 + i * 3)) wrong++;
      assert.ok(wrong < 30, `${wrong} of 200`);
    }
  }
  const plain = await openBytes(await writeBytes(b.schema, [b]));
  assert.ok(!plain.hasBloomFilter(0, 0) && (await plain.mightContain(0, 0, -1)));
});

// ---- the writer ----

test('writes in pieces and keeps metadata', async () => {
  const sink = new MemorySink(), t = table(10), schema = new Schema(t.schema.fields.map((f) => (f.name === 'id' ? new Field('id', D.Int64, true, { note: 'x', 'PARQUET:field_id': '7' }) : f)), { owner: 'me' }), w = new ParquetWriter(sink, schema, { keyValueMetadata: [['k', 'v'], ['none', null]], createdBy: 'test' });
  await w.write(t.withSchema(schema));
  await w.flush();
  assert.ok(w.bytesWritten > 0);
  await w.write(t.withSchema(schema));
  assert.equal(w.numRows, 20);
  const meta = await w.close();
  assert.equal(await w.close(), meta);
  await rejects(w.write(t), /closed/);
  const f = await openBytes(sink.bytes());
  assert.equal(f.metadata.createdBy, 'test');
  assert.deepEqual(f.metadata.keyValue.slice(0, 2), [['k', 'v'], ['none', null]]);
  assert.deepEqual(f.schema.metadata, { owner: 'me', k: 'v' });
  assert.deepEqual(f.schema.fields[0]!.metadata, { note: 'x', 'PARQUET:field_id': '7' });
  assert.equal(f.metadata.leaves[0]!.node.fieldId, 7);
  assert.deepEqual(f.rowGroups.map((g) => g.numRows), [10, 10]);
  assert.deepEqual(f.metadata, JSON.parse(JSON.stringify(f.metadata)) && f.metadata);
});

test('writes tables without rows or columns', async () => {
  const schema = new Schema([new Field('a', D.Int32, true)]), f = await openBytes(await writeBytes(schema, []));
  assert.deepEqual([f.numRows, f.rowGroups.length, fieldStrings(f.schema)], [0, 0, ['a: Int32']]);
  assert.deepEqual(await readAll(f), []);
  const none = new Schema([]), g = await openBytes(await writeBytes(none, [new RecordBatch(none, [], 3)]));
  assert.deepEqual((await readAll(g)).map((b) => b.numRows), [3]);
});

test('falls back from a dictionary that grows too large', async () => {
  const n = 5000, b = batchOf({ s: Vector.from(D.Utf8, Array.from({ length: n }, (_, i) => `value ${i}`)) }), f = await openBytes(await writeBytes(b.schema, [b], settings('dictionary_page_size_limit=10000')));
  assert.deepEqual(f.metadata.rowGroups[0]!.columns[0]!.encodings, ['PLAIN', 'RLE', 'RLE_DICTIONARY']);
  assert.deepEqual(canonBatches(await readAll(f), 1)[0], canon(b.columns[0]!));
});

test('rejects what Parquet cannot store', async () => {
  const b = batchOf({ a: Vector.from(D.Int32, [1, null]) }, false);
  await rejects(writeBytes(b.schema, [b]), /Column 'a' is declared as non-nullable but contains null values/);
  await rejects(writeBytes(new Schema([new Field('s', D.Struct([]), true)]), []), /empty struct/);
  const i = batchOf({ i: Vector.nulls(D.Interval('MonthDayNano'), 1) });
  await rejects(writeBytes(i.schema, [i]), /MonthDayNano/);
});

test('write settings', () => {
  assert.deepEqual(parseCompression("'ZSTD(5)'"), { codec: 'ZSTD', level: 5 });
  assert.deepEqual(parseCompression('snappy'), { codec: 'SNAPPY', level: 0 });
  const o = parseWriteOptions([['compression', 'gzip(2)'], ['compression::a.b', 'lz4_raw'], ['metadata::x', 'y'], ['pushdown_filters', 'true'], ['max_row_group_size', '10']]);
  assert.deepEqual(o, { compression: { codec: 'GZIP', level: 2 }, maxRowGroupSize: 10, columns: { 'a.b': { compression: { codec: 'LZ4_RAW', level: 0 } } }, keyValueMetadata: [['x', 'y']] });
  const fails = (k: string, v: string, m: string): void => { assert.throws(() => parseWriteOptions([[k, v]]), (e: unknown) => { assert.ok(e instanceof DataFusionError); assert.equal(e.detail, m); return true; }); };
  fails('compression', 'zstd', 'zstd compression requires specifying a level such as zstd(4)');
  fails('compression', 'zstd(99)', 'Invalid compression level 99 for zstd. Expected a level between 0 and 22');
  fails('compression', 'snappy(1)', 'Compression snappy does not support specifying a level');
  fails('compression', 'zip', 'Unknown or unsupported parquet compression: zip. Valid values are: uncompressed, snappy, gzip(level), brotli(level), lz4, zstd(level), and lz4_raw.');
  fails('writer_version', '3.0', 'Invalid parquet writer version: 3.0. Expected one of: 1.0, 2.0');
  fails('statistics_enabled', 'x', 'Invalid parquet statistics setting: x. Expected one of: none, chunk, page');
  fails('nope', '1', 'Config value "nope" not found on ParquetOptions');
  fails('nope::a', '1', 'Config value "nope" not found on ParquetColumnOptions');
  fails('metadata::', '1', 'Invalid metadata key provided, missing key in metadata::<key>');
});

// ---- broken files ----

test('broken files give DataFusion errors', async () => {
  await rejects(openBytes(new Uint8Array(0)), /Corrupt footer|smaller/);
  await rejects(openBytes(new Uint8Array(20)), /Corrupt footer/);
  const good = fixture('types.parquet');
  await rejects(openBytes(good.subarray(0, 5000)), /Corrupt footer/);
  const crc = fixture('encodings.parquet').slice();
  // Checksums cover the bodies of pages, not their headers. This is the end of the first one.
  const chunk = (await openBytes(crc)).metadata.rowGroups[0]!.columns[0]!;
  crc[chunk.dataPageOffset + chunk.compressedSize - 1]! ^= 1;
  await rejects(openBytes(crc, { verifyChecksums: true }).then((f) => readAll(f)), /CRC/);
  const r = random(99), inputs = ['types.parquet', 'encodings.parquet', 'nested.parquet', 'int96.parquet'].map(fixture);
  for (const v of VARIANTS.slice(0, 5)) { const { schema, batches } = randomBatches(r, [60, 20], 4, 2); inputs.push(await writeBytes(schema, batches, { ...settings(v), bloomFilterEnabled: true, bloomFilterNdv: 50 })); }
  let failed = 0;
  for (let i = 0; i < 3000; i++) {
    const src = inputs[r(inputs.length)]!, b = src.slice(), n = b.length, footer = new DataView(b.buffer).getUint32(n - 8, true), [lo, hi] = r(2) === 0 ? [n - 8 - footer, n - 8] : [4, n - 8 - footer];
    for (let k = 1 + r(4); k > 0; k--) { const p = lo + r(hi - lo); b[p] = [r(256), 0, 255, b[p]! ^ (1 << r(8))][r(4)]!; }
    try {
      const f = await openBytes(b);
      for (const x of await readAll(f)) for (const c of x.columns) assert.equal(c.length, x.numRows);
      for (const g of f.rowGroups) for (let l = 0; l < f.metadata.leaves.length; l++) { g.statistics(l); await f.pageStatistics(g.index, l); await f.mightContain(g.index, l, 1); }
    } catch (e) { failed++; assert.ok(e instanceof DataFusionError, `${i}: ${(e as Error).stack}`); }
  }
  assert.ok(failed > 1000);
});
