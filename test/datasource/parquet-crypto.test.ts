import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D, Field, Schema } from '../../src/arrow/datatype.ts';
import { Vector } from '../../src/arrow/vector.ts';
import { DataFusionError } from '../../src/util/errors.ts';
import type { EncryptionKey, FileDecryption, FileEncryption, ParquetFile, ParquetWriteOptions } from '../../src/datasource/parquet/index.ts';
import { canon, canonBatches, openBytes, random, randomBatches, readAll, writeBytes } from './parquet-util.ts';

const key = (s: string): Uint8Array => Buffer.from(s, 'latin1');
const fixture = (name: string): Uint8Array => new Uint8Array(readFileSync(new URL(`../fixtures/parquet/encrypted/${name}.parquet`, import.meta.url)));
const message = async (f: () => Promise<unknown>): Promise<string> => { try { await f(); } catch (e) { assert.ok(e instanceof DataFusionError, String((e as Error).stack)); return e.message.replace(/^(Parquet error: )+/, ''); } return 'no error'; };

// ---- files of apache/parquet-testing ----

const SHORT = key('0123456789012345'), COLUMN_KEYS = new Map([['double_field', key('1234567890123450')], ['float_field', key('1234567890123451')]]);
const LONG_KEYS = new Map(['double_field', 'float_field', 'boolean_field', 'int32_field', 'ba_field', 'flba_field', 'int64_field.list.element', 'int96_field'].map((n, i) => [n, key(`1234567890123456789012345678901${i + 2}`)]));
const FILES: Readonly<Record<string, FileDecryption>> = {
  ctr: { footerKey: SHORT, columnKeys: COLUMN_KEYS }, plaintext_footer: { footerKey: SHORT, columnKeys: COLUMN_KEYS }, aad_prefix: { footerKey: SHORT, columnKeys: COLUMN_KEYS, aadPrefix: key('tester') },
  aes256: { footerKey: key('01234567890123456789012345678901'), columnKeys: LONG_KEYS },
};
for (const [name, decryption] of Object.entries(FILES)) test(`reads the encrypted file ${name}`, async () => {
  const f = await openBytes(fixture(name), { decryption, verifyChecksums: true }), got = canonBatches(await readAll(f), 8), column = (c: string): string[] => got[f.schema.fields.findIndex((x) => x.name === c)]!;
  const rows = Array.from({ length: 50 }, (_, i) => i), floats = (type: typeof D.Float32 | typeof D.Float64, by: number): string[] => canon(Vector.from(type, rows.map((i) => i * by)));
  assert.deepEqual(column('int32_field'), rows.map(String));
  assert.deepEqual(column('boolean_field'), rows.map((i) => String(i % 2 === 0)));
  assert.deepEqual(column('int64_field'), rows.map((i) => `[${2 * i * 1e12},${(2 * i + 1) * 1e12}]`));
  assert.deepEqual(column('float_field'), floats(D.Float32, Math.fround(1.1)));
  assert.deepEqual(column('double_field'), floats(D.Float64, 1.1111111));
  assert.deepEqual(column('ba_field'), rows.map((i) => (i % 2 ? 'null' : `x${Buffer.from(`parquet${String(i).padStart(3, '0')}`).toString('hex')}`)));
});
test('reads encrypted bloom filters of other writers', async () => {
  const f = await openBytes(fixture('bloom_filter'), { decryption: FILES['ctr']! });
  assert.deepEqual([await f.mightContain(0, 0, 1.5), await f.mightContain(0, 0, 1.25), await f.mightContain(0, 1, 1.25)], [true, false, true]);
});

test('missing and wrong keys', async () => {
  const wrong = key('5432109876543210'), all = { footerKey: SHORT, columnKeys: COLUMN_KEYS }, FOOTER = 'Provided footer key and AAD were unable to decrypt parquet footer';
  const cases: readonly (readonly [string, FileDecryption | null, readonly number[], string])[] = [
    ['ctr', null, [0], 'Parquet file has an encrypted footer but decryption properties were not provided'],
    ['ctr', { ...all, footerKey: wrong }, [0], FOOTER],
    ['ctr', { ...all, footerKey: key('short') }, [0], 'Invalid footer key. Error creating RingGcmBlockDecryptor with unsupported key length: 5'],
    ['ctr', { ...all, aadPrefix: key('other') }, [0], FOOTER],
    ['ctr', { ...all, columnKeys: new Map([...COLUMN_KEYS, ['double_field', wrong]]) }, [0], "Unable to decrypt column 'double_field', perhaps the column key is wrong?"],
    ['ctr', { footerKey: SHORT }, [0, 1], 'no error'], ['ctr', { footerKey: SHORT }, [4], "No column decryption key set for encrypted column 'float_field'"],
    ['aad_prefix', all, [0], 'Parquet file was encrypted with an AAD prefix that is not stored in the file, but no AAD prefix was provided in the file decryption properties'],
    ['plaintext_footer', null, [0, 1, 6], 'no error'], ['plaintext_footer', null, [5], "Column 'double_field' is encrypted but decryption properties were not provided"],
    ['plaintext_footer', { ...all, footerKey: wrong, verifyFooter: false }, [0, 4, 5], 'no error'],
  ];
  for (const [name, decryption, columns, want] of cases) assert.equal(await message(async () => readAll(await openBytes(fixture(name), { decryption }), { columns })), want);
  assert.match(await message(() => openBytes(fixture('plaintext_footer'), { decryption: { ...all, footerKey: wrong } })), /^Footer signature verification failed\. Computed: \[[\d, ]+\], Expected: \[[\d, ]+\]$/);
});

// ---- round trips ----

const keysOf = ({ footerKey, columnKeys, aadPrefix, storeAadPrefix }: FileEncryption): FileDecryption => ({ footerKey: footerKey.key, columnKeys: new Map([...(columnKeys ?? [])].map(([n, k]) => [n, k.key])), aadPrefix: storeAadPrefix === true ? null : aadPrefix ?? null });
const LAYOUTS: readonly ParquetWriteOptions[] = [
  { bloomFilterEnabled: true }, { writerVersion: '2.0', compression: { codec: 'SNAPPY', level: 0 }, dataPageRowCountLimit: 30, writeBatchSize: 7, maxRowGroupSize: 170, bloomFilterEnabled: true },
  { dictionaryEnabled: false, compression: { codec: 'UNCOMPRESSED', level: 0 }, dataPageRowCountLimit: 50, writeBatchSize: 50 },
];
test('random nested columns round trip', async () => {
  for (let i = 0; i < 90; i++) {
    const r = random(i), { schema, batches } = randomBatches(r, [r(200), r(300)], 1 + r(4), r(3)), layout = LAYOUTS[i % 3]!, plain = await openBytes(await writeBytes(schema, batches, layout));
    const some = (n: number): EncryptionKey => ({ key: Uint8Array.from({ length: r(2) ? 16 : 32 }, () => n + r(100)), metadata: r(2) ? key(`k${n}`) : null }), prefix = r(3);
    const encryption: FileEncryption = {
      footerKey: some(0), columnKeys: r(2) ? new Map(plain.metadata.leaves.filter(() => r(2) === 0).map((l, n) => [l.path.join('.'), some(n)])) : new Map(),
      aadPrefix: prefix === 0 ? null : key('file'), storeAadPrefix: prefix === 2, encryptFooter: r(2) === 0, algorithm: r(2) ? 'AES_GCM_V1' : 'AES_GCM_CTR_V1',
    };
    const f = await openBytes(await writeBytes(schema, batches, { ...layout, encryption }), { decryption: keysOf(encryption), verifyChecksums: true }), canonical = async (x: ParquetFile, o = {}): Promise<string[][]> => canonBatches(await readAll(x, o), schema.fields.length);
    assert.deepEqual(await canonical(f), await canonical(plain), `seed ${i}`);
    const rowRanges = (g: number): [number, number][] | null => (g === 0 ? [[3, 9], [61, 99]].map(([a, b]) => [Math.min(a!, f.rowGroups[0]!.numRows), Math.min(b!, f.rowGroups[0]!.numRows)] as [number, number]).filter(([a, b]) => a < b) : null);
    if (f.rowGroups.length > 0) assert.deepEqual(await canonical(f, { rowRanges }), await canonical(plain, { rowRanges }), `pages of seed ${i}`);
    for (const g of f.rowGroups.keys()) for (const l of f.metadata.leaves) assert.deepEqual((await f.pageStatistics(g, l.index))?.nullCounts, (await plain.pageStatistics(g, l.index))?.nullCounts);
  }
});

const TEXT = ['secret-one', 'secret-two', 'secret-one'], batch = new RecordBatch(new Schema([new Field('open', D.Utf8, true), new Field('hidden', D.Utf8, true)]), [Vector.from(D.Utf8, ['public', null, 'public']), Vector.from(D.Utf8, TEXT)]);
const footerKey: EncryptionKey = { key: SHORT }, hidden = new Map([['hidden', { key: key('1234567890123456') }]]);
const write = (encryption: FileEncryption, o: ParquetWriteOptions = {}): Promise<Uint8Array> => writeBytes(batch.schema, [batch], { compression: { codec: 'UNCOMPRESSED', level: 0 }, encryption, ...o });

test('nothing of an encrypted column can be read in the file', async () => {
  for (const dictionaryEnabled of [true, false]) for (const algorithm of ['AES_GCM_V1', 'AES_GCM_CTR_V1'] as const) for (const [encryption, shown, footer] of [
    [{ footerKey, algorithm }, false, false], [{ footerKey, algorithm, columnKeys: hidden }, true, false], [{ footerKey, algorithm, columnKeys: hidden, encryptFooter: false }, true, true], [{ footerKey, algorithm, encryptFooter: false }, false, true],
  ] as const) {
    const bytes = Buffer.from(await write(encryption, { dictionaryEnabled, bloomFilterEnabled: true }));
    assert.deepEqual([bytes.includes('secret'), bytes.includes('public'), bytes.includes('datafusion version'), bytes.toString('latin1', bytes.length - 4)], [false, shown, footer, footer ? 'PAR1' : 'PARE']);
  }
});

test('changed files are noticed', async () => {
  const want = canonBatches([batch], 2);
  for (const encryptFooter of [true, false]) for (const algorithm of ['AES_GCM_V1', 'AES_GCM_CTR_V1'] as const) {
    const encryption = { footerKey, encryptFooter, algorithm }, bytes = await write(encryption);
    for (let i = 4; i < bytes.length; i++) {
      const b = bytes.slice();
      b[i]! ^= 1 << (i % 8);
      const error = await message(async () => { const f = await openBytes(b, { decryption: keysOf(encryption) }); if (algorithm === 'AES_GCM_V1') assert.deepEqual(canonBatches(await readAll(f), 2), want); else await readAll(f); });
      // Only indexes, which this does not read, can change without an error.
      if (algorithm === 'AES_GCM_V1' && error === 'no error') assert.deepEqual(await message(async () => { const f = await openBytes(b, { decryption: keysOf(encryption) }); for (const l of [0, 1]) await f.pageStatistics(0, l); }) === 'no error', false, `byte ${i}`);
    }
  }
});
test('parts cannot be exchanged', async () => {
  // Two row groups with the same rows: swapping their pages is only noticed because of the position that is sealed with them.
  const bytes = await writeBytes(batch.schema, [batch, batch], { maxRowGroupSize: 3, dictionaryEnabled: false, compression: { codec: 'UNCOMPRESSED', level: 0 }, encryption: { footerKey } }), decryption = { footerKey: SHORT };
  const f = await openBytes(bytes, { decryption }), [a, b] = f.metadata.rowGroups.map((g) => g.columns[1]!), at = [a!.dataPageOffset, b!.dataPageOffset] as const, n = a!.compressedSize, swapped = bytes.slice();
  assert.equal(n, b!.compressedSize);
  swapped.set(bytes.subarray(at[1], at[1] + n), at[0]);
  assert.equal(await message(async () => readAll(await openBytes(swapped, { decryption }))), 'Error decrypting page header for column 1, decryption key may be wrong');
});

test('bad keys for writing', async () => {
  assert.equal(await message(() => write({ footerKey: { key: key('x') } })), 'Error creating RingGcmBlockEncryptor with unsupported key length: 1');
  assert.equal(await message(() => write({ footerKey, columnKeys: new Map([['z', footerKey], ['b', footerKey], ['open', footerKey]]) })), 'The following columns with encryption keys specified were not found in the schema: b, z');
  assert.equal(await message(() => write({ footerKey, columnKeys: new Map([['open', { key: new Uint8Array(24) }]]) })), 'Error creating RingGcmBlockEncryptor with unsupported key length: 24');
});
