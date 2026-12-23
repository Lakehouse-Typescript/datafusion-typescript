import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { failure, filesIn, lines, scratch, sessionWith } from '../support/files.ts';
import { TestSession } from '../support/engine.ts';

const FOOTER = '30313233343536373839303132333435', X = '31323334353637383930313233343530', S = '31323334353637383930313233343531';
const ROWS = `(SELECT v AS i, v * 0.5 AS x, concat('s', v % 5) AS s FROM generate_series(1, 100) g(v))`;
type Settings = Readonly<Record<string, string>>;
const list = (kind: 'encryption' | 'decryption', o: Settings): string => Object.entries(o).map(([k, v]) => `'format.crypto.file_${kind}.${k}' '${v}'`).join(', ');
const copy = (path: string, o: Settings, source = ROWS): string => `COPY ${source} TO '${path}' STORED AS PARQUET OPTIONS (${list('encryption', o)})`;
const table = (path: string, o: Settings, name = 't'): string => `CREATE OR REPLACE EXTERNAL TABLE ${name} STORED AS PARQUET LOCATION '${path}'${Object.keys(o).length === 0 ? '' : ` OPTIONS (${list('decryption', o)})`}`;
const footer = { footer_key_as_hex: FOOTER }, columns = { 'column_key_as_hex::x': X, 'column_key_as_hex::s': S };

test('encrypted files are written and read with keys given as options', async () => {
  const d = scratch(), s = new TestSession();
  for (const [i, [write, read]] of ([
    [footer, footer], [{ ...footer, ...columns }, { ...footer, ...columns }], [{ ...footer, ...columns, encrypt_footer: 'FALSE' }, { ...footer, ...columns }],
    [{ ...footer, aad_prefix_as_hex: '7465' }, { ...footer, aad_prefix_as_hex: '7465' }], [{ ...footer, aad_prefix_as_hex: '7465', store_aad_prefix: 'true' }, footer],
    [{ ...footer, footer_key_metadata_as_hex: '6b66', ...columns, 'column_metadata_as_hex::x': '6b78' }, { ...footer, ...columns }], [{ footer_key_as_hex: FOOTER + FOOTER }, { footer_key_as_hex: FOOTER + FOOTER }],
  ] as const).entries()) {
    const path = `${d}/${i}.parquet`;
    await s.batches(copy(path, write));
    await s.batches(table(path, read));
    assert.deepEqual(await lines(s, 'SELECT count(*), sum(i), min(s), max(x) FROM t'), ['100 5050 s0 50']);
    assert.deepEqual(await lines(s, "SELECT * FROM t WHERE s = 's3' AND x < 5"), ['3 1.5 s3', '8 4 s3']);
    assert.equal(readFileSync(path).toString('latin1', 0, 4), 'encrypt_footer' in write ? 'PAR1' : 'PARE');
  }
});

test('columns whose key is missing', async () => {
  const d = scratch(), s = await sessionWith([copy(`${d}/a.parquet`, { ...footer, ...columns }), copy(`${d}/b.parquet`, { ...footer, ...columns, encrypt_footer: 'false' }), table(`${d}/a.parquet`, { ...footer, 'column_key_as_hex::x': X }, 'a'), table(`${d}/b.parquet`, {}, 'b')]);
  assert.deepEqual([await lines(s, 'SELECT count(*), sum(i), sum(x) FROM a WHERE i > 50 AND x > 26'), await lines(s, 'SELECT count(*), sum(i) FROM b WHERE i > 50')], [['48 3672 1836'], ['50 3775']]);
  assert.equal(await failure(s, 'SELECT i FROM a WHERE s > \'s1\''), "Parquet error: Parquet error: No column decryption key set for encrypted column 's'");
  assert.equal(await failure(s, 'SELECT max(x) FROM b'), "Parquet error: Parquet error: Column 'x' is encrypted but decryption properties were not provided");
});

test('tables with keys encrypt what is inserted', async () => {
  const d = scratch(), s = await sessionWith([`CREATE EXTERNAL TABLE t (i BIGINT, x DOUBLE, s VARCHAR) STORED AS PARQUET PARTITIONED BY (s) LOCATION '${d}/t/' OPTIONS (${list('encryption', { ...footer, 'column_key_as_hex::x': X })}, ${list('decryption', { ...footer, 'column_key_as_hex::x': X })})`, `INSERT INTO t SELECT * FROM ${ROWS}`]);
  assert.deepEqual(await lines(s, "SELECT count(*), sum(x) FROM t WHERE s = 's1' AND i > 50"), ['10 367.5']);
  for (const f of filesIn(`${d}/t`)) assert.match(f, /^s=s\d/);
  assert.match(await failure(s, table(`${d}/t/`, {}, 'u')), /^Error when processing Parquet file .*\.parquet\ncaused by\nParquet error: Parquet error: Parquet file has an encrypted footer but decryption properties were not provided$/);
});

test('option names and values', async () => {
  const d = scratch(), path = `${d}/f.parquet`, s = await sessionWith([copy(path, footer)]), CONFIG = 'Invalid or Unsupported Configuration: ', BOOL = "Error parsing '1' as bool\ncaused by\nExternal error: provided string was not `true` or `false`";
  const write = (o: Settings): Promise<string> => failure(s, copy(`${d}/new.parquet`, o)), read = (o: Settings): Promise<string> => failure(s, table(path, o)), from = 'from ConfigFileEncryptionProperties:', of = 'from ConfigFileDecryptionProperties';
  const cases: readonly (readonly [Promise<string>, string])[] = [
    [write({ other: '1' }), `${CONFIG}Config value "other" not found on ConfigFileEncryptionProperties`], [write({ 'other::x': '1' }), `${CONFIG}Config value "other" not found on ColumnEncryptionProperties`],
    [write({ encrypt_footer: '1' }), BOOL], [read({ footer_signature_verification: '1' }), BOOL],
    [write({ footer_key_as_hex: '123' }), `${CONFIG}Unable to decode hex footer key ${from} Odd number of digits`], [write({ footer_key_as_hex: '1g' }), `${CONFIG}Unable to decode hex footer key ${from} Invalid character 'g' at position 1`],
    [write({ ...footer, footer_key_metadata_as_hex: '1' }), `${CONFIG}Unable to decode hex footer key metadata ${from} Odd number of digits`], [write({ ...footer, aad_prefix_as_hex: 'x0' }), `${CONFIG}Unable to decode hex AAD prefix ${from} Invalid character 'x' at position 0`],
    [write({ ...footer, 'column_key_as_hex::x': '1' }), `${CONFIG}Unable to decode hex encryption key for column x: Odd number of digits`], [write({ ...footer, 'column_metadata_as_hex::x': '1' }), `${CONFIG}Unable to decode hex column metadata for column x: Odd number of digits`],
    [write({ ...footer, 'column_key_as_hex::y': X }), 'Parquet error: Parquet error: The following columns with encryption keys specified were not found in the schema: y'], [write({ 'column_key_as_hex::x': X }), 'Parquet error: Parquet error: Error creating RingGcmBlockEncryptor with unsupported key length: 0'],
    [read({ other: '1' }), `${CONFIG}Config value "other" not found on ConfigFileDecryptionProperties`], [read({ 'other::x': '1' }), `${CONFIG}Config value "other" not found on ColumnDecryptionProperties`],
    [read({ footer_key_as_hex: '1' }), `${CONFIG}Could not decode hex footer key ${of}: Odd number of digits.`], [read({ ...footer, aad_prefix_as_hex: 'x0' }), `${CONFIG}Could not decode hex AAD prefix ${of}: Invalid character 'x' at position 0.`],
    [read({ ...footer, 'column_key_as_hex::x': '1' }), `${CONFIG}Could not decode hex column key ${of} for column name x: Odd number of digits.`],
    [failure(s, `COPY ${ROWS} TO '${d}/new.parquet' STORED AS PARQUET OPTIONS ('format.crypto.other' '1')`), `${CONFIG}Config value "other" not found on ParquetEncryptionOptions`],
    [failure(s, "SET datafusion.execution.parquet.crypto.file_decryption.footer_key_as_hex = '30'"), `Error setting config datafusion.execution.parquet.crypto.file_decryption.footer_key_as_hex\ncaused by\n${CONFIG}Config value "crypto" not found on ParquetOptions`],
  ];
  for (const [got, want] of cases) assert.equal((await got).replace(/^DataFusion error: /, ''), want);
  const NONE = /^Internal error: No Parquet encryption factory found for id 'f'\./;
  assert.match(await failure(s, `COPY ${ROWS} TO '${d}/new.parquet' STORED AS PARQUET OPTIONS ('format.crypto.factory_id' 'f')`), NONE);
  assert.match(await failure(s, `CREATE EXTERNAL TABLE n STORED AS PARQUET LOCATION '${path}' OPTIONS ('format.crypto.factory_id' 'f')`), NONE);
  assert.deepEqual(filesIn(d), ['f.parquet']);
});
