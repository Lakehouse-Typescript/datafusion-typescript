import assert from 'node:assert/strict';
import { test } from 'node:test';
import { check, column, fails, nullable, sparkSession } from '../support/spark.ts';

const TEXTS = ['Utf8', 'LargeUtf8', 'Utf8View'], BYTES = ['Binary', 'LargeBinary', 'BinaryView'];
/** The result type of functions that keep the width of the offsets. */
const plain = (t: string): string => (t.startsWith('Large') ? 'LargeUtf8' : 'Utf8');
const ROCKET = '\u{1F680}';

test('ascii, char, length and space', async () => {
  for (const t of TEXTS) {
    await check(`ascii(${t})`, 'Int32', { abc: '97', '': '0', é: '233', [ROCKET]: '128640', null: null });
    await check(`length(${t})`, 'Int32', { chars: '5', 'josé': '4', 'joséjoséjoséjosé': '16', '': '0', [ROCKET]: '1', null: null });
  }
  await check('ascii(Int32)', 'Int32', { 234: '50', '-1': '45', null: null });
  for (const t of BYTES) await check(`length(${t})`, 'Int32', { chars: '5', 'josé': '5', '': '0', null: null });
  await check('length(Utf8)', 'Int32', { 'ab ': '3' });
  await check('character_length(Utf8)', 'Int32', { 'é ': '2' });
  await check('char(Int64)', 'Utf8', { 65: 'A', '-1': '', 0: '\0', 255: 'ÿ', 256: '\0', 321: 'A', '9223372036854775807': 'ÿ', '-9223372036854775808': '', null: null });
  await check('space(Int32)', 'Utf8', { 1: ' ', '-3': '', 0: '', 5: '     ', null: null });
  for (const call of ['ascii(Utf8)', 'char(Int64)', 'length(Utf8)', 'length(Binary)', 'concat(Utf8, Utf8)', 'like(Utf8, Utf8)', 'ilike(Utf8, Utf8)', 'format_string(Utf8)', 'encode(Utf8, Utf8)', 'substring(Utf8, Int64, Int64)', 'make_valid_utf8(Binary)']) nullable(call, false, true);
});

test('concat keeps a NULL, concat_ws skips it', async () => {
  await check('concat(Utf8, Utf8)', 'Utf8', { 'Spark | SQL': 'SparkSQL', ' | ': '', 'é | 天': 'é天', 'a | null': null, 'null | a': null, 'null | null': null });
  await check('concat(LargeUtf8, Utf8)', 'LargeUtf8', { 'a | b': 'ab' });
  await check('concat(Utf8View, Utf8)', 'Utf8View', { 'a | b': 'ab', 'null | b': null });
  await check('concat(Binary, Binary)', 'Binary', { 'a | b': 'ab', 'null | b': null });
  await check('concat()', 'Utf8', { '': '' });
  await check('concat_ws(Utf8, Utf8, Utf8)', 'Utf8', { ', | a | b': 'a,b', ', | null | b': 'b', ', | null | null': '', 'null | a | b': null, ' | a | b': 'ab', '天 |  | b': '天b' });
  await check('concat_ws(Utf8)', 'Utf8', { ',': '', null: null });
  assert.deepEqual(await column(`SELECT concat_ws('-', 'x', make_array('a', NULL, 'b'), make_array(), 'y')`), { type: 'Utf8', rows: ['x-a-b-y'] });
});

test('elt', async () => {
  await check('elt(Int64, Utf8, Utf8, Utf8)', 'Utf8', { '1 | a1 | b1 | c1': 'a1', '2 | a2 | b2 | c2': 'b2', '3 | a3 | null | c3': 'c3', '4 | a4 | b4 | null': null, '0 | a5 | b5 | c5': null, '-1 | a | b | c': null, 'null | a6 | b6 | c6': null, '2 | a | null | c': null });
  await check('elt(Int64, Int64, Int64)', 'Utf8', { '2 | 10 | 100': '100', '1 | 20 | null': '20', '2 | 30 | 300': '300' });
  for (const i of [5, 0, -1]) await fails('elt(Int64, Utf8)', `${i} | a`, `The index ${i} is out of bounds. The array has 1 elements.`, { ansi: true });
  await check('elt(Int64, Utf8)', 'Utf8', { 'null | a': null, '1 | a': 'a' }, { ansi: true });
});

test('like and ilike', async () => {
  for (const t of TEXTS) {
    await check(`like(${t}, ${t})`, 'Boolean', { 'Spark | _park': 'true', 'Spark | _PARK': 'false', 'SPARK | _park': 'false', 'Spark | Sp%': 'true', 'Spark | SP%': 'false', 'Spark | %ark': 'true', 'Spark | xyz': 'false', '100% | 100\\%': 'true', '1000 | 100\\%': 'false', ' | %': 'true', 'null | _park': null, 'Spark | null': null, 'null | null': null });
    await check(`ilike(${t}, ${t})`, 'Boolean', { 'Spark | _PARK': 'true', 'SPARK | _park': 'true', 'Spark | sp%': 'true', 'Spark | %ARK': 'true', 'Spark | xyz': 'false', 'É | é': 'true', 'null | _park': null, 'Spark | null': null, 'null | null': null });
  }
});

test('substring counts characters from either end', async () => {
  for (const t of TEXTS) await check(`substring(${t}, Int64)`, t, { 'Spark SQL | 5': 'k SQL', 'Spark SQL | -3': 'SQL', 'Spark | 0': 'Spark', 'Spark | 6': '', 'Spark | -9': 'Spark', [`a${ROCKET}b | 2`]: `${ROCKET}b`, 'null | 1': null, 'Spark | null': null });
  await check('substring(Utf8, Int64, Int64)', 'Utf8', {
    'Spark SQL | 5 | 1': 'k', 'Spark | -3 | 2': 'ar', 'Spark | -9 | 5': 'S', 'Spark | -9 | 2': '', 'Spark | 2 | 0': '', 'Spark | 2 | -1': '', 'Spark | 0 | 2': 'Sp',
    'Spark | 2 | 9223372036854775807': 'park', 'Spark | -9223372036854775808 | 9223372036854775807': '', [`${ROCKET}天é | -2 | 1`]: '天', 'null | 1 | 1': null, 'a | 1 | null': null,
  });
  await check('substr(Binary, Int64, Int64)', 'Binary', { 'Spark | 2 | 2': 'pa', 'Spark | -2 | 5': 'rk', 'null | 1 | 1': null });
  assert.deepEqual(await column(`SELECT substring('Spark SQL' FROM -3 FOR 2)`), { type: 'Utf8', rows: ['SQ'] });
});

test('encode, base64 and unbase64', async () => {
  const hex = async (call: string): Promise<unknown> => (await sparkSession().rows(`SELECT ${call}`))[0]!.map((v) => (v === null ? null : Buffer.from(v as Uint8Array).toString('hex')))[0];
  for (const [charset, want] of [['UTF-8', '61c3a9f09f9a80'], ['utf8', '61c3a9f09f9a80'], ['UTF-16BE', '006100e9d83dde80'], ['UTF-16LE', '6100e9003dd880de'], ['UTF-16', 'feff006100e9d83dde80'], ['US-ASCII', '613f3f'], ['ISO-8859-1', '61e93f']]) assert.equal(await hex(`encode('aé${ROCKET}', '${charset}')`), want, charset);
  assert.equal(await hex(`encode(NULL, 'UTF-8')`), null);
  await fails('encode(Utf8, Utf8)', 'a | latin9', `Unsupported charset for encode: 'LATIN9'`);
  await check('base64(Utf8)', 'Utf8', { 'Spark SQL': 'U3BhcmsgU1FM', '': '', é: 'w6k=', null: null });
  for (const t of BYTES) await check(`base64(${t})`, plain(t), { 'Spark SQL': 'U3BhcmsgU1FM', a: 'YQ==', null: null });
  await check('unbase64(Utf8)', 'Binary', { U3BhcmsgU1FM: 'Spark SQL', '': '', 'YQ==': 'a', YQ: 'a', null: null });
  await fails('unbase64(Utf8)', '!!!', 'base64');
});

test('to_binary and try_to_binary', async () => {
  await check('to_binary(Utf8)', 'Binary', { 616263: 'abc', '': '', null: null });
  await check('to_binary(Utf8, Utf8)', 'Binary', { '616263 | hex': 'abc', '6162 | HEX': 'ab', 'abc | utf-8': 'abc', 'abc | UTF8': 'abc', 'YWJj | base64': 'abc', 'null | hex': null, '61 | null': null }, { constants: [1] });
  await check('try_to_binary(Utf8, Utf8)', 'Binary', { '616263 | hex': 'abc', 'zz | hex': null, 'a! | base64': null, 'YQ=== | base64': null, 'YQ=x | base64': null, 'YWJjY | base64': null, 'YWJj== | base64': null, 'YWJjYQ== | base64': 'abca', '*** | base64': '', 'YW*Jj | base64': 'abc', 'abc | utf-8': 'abc' }, { constants: [1] });
  await fails('to_binary(Utf8, Utf8)', 'zz | hex', 'zz', { constants: [1] });
});

test('format_string', async () => {
  const table = async (rows: readonly (readonly [format: string, type: string, value: string, want: string])[]): Promise<void> => { for (const [f, t, value, want] of rows) await check(`format_string(Utf8, ${t})`, 'Utf8', { [`${f} | ${value}`]: want }); };
  // The same value for each conversion.
  const all = async (type: string, value: string, want: Readonly<Record<string, string>>): Promise<void> => { for (const [f, w] of Object.entries(want)) await table([[f, type, value, w]]); };
  await all('Int8', '-1', { '%d': '-1', '%x': 'ff', '%o': '377', '%s': '-1' });
  await all('Int16', '-1', { '%d': '-1', '%x': 'ffff', '%o': '177777', '%s': '-1' });
  await all('Int32', '-1', { '%d': '-1', '%x': 'ffffffff', '%X': 'FFFFFFFF', '%#x': '0xffffffff', '%o': '37777777777', '%s': '-1' });
  await all('Int64', '-1', { '%d': '-1', '%x': 'ffffffffffffffff', '%o': '1777777777777777777777', '%s': '-1' });
  await all('UInt8', '255', { '%d': '255', '%x': 'ff', '%o': '377', '%s': '255', '%c': 'ÿ' });
  await all('UInt16', '65535', { '%d': '65535', '%x': 'ffff', '%o': '177777', '%s': '65535' });
  await all('UInt32', '4294967295', { '%d': '4294967295', '%x': 'ffffffff', '%o': '37777777777' });
  await all('UInt64', '18446744073709551615', { '%d': '18446744073709551615', '%x': 'ffffffffffffffff', '%o': '1777777777777777777777', '%s': '18446744073709551615' });
  await all('Int32', 'null', { '%d': 'null', '%x': 'null', '%o': 'null', '%s': 'null', '%c': 'null', '%S': 'NULL', '%6d|': '  null|' });
  await all('Int64', '-12', { '%(08d': '(000012)', '%+08d': '-0000012', '%-(8d': '(12)    ', '%,d': '-12' });
  await all('Int64', '12', { '%+08d': '+0000012', '% 08d': ' 0000012' });
  await all('Int64', '1234567', { '%+,12d': '  +1,234,567' });
  await all('Int64', '-1234567', { '%+,12d': '  -1,234,567' });
  await all('Int64', '-9223372036854775808', { '%d': '-9223372036854775808', '%,d': '-9,223,372,036,854,775,808', '%x': '8000000000000000' });
  await all('UInt64', '1234567', { '%0,12d': '0001,234,567', '%-,12d|': '1,234,567   |', '%12d': '     1234567' });
  await all('UInt64', '42', { '%+08d': '00000042', '% 08d': '00000042', '%(08d': '00000042' });
  for (const t of ['Decimal128(10, 2)', 'Decimal256(10, 2)']) await all(t, '-1234.50', { '%(012.2f': '(0001234.50)', '%(,.2f': '(1,234.50)', '%(,15.2f': '     (1,234.50)', '%(0,15.2f': '(000001,234.50)' });
  for (const t of ['Float64', 'Decimal128(10, 2)']) {
    await all(t, '1234567.89', { '%,.2f': '1,234,567.89', '%,g': '1.23457e+06', '%,.0g': '1e+06', '%,G': '1.23457E+06', '%0,15.2f': '0001,234,567.89', '%+,15.2f': '  +1,234,567.89', '%-,15.2f|': '1,234,567.89   |', '%.0f': '1234568', '%e': '1.234568e+06' });
    await all(t, '12345.6', { '%,g': '12,345.6' });
    for (const f of ['%,e', '%,E', '%,.0e']) await fails(`format_string(Utf8, ${t})`, `${f} | 1234567.89`, `Grouping separator ',' flag is not compatible with scientific notation conversion '${f.at(-1)}'`);
  }
  await all('Float64', 'NaN', { '%010.2f': '       NaN', '%s': 'NaN', '%G': 'NAN', '%a': 'NaN' });
  await all('Float64', 'inf', { '%010.2f': '  Infinity', '%s': 'Infinity', '%E': 'INFINITY', '%+f': '+Infinity' });
  await all('Float64', '-inf', { '%010.2f': ' -Infinity', '%(f': '(Infinity)', '%s': '-Infinity' });
  await all('Float64', '-1234.5', { '%(,15.2f': '     (1,234.50)', '%.3e': '-1.234e+03' });
  await all('Float64', '1.5', { '%a': '0x1.8p0', '%A': '0X1.8P0', '%.1a': '0x1.8p0', '%.3a': '0x1.800p0', '%012a': '0x000001.8p0', '%+a': '+0x1.8p0' });
  await all('Float64', '0', { '%a': '0x0.0p0', '%f': '0.000000', '%.0f': '0' });
  await all('Float64', '5e-324', { '%a': '0x0.0000000000001p-1022', '%.2a': '0x1.00p-1074' });
  await table([
    ['[%c]', 'Int32', '128640', `[${ROCKET}]`], ['[%c]', 'UInt32', '1114111', '[\u{10FFFF}]'], ['[%c]', 'Int16', '65', '[A]'], ['[%c]', 'Int8', '97', '[a]'], ['[%C]', 'Int8', '97', '[A]'], ['[%3c]', 'Int8', '97', '[  a]'], ['[%-3c]', 'Int8', '97', '[a  ]'],
    ['%5s|', 'Utf8', 'ab', '   ab|'], ['%-5s|', 'Utf8', 'ab', 'ab   |'], ['%.1s', 'Utf8', 'ab', 'a'], ['%S', 'Utf8', 'abé', 'ABé'], ['%5s', 'Utf8', 'é', '   é'], ['%1$s %1$s', 'Utf8', 'a', 'a a'], ['100%%%s', 'Utf8', 'a', '100%a'], ['a%n%s', 'Utf8', 'b', 'a\nb'],
    ['%b', 'Boolean', 'true', 'true'], ['%B', 'Boolean', 'false', 'FALSE'], ['%b', 'Boolean', 'null', 'false'], ['%s', 'Boolean', 'true', 'true'], ['%S', 'Boolean', 'false', 'FALSE'], ['%6b', 'Boolean', 'true', '  true'],
    ['%tF %<tT', 'Timestamp(ns)', '2026-12-23T04:05:06', '2026-12-23 04:05:06'], ['%tY', 'Date32', '1969-12-31', '1969'], ['%tB %<td', 'Date32', '2026-02-03', 'February 03'],
  ]);
  await check('format_string(Utf8, Int32, Utf8)', 'Utf8', { '%d-%s | 1 | a': '1-a', '%2$s-%1$d | 2 | b': 'b-2', 'null | 1 | a': null, '%d-%s | null | null': 'null-null', ' | 1 | a': '' });
  for (const [t, v] of [['Int8', '-1'], ['Int16', '-1'], ['Int16', '-10000'], ['Int32', '-1'], ['Int32', '1114112'], ['Int64', '8589934591'], ['Int64', '-1'], ['UInt16', '55296'], ['UInt32', '1114112'], ['UInt64', '4294967296']]) await fails(`format_string(Utf8, ${t})`, `[%c] | ${v}`, 'invalid Unicode scalar value for %c');
});

test('quote and soundex', async () => {
  for (const t of TEXTS) {
    await check(`quote(${t})`, plain(t), { "it's": "'it\\'s'", '': "''", é: "'é'", null: null });
    await check(`soundex(${t})`, plain(t), { Miller: 'M460', '': '', Ñoño: 'Ñoño', Éclair: 'Éclair', 123: '123', Robert: 'R163', Ashcraft: 'A261', Tymczak: 'T522', Pfister: 'P236', null: null });
  }
});

test('valid UTF-8 and check digits', async () => {
  const rows = await sparkSession().rows(`SELECT is_valid_utf8(b), make_valid_utf8(b) FROM (VALUES (x'61'), (x'C3A9'), (x'FF61'), (x'F09F9A'), (x''), (NULL)) AS t(b)`);
  assert.deepEqual(rows, [[true, 'a'], [true, 'é'], [false, '\uFFFDa'], [false, '\uFFFD'], [true, ''], [null, null]]);
  for (const t of TEXTS) await check(`luhn_check(${t})`, 'Boolean', { 8112189876: 'true', 79927398713: 'true', 79927398714: 'false', '': 'false', '4111 1111': 'false', '０': 'false', 0: 'true', null: null });
});

test('the functions take columns of dictionaries', async () => {
  const s = sparkSession();
  await s.rows(`CREATE TABLE d AS SELECT arrow_cast(column1, 'Dictionary(Int32, Utf8)') AS v FROM VALUES ('Miller'), (NULL), ('é')`);
  assert.deepEqual(await s.rows('SELECT ascii(v), length(v), soundex(v), quote(v), concat(v, v) FROM d'), [[77, 6, 'M460', "'Miller'", 'MillerMiller'], [null, null, null, null, null], [233, 1, 'é', "'é'", 'éé']]);
});
