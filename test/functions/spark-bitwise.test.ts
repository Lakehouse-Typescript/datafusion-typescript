import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Scalar } from '../../src/arrow/vector.ts';
import { DataType as D, Field } from '../../src/arrow/datatype.ts';
import { bitwiseFunctions } from '../../src/functions/spark/bitwise.ts';
import { check, column, fails, nullable, sparkSession } from '../support/spark.ts';

const I32 = '-2147483648', I64 = '-9223372036854775808', MAX64 = '9223372036854775807';

test('bit_count', async () => {
  await check('bit_count(Boolean)', 'Int32', { true: '1', false: '0', null: null });
  await check('bit_count(Int8)', 'Int32', { 0: '0', 1: '1', 3: '2', 7: '3', 15: '4', '-1': '64', '-128': '57', null: null });
  for (const t of ['Int16', 'Int32', 'Int64']) await check(`bit_count(${t})`, 'Int32', { 0: '0', 1: '1', 255: '8', 1023: '10', '-1': '64', null: null });
  await check('bit_count(Int64)', 'Int32', { [MAX64]: '63', [I64]: '1', 4294967296: '1' });
  await check('bit_count(UInt8)', 'Int32', { 0: '0', 255: '8' });
  await check('bit_count(UInt16)', 'Int32', { 65535: '16' });
  await check('bit_count(UInt32)', 'Int32', { 4294967295: '32' });
  await check('bit_count(UInt64)', 'Int32', { 0: '0', 256: '1', '18446744073709551615': '64', null: null });
  nullable('bit_count(Int32)', false, true);
});

test('bit_get', async () => {
  await check('bit_get(Int64, Int32)', 'Int8', { '11 | 0': '1', '11 | 2': '0', '11 | 3': '1', '-1 | 63': '1', '1 | 63': '0', '4294967296 | 32': '1', 'null | 1': null, '1 | null': null });
  await check('getbit(Int32, Int32)', 'Int8', { '11 | 0': '1', '-1 | 31': '1', [`${I32} | 30`]: '0' });
  await check('bit_get(Int8, Int32)', 'Int8', { '-128 | 7': '1', '1 | 7': '0' });
  for (const [t, bits] of [['Int8', 8], ['Int16', 16], ['Int32', 32], ['Int64', 64]] as const) for (const at of [-1, bits]) await fails(`bit_get(${t}, Int32)`, `1 | ${at}`, `bit_get: position ${at} is out of bounds. Expected pos < ${bits} and pos >= 0`);
  nullable('bit_get(Int32, Int32)', false, true);
});

test('bitwise_not', async () => {
  for (const [t, min, max] of [['Int8', '-128', '127'], ['Int16', '-32768', '32767'], ['Int32', I32, '2147483647'], ['Int64', I64, MAX64]] as const) await check(`bitwise_not(${t})`, t, { 0: '-1', '-1': '0', 5: '-6', [min]: max, [max]: min, null: null });
  nullable('bitwise_not(Int64)', false, true);
});

test('shifts take the distance modulo the width', async () => {
  await check('shiftleft(Int32, Int32)', 'Int32', { '1 | 2': '4', '1 | 31': I32, '1 | 32': '1', '1 | 33': '2', '1 | -1': I32, '2147483647 | 1': '-2', 'null | 1': null, '1 | null': null });
  await check('shiftleft(Int64, Int32)', 'Int64', { '1 | 2': '4', '1 | 63': I64, '1 | 64': '1', '1 | -1': I64, '3 | 40': '3298534883328', [`${MAX64} | 1`]: '-2', '-5 | 33': '-42949672960' });
  await check('shiftright(Int32, Int32)', 'Int32', { '4 | 1': '2', '-4 | 1': '-2', '-1 | 31': '-1', '8 | 35': '1' });
  await check('shiftright(Int64, Int32)', 'Int64', { [`${I64} | 63`]: '-1', '-4 | 1': '-2', '3298534883328 | 40': '3', '1 | 64': '1', '-42949672960 | 33': '-5' });
  await check('shiftrightunsigned(Int32, Int32)', 'Int32', { '-4 | 1': '2147483646', '-1 | 0': '-1', '-1 | 31': '1', '8 | 1': '4' });
  await check('shiftrightunsigned(Int64, Int32)', 'Int64', { '-4 | 1': '9223372036854775806', '-1 | 63': '1', '-1 | 0': '-1', '-1 | 40': '16777215', '16 | 2': '4' });
  for (const f of ['shiftleft', 'shiftright', 'shiftrightunsigned']) for (const t of ['Int32', 'Int64']) nullable(`${f}(${t}, Int32)`, false, true);
});

test('bitmaps', async () => {
  const s = sparkSession(), rows = `(VALUES (0, x'0A'), (1, x'FFFF'), (2, x'0AB0CD'), (3, x''), (4, NULL)) AS t(i, b)`;
  for (const t of ['Binary', 'LargeBinary', 'BinaryView', 'Dictionary(Int32, Binary)']) assert.deepEqual(await column(`SELECT bitmap_count(arrow_cast(b, '${t}')) FROM ${rows} ORDER BY i`), { type: 'Int64', rows: ['2', '16', '10', '0', null] }, t);
  const count = bitwiseFunctions.find((f) => f.name === 'bitmap_count')!, t = D.FixedSizeBinary(3), field = new Field('b', t);
  assert.equal((count.invoke([new Scalar(t, Uint8Array.of(10, 176, 205))], { n: 1, returnType: D.Int64, returnField: new Field('n', D.Int64), argFields: [field], session: s.state.functionSession() }) as Scalar).value, 10);
  await check('bitmap_bit_position(Int64)', 'Int64', { 1: '0', 2: '1', 32768: '32767', 32769: '0', 0: '0', '-1': '1', '-32769': '1', [I64]: '0', [MAX64]: '32766', null: null });
  await check('bitmap_bucket_number(Int64)', 'Int64', { 1: '1', 32768: '1', 32769: '2', 0: '0', '-1': '0', '-32768': '-1', [I64]: '-281474976710656', [MAX64]: '281474976710656', null: null });
  for (const small of ['Int8', 'Int16', 'Int32']) await check(`bitmap_bit_position(${small})`, 'Int64', { 7: '6', '-7': '7', null: null });
  nullable('bitmap_count(Binary)', false, true);
});
