import { test } from 'node:test';
import { check, fails, nullable } from '../support/spark.ts';

const I8 = '-128', I16 = '-32768', I32 = '-2147483648', I64 = '-9223372036854775808', MAX64 = '9223372036854775807';
const HUGE = '1.7976931348623157e308';

test('abs', async () => {
  for (const [t, min, max] of [['Int8', I8, '127'], ['Int16', I16, '32767'], ['Int32', I32, '2147483647'], ['Int64', I64, MAX64]] as const) {
    await check(`abs(${t})`, t, { '-1': '1', [min]: min, [max]: max, 0: '0', null: null });
    await check(`abs(${t})`, t, { '-1': '1', [max]: max, null: null }, { ansi: true });
    await fails(`abs(${t})`, min, 'overflow', { ansi: true });
  }
  for (const ansi of [false, true]) {
    await check('abs(UInt64)', 'UInt64', { 0: '0', '18446744073709551615': '18446744073709551615', null: null }, { ansi });
    await check('abs(Float64)', 'Float64', { '-1': '1.0', [`-${HUGE}`]: HUGE, NaN: 'NaN', '-inf': 'inf', '-0.0': '0.0', null: null }, { ansi });
    await check('abs(Float32)', 'Float32', { '-1.5': '1.5', NaN: 'NaN', '-inf': 'inf', '-0.0': '0.0', null: null }, { ansi });
    await check('abs(Decimal128(38, 2))', 'Decimal128(38, 2)', { '-1.50': '1.50', '999999999999999999999999999999999999.99': '999999999999999999999999999999999999.99', null: null }, { ansi });
    await check('abs(Decimal256(50, 1))', 'Decimal256(50, 1)', { '-7.1': '7.1', null: null }, { ansi });
  }
  nullable('abs(Int32)', false, true);
});

test('mod', async () => {
  for (const t of ['Int32', 'Int64']) {
    await check(`mod(${t}, ${t})`, t, { '10 | 3': '1', '7 | 2': '1', '-7 | 3': '-1', '7 | -3': '1', '10 | 0': null, 'null | 5': null, '5 | null': null, 'null | 0': null });
    await check(`mod(${t}, ${t})`, t, { '10 | 3': '1', 'null | 0': null, '1 | null': null }, { ansi: true });
    await fails(`mod(${t}, ${t})`, '10 | 0', 'Divide by zero', { ansi: true });
  }
  await check('mod(Int64, Int64)', 'Int64', { [`${I64} | -1`]: '0', [`${I64} | 10`]: '-8', [`${MAX64} | 10`]: '7' });
  await check('mod(Float64, Float64)', 'Float64', {
    '10.5 | 3': '1.5', '-7.5 | 2': '-1.5', '10.5 | 0': null, '10.5 | -0.0': null, 'NaN | 2': 'NaN', '2 | NaN': 'NaN', 'inf | 2': 'NaN', '5 | inf': '5.0', '5 | -inf': '5.0', '-0.0 | 5': '-0.0', 'null | 1': null, '1 | null': null, '0 | 0': null,
  });
  await check('mod(Float32, Float32)', 'Float32', { '10.5 | 3': '1.5', '10.5 | 0': null, 'NaN | 2': 'NaN', '5 | inf': '5.0' });
  for (const zero of ['0', '-0.0']) await fails('mod(Float64, Float64)', `10.5 | ${zero}`, 'Divide by zero', { ansi: true });
  await check('mod(Float64, Float64)', 'Float64', { 'null | 0': null, '10.5 | 2': '0.5' }, { ansi: true });
  await check('mod(Decimal128(5, 2), Decimal128(4, 1))', 'Decimal128(5, 2)', { '10.55 | 3.0': '1.55', '-10.55 | 3.0': '-1.55', '1.00 | 0.0': null, 'null | 1.0': null });
  await check('mod(Int32, Int64)', 'Int64', { '10 | 3': '1' });
});

test('pmod', async () => {
  for (const t of ['Int32', 'Int64']) {
    await check(`pmod(${t}, ${t})`, t, { '10 | 3': '1', '-7 | 3': '2', '15 | 4': '3', '-15 | 4': '1', '10 | -3': '1', '-7 | -3': '-1', '15 | -4': '3', '0 | 5': '0', '10 | 0': null, 'null | 5': null, '5 | null': null });
    await check(`pmod(${t}, ${t})`, t, { '-7 | 3': '2', 'null | 0': null }, { ansi: true });
    await fails(`pmod(${t}, ${t})`, '10 | 0', 'Divide by zero', { ansi: true });
  }
  await check('pmod(Float64, Float64)', 'Float64', {
    '10.5 | 3': '1.5', '-7.5 | 2': '0.5', '-7.5 | -2': '-1.5', '10.5 | 0': null, '10.5 | -0.0': null, 'NaN | 2': 'NaN', '2 | NaN': 'NaN', 'inf | 2': 'NaN', '5 | inf': '5.0', 'null | 1': null, '1 | null': null,
  });
  for (const zero of ['0', '-0.0']) await fails('pmod(Float64, Float64)', `10.5 | ${zero}`, 'Divide by zero', { ansi: true });
  await check('pmod(Decimal128(5, 2), Decimal128(5, 2))', 'Decimal128(5, 2)', { '-7.50 | 2.00': '0.50', '7.50 | 2.00': '1.50', '1.00 | 0.00': null });
});

test('ceil and floor', async () => {
  for (const t of ['Float64', 'Float32']) {
    await check(`ceil(${t})`, 'Int64', { 125.2345: '126', 15.0001: '16', 0.1: '1', '-0.9': '0', '-1.1': '-1', 123: '123', NaN: '0', inf: MAX64, '-inf': I64, null: null });
    await check(`floor(${t})`, 'Int64', { 125.9345: '125', 0.1: '0', '-0.9': '-1', '-1.1': '-2', 123: '123', NaN: '0', inf: MAX64, '-inf': I64, null: null });
  }
  for (const f of ['ceil', 'floor']) for (const t of ['Int8', 'Int32', 'Int64']) await check(`${f}(${t})`, 'Int64', { 48: '48', '-1': '-1', null: null });
  await check('ceil(Decimal128(10, 2))', 'Decimal128(9, 0)', { '1.50': '2', '-1.50': '-1', '1.00': '1', '99999999.01': '100000000', null: null });
  await check('floor(Decimal128(10, 2))', 'Decimal128(9, 0)', { '1.50': '1', '-1.50': '-2', '-1.00': '-1', '-99999999.01': '-100000000', null: null });
});

test('rint', async () => {
  await check('rint(Float64)', 'Float64', { 12.3456: '12.0', 2.5: '2.0', 3.5: '4.0', '-12.3456': '-12.0', '-2.5': '-2.0', 42: '42.0', 0: '0.0', '-0.3': '-0.0', 4503599627370497.5: '4503599627370498.0', NaN: 'NaN', '-inf': '-inf', null: null });
  await check('rint(Float32)', 'Float64', { 2.5: '2.0', '-3.5': '-4.0', null: null });
});

test('round', async () => {
  await check('round(Float64, Int32)', 'Float64', { '2.5 | 0': '3.0', '3.5 | 0': '4.0', '-2.5 | 0': '-3.0', '1.005 | 2': '1.0', '125.25 | 1': '125.3', '125 | -1': '130.0', 'null | 1': null, 'NaN | 2': 'NaN', 'inf | 1': 'inf' }, { constants: [1] });
  await check('round(Float64)', 'Float64', { 2.5: '3.0', '-0.4': '-0.0', null: null });
  await check('round(Int32, Int32)', 'Int32', { '25 | -1': '30', '-25 | -1': '-30', '44 | -1': '40', '7 | 2': '7', 'null | -1': null }, { constants: [1] });
  await check('round(Int8, Int32)', 'Int8', { '127 | -1': '-126' }, { constants: [1] });
  await fails('round(Int8, Int32)', '127 | -1', 'overflow', { constants: [1], ansi: true });
  await check('round(Decimal128(5, 2), Int32)', 'Decimal128(5, 2)', { '2.55 | 1': '2.60', '-2.55 | 1': '-2.60', '2.55 | 3': '2.55' }, { constants: [1] });
});

test('negative', async () => {
  for (const [t, min, max] of [['Int8', I8, '127'], ['Int16', I16, '32767'], ['Int32', I32, '2147483647'], ['Int64', I64, MAX64]] as const) {
    await check(`negative(${t})`, t, { 1: '-1', [min]: min, [max]: `-${max}`, 0: '0', null: null });
    await fails(`negative(${t})`, min, 'overflow', { ansi: true });
  }
  await check('negative(Float64)', 'Float64', { 1.5: '-1.5', 0: '-0.0', NaN: 'NaN', inf: '-inf', null: null });
  await check('negative(Float32)', 'Float32', { 1.5: '-1.5', '-0.0': '0.0' });
  await check('negative(Decimal128(5, 2))', 'Decimal128(5, 2)', { 1.5: '-1.50', null: null });
});

test('hex and unhex', async () => {
  await check('hex(Int64)', 'Utf8', { 0: '0', 255: 'FF', '-1': 'FFFFFFFFFFFFFFFF', [I64]: '8000000000000000', [MAX64]: '7FFFFFFFFFFFFFFF', null: null });
  await check('hex(Int32)', 'Utf8', { 17: '11', '-1': 'FFFFFFFFFFFFFFFF', null: null });
  for (const t of ['Utf8', 'LargeUtf8', 'Utf8View']) await check(`hex(${t})`, 'Utf8', { 'Spark SQL': '537061726B2053514C', 'é😀': 'C3A9F09F9880', null: null });
  await check('hex(Binary)', 'Utf8', { hi: '6869', null: null });
  for (const t of ['Utf8', 'LargeUtf8', 'Utf8View']) await check(`unhex(${t})`, 'Binary', { '537061726B2053514C': 'Spark SQL', 41: 'A', G1: null, 4: '\u0004', null: null });
});

test('bin and factorial', async () => {
  await check('bin(Int64)', 'Utf8', { 0: '0', 13: '1101', '-1': '1'.repeat(64), [I64]: `1${'0'.repeat(63)}`, null: null });
  await check('factorial(Int32)', 'Int64', { 0: '1', 1: '1', 5: '120', 20: '2432902008176640000', 21: null, '-1': null, null: null });
});

test('elementary functions', async () => {
  await check('expm1(Float64)', 'Float64', { 0: '0.0', 1: '1.718281828459045', '-0.0': '-0.0', 1e-20: '1e-20', '-inf': '-1.0', inf: 'inf', NaN: 'NaN', null: null });
  await check('csc(Float64)', 'Float64', { 0: 'inf', '-0.0': '-inf', NaN: 'NaN', inf: 'NaN', null: null });
  await check('sec(Float64)', 'Float64', { 0: '1.0', NaN: 'NaN', inf: 'NaN', null: null });
  await check('hypot(Float64, Float64)', 'Float64', { '3 | 4': '5.0', '-3 | 4': '5.0', 'inf | NaN': 'inf', 'NaN | 1': 'NaN', '1e200 | 1e200': '1.414213562373095e200', '1e-200 | 1e-200': '1.414213562373095e-200', 'null | 1': null, '1 | null': null });
  await check('atan2(Float64, Float64)', 'Float64', { '0 | 0': '0.0', '0 | -1': '3.141592653589793', '-0.0 | -1': '-3.141592653589793', '1 | 0': '1.5707963267948966', '1 | -0.0': '1.5707963267948966', 'NaN | 1': 'NaN', 'null | 1': null, '1 | null': null });
  await check('pow(Float64, Float64)', 'Float64', { '2 | 10': '1024.0', '2 | -1': '0.5', '-8 | 0.333': 'NaN', 'NaN | 0': '1.0', '1 | NaN': '1.0', '0 | -1': 'inf', 'null | 0': null, '0 | null': null });
});

test('width_bucket', async () => {
  const f = (table: Record<string, string | null>): Promise<void> => check('width_bucket(Float64, Float64, Float64, Int64)', 'Int64', table);
  await f({ '0.5 | 0 | 10 | 10': '1', '1 | 0 | 10 | 10': '2', '9.9 | 0 | 10 | 10': '10', '-1 | 0 | 10 | 10': '0', '10 | 0 | 10 | 10': '11' });
  await f({ '9.9 | 10 | 0 | 10': '1', '10 | 10 | 0 | 10': '1', '0 | 10 | 0 | 10': '11', '-0.1 | 10 | 0 | 10': '11', '10.1 | 10 | 0 | 10': '0' });
  await f({ '5 | 0 | 10 | 0': null, '5 | 0 | 10 | -1': null, '5 | 5 | 5 | 10': null, 'NaN | 0 | 10 | 10': null, '5 | NaN | 10 | 10': null, 'inf | 0 | 10 | 10': null, '-inf | 0 | 10 | 10': null, '5 | 0 | inf | 10': null });
  await f({ 'null | 0 | 4 | 4': null, '1 | null | 4 | 4': null, '1 | 0 | null | 4': null, '1 | 0 | 4 | null': null, '3 | 0 | 4 | 4': '4' });
  await check('width_bucket(Duration(µs), Duration(µs), Duration(µs), Int64)', 'Int64', { '1000000 | 0 | 2000000 | 2': '2', '0 | 0 | 2000000 | 2': '1', '-1 | 0 | 2000000 | 2': '0', '5 | 1 | 1 | 10': null });
  await check('width_bucket(Interval(YearMonth), Interval(YearMonth), Interval(YearMonth), Int64)', 'Int64', { '0 years 0 mons | 0 years 0 mons | 1 years 0 mons | 12': '1', '0 years 5 mons | 0 years 0 mons | 1 years 0 mons | 12': '6', '1 years 1 mons | 0 years 0 mons | 1 years 0 mons | 12': '13' });
  await check('width_bucket(Interval(MonthDayNano), Interval(MonthDayNano), Interval(MonthDayNano), Int64)', 'Int64', {
    '5 mons | 0 mons | 12 mons | 12': '6', '5 days | 0 days | 10 days | 10': '6', '10 days | 0 days | 10 days | 10': '11', '-1 days | 0 days | 10 days | 10': '0', '1 mons 1 days | 0 days | 10 days | 10': '2', '1 days | 0 days | 1 mons 1 days | 4': null, '1 days | 2 days | 2 days | 4': null, 'null | 0 days | 10 days | 10': null,
  });
});
