/* Values at the edge of what their type holds: one that does not fit is an error and never a wrong value. */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { TestSession } from '../support/engine.ts';
import { oracle, python } from '../support/oracle.ts';
import { oracleText, text } from '../support/exec.ts';

const d32 = (v: string, p = 9, s = 0): string => `arrow_cast('${v}', 'Decimal32(${p}, ${s})')`, d64 = (v: string, p = 18, s = 0): string => `arrow_cast('${v}', 'Decimal64(${p}, ${s})')`;
const of = (type: string, expr: string, ...rows: [string, string][]): string => `SELECT ${expr} FROM (SELECT arrow_cast(a, '${type}') x, arrow_cast(b, '${type}') y FROM (VALUES ${rows.map(([a, b]) => `('${a}', '${b}')`).join(', ')}) t(a, b))`;
const over = (what: string): string => `Arrow error: Arithmetic overflow: Overflow happened on: ${what}`;
/** Queries on decimals with their rows, or the error they end with. */
const CASES: readonly (readonly [sql: string, want: string])[] = [
  [of('Decimal32(9, 0)', 'x * y', ['40000', '40000']), '1600000000'],
  [of('Decimal32(9, 0)', 'x * y', ['1', '1'], ['50000', '50000']), over('50000 * 50000')],
  [of('Decimal32(9, 0)', 'x + y', ['999999999', '999999999']), '1999999998'],
  [of('Decimal32(9, 0)', 'x + y + y', ['999999999', '999999999']), over('1999999998 + 999999999')],
  [of('Decimal32(9, 0)', 'x - y - y', ['999999999', '-999999999']), over('1999999998 - -999999999')],
  [of('Decimal32(9, 2)', `x + ${d32('1', 9, 8)}`, ['7939500.12', '1']), over('793950012 * 1000000')],
  [of('Decimal32(9, 0)', `x % ${d32('0.1', 1, 1)}`, ['5', '1'], ['999999999', '1']), over('999999999 * 10')],
  [of('Decimal32(9, 2)', 'x / y', ['7.00', '2.00'], ['-1.00', '3.00'], ['0.01', '-0.03']), '3.500000 -0.333333 -0.333333'],
  ["SELECT x / CASE WHEN y <> 0 THEN y END FROM (SELECT arrow_cast(a, 'Decimal64(9, 2)') x, arrow_cast(b, 'Decimal64(9, 2)') y FROM (VALUES ('1', '0'), ('3', '4')) t(a, b))", '- 0.750000'],
  [of('Decimal32(9, 2)', 'x / y', ['7939500.12', '1.00']), over('793950012 * 10')],
  [of('Decimal32(9, 2)', 'x / y', ['1.00', '0.00'], ['9999999.99', '0.01']), 'Arrow error: Divide by zero error'],
  [`SELECT x / y FROM (SELECT ${d32('1', 9, 2)} x, ${d32('1', 9, 7)} y)`, `Error during planning: Cannot get result type for decimal operation Decimal32(9, 2) / Decimal32(9, 7): ${over('10 ^ 11').slice(13)}`],
  [of('Decimal64(18, 0)', 'x * y', ['3037000499', '3037000499']), '9223372030926249001'],
  [of('Decimal64(18, 0)', 'x * y', ['3037000500', '3037000500']), over('3037000500 * 3037000500')],
  [of('Decimal64(18, 0)', 'x / y', ['999999999999999999', '999999999999999998'], ['900719925474099', '4'], ['900719925474098', '900719925474099']), '1.0000 225179981368524.7500 0.9999'],
  [of('Decimal128(38, 0)', 'x / 7', ['99999999999999999999999999999999999999', '1']), over('142857142857142857142857142857142857141 * 10')],
  [`SELECT ${d64('1')} / ${d64('3')}, ${d32('2')} / ${d32('3')}, ${d32('-7')} % ${d32('4')}`, '0.3333,0.6666,-3'],
];
const ts = (to: string, unit: string, ...ticks: string[]): string => `SELECT arrow_cast(arrow_cast(arrow_cast(x, 'Timestamp(${unit})'), '${to}'), '${to === 'Date32' ? 'Int32' : 'Int64'}') FROM (VALUES ${ticks.map((x) => `(${x})`).join(', ')}) t(x)`;
const noDate = (unit: string, x: string, to: string): string => `Arrow error: Cast error: Cannot convert arrow_array::types::Timestamp${unit}Type ${x} to ${to}`;
/** Moments that no date can hold. */
const DATES: readonly (readonly [sql: string, want: string])[] = [
  [ts('Date32', 's', '185542587187199', '-185542587187200', '-1'), '2147483647 -2147483648 -1'],
  [ts('Date32', 's', '185542587187200'), noDate('Second', '185542587187200', 'Date32')],
  [ts('Date32', 'ms', '9007199254740993', '-185542587187200001'), noDate('Millisecond', '-185542587187200001', 'Date32')],
  [ts('Date32', 'ns', '9223372036854775807', '-9223372036854775807'), '106751 -106752'],
  [ts('Date64', 's', '9223372036854775', '5'), '9223372036828800000 0'],
  [ts('Date64', 's', '-9223372036828801'), noDate('Second', '-9223372036828801', 'Date64')],
  [ts('Date32', 's, "+05:00"', '8210266700000'), '95026235'],
  [ts('Date32', 's, "+05:00"', '8210266876800'), noDate('Second', '8210266876800', 'Date32')],
  ["SELECT arrow_typeof(d), d IS NULL FROM (SELECT arrow_try_cast(arrow_cast(x, 'Timestamp(s)'), 'Date32') d FROM (VALUES (1710054000500000000), (5)) t(x))", 'Date32,true Date32,false'],
];
/** What a division leaves behind under a null must not reach the values next to it. */
const NULLS: readonly (readonly [sql: string, want: string])[] = ['/', '%'].flatMap((op) => ['Int64', 'Decimal128(18, 0)'].map((type) => [
  `SELECT array_to_string(array_concat(make_array(x ${op} nullif(y, 0)), make_array(arrow_cast(9007199254740993, '${type}'))), ' ', '-') FROM (SELECT arrow_cast(a, '${type}') x, arrow_cast(b, '${type}') y FROM (VALUES (7, 0), (NULL, 0), (NULL, 3)) t(a, b))`,
  Array(3).fill(op === '/' && type.startsWith('D') ? '- 9007199254740993.0000' : '- 9007199254740993').join(' '),
] as const));
const ALL = [...CASES, ...DATES, ...NULLS];
const last = (message: string): string => message.split('\ncaused by\n').at(-1)!.replace(/^DataFusion error: /, '').split('\n')[0]!;

test('values that do not fit are errors', async () => {
  for (const [sql, want] of ALL) {
    let got: string;
    try { got = text(await new TestSession({ 'execution.target_partitions': 1 }).batches(sql)); } catch (e) { got = last((e as Error).message); }
    assert.equal(got, want, sql);
  }
});
test('the expected values are those of the real engine', { skip: python === '' }, () => {
  for (const [i, r] of oracle(ALL.map(([sql]) => sql)).entries()) {
    const [sql, want] = ALL[i]!;
    assert.equal('error' in r ? last(r.error) : oracleText(r), want, sql);
  }
});
