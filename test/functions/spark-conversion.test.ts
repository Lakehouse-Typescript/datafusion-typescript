import { test } from 'node:test';
import assert from 'node:assert/strict';
import { check, column, fails, sparkSession } from '../support/spark.ts';

const T = 'Timestamp(µs, "UTC")', MIN = '-9223372036854775808', MAX = '9223372036854775807', constants = [1];
/** The timestamps are shown as numbers, because the limits have no date. */
const ticks = (type: string, x: string, ansi = false): Promise<{ type: string; rows: (string | null)[] }> => column(`SELECT arrow_cast(spark_cast(arrow_cast('${x}', '${type}'), 'timestamp'), 'Int64')`, { ansi });

test('whole seconds', async () => {
  for (const t of ['Int8', 'Int16', 'Int32', 'Int64']) await check(`spark_cast(${t}, Utf8)`, T, { '0 | timestamp': '1970-01-01T00:00:00Z', '100 | timestamp': '1970-01-01T00:01:40Z', '-1 | timestamp': '1969-12-31T23:59:59Z', 'null | timestamp': null }, { constants });
  await check('spark_cast(Int64, Utf8)', T, { '1704067200 | TimeStamp': '2024-01-01T00:00:00Z' }, { constants });
  for (const ansi of [false, true]) for (const [x, want] of [[MAX, MAX], [MIN, MIN], ['9223372036854', '9223372036854000000'], ['9223372036855', MAX], ['-9223372036855', MIN]]) assert.deepEqual((await ticks('Int64', x!, ansi)).rows, [want], x);
});

test('fractions of seconds', async () => {
  for (const t of ['Float32', 'Float64']) {
    await check(`spark_cast(${t}, Utf8)`, T, { '1.5 | timestamp': '1970-01-01T00:00:01.500Z', '-1.5 | timestamp': '1969-12-31T23:59:58.500Z', '-0.0 | timestamp': '1970-01-01T00:00:00Z', 'NaN | timestamp': null, 'inf | timestamp': null, '-inf | timestamp': null, 'null | timestamp': null }, { constants });
    for (const [x, name] of [['NaN', 'NaN'], ['inf', 'Infinity'], ['-inf', '-Infinity']]) await fails(`spark_cast(${t}, Utf8)`, `${x} | timestamp`, `Cannot cast ${name} to TIMESTAMP`, { constants, ansi: true });
  }
  for (const [x, want] of [['1e30', MAX], ['-1e30', MIN], ['0.0000019', '1'], ['-0.0000019', '-1'], ['-9223372036854.775808', MIN]]) assert.deepEqual((await ticks('Float64', x!)).rows, [want], x);
  assert.deepEqual((await ticks('Float64', '-9223372036854.775808', true)).rows, [MIN]);
  await fails('spark_cast(Float64, Utf8)', '1e30 | timestamp', 'Overflow casting 1000000000000000000000000000000 to TIMESTAMP', { constants, ansi: true });
  await check('spark_cast(Float64, Utf8)', T, { 'null | timestamp': null, '1.5 | timestamp': '1970-01-01T00:00:01.500Z' }, { constants, ansi: true });
});

test('the time zone is the one of the session', async () => {
  const zone = 'America/New_York';
  await check('spark_cast(Int64, Utf8)', `Timestamp(µs, "${zone}")`, { '0 | timestamp': '1969-12-31T19:00:00-05:00' }, { constants, zone });
  const s = sparkSession({ zone: 'Asia/Tokyo' });
  await s.rows("SET datafusion.execution.time_zone = '+02:00'");
  assert.deepEqual(await s.rows("SELECT arrow_typeof(spark_cast(1, 'timestamp'))"), [['Timestamp(µs, "+02:00")']]);
});

test('wrong arguments', async () => {
  await fails('spark_cast(Int64, Utf8)', '1 | date', "Unsupported spark_cast target type 'date'. Supported types: timestamp", { constants });
  await fails('spark_cast(Int64, Utf8)', '1 | null', 'spark_cast requires second argument to be a string of target data type ex: timestamp', { constants });
  await fails('spark_cast(Int64, Utf8)', '1 | timestamp', 'spark_cast requires second argument to be a string of target data type ex: timestamp', { constants: [] });
  await fails('spark_cast(Utf8, Utf8)', '1 | timestamp', 'spark_cast', { constants });
});
