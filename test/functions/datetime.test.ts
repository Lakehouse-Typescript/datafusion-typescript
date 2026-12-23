import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, typeToString } from '../../src/arrow/datatype.ts';
import { addInterval } from '../../src/arrow/arith.ts';
import { formatTimestamp } from '../../src/arrow/display.ts';
import { parseDataType } from '../../src/arrow/type-parser.ts';
import { Scalar, Vector } from '../../src/arrow/vector.ts';
import { datetimeFunctions as FUNCTIONS, datetimeFunctionsFor } from '../../src/functions/datetime.ts';
import type { ScalarFunction, SimplifyInfo } from '../../src/functions/types.ts';
import { parseInterval } from '../../src/util/time.ts';
import { oracle, python, runOurs, session, toSql, type FnCase } from '../support/oracle.ts';

type Cell = string | null;
type Outcome = { type: string; rows: Cell[] } | { error: string };
const find = (name: string): ScalarFunction => FUNCTIONS.find((f) => f.name === name || f.aliases?.includes(name))!;
const done: [FnCase, Outcome][] = [];
/** Runs a call and compares the result, or the start of the error message. `rows` holds arguments as text; those at the positions in `constants` are passed as constants. */
function expect(name: string, types: string, rows: Cell[][], constants: number[], want: Outcome): void {
  const c: FnCase = { fn: find(name), as: name, types: types === '' ? [] : types.split(/, (?![^(]*\))/).map(parseDataType), rows, constants };
  done.push([c, want]);
  const got = runOurs(c), label = `${name}(${types}) on ${JSON.stringify(rows)} with constants [${constants.join()}]`;
  if ('error' in got && 'error' in want && got.error.startsWith(want.error)) return;
  assert.deepEqual(got, want, label);
}
const cells = (types: string, row: string): Cell[] => (types === '' ? [] : row.split(' | ').map((x) => (x === 'null' ? null : x)));
/** Checks a function on columns and on constants. `table` maps the arguments, separated by ' | ', to the result. */
function check(name: string, types: string, type: string, table: Record<string, Cell>, constants: number[] = []): void {
  const rows = Object.keys(table).map((r) => cells(types, r)), want = Object.values(table);
  if (constants.length === 0) expect(name, types, rows, [], { type, rows: want });
  rows.forEach((r, i) => {
    if (constants.length > 0) expect(name, types, [r, r], constants, { type, rows: [want[i]!, want[i]!] });
    expect(name, types, [r], r.map((_, k) => k), { type, rows: [want[i]!] });
  });
}
const fails = (name: string, types: string, row: string, error: string, constants: number[] = []): void => expect(name, types, [cells(types, row)], constants, { error });

test('date_part', () => {
  check('date_part', 'Utf8, Date32', 'Int32', { 'year | 2024-12-30': '2024', 'year | 1969-12-31': '1969', 'year | 0001-01-01': '1', 'year | 9999-12-31': '9999', 'year | null': null }, [0]);
  check('date_part', 'Utf8, Date32', 'Int32', { 'quarter | 2024-12-30': '4', 'quarter | 1969-12-31': '4', 'quarter | 0001-01-01': '1', 'quarter | 9999-12-31': '4', 'quarter | null': null }, [0]);
  check('date_part', 'Utf8, Date32', 'Int32', { 'month | 2024-12-30': '12', 'month | 1969-12-31': '12', 'month | 0001-01-01': '1', 'month | 9999-12-31': '12', 'month | null': null }, [0]);
  check('date_part', 'Utf8, Date32', 'Int32', { 'week | 2024-12-30': '1', 'week | 1969-12-31': '1', 'week | 0001-01-01': '1', 'week | 9999-12-31': '52', 'week | null': null }, [0]);
  check('date_part', 'Utf8, Date32', 'Int32', { 'day | 2024-12-30': '30', 'day | 1969-12-31': '31', 'day | 0001-01-01': '1', 'day | 9999-12-31': '31', 'day | null': null }, [0]);
  check('date_part', 'Utf8, Date32', 'Int32', { 'doy | 2024-12-30': '365', 'doy | 1969-12-31': '365', 'doy | 0001-01-01': '1', 'doy | 9999-12-31': '365', 'doy | null': null }, [0]);
  check('date_part', 'Utf8, Date32', 'Int32', { 'dow | 2024-12-30': '1', 'dow | 1969-12-31': '3', 'dow | 0001-01-01': '1', 'dow | 9999-12-31': '5', 'dow | null': null }, [0]);
  check('date_part', 'Utf8, Date32', 'Int32', { 'isodow | 2024-12-30': '1', 'isodow | 1969-12-31': '3', 'isodow | 0001-01-01': '1', 'isodow | 9999-12-31': '5', 'isodow | null': null }, [0]);
  check('date_part', 'Utf8, Date32', 'Int32', { 'isoyear | 2024-12-30': '2025', 'isoyear | 1969-12-31': '1970', 'isoyear | 0001-01-01': '1', 'isoyear | 9999-12-31': '9999', 'isoyear | null': null }, [0]);
  check('date_part', 'Utf8, Date32', 'Float64', { 'epoch | 1970-01-02': '86400.0', 'epoch | 1969-12-31': '-86400.0' }, [0]);
  check('date_part', 'Utf8, Date32', 'Int32', { 'hour | 2024-01-01': '0' }, [0]);
  check('date_part', 'Utf8, Timestamp(ns)', 'Int32', { 'hour | 2024-02-29T13:34:56.123456789': '13', 'hour | 1969-12-31T23:59:59.999999999': '23', 'hour | null': null }, [0]);
  check('date_part', 'Utf8, Timestamp(ns)', 'Int32', { 'minute | 2024-02-29T13:34:56.123456789': '34', 'minute | 1969-12-31T23:59:59.999999999': '59', 'minute | null': null }, [0]);
  check('date_part', 'Utf8, Timestamp(ns)', 'Int32', { 'second | 2024-02-29T13:34:56.123456789': '56', 'second | 1969-12-31T23:59:59.999999999': '59', 'second | null': null }, [0]);
  check('date_part', 'Utf8, Timestamp(ns)', 'Int32', { 'millisecond | 2024-02-29T13:34:56.123456789': '56123', 'millisecond | 1969-12-31T23:59:59.999999999': '59999', 'millisecond | null': null }, [0]);
  check('date_part', 'Utf8, Timestamp(ns)', 'Int32', { 'microsecond | 2024-02-29T13:34:56.123456789': '56123456', 'microsecond | 1969-12-31T23:59:59.999999999': '59999999', 'microsecond | null': null }, [0]);
  check('date_part', 'Utf8, Timestamp(ns)', 'Int64', { 'nanosecond | 2024-02-29T13:34:56.123456789': '56123456789', 'nanosecond | 1969-12-31T23:59:59.999999999': '59999999999', 'nanosecond | null': null }, [0]);
  check('date_part', 'Utf8, Timestamp(ns)', 'Float64', { 'epoch | 2024-02-29T13:34:56.123456789': '1709213696.1234567', 'epoch | 1969-12-31T23:59:59.999999999': '-1e-9', 'epoch | null': null }, [0]);
  check('date_part', 'Utf8, Timestamp(s, "America/New_York")', 'Int32', {
    'hour | 2024-03-10T06:59:59Z': '1', 'hour | 2024-03-10T07:00:00Z': '3', 'hour | 2024-11-03T05:30:00Z': '1', 'hour | 2024-11-03T06:30:00Z': '1',
  }, [0]);
  check('date_part', 'Utf8, Timestamp(s, "America/New_York")', 'Int32', { 'day | 2024-01-01T03:00:00Z': '31' }, [0]);
  check('date_part', 'Utf8, Timestamp(s, "America/New_York")', 'Int32', { 'timezone | 2024-01-01T03:00:00Z': '-18000' }, [0]);
  check('datepart', 'Utf8, Time64(ns)', 'Int32', { 'Second | 23:59:58.5': '58' }, [0]);
  check('date_part', 'Utf8, Interval(MonthDayNano)', 'Int32', { 'month | 1 year 2 months 3 days': '2' }, [0]);
  check('date_part', 'Utf8, Interval(MonthDayNano)', 'Float64', { 'epoch | 1 day 2 seconds': '86402.0' }, [0]);
  check('date_part', 'Utf8, Duration(s)', 'Int32', { 'day | 90000': '1' }, [0]);
  fails('date_part', 'Utf8, Date32', 'foo | 2024-01-01', "Execution error: Date part 'foo' not supported", [0]);
  check('date_part', 'Utf8, Utf8', 'Int32', { 'year | 2024-01-01': '2024' }, [0]);
});
test('date_trunc', () => {
  check('date_trunc', 'Utf8, Timestamp(ns)', 'Timestamp(ns)', { 'year | 2024-02-29T13:34:56.123456789': '2024-01-01T00:00:00', 'year | 1969-12-31T23:59:59.999999999': '1969-01-01T00:00:00', 'year | null': null }, [0]);
  check('date_trunc', 'Utf8, Timestamp(ns)', 'Timestamp(ns)', {
    'quarter | 2024-02-29T13:34:56.123456789': '2024-01-01T00:00:00', 'quarter | 1969-12-31T23:59:59.999999999': '1969-10-01T00:00:00', 'quarter | null': null,
  }, [0]);
  check('date_trunc', 'Utf8, Timestamp(ns)', 'Timestamp(ns)', {
    'month | 2024-02-29T13:34:56.123456789': '2024-02-01T00:00:00', 'month | 1969-12-31T23:59:59.999999999': '1969-12-01T00:00:00', 'month | null': null,
  }, [0]);
  check('date_trunc', 'Utf8, Timestamp(ns)', 'Timestamp(ns)', { 'week | 2024-02-29T13:34:56.123456789': '2024-02-26T00:00:00', 'week | 1969-12-31T23:59:59.999999999': '1969-12-29T00:00:00', 'week | null': null }, [0]);
  check('date_trunc', 'Utf8, Timestamp(ns)', 'Timestamp(ns)', { 'day | 2024-02-29T13:34:56.123456789': '2024-02-29T00:00:00', 'day | 1969-12-31T23:59:59.999999999': '1969-12-31T00:00:00', 'day | null': null }, [0]);
  check('date_trunc', 'Utf8, Timestamp(ns)', 'Timestamp(ns)', { 'hour | 2024-02-29T13:34:56.123456789': '2024-02-29T13:00:00', 'hour | 1969-12-31T23:59:59.999999999': '1969-12-31T23:00:00', 'hour | null': null }, [0]);
  check('date_trunc', 'Utf8, Timestamp(ns)', 'Timestamp(ns)', {
    'minute | 2024-02-29T13:34:56.123456789': '2024-02-29T13:34:00', 'minute | 1969-12-31T23:59:59.999999999': '1969-12-31T23:59:00', 'minute | null': null,
  }, [0]);
  check('date_trunc', 'Utf8, Timestamp(ns)', 'Timestamp(ns)', {
    'second | 2024-02-29T13:34:56.123456789': '2024-02-29T13:34:56', 'second | 1969-12-31T23:59:59.999999999': '1969-12-31T23:59:59', 'second | null': null,
  }, [0]);
  check('date_trunc', 'Utf8, Timestamp(ns)', 'Timestamp(ns)', {
    'millisecond | 2024-02-29T13:34:56.123456789': '2024-02-29T13:34:56.123', 'millisecond | 1969-12-31T23:59:59.999999999': '1969-12-31T23:59:59.999', 'millisecond | null': null,
  }, [0]);
  check('date_trunc', 'Utf8, Timestamp(ns)', 'Timestamp(ns)', {
    'microsecond | 2024-02-29T13:34:56.123456789': '2024-02-29T13:34:56.123456', 'microsecond | 1969-12-31T23:59:59.999999999': '1969-12-31T23:59:59.999999', 'microsecond | null': null,
  }, [0]);
  check('date_trunc', 'Utf8, Timestamp(s)', 'Timestamp(s)', { 'month | 1700-02-03T04:05:06': '1700-02-01T00:00:00' }, [0]);
  fails('date_trunc', 'Utf8, Timestamp(s)', 'month | 9999-12-31T23:59:59', 'Execution error: Timestamp 253402300799 out of range', [0]);
  check('datetrunc', 'Utf8, Timestamp(s, "America/New_York")', 'Timestamp(s, "America/New_York")', {
    'day | 2024-03-10T15:00:00Z': '2024-03-10T00:00:00-05:00', 'day | 2024-11-03T15:00:00Z': '2024-11-03T00:00:00-04:00', 'day | 1960-07-01T00:00:00Z': '1960-06-30T00:00:00-04:00',
  }, [0]);
  check('date_trunc', 'Utf8, Timestamp(s, "America/New_York")', 'Timestamp(s, "America/New_York")', {
    'hour | 2024-11-03T05:30:00Z': '2024-11-03T01:00:00-04:00', 'hour | 2024-11-03T06:30:00Z': '2024-11-03T01:00:00-05:00',
  }, [0]);
  check('date_trunc', 'Utf8, Date32', 'Timestamp(ns)', { 'month | 2024-02-29': '2024-02-01T00:00:00' }, [0]);
  check('date_trunc', 'Utf8, Utf8', 'Timestamp(ns)', { 'year | 2024-02-29': '2024-01-01T00:00:00' }, [0]);
  check('date_trunc', 'Utf8, Time64(us)', 'Time64(µs)', { 'hour | 13:34:56': '13:00:00' }, [0]);
  fails('date_trunc', 'Utf8, Timestamp(s)', 'fortnight | 2024-01-01', "Execution error: Unsupported date_trunc granularity: 'fortnight'. Supported granularities are: microsecond, millisecond, second, minute, hour, day, week, month, quarter, year", [0]);
});
test('date_bin', () => {
  check('date_bin', 'Interval(MonthDayNano), Timestamp(ns)', 'Timestamp(ns)', {
    '15 minutes | 2022-08-03T14:38:50': '2022-08-03T14:30:00', '1 day | 1969-12-31T23:00:00': '1969-12-31T00:00:00', '1 month | 2022-08-03T14:38:50': '2022-08-01T00:00:00',
    'null | 2022-08-03T14:38:50': null, '1 week | null': null,
  }, [0]);
  check('date_bin', 'Interval(MonthDayNano), Timestamp(s), Timestamp(s)', 'Timestamp(ns)', {
    '15 minutes | 2022-08-03T14:38:50 | 1970-01-01T00:05:00': '2022-08-03T14:35:00', '3 months | 2022-08-03T14:38:50 | 2022-01-31T00:00:00': '2022-07-31T00:00:00',
    '1 month | 2022-02-28T00:00:00 | 2020-01-31T00:00:00': '2022-02-28T00:00:00',
  }, [0, 2]);
  check('date_bin', 'Interval(MonthDayNano), Date32', 'Timestamp(ns)', { '1 week | 2022-08-03': '2022-07-28T00:00:00' }, [0]);
  check('date_bin', 'Interval(MonthDayNano), Time64(ns)', 'Time64(ns)', { '1 hour | 14:38:50': '14:00:00' }, [0]);
  fails('date_bin', 'Interval(MonthDayNano), Timestamp(ns)', '0 seconds | 2022-08-03T14:38:50', 'Execution error: DATE_BIN stride must be greater than zero', [0]);
  fails('date_bin', 'Interval(MonthDayNano), Timestamp(ns)', '1 month 1 day | 2022-08-03T14:38:50', 'This feature is not implemented: DATE_BIN stride does not support combination of month, day and nanosecond intervals', [0]);
});
test('to_char', () => {
  check('to_char', 'Timestamp(ns), Utf8', 'Utf8', {
    '2024-02-29T13:34:56.123456789 | %c': 'Thu Feb 29 13:34:56 2024', '2024-02-29T13:34:56.123456789 | %x %X %D %F %T %R %r': '02/29/24 13:34:56 02/29/24 2024-02-29 13:34:56 13:34 01:34:56 PM',
    '2024-02-29T13:34:56.123456789 | %v': '29-Feb-2024', '2024-02-29T13:34:56.123456789 | %Y %C %y %G %g %V %U %W %j %u %w %q': '2024 20 24 2024 24 09 08 09 060 4 4 1',
    '2024-02-29T13:34:56.123456789 | %a %A %b %B %h %e %k %l %I %p %P': 'Thu Thursday Feb February Feb 29 13  1 01 PM pm',
    '2024-02-29T13:34:56.123456789 | %f %.f %.3f %.6f %3f %6f %9f': '123456789 .123456789 .123 .123456 123 123456 123456789',
    '2024-02-29T13:34:56.123456789 | %s %% %-d %_d %0e': '1709213696 % 29 29 29',
  });
  check('date_format', 'Timestamp(s, "America/New_York"), Utf8', 'Utf8', { '2024-07-01T12:00:00Z | %z %:z %::z %Z %+': '-0400 -04:00 -04:00:00 -04:00 2024-07-01T08:00:00-04:00' }, [1]);
  check('to_char', 'Timestamp(s), Utf8', 'Utf8', { '1969-12-31T23:59:59 | %s': '-1', 'null | %Y': null, '2024-01-01T00:00:00 | null': null });
  check('to_char', 'Date32, Utf8', 'Utf8', { '2024-02-29 | %d.%m.%Y': '29.02.2024', '2024-02-29 | %Y %H:%M': '2024 00:00' });
  check('to_char', 'Time64(ns), Utf8', 'Utf8', { '13:34:56.5 | %H-%M-%S%.f': '13-34-56.500' });
  check('to_char', 'Duration(s), Utf8', 'Utf8', { '93784 | pretty': '1 days 2 hours 3 mins 4 secs', '93784 | iso8601': 'PT93784S' }, [1]);
  fails('to_char', 'Timestamp(s), Utf8', '2024-01-01T00:00:00 | %z', 'Arrow error: Cast error: Format error', [1]);
  fails('to_char', 'Timestamp(s), Utf8', '2024-01-01T00:00:00 | %Q', 'Arrow error: Cast error: Format error', [1]);
});
test('text to timestamps', () => {
  check('to_timestamp', 'Utf8', 'Timestamp(ns)', {
    '2024-02-29T13:34:56.123456789': '2024-02-29T13:34:56.123456789', '2024-02-29 13:34:56': '2024-02-29T13:34:56', '2024-02-29': '2024-02-29T00:00:00', '2024-02-29T13:34': '2024-02-29T13:34:00',
    '2024-02-29T13:34:56Z': '2024-02-29T13:34:56', '2024-02-29T13:34:56+05:30': '2024-02-29T08:04:56', '2024-07-01T00:00:00 America/New_York': '2024-07-01T04:00:00',
    '2024-03-10T02:30:00 America/New_York': '2024-03-10T07:30:00', '2024-11-03T01:30:00 America/New_York': '2024-11-03T06:30:00', '2024-01-01T00:00:60': '2024-01-01T00:01:00', 'null': null,
  });
  fails('to_timestamp', 'Utf8', '20240229', "Arrow error: Parser error: Error parsing timestamp from '20240229': timestamp must contain at least 10 characters");
  fails('to_timestamp', 'Utf8', '', "Arrow error: Parser error: Error parsing timestamp from '': timestamp must contain at least 10 characters");
  fails('to_timestamp', 'Utf8', 'yesterday', "Arrow error: Parser error: Error parsing timestamp from 'yesterday': timestamp must contain at least 10 characters");
  fails('to_timestamp', 'Utf8', '2024-02-30', "Arrow error: Parser error: Error parsing timestamp from '2024-02-30': error parsing date");
  fails('to_timestamp', 'Utf8', '2024-01-01T24:00:00', "Arrow error: Parser error: Error parsing timestamp from '2024-01-01T24:00:00': error parsing time");
  fails('to_timestamp', 'Utf8', '2024-01-01T00:00:00 Mars/Base', 'Arrow error: Parser error: Invalid timezone "Mars/Base": failed to parse timezone');
  fails('to_timestamp', 'Utf8', '1600-01-01', 'Execution error: The dates that can be represented as nanoseconds have to be between 1677-09-21T00:12:44.0 and 2262-04-11T23:47:16.854775804');
  check('to_timestamp', 'Utf8, Utf8', 'Timestamp(ns)', {
    '03:59:00.123456789 05-17-2023 | %H:%M:%S%.f %m-%d-%Y': '2023-05-17T03:59:00.123456789', '2023 12 25 05 PM | %Y %m %d %I %p': '2023-12-25T00:00:00', '1700000000 | %s': '2023-11-14T22:13:20',
    '2023-W01-1 | %G-W%V-%u': '2023-01-02T00:00:00', '2023-05-01 +0200 | %Y-%m-%d %z': '2023-05-01T00:00:00', '2023-05-01 10:00 -0800 | %Y-%m-%d %H:%M %z': '2023-05-01T18:00:00',
  });
  check('to_timestamp', 'Utf8, Utf8, Utf8', 'Timestamp(ns)', { '17/05/2023 | %Y-%m-%d | %d/%m/%Y': '2023-05-17T00:00:00' });
  fails('to_timestamp', 'Utf8, Utf8', '2023 | %Y', "Execution error: Error parsing timestamp from '2023' using format '%Y': input is not enough for unique date and time");
  fails('to_timestamp', 'Utf8, Utf8', '2023-13-01 | %Y-%m-%d', "Execution error: Error parsing timestamp from '2023-13-01' using format '%Y-%m-%d': input is out of range");
  fails('to_timestamp', 'Utf8, Utf8', '2023-05-01x | %Y-%m-%d', "Execution error: Error parsing timestamp from '2023-05-01x' using format '%Y-%m-%d': trailing input");
  check('to_timestamp_seconds', 'Utf8', 'Timestamp(s)', { '2024-02-29T13:34:56.9': '2024-02-29T13:34:56' });
  fails('to_timestamp_seconds', 'Utf8', '9999-12-31T23:59:59', 'Execution error: The dates that can be represented as nanoseconds have to be between 1677-09-21T00:12:44.0 and 2262-04-11T23:47:16.854775804');
  fails('to_timestamp_seconds', 'Utf8', '0001-01-01', 'Execution error: The dates that can be represented as nanoseconds have to be between 1677-09-21T00:12:44.0 and 2262-04-11T23:47:16.854775804');
  check('to_timestamp_millis', 'Utf8', 'Timestamp(ms)', { '2024-02-29T13:34:56.123456': '2024-02-29T13:34:56.123' });
  check('to_timestamp_micros', 'Utf8', 'Timestamp(µs)', { '1969-12-31T23:59:59.9999999': '1970-01-01T00:00:00' });
  check('to_timestamp_nanos', 'Utf8', 'Timestamp(ns)', { '2262-04-11T23:47:16.854775807': '2262-04-11T23:47:16.854775807' });
});
test('numbers and times to timestamps', () => {
  check('to_timestamp', 'Int64', 'Timestamp(ns)', { '1700000000': '2023-11-14T22:13:20', '-1': '1969-12-31T23:59:59', 'null': null });
  check('to_timestamp', 'Float64', 'Timestamp(ns)', { '1.5': '1970-01-01T00:00:01.500', '-0.25': '1969-12-31T23:59:59.750' });
  check('to_timestamp', 'Decimal128(12, 3)', 'Timestamp(ns)', { '1.5': '1970-01-01T00:00:01.500' });
  check('to_timestamp_seconds', 'Int64', 'Timestamp(s)', { '1700000000': '2023-11-14T22:13:20' });
  check('to_timestamp_millis', 'Int32', 'Timestamp(ms)', { '1500': '1970-01-01T00:00:01.500' });
  check('to_timestamp_micros', 'Int64', 'Timestamp(µs)', { '9007199254740993': '2255-06-05T23:47:34.740993' });
  check('to_timestamp_nanos', 'Int64', 'Timestamp(ns)', { '1700000000123456789': '2023-11-14T22:13:20.123456789' });
  fails('to_timestamp', 'Int64', '9223372036854775807', 'Execution error: Cannot cast Timestamp(s) value 9223372036854775807 to Timestamp(ns): converted value exceeds the representable i64 range');
  fails('to_timestamp', 'Boolean', 'true', 'Execution error: Unsupported data type Boolean for function to_timestamp');
  check('to_timestamp_seconds', 'Timestamp(ns)', 'Timestamp(s)', { '1969-12-31T23:59:59.5': '1970-01-01T00:00:00' });
  fails('to_timestamp', 'Date32', '2024-02-29', 'Execution error: Unsupported data type Date32 for function to_timestamp');
  check('to_timestamp_millis', 'Timestamp(s, "America/New_York")', 'Timestamp(ms)', { '2024-07-01T12:00:00Z': '2024-07-01T12:00:00' });
  check('from_unixtime', 'Int64', 'Timestamp(s)', { '1599572549': '2020-09-08T13:42:29', '-1': '1969-12-31T23:59:59', 'null': null });
  check('from_unixtime', 'Int64, Utf8', 'Timestamp(s, "America/New_York")', { '1599572549 | America/New_York': '2020-09-08T09:42:29-04:00', 'null | America/New_York': null }, [1]);
  check('from_unixtime', 'Int64, Utf8', 'Timestamp(s, "+05:30")', { '0 | +05:30': '1970-01-01T05:30:00+05:30' }, [1]);
  check('to_unixtime', 'Utf8', 'Int64', { '2020-09-08T12:00:00+00:00': '1599566400', '1960-01-01': '-315619200', 'null': null });
  check('to_unixtime', 'Utf8, Utf8', 'Int64', { '01-14-2023 01:01:30+05:30 | %m-%d-%Y %H:%M:%S%z': '1673638290' });
  check('to_unixtime', 'Timestamp(ns)', 'Int64', { '1969-12-31T23:59:59.5': '0' });
  check('to_unixtime', 'Float64', 'Int64', { '1.9': '1' });
  check('to_unixtime', 'Date32', 'Int64', { '1970-01-03': '172800' });
  fails('to_unixtime', 'Boolean', 'true', 'Execution error: Unsupported data type Boolean for function to_unixtime');
});
test('dates and times of day', () => {
  check('to_date', 'Utf8', 'Date32', { '2024-02-29': '2024-02-29', '20240229': '2024-02-29', '2024-02-29T23:59:59': '2024-02-29', 'null': null });
  fails('to_date', 'Utf8', '2023-02-29', 'Arrow error: Parser error: Unable to cast to Date32 for converting from i64 to i32 failed');
  check('to_date', 'Utf8, Utf8', 'Date32', { '29.2.2024 | %d.%m.%Y': '2024-02-29', '2024/060 | %Y/%j': '2024-02-29' });
  check('to_date', 'Int64', 'Date32', { '19782': '2024-02-29', '-1': '1969-12-31' });
  check('to_date', 'Timestamp(ns)', 'Date32', { '1969-12-31T23:59:59.5': '1969-12-31' });
  check('to_date', 'Float64', 'Date32', { '1.9': '1970-01-02' });
  check('to_time', 'Utf8', 'Time64(ns)', { '12:30:45': '12:30:45', '12:30:45.123456789': '12:30:45.123456789', '01:02': '01:02:00', 'null': null });
  fails('to_time', 'Utf8', '12:30:45 PM', 'Execution error: Error parsing \'12:30:45 PM\' as time. Tried formats: ["%H:%M:%S%.f", "%H:%M:%S", "%H:%M"]');
  fails('to_time', 'Utf8', '25:00:00', 'Execution error: Error parsing \'25:00:00\' as time. Tried formats: ["%H:%M:%S%.f", "%H:%M:%S", "%H:%M"]');
  check('to_time', 'Utf8, Utf8', 'Time64(ns)', { '09 05 07 PM | %I %M %S %p': '21:05:07', '143045 | %H%M%S': '14:30:45' }, [1]);
  fails('to_time', 'Utf8, Utf8', '12 | %H', 'Execution error: Error parsing \'12\' as time. Tried formats: ["%H"]', [1]);
  fails('to_time', 'Utf8, Utf8', '12:00 | %H:%M', 'Execution error: to_time format argument 2 must be a scalar, not an array');
  check('to_time', 'Timestamp(ns)', 'Time64(ns)', { '1969-12-31T23:59:59.5': '23:59:59.500' });
  check('make_date', 'Int32, Int32, Int32', 'Date32', { '2024 | 2 | 29': '2024-02-29', '-1 | 12 | 31': '-0001-12-31', 'null | 1 | 1': null, '1970 | null | 99': null });
  fails('make_date', 'Int32, Int32, Int32', '2023 | 2 | 29', 'Execution error: Unable to parse date from 2023, 2, 29');
  fails('make_date', 'Int32, Int32, Int32', '2023 | 13 | 1', "Execution error: Month value '13' is out of range");
  fails('make_date', 'Int32, Int32, Int32', '2023 | 0 | 1', "Execution error: Month value '0' is out of range");
  fails('make_date', 'Int32, Int32, Int32', '2023 | 1 | -1', "Execution error: Day value '-1' is out of range");
  fails('make_date', 'Int32, Int32, Int32', '300000 | 1 | 1', 'Execution error: Unable to parse date from 300000, 1, 1');
  check('make_date', 'Utf8, Utf8, Int64', 'Date32', { '2024 | 07 | 4': '2024-07-04' });
  check('make_time', 'Int32, Int32, Int32', 'Time32(s)', { '13 | 23 | 1': '13:23:01', '0 | 0 | 0': '00:00:00', '1 | null | 1': null });
  fails('make_time', 'Int32, Int32, Int32', '24 | 0 | 0', 'Execution error: Unable to parse time from 24, 0, 0');
  fails('make_time', 'Int32, Int32, Int32', '22 | 60 | 0', 'Execution error: Unable to parse time from 22, 60, 0');
  fails('make_time', 'Int32, Int32, Int32', '22 | 0 | 60', 'Execution error: Unable to parse time from 22, 0, 60');
  fails('make_time', 'Int32, Int32, Int32', '-1 | 0 | 0', "Execution error: Hour value '-1' is out of range");
});
test('time zones', () => {
  check('to_local_time', 'Timestamp(s, "America/New_York")', 'Timestamp(s)', {
    '2024-03-10T07:00:00Z': '2024-03-10T03:00:00', '2024-11-03T05:30:00Z': '2024-11-03T01:30:00', '2024-11-03T06:30:00Z': '2024-11-03T01:30:00', '1850-01-01T00:00:00Z': '1849-12-31T19:03:58',
    'null': null,
  });
  check('to_local_time', 'Timestamp(ns, "+05:30")', 'Timestamp(ns)', { '1969-12-31T23:59:59.5Z': '1970-01-01T05:29:59.500' });
  check('to_local_time', 'Timestamp(ms)', 'Timestamp(ms)', { '2024-01-01T00:00:00': '2024-01-01T00:00:00' });
  check('timezone', 'Utf8, Timestamp(s)', 'Timestamp(s, "America/New_York")', {
    'America/New_York | 2024-07-01T12:00:00': '2024-07-01T12:00:00-04:00', 'America/New_York | 2024-03-10T02:30:00': '2024-03-10T03:30:00-04:00',
    'America/New_York | 2024-11-03T01:30:00': '2024-11-03T01:30:00-05:00', 'America/New_York | null': null,
  }, [0]);
  check('timezone', 'Utf8, Timestamp(ns, "UTC")', 'Timestamp(ns)', { 'Asia/Kolkata | 2024-07-01T12:00:00Z': '2024-07-01T17:30:00' }, [0]);
  check('timezone', 'Utf8, Utf8', 'Timestamp(ns, "+05:30")', { '+05:30 | 2024-07-01T12:00:00': '2024-07-01T12:00:00+05:30' }, [0]);
  fails('timezone', 'Utf8, Timestamp(s)', 'Nowhere | 2024-07-01T12:00:00', 'Arrow error: Parser error: Invalid timezone "Nowhere": failed to parse timezone', [0]);
  fails('timezone', 'Utf8, Timestamp(s)', 'null | 2024-07-01T12:00:00', 'Execution error: timezone requires its first argument (the timezone) to be a constant, non-empty string', [0]);
});
test('the clock of the session', () => {
  // The session starts at 2023-11-14T22:13:20.123456789Z.
  const text = (name: string): Outcome => runOurs({ fn: find(name), types: [], rows: [[]] });
  assert.deepEqual(text('now'), { type: 'Timestamp(ns)', rows: ['2023-11-14T22:13:20.123456789'] });
  assert.deepEqual(text('current_date'), { type: 'Date32', rows: ['2023-11-14'] });
  assert.deepEqual(text('current_time'), { type: 'Time64(ns)', rows: ['22:13:20.123456789'] });
  const info: SimplifyInfo = { session: { ...session, timeZone: '+05:30' }, typeOf: () => D.Null, nullable: () => false };
  const [date, time] = ['current_date', 'current_time'].map((n) => find(n).simplify!([], info)!);
  assert.deepEqual([date!.kind, date!.outName, time!.outName], ['literal', 'Date32("2023-11-15")', 'Time64Nanosecond("13400123456789")']);
});
test('the time zone of the session', () => {
  const fs = datetimeFunctionsFor('America/New_York'), run = (name: string, value: string): unknown => {
    const f = fs.find((x) => x.name === name)!, v = Scalar.utf8(value), type = f.returnType({ types: [D.Utf8], fields: [], scalars: [v] }), r = f.invoke([v], { n: 1, returnType: type, session: { ...session, timeZone: 'America/New_York' } } as never) as Scalar;
    return [typeToString(r.type), Number(r.value)];
  };
  assert.deepEqual(run('to_timestamp_seconds', '2024-07-01T00:00:00'), ['Timestamp(s, "America/New_York")', 1719806400]);
  assert.deepEqual(run('to_timestamp_seconds', '2024-03-10T02:30:00'), ['Timestamp(s, "America/New_York")', 1710055800]);
  assert.deepEqual(run('to_unixtime', '2024-07-01T00:00:00'), ['Int64', 1719806400]);
});
test('columns stored as numbers, as BigInts or as positions into a dictionary', () => {
  const t = D.Timestamp('Nanosecond'), ticks = [1_709_213_696_123_456_789n, -1n], part = (v: Vector, p: string): unknown[] => [...(find('date_part').invoke([Scalar.utf8(p), v], { n: v.length, returnType: D.Int32 } as never) as Vector)];
  const big = new Vector(t, 2, BigInt64Array.from(ticks)), small = new Vector(t, 2, Float64Array.of(86_400_000_000_000, -1));
  assert.deepEqual([part(big, 'year'), part(big, 'second'), part(small, 'day'), part(small, 'hour')], [[2024, 1969], [56, 59], [2, 31], [0, 23]]);
  assert.deepEqual(part(Vector.encoded(t, Int32Array.of(1, 0, 1), big, Uint8Array.of(1, 1, 0)), 'year'), [1969, 2024, null]);
  const day = find('date_trunc').invoke([Scalar.utf8('day'), big], { n: 2, returnType: t } as never) as Vector;
  assert.deepEqual([...day].map(BigInt as never), [1_709_164_800_000_000_000n, -86_400_000_000_000n]);
});
test('intervals move the wall clock of a zone', () => {
  const plus = (seconds: number, interval: string): string => formatTimestamp(addInterval(BigInt(seconds), 'Second', 'America/New_York', parseInterval(interval)), 'Second', 'America/New_York', null);
  assert.equal(plus(1_709_992_800, '1 day'), '2024-03-10T09:00:00-04:00');
  assert.equal(plus(1_709_992_800, '24 hours'), '2024-03-10T10:00:00-04:00');
  assert.equal(plus(1_706_720_400, '1 month 1 day'), '2024-03-01T12:00:00-05:00');
  // 02:30 does not exist on 2024-03-10.
  assert.throws(() => plus(1_709_969_400, '1 day'), { message: 'Arrow error: Compute error: Timestamp out of range' });
});
test('agrees with DataFusion', { skip: python === '' }, () => {
  // Some functions want constant text written as a plain literal.
  const theirs = oracle(done.map(([c]) => toSql(c).replace(/arrow_cast\(('(?:[^']|'')*'), 'Utf8'\)/g, '$1')));
  theirs.forEach((r, i) => {
    const [c, want] = done[i]!, label = toSql(c);
    if ('error' in r) assert.ok('error' in want && r.error.includes(want.error), `${label}: ${r.error}`);
    else assert.deepEqual({ type: r.cols[0]![0], rows: r.cols[1] }, want, label);
  });
});
