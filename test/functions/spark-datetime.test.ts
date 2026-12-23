import { test } from 'node:test';
import assert from 'node:assert/strict';
import { sparkZone } from '../../src/functions/spark/timezone.ts';
import { check, column, fails, nullable, type Cell } from '../support/spark.ts';

const US = 'Timestamp(µs)', UTC = 'Timestamp(µs, "UTC")';

test('date_add and date_sub', async () => {
  for (const t of ['Int8', 'Int16', 'Int32']) {
    await check(`date_add(Date32, ${t})`, 'Date32', { '2016-07-30 | 1': '2016-07-31', '2016-02-28 | 2': '2016-03-01', '1970-01-01 | -1': '1969-12-31', 'null | 1': null, '2016-07-30 | null': null });
    await check(`date_sub(Date32, ${t})`, 'Date32', { '2016-07-30 | 1': '2016-07-29', '2016-03-01 | -1': '2016-03-02', 'null | 1': null, '2016-07-30 | null': null });
  }
  await check('dateadd(Date32, Int32)', 'Date32', { '2016-07-30 | 31': '2016-08-30' });
  // Dates wrap around.
  assert.deepEqual(await column("SELECT date_add(arrow_cast(2147483647, 'Date32'), 1::int) = arrow_cast(-2147483648, 'Date32')"), { type: 'Boolean', rows: ['true'] });
  for (const f of ['date_add', 'date_sub']) nullable(`${f}(Date32, Int8)`, false, true);
});

test('date_diff, add_months and unix_date', async () => {
  await check('date_diff(Date32, Date32)', 'Int32', { '2009-07-31 | 2009-07-30': '1', '2009-07-30 | 2009-07-31': '-1', '2000-03-01 | 2000-02-01': '29', 'null | 2009-07-30': null, '2009-07-30 | null': null });
  await check('datediff(Timestamp(µs), Utf8)', 'Int32', { '2009-07-31T23:59:59 | 2009-07-30': '1' });
  await check('add_months(Date32, Int32)', 'Date32', { '2016-08-31 | 1': '2016-09-30', '2016-02-29 | 12': '2017-02-28', '2016-01-31 | -1': '2015-12-31', 'null | 1': null, '2016-08-31 | null': null });
  await check('unix_date(Date32)', 'Int32', { '1970-01-02': '1', '1969-12-31': '-1', null: null });
});

test('date_part', async () => {
  await check('date_part(Utf8, Timestamp(µs))', 'Int32', {
    'YEAR | 2019-08-12T01:00:00.123456': '2019', 'quarter | 2019-08-12T01:00:00': '3', 'Month | 2019-08-12T01:00:00': '8', 'week | 2019-08-12T01:00:00': '33', 'day | 2019-08-12T01:00:00': '12',
    'doy | 2019-08-12T01:00:00': '224', 'dow | 2019-08-11T01:00:00': '1', 'dayofweek | 2019-08-12T01:00:00': '2', 'dow_iso | 2019-08-11T01:00:00': '7', 'dayofweek_iso | 2019-08-12T01:00:00': '1',
    'yearofweek | 2021-01-01T00:00:00': '2020', 'hour | 2019-08-12T13:00:00': '13', 'minute | 2019-08-12T13:14:00': '14', 'second | 2019-08-12T13:14:15.9': '15', 'year | null': null,
  }, { constants: [0] });
  await check('datepart(Utf8, Date32)', 'Int32', { 'dow | 1970-01-01': '5', 'year_iso | 1970-01-01': '1970' }, { constants: [0] });
  await fails('date_part(Utf8, Utf8)', 'year | 2020-02-29', "Function 'date_part' requires Timestamp, but received String", { constants: [0] });
  assert.deepEqual(await column("SELECT extract(dow FROM DATE '2019-08-11')"), { type: 'Int32', rows: ['1'] });
  await fails('date_part(Utf8, Date32)', 'null | 1970-01-01', 'First argument of `DATE_PART` must be non-null scalar Utf8', { constants: [0] });
  await fails('date_part(Utf8, Date32)', 'eon | 1970-01-01', "Date part 'eon' not supported", { constants: [0] });
});

test('date_trunc, trunc and time_trunc', async () => {
  const at = '2015-03-05T09:32:05.123456', units: Record<string, string> = {
    YEAR: '2015-01-01T00:00:00', yyyy: '2015-01-01T00:00:00', yy: '2015-01-01T00:00:00', quarter: '2015-01-01T00:00:00', month: '2015-03-01T00:00:00', MM: '2015-03-01T00:00:00', mon: '2015-03-01T00:00:00',
    week: '2015-03-02T00:00:00', day: '2015-03-05T00:00:00', DD: '2015-03-05T00:00:00', hour: '2015-03-05T09:00:00', minute: '2015-03-05T09:32:00', second: '2015-03-05T09:32:05', millisecond: '2015-03-05T09:32:05.123', microsecond: at,
  };
  await check('date_trunc(Utf8, Timestamp(µs))', US, Object.fromEntries(Object.entries(units).map(([u, r]) => [`${u} | ${at}`, r])), { constants: [0] });
  await check('date_trunc(Utf8, Timestamp(µs))', US, { 'day | null': null }, { constants: [0] });
  await fails('date_trunc(Utf8, Timestamp(µs))', `null | ${at}`, 'First argument of `DATE_TRUNC` must be non-null scalar Utf8', { constants: [0] });
  // Truncated by the wall clock of the session.
  await check('date_trunc(Utf8, Timestamp(µs, "UTC"))', UTC, { 'day | 2024-07-02T03:00:00Z': '2024-07-01T00:00:00Z' }, { constants: [0], zone: 'America/New_York' });
  await check('trunc(Date32, Utf8)', 'Date32', { '2019-08-04 | week': '2019-07-29', '2019-08-04 | quarter': '2019-07-01', '2019-08-04 | MM': '2019-08-01', '2019-08-04 | YEAR': '2019-01-01', 'null | year': null }, { constants: [1] });
  await fails('trunc(Date32, Utf8)', '2019-08-04 | hour', 'The format argument of `TRUNC` must represent a year, month, day, week, or quarter.', { constants: [1] });
  await fails('trunc(Date32, Utf8)', '2019-08-04 | null', 'Second argument of `TRUNC` must be non-null scalar Utf8', { constants: [1] });
  await check('time_trunc(Utf8, Time64(µs))', 'Time64(µs)', { 'HOUR | 09:32:05.359': '09:00:00', 'minute | 09:32:05.359': '09:32:00', 'second | 09:32:05.359': '09:32:05', 'millisecond | 09:32:05.359123': '09:32:05.359', 'hour | null': null }, { constants: [0] });
});

test('hour, minute, second', async () => {
  for (const [f, a, b] of [['hour', '14', '23'], ['minute', '30', '59'], ['second', '45', '59']] as const) {
    for (const u of ['s', 'ms', 'µs', 'ns']) await check(`${f}(Timestamp(${u}))`, 'Int32', { '2024-01-15T14:30:45': a, '1969-12-31T23:59:59': b, null: null });
  }
  await check('hour(Timestamp(µs, "Asia/Kolkata"))', 'Int32', { '2024-01-15T00:00:00Z': '5' });
  await fails('minute(Utf8)', '2024-01-15 14:30:45', "Function 'minute' requires Timestamp, but received String");
});

test('monthname, weekday, last_day, next_day', async () => {
  await check('monthname(Date32)', 'Utf8', { '2008-02-20': 'Feb', '1969-12-31': 'Dec', null: null });
  await check('monthname(Timestamp(ns))', 'Utf8', { '2008-05-20T01:02:03': 'May' });
  await check('weekday(Date32)', 'Int32', { '2024-01-01': '0', '2024-01-06': '5', '2024-01-07': '6', '1969-12-31': '2', '2024-03-15': '4', null: null });
  nullable('weekday(Date32)', false, true);
  await check('last_day(Date32)', 'Date32', { '1970-01-01': '1970-01-31', '2024-02-01': '2024-02-29', '1900-02-28': '1900-02-28', '1969-12-31': '1969-12-31', null: null });
  nullable('last_day(Date32)', false, true);
  await check('next_day(Date32, Utf8)', 'Date32', {
    '2015-01-14 | TU': '2015-01-20', '2015-01-14 | wed': '2015-01-21', '2015-01-14 | Thursday': '2015-01-15', '1969-12-29 | SUN': '1970-01-04', '2015-01-14 |  MO ': null, '2015-01-14 | xx': null, '2015-01-14 | ': null, 'null | MO': null, '2015-01-14 | null': null,
  });
  nullable('next_day(Date32, Utf8)', true, true);
  assert.deepEqual(await column("SELECT arrow_cast(next_day(arrow_cast(x, 'Date32'), d), 'Int32') FROM (VALUES (95026236, 'Mon'), (95026230, 'Tue')) t(x, d)"), { type: 'Int32', rows: ['95026243', '95026237'] });
});

test('unix_seconds, unix_millis, unix_micros', async () => {
  const table = (digits: number, past: string): Record<string, Cell> => ({ '1970-01-01T00:00:01': `1${'0'.repeat(digits)}`, '1969-12-31T23:59:59.9999995': past, null: null });
  await check('unix_seconds(Timestamp(ns))', 'Int64', table(0, '-1'));
  await check('unix_millis(Timestamp(ns))', 'Int64', table(3, '-1'));
  await check('unix_micros(Timestamp(ns))', 'Int64', table(6, '-1'));
  await check('unix_micros(Timestamp(s))', 'Int64', { '2262-04-11T23:47:16': '9223372036000000', '0001-01-01T00:00:00': '-62135596800000000' });
  await check('unix_seconds(Timestamp(µs, "+01:00"))', 'Int64', { '1970-01-01T00:00:00Z': '0' });
});

test('make_dt_interval', async () => {
  const f = 'make_dt_interval(Int32, Int32, Int32, Float64)', t = 'Duration(µs)', zero = '0 days 0 hours 0 mins 0.000000 secs';
  await check(f, t, {
    '1 | 12 | 30 | 1.001001': '1 days 12 hours 30 mins 1.001001 secs', '1 | -24 | 0 | 0': zero, '-1 | 24 | 0 | 0': zero, '0 | 1 | -60 | 0': zero, '0 | 0 | -1 | 60': zero,
    '0 | 0 | 0 | 0.9999995': '0 days 0 hours 0 mins 1.000000 secs', '0 | 0 | 0 | 0.9999994': '0 days 0 hours 0 mins 0.999999 secs', '0 | 0 | 0 | -0.9999995': '0 days 0 hours 0 mins -1.000000 secs', '0 | 0 | 0 | -0.0000005': '0 days 0 hours 0 mins -0.000001 secs',
    'null | 1 | 1 | 1': null, '1 | null | 1 | 1': null, '1 | 1 | null | 1': null, '1 | 1 | 1 | null': null, '1 | 1 | 1 | NaN': null, '1 | 1 | 1 | inf': null, '1 | 1 | 1 | -inf': null,
    '2147483647 | 1 | 1 | 1': null, '0 | 2147483647 | 0 | 0': null, '0 | 0 | 0 | 1e19': null,
  });
  await check('make_dt_interval()', t, { '': zero });
  await check('make_dt_interval(Int32)', t, { 2: '2 days 0 hours 0 mins 0.000000 secs' });
  await check('make_dt_interval(Int32, Int32)', t, { '0 | 25': '1 days 1 hours 0 mins 0.000000 secs' });
  nullable(f, false, true);
});

test('make_interval', async () => {
  const f = 'make_interval(Int32, Int32, Int32, Int32, Int32, Int32, Float64)', t = 'Interval(MonthDayNano)', row = (...x: (string | number | null)[]): string => x.map(String).join(' | ');
  await check(f, t, {
    [row(1, 2, 3, 4, 5, 6, 7.891)]: '14 mons 25 days 5 hours 6 mins 7.891000000 secs', [row(-1, 12, 1, -7, 1, -60, 0)]: '0 secs', [row(0, 0, 0, 0, 0, 0, -0.5)]: '-0.500000000 secs',
    [row(null, 1, 1, 1, 1, 1, 1)]: null, [row(1, 1, 1, 1, 1, 1, null)]: null, [row(1, 1, 1, 1, 1, 1, 'inf')]: null, [row(1, 1, 1, 1, 1, 1, 'NaN')]: null,
    [row(2147483647, 1, 0, 0, 0, 0, 0)]: null, [row(0, 0, 2147483647, 0, 0, 0, 0)]: null, [row(0, 0, 0, 0, 2147483647, 1, 1)]: null,
  });
  await check('make_interval()', t, { '': '0 secs' });
  await check('make_interval(Int32, Int32)', t, { '1 | 1': '13 mons' });
});

test('from_utc_timestamp and to_utc_timestamp', async () => {
  await check(`from_utc_timestamp(${US}, Utf8)`, US, {
    '2016-08-31T00:00:00 | Asia/Seoul': '2016-08-31T09:00:00', '2024-07-01T00:00:00 | PST': '2024-06-30T17:00:00', '2024-01-01T00:00:00 | PST': '2023-12-31T16:00:00', '1970-01-01T00:00:00 | GMT+1': '1970-01-01T01:00:00',
    '1970-01-01T00:00:00 | Etc/GMT+1': '1969-12-31T23:00:00', '1969-12-31T23:59:59.999999 | +00:00:01': '1970-01-01T00:00:00.999999', 'null | invalid': null, '2016-08-31T00:00:00 | null': null,
  });
  await check(`from_utc_timestamp(${UTC}, Utf8View)`, UTC, { '2016-08-31T00:00:00Z | Asia/Seoul': '2016-08-31T09:00:00Z' });
  await check(`to_utc_timestamp(${US}, Utf8)`, US, { '2016-08-31T00:00:00 | Asia/Seoul': '2016-08-30T15:00:00', '2024-07-01T00:00:00 | America/New_York': '2024-07-01T04:00:00', 'null | UTC': null, '2016-08-31T00:00:00 | null': null });
  await fails(`from_utc_timestamp(${US}, Utf8)`, '2016-08-31T00:00:00 | ROC', "`from_utc_timestamp`: invalid timezone 'ROC': ");
  await fails(`to_utc_timestamp(${US}, Utf8)`, '2016-08-31T00:00:00 | nowhere', "`to_utc_timestamp`: invalid timezone 'nowhere': ");
});

test('names of time zones', () => {
  const offset = (zone: string, seconds = 0): number => sparkZone(zone).offsetAtUtc(seconds);
  const offsets: Record<string, number> = {
    '+0': 0, '-00': 0, '+1': 3600, '-01': -3600, '+0102': 3720, '-01:02': -3720, '+1:02': 3720, '+01:2': 3720, '+1:2': 3720, '+010203': 3723, '-01:02:03': -3723, '+1:02:03': 3723, '+00:00:01': 1, '-000001': -1, '+18:00': 64800, '-180000': -64800,
  };
  for (const prefix of ['', 'UTC', 'GMT', 'UT']) {
    for (const [o, seconds] of Object.entries(offsets)) assert.equal(offset(prefix + o), seconds, prefix + o);
    for (const o of ['+', '-', '+19', '-18:00:01', '+18:01', '+01:60', '+01:99', '+01:00:60', '+1:2:03', '+01:02:3', '+123', '+12345', '+001:00', '+01:', '+:01', '+01::00', '+01:00:00:00', '+01:00 ', '+０1', '+01:٠0', '++01', '--01']) assert.throws(() => sparkZone(prefix + o), prefix + o);
  }
  for (const z of ['Z', 'UTC', 'GMT', 'UT', 'GMT0', 'Etc/UTC']) assert.equal(offset(z), 0, z);
  assert.equal(offset('Etc/GMT+1'), -3600);
  for (const z of ['', ' ', 'utc', 'pst', 'PDT', 'ROC', 'America/Unknown', 'SystemV/PST9PDT', ' UTC']) assert.throws(() => sparkZone(z), z);
  const short: Record<string, string> = {
    ACT: 'Australia/Darwin', AET: 'Australia/Sydney', AGT: 'America/Argentina/Buenos_Aires', ART: 'Africa/Cairo', AST: 'America/Anchorage', BET: 'America/Sao_Paulo', BST: 'Asia/Dhaka', CAT: 'Africa/Harare', CNT: 'America/St_Johns', CST: 'America/Chicago',
    CTT: 'Asia/Shanghai', EAT: 'Africa/Addis_Ababa', ECT: 'Europe/Paris', IET: 'America/Indiana/Indianapolis', IST: 'Asia/Kolkata', JST: 'Asia/Tokyo', MIT: 'Pacific/Apia', NET: 'Asia/Yerevan', NST: 'Pacific/Auckland', PLT: 'Asia/Karachi',
    PNT: 'America/Phoenix', PRT: 'America/Puerto_Rico', PST: 'America/Los_Angeles', SST: 'Pacific/Guadalcanal', VST: 'Asia/Ho_Chi_Minh', EST: '-05:00', HST: '-10:00', MST: '-07:00',
  };
  for (const [a, b] of Object.entries(short)) for (const t of [1_704_067_200, 1_719_792_000]) assert.equal(offset(a, t), offset(b, t), a);
  const changes = [['1900-04-29', 0, 1], ['1974-01-06', 0, 1], ['1974-11-24', 1, 0], ['1975-02-23', 0, 1], ['2024-04-28', 0, 1], ['2024-10-27', 1, 0]] as const;
  for (const [z, hours] of [['SystemV/AST4ADT', -4], ['SystemV/EST5EDT', -5], ['SystemV/CST6CDT', -6], ['SystemV/MST7MDT', -7], ['SystemV/PST8PDT', -8], ['SystemV/YST9YDT', -9]] as const) {
    for (const [day, before, after] of changes) {
      const at = Date.parse(`${day}T02:00:00Z`) / 1000 - (hours + before) * 3600;
      assert.deepEqual([offset(z, at - 1), offset(z, at)], [(hours + before) * 3600, (hours + after) * 3600], `${z} on ${day}`);
    }
    assert.equal(offset(z, Date.parse('1899-07-01T00:00:00Z') / 1000), hours * 3600);
    assert.equal(offset(z.slice(0, -3), 1_719_792_000), hours * 3600);
  }
  assert.equal(offset('SystemV/HST10', 1_719_792_000), -10 * 3600);
});
