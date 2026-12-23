// Ported from the datafusion-spark crate of Apache DataFusion (Apache-2.0).
import { DataType as D, Field, typeEquals, typeToString, unitPerSecond, type DataType, type TimeUnit, type TimestampType } from '../../arrow/datatype.ts';
import { Scalar, Vector, andValidity, concat, toVector, type Datum, type NumData, type WideData } from '../../arrow/vector.ts';
import { mapWide } from '../../arrow/arith.ts';
import { castVector } from '../../arrow/cast.ts';
import { BinaryExpr, CastExpr, LiteralExpr, ScalarFnExpr, type Expr } from '../../logical/expr.ts';
import { DataFusionError, execErr, internalErr, planErr } from '../../util/errors.ts';
import { I64_MAX, I64_MIN, MAX_SAFE } from '../../util/num.ts';
import { DAY_SECONDS, IntervalValue, daysFromCivil, floorDivBig, getZone, type Zone } from '../../util/time.ts';
import { MAX_DAY, MIN_DAY, PARTS, civil, clock, datetimeFunctions as standard, field, fitsNanos, fromSeconds, inCalendar, literalText, onColumn, toWallTime, wallTime } from '../datetime.ts';
import { mapStrict } from '../kernels.ts';
import { each2, roundAway } from '../math.ts';
import { exactly, implicitly, native, sig, signature, type Signature } from '../signature.ts';
import type { CallContext, FunctionDoc, ReturnArgs, ScalarFunction, SimplifyInfo } from '../types.ts';
import { docs, nullableLike } from './support.ts';
import { sparkZone } from './timezone.ts';

const doc = docs('Time and Date Functions');
const MICROS = D.Timestamp('Microsecond');
const text = exactly(native.String), instant = exactly('Timestamp'), date = exactly(native.Date);
const dateLike = implicitly(native.Date, [native.String, 'Timestamp'], native.Date);
const timestampLike = implicitly('Timestamp', [native.String], native.Timestamp('Microsecond'));
const int32 = implicitly(native.Int32, ['Integer'], native.Int32), float64 = implicitly(native.Float64, ['Numeric'], native.Float64);

/** A function whose result can be null only when an argument can. */
function define(name: string, sigs: Signature, type: DataType | ((a: ReturnArgs) => DataType), description: FunctionDoc, rest: Pick<ScalarFunction, 'invoke'> & Partial<ScalarFunction>): ScalarFunction {
  const returnType = typeof type === 'function' ? type : (): DataType => type;
  return { name, signature: sigs, returnType, returnField: (a) => nullableLike(name, returnType(a), a), doc: description, ...rest };
}

// ------------------------------------------------------------------------------------------- calls of other functions

const call = (name: string, ...args: Expr[]): Expr => new ScalarFnExpr(standard.find((f) => f.name === name)!, args);
const cast = (e: Expr, t: DataType, info: SimplifyInfo): Expr => (typeEquals(info.typeOf(e), t) ? e : new CastExpr(e, new Field('', t, true), false));
const word = (s: string): Expr => new LiteralExpr(Scalar.utf8(s));
/** A function that planning always replaces, so that it never runs. */
const replaced = (message: string, simplify: (args: readonly Expr[], info: SimplifyInfo) => Expr): Pick<ScalarFunction, 'invoke' | 'simplify'> => ({ simplify, invoke: () => { throw internalErr(message); } });

const add_months = define('add_months', signature(sig.exact(D.Date32, D.Int32)), D.Date32, doc('Returns the date that is `months` months after `date`.', 'add_months(date, months)', "SELECT add_months('2016-08-31', 1);"),
  replaced('invoke should not be called on a simplified add_months() function', ([d, months], info) => new BinaryExpr(d!, '+', cast(months!, D.Interval('YearMonth'), info))));
const date_diff = define('date_diff', signature(sig.coercible(dateLike, dateLike)), D.Int32, doc('Returns the number of days from `start` to `end`.', 'date_diff(end, start)', "SELECT date_diff('2009-07-31', '2009-07-30');"), {
  aliases: ['datediff'],
  ...replaced('Apache Spark `date_diff` should have been simplified to standard subtraction', ([end, start], info) => cast(new BinaryExpr(cast(end!, D.Date32, info), '-', cast(start!, D.Date32, info)), D.Int32, info)),
});

const SPARK_PARTS: Readonly<Record<string, string>> = { yearofweek: 'isoyear', year_iso: 'isoyear', dayofweek: 'dow1', dow: 'dow1', dayofweek_iso: 'isodow', dow_iso: 'isodow' };
const date_part = define('date_part', signature(sig.oneOf(sig.coercible(text, instant), sig.coercible(text, date))), D.Int32, doc('Returns a part of a date or timestamp.', 'date_part(field, source)', "SELECT date_part('YEAR', timestamp '2019-08-12 01:00:00.123456');"), {
  aliases: ['datepart'], returnField: () => new Field('date_part', D.Int32, true),
  ...replaced('spark date_part should have been simplified to standard date_part', ([part, d]) => {
    const p = literalText(part!)?.toLowerCase();
    if (p === undefined) throw internalErr('First argument of `DATE_PART` must be non-null scalar Utf8');
    return call('date_part', word(SPARK_PARTS[p] ?? p), d!);
  }),
});

const UNITS: Readonly<Record<string, string>> = { yy: 'year', yyyy: 'year', mm: 'month', mon: 'month' };
const date_trunc = define('date_trunc', signature(sig.coercible(text, timestampLike)), (a) => a.types[1]!, doc('Truncates a timestamp to a unit.', 'date_trunc(fmt, ts)', "SELECT date_trunc('YEAR', '2015-03-05T09:32:05.359');"),
  replaced('spark date_trunc should have been simplified to standard date_trunc', ([fmt, ts], info) => {
    const lower = literalText(fmt!)?.toLowerCase(), t = info.typeOf(ts!), zone = info.session.timeZone;
    if (lower === undefined) throw planErr('First argument of `DATE_TRUNC` must be non-null scalar Utf8');
    const unit = lower === 'dd' ? 'day' : (UNITS[lower] ?? lower);
    // Below a minute no time zone matters.
    if (unit === 'second' || unit === 'millisecond' || unit === 'microsecond') return call('date_trunc', word(unit), ts!);
    if (t.kind !== 'Timestamp') throw planErr(`Second argument of \`DATE_TRUNC\` must be Timestamp, got ${typeToString(t)}`);
    const zoned = zone === null ? ts! : cast(ts!, D.Timestamp('Microsecond', zone), info);
    return call('date_trunc', word(unit), cast(call('to_local_time', zoned), t, info));
  }));
const time_trunc = define('time_trunc', signature(sig.coercible(text, exactly('Time'))), (a) => a.types[1]!, doc('Truncates a time to a unit.', 'time_trunc(unit, expr)', "SELECT time_trunc('HOUR', TIME '09:32:05.359');"),
  replaced('spark time_trunc should have been simplified to standard date_trunc', (args) => {
    if (literalText(args[0]!) === null) throw planErr('First argument of `TIME_TRUNC` must be non-null scalar Utf8');
    return call('date_trunc', ...args);
  }));
const trunc = define('trunc', signature(sig.coercible(implicitly(native.Date, [native.String], native.Date), text)), (a) => a.types[0]!, doc('Truncates a date to a unit.', 'trunc(date, fmt)', "SELECT trunc('2019-08-04', 'week');"),
  replaced('spark trunc should have been simplified to standard date_trunc', ([d, fmt], info) => {
    const lower = literalText(fmt!)?.toLowerCase();
    if (lower === undefined) throw planErr('Second argument of `TRUNC` must be non-null scalar Utf8');
    const unit = UNITS[lower] ?? lower;
    if (!['Year', 'Quarter', 'Month', 'Week', 'Day'].includes(PARTS.get(unit) ?? '')) throw planErr('The format argument of `TRUNC` must represent a year, month, day, week, or quarter.');
    return cast(call('date_trunc', word(unit), cast(d!, D.Timestamp('Nanosecond'), info)), info.typeOf(d!), info);
  }));

// ------------------------------------------------------------------------------------------------------------ unix_*

const unix_date = define('unix_date', signature(sig.coercible(date)), D.Int32, doc('Returns the number of days since 1970-01-01.', 'unix_date(date)', "SELECT unix_date(DATE('1970-01-02'));"),
  replaced('invoke_with_args should not be called on SparkUnixDate', ([d], info) => cast(cast(d!, D.Date32, info), D.Int32, info)));
/** Divides ticks and rounds down. */
function floorDivide(v: Vector, by: number): Vector {
  const n = v.length, d = v.data as WideData;
  if (d instanceof Float64Array) { const out = new Float64Array(n); for (let i = 0; i < n; i++) out[i] = Math.floor(d[i]! / by); return new Vector(D.Int64, n, out, v.validity); }
  return mapWide(D.Int64, n, v.validity, (i) => floorDivBig(BigInt(d[i]!), BigInt(by)));
}
function unixTime(name: string, unit: TimeUnit, what: string): ScalarFunction {
  /** How many ticks of a finer timestamp make one of the result, or null when it is not finer. */
  const ratio = (t: DataType): number | null => { const r = t.kind === 'Timestamp' ? unitPerSecond(t.unit) / unitPerSecond(unit) : 0; return r > 1 ? r : null; };
  const utc = D.Timestamp(unit, 'UTC');
  return define(name, signature(sig.coercible(instant)), D.Int64, doc(`Returns the number of ${what} since 1970-01-01 00:00:00 UTC, rounded down.`, `${name}(timestamp)`, `SELECT ${name}(TIMESTAMP('1970-01-01 00:00:01Z'));`), {
    strict: true,
    invoke([ts]) { const r = ratio(ts!.type); return onColumn(ts!, (v) => (r === null ? castVector(castVector(v, utc), D.Int64) : floorDivide(v, r))); },
    simplify: ([ts], info) => (ratio(info.typeOf(ts!)) !== null ? null : cast(cast(ts!, utc, info), D.Int64, info)),
  });
}

// ------------------------------------------------------------------------------------------------- parts and calendar

function partOf(name: 'hour' | 'minute' | 'second', part: 'Hour' | 'Minute' | 'Second'): ScalarFunction {
  return {
    name, strict: true, signature: signature(sig.coercible(instant)), returnType: () => D.Int32, invoke: ([ts]) => onColumn(ts!, (v) => field(part, v)),
    doc: doc(`Returns the ${name} of a timestamp.`, `${name}(timestamp)`, `SELECT ${name}('2018-02-14 12:58:59'::timestamp);`),
  };
}
const day = implicitly(native.Date, ['Timestamp'], native.Date);
const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
const monthname = define('monthname', signature(sig.coercible(day)), D.Utf8, doc('Returns the short English name of the month.', 'monthname(date)', "SELECT monthname('2008-02-20'::date);"), {
  strict: true,
  invoke: ([d]) => onColumn(d!, (v) => { const m = field('Month', v); return Vector.encoded(D.Utf8, Int32Array.from(m.data as Int32Array, (x) => Math.max(x - 1, 0)), Vector.from(D.Utf8, MONTHS), m.validity).plain(); }),
});
const weekday = define('weekday', signature(sig.coercible(day)), D.Int32, doc('Returns the day of the week, from 0 for Monday to 6 for Sunday.', 'weekday(date)', "SELECT weekday('2009-07-30'::date);"), {
  strict: true,
  invoke: ([d]) => onColumn(d!, (v) => field('DayOfWeekMonday0', v)),
});

function dayShift(name: string, aliases: readonly string[], sign: 1 | -1, description: string): ScalarFunction {
  return define(name, signature(sig.oneOf(sig.exact(D.Date32, D.Int8), sig.exact(D.Date32, D.Int16), sig.exact(D.Date32, D.Int32))), D.Date32, doc(description, `${name}(start_date, num_days)`, `SELECT ${name}('2016-07-30', 1);`), {
    aliases, strict: true,
    invoke: ([d, days], ctx) => each2(name, d!, days!, ctx.n, D.Date32, (a, b) => (a + sign * b) | 0),
  });
}
/** Maps the days of a date column. `f` never sees a null. */
function mapDays(v: Vector, f: (day: number) => number): Vector {
  const n = v.length, d = v.data as Int32Array, out = new Int32Array(n), valid = v.validity;
  for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) out[i] = f(d[i]!);
  return new Vector(D.Date32, n, out, valid);
}
const last_day = define('last_day', signature(sig.exact(D.Date32)), D.Date32, doc('Returns the last day of the month of a date.', 'last_day(date)', "SELECT last_day('2009-01-12');"), {
  strict: true,
  invoke: ([d]) => onColumn(d!, (v) => mapDays(v, (x) => {
    if (x < MIN_DAY || x > MAX_DAY) throw execErr(`Spark \`last_day\`: Unable to convert days value ${x} to date`);
    const c = civil(x), m = (c >> 5) & 15, year = (c >> 9) + (m === 12 ? 1 : 0), month = (m % 12) + 1, next = daysFromCivil(year, month, 1);
    if (next > MAX_DAY) throw execErr(`Spark \`last_day\`: Unable to parse date from ${year}, ${month}, 1`);
    return next - 1;
  })),
});
const WEEKDAYS = new Map(['MONDAY', 'TUESDAY', 'WEDNESDAY', 'THURSDAY', 'FRIDAY', 'SATURDAY', 'SUNDAY'].flatMap((s, i) => [s, s.slice(0, 3), s.slice(0, 2)].map((k) => [k, i] as const)));
/** The first day after `d` that is weekday `w` (0 is Monday). */
const nextDay = (d: number, w: number): number => { const r = (d + 3 - w) % 7; return d + 7 - (r < 0 ? r + 7 : r); };
const next_day: ScalarFunction = {
  name: 'next_day', signature: signature(sig.coercible(dateLike, implicitly(native.String, ['Any'], native.String))), returnType: () => D.Date32, strict: true,
  doc: doc('Returns the first date after `start_date` that falls on the given day of the week. NULL if there is no such day.', 'next_day(start_date, day_of_week)', "SELECT next_day('2015-01-14', 'TU');"),
  invoke(args, ctx) {
    const code = (s: string): number | undefined => WEEKDAYS.get(s.toUpperCase());
    return mapStrict(args, ctx, (d: number, s: string) => { const w = d < MIN_DAY || d > MAX_DAY ? undefined : code(s); return w === undefined ? null : nextDay(d, w); });
  },
};

// ---------------------------------------------------------------------------------------------------------- intervals

const I32 = (v: number): boolean => v >= -2147483648 && v <= 2147483647;
const I64 = (v: bigint): boolean => v >= I64_MIN && v <= I64_MAX;
/** Runs `f` on rows of numbers where nothing is null and the seconds, which come last, are finite. Missing arguments are 0. */
function build(args: readonly Datum[], ctx: CallContext, count: number, f: (at: (k: number) => number) => IntervalValue | number | bigint | null): Datum {
  const n = args.every((a) => a instanceof Scalar) ? 1 : ctx.n, cols = args.map((a) => toVector(a, n).plain());
  const data = Array.from({ length: count }, (_, k) => (k < cols.length ? (cols[k]!.data as NumData) : new Int32Array(n))), valid = cols.reduce<Uint8Array | null>((v, c) => andValidity(v, c.validity), null);
  let i = 0;
  const at = (k: number): number => data[k]![i]!, out: (IntervalValue | number | bigint | null)[] = new Array(n);
  for (; i < n; i++) out[i] = (valid !== null && valid[i] === 0) || !Number.isFinite(at(count - 1)) ? null : f(at);
  const v = Vector.from(ctx.returnType, out);
  return n === ctx.n && args.some((a) => a instanceof Vector) ? v : Scalar.fromVector(v, 0);
}
/** Microseconds of days, hours, minutes and seconds, or null when a step overflows. */
function dayTime(at: (k: number) => number): number | bigint | null {
  const hours = at(0) * 24 + at(1), minutes = hours * 60 + at(2), s = at(3);
  if (!I32(at(0) * 24) || !I32(hours) || !I32(hours * 60) || !I32(minutes) || Math.abs(s) >= 2 ** 63) return null;
  const whole = Math.trunc(s), micros = roundAway((s - whole) * 1e6), total = minutes * 60 + whole, us = total * 1e6 + micros;
  if (Math.abs(us) <= MAX_SAFE) return us + 0;
  const exact = (BigInt(minutes) * 60n + BigInt(whole)) * 1_000_000n + BigInt(micros);
  return I64(exact) ? exact : null;
}
/** An interval of years, months, weeks, days, hours, minutes and seconds, or null when a step overflows. */
function monthDayNano(at: (k: number) => number): IntervalValue | null {
  const months = at(0) * 12 + at(1), days = at(2) * 7 + at(3), h = at(4), m = at(5), s = at(6), whole = Math.trunc(s);
  if (!I32(at(0) * 12) || !I32(months) || !I32(at(2) * 7) || !I32(days) || Math.abs(whole) > 9_223_372_036) return null;
  // A fraction that rounds up to a whole second is dropped.
  const rounded = roundAway((s - whole) * 1e9), nanos = Math.abs(rounded) >= 1e9 ? 0 : rounded;
  const steps = [BigInt(h) * 3_600_000_000_000n, BigInt(m) * 60_000_000_000n, BigInt(whole) * 1_000_000_000n, BigInt(nanos)];
  let sum = 0n;
  for (const x of steps) if (!I64(x) || !I64((sum += x))) return null;
  return new IntervalValue(months + 0, days + 0, sum);
}
const firsts = (most: number): Signature['types'][] => Array.from({ length: most }, (_, k) => sig.coercible(...new Array<typeof int32>(k + 1).fill(int32)));
const make_dt_interval: ScalarFunction = {
  name: 'make_dt_interval', signature: signature(sig.oneOf(sig.nullary, ...firsts(3), sig.coercible(int32, int32, int32, float64))), returnType: () => D.Duration('Microsecond'),
  returnField({ fields, scalars }) {
    const s = scalars[3]?.value;
    return new Field('make_dt_interval', D.Duration('Microsecond'), fields.some((f) => f.nullable) || (typeof s === 'number' && !Number.isFinite(s)));
  },
  doc: doc('Makes a duration from days, hours, minutes and seconds. NULL if it is too long.', 'make_dt_interval([days[, hours[, mins[, secs]]]])', 'SELECT make_dt_interval(1, 12, 30, 01.001001);'),
  invoke: (args, ctx) => (args.length === 0 ? new Scalar(ctx.returnType, 0) : build(args, ctx, 4, dayTime)),
};
const make_interval: ScalarFunction = {
  name: 'make_interval', signature: signature(sig.oneOf(sig.nullary, ...firsts(6), sig.coercible(int32, int32, int32, int32, int32, int32, float64))), returnType: () => D.Interval('MonthDayNano'),
  doc: doc('Makes an interval from years, months, weeks, days, hours, minutes and seconds. NULL if it is too long.', 'make_interval([years[, months[, weeks[, days[, hours[, mins[, secs]]]]]]])', 'SELECT make_interval(100, 11, 1, 1, 12, 30, 01.001001);'),
  invoke: (args, ctx) => (args.length === 0 ? new Scalar(ctx.returnType, new IntervalValue(0, 0, 0n)) : build(args, ctx, 7, monthDayNano)),
};

// --------------------------------------------------------------------------------------------------------- time zones

/** Calls `shift` with the timestamps of each time zone in turn. Rows where either argument is null stay null. */
function byZone(ts: Datum, zone: Datum, n: number, shift: (v: Vector, zone: string) => Vector): Datum {
  const t = ts.type;
  if ((ts instanceof Scalar && ts.value === null) || (zone instanceof Scalar && zone.value === null)) return Scalar.null(t);
  if (zone instanceof Scalar) return onColumn(ts, (v) => (v.nullCount === v.length ? v : shift(v, zone.value as string)));
  const v = toVector(ts, n).plain(), rows = new Map<string, number[]>();
  for (let i = 0; i < n; i++) {
    const z = v.isValid(i) ? (zone.get(i) as string | null) : null;
    if (z !== null) { const same = rows.get(z); if (same === undefined) rows.set(z, [i]); else same.push(i); }
  }
  const at = new Int32Array(n).fill(-1), parts: Vector[] = [];
  let k = 0;
  for (const [z, list] of rows) { parts.push(shift(v.take(Int32Array.from(list)), z)); for (const i of list) at[i] = k++; }
  return k === 0 ? Vector.nulls(t, n) : concat(parts, t).take(at, true);
}
function shiftBetween(name: string, description: string, shift: (v: Vector, zone: string) => Vector): ScalarFunction {
  return define(name, signature(sig.coercible(timestampLike, text)), (a) => (a.types[0]!.kind === 'Null' ? MICROS : a.types[0]!), doc(description, `${name}(timestamp, timezone)`, `SELECT ${name}('2016-08-31', 'Asia/Seoul');`), {
    strict: true, invoke: ([ts, zone], ctx) => byZone(ts!, zone!, ctx.n, shift),
  });
}
const badZone = (name: string, zone: string, why: string): Error => execErr(`\`${name}\`: invalid timezone '${zone}': ${why}`);
function fromUtc(v: Vector, name: string): Vector {
  let zone: Zone;
  try { zone = sparkZone(name); } catch (e) { throw badZone('from_utc_timestamp', name, (e as Error).message); }
  return wallTime(v, zone).withType(v.type);
}
/** Takes away the offset that the zone has when the wall time is read as UTC. */
function toUtc(v: Vector, name: string): Vector {
  let zone: Zone;
  try { zone = getZone(name); } catch (e) { throw badZone('to_utc_timestamp', name, e instanceof DataFusionError ? e.detail : String(e)); }
  const t = v.type as TimestampType, c = clock(v), valid = v.validity, sec = new Float64Array(c.n);
  if (t.unit !== 'Nanosecond' && inCalendar(c, valid) !== valid) throw internalErr('Invalid timestamp');
  const offsets = toWallTime(c, zone);
  for (let i = 0; i < c.n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    const s = (sec[i] = c.day[i]! * DAY_SECONDS + c.second[i]! - 2 * offsets[i]!);
    if (t.unit === 'Nanosecond' && !fitsNanos(s, c.nanos[i]!)) throw internalErr('Timestamp overflow during timezone adjustment');
  }
  return fromSeconds(t, sec, c.nanos, valid);
}

export const datetimeFunctions: readonly ScalarFunction[] = [
  add_months,
  dayShift('date_add', ['dateadd'], 1, 'Returns the date that is `num_days` days after `start_date`.'),
  date_diff,
  date_part,
  dayShift('date_sub', [], -1, 'Returns the date that is `num_days` days before `start_date`.'),
  date_trunc,
  shiftBetween('from_utc_timestamp', 'Reads a timestamp as UTC and returns the wall time in a time zone.', fromUtc),
  partOf('hour', 'Hour'),
  last_day,
  make_dt_interval,
  make_interval,
  partOf('minute', 'Minute'),
  monthname,
  next_day,
  partOf('second', 'Second'),
  time_trunc,
  shiftBetween('to_utc_timestamp', 'Reads a timestamp as wall time in a time zone and returns the time in UTC.', toUtc),
  trunc,
  unix_date,
  unixTime('unix_micros', 'Microsecond', 'microseconds'),
  unixTime('unix_millis', 'Millisecond', 'milliseconds'),
  unixTime('unix_seconds', 'Second', 'seconds'),
  weekday,
];
