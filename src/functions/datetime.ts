// Ported from Apache DataFusion (Apache-2.0).
import { DataType as D, Field, isDecimal, isFloat, isInteger, isString, typeEquals, typeToString, unitPerSecond, type DataType, type IntervalUnit, type TimeUnit, type TimestampType } from '../arrow/datatype.ts';
import { Scalar, Vector, allocBig, andValidity, isBig, type Datum, type NumData, type Raw, type WideData } from '../arrow/vector.ts';
import { TICK_NS, mapWide, overDict } from '../arrow/arith.ts';
import { castColumn, castVector } from '../arrow/cast.ts';
import { DEFAULT_FORMAT, formatter, type FormatOptions } from '../arrow/display.ts';
import { LiteralExpr, type Expr } from '../logical/expr.ts';
import { DataFusionError, computeErr, arrowErr, execErr, internalErr, notImpl } from '../util/errors.ts';
import { I64_MAX, I64_MIN, MAX_SAFE, norm } from '../util/num.ts';
import {
  DAY_SECONDS, IntervalValue, NANO_RANGE, NS_PER_DAY, NS_PER_SEC, daysFromCivil, daysInMonth, floorDivBig, getZone, localOffsets, parseDate, parseTimestamp, strptime, toNanos, validYmd,
  type ParsedParts, type ParsedTimestamp, type Zone,
} from '../util/time.ts';
import { mapRows, mapStrict } from './kernels.ts';
import { dateBinOrder, dateTruncOrder, fromUnixtimeOrder, toTimestampOrder, toUnixtimeOrder } from './ordering.ts';
import { TIMEZONE_WILDCARD, exactly, implicitly, native, sig, signature, type TypeSignature } from './signature.ts';
import type { CallContext, FunctionDoc, FunctionSession, Preimage, ReturnArgs, ScalarFunction, SimplifyInfo } from './types.ts';

const doc = (description: string, syntax: string, example?: string): FunctionDoc => ({ description, syntax, section: 'Time and Date Functions', ...(example ? { example } : {}) });
const UNITS: readonly TimeUnit[] = ['Nanosecond', 'Microsecond', 'Millisecond', 'Second'];
const NS = D.Timestamp('Nanosecond');
/** Runs a column kernel on a column, on each distinct value of an encoded column, or on a constant. */
export function onColumn(d: Datum, f: (v: Vector) => Vector): Datum {
  if (d instanceof Scalar) return Scalar.fromVector(f(d.toVector(1)), 0);
  return d.codes === null ? f(d) : overDict(d, f);
}
const castTo = (d: Datum, t: DataType, safe = false): Datum => onColumn(d, (v) => castColumn(v, t, { safe }));
/** Text of a constant string argument, or null for anything else. */
const constantText = (d: Datum | null | undefined): string | null => (d instanceof Scalar && isString(d.type) ? (d.value as string | null) : null);
const isTimeOfDay = (t: DataType): boolean => t.kind === 'Time32' || t.kind === 'Time64';

// ------------------------------------------------------------------------------------- 64-bit ticks as days and seconds

const LITTLE = new Uint8Array(new Uint32Array([1]).buffer)[0] === 1, HI = LITTLE ? 1 : 0, LO = 1 - HI, TWO32 = 4294967296;
/** Days chrono can represent, in years -262143 to 262142. */
export const MIN_DAY = daysFromCivil(-262143, 1, 1), MAX_DAY = daysFromCivil(262142, 12, 31);
/** Instants that fit in 64-bit nanoseconds. */
export const fitsNanos = (sec: number, nanos: number): boolean =>
  sec > -9223372037 && sec < 9223372036 ? true : sec === -9223372037 ? nanos >= 145224192 : sec === 9223372036 && nanos <= 854775807;

/** A temporal column taken apart: days since the epoch, second of the day and nanoseconds within the second. */
export interface Clock { readonly n: number; readonly day: Float64Array; readonly second: Int32Array; readonly nanos: Int32Array }

export function clock(v: Vector): Clock {
  const n = v.length, day = new Float64Array(n), second = new Int32Array(n), nanos = new Int32Array(n), t = v.type;
  if (t.kind === 'Date32') { day.set(v.data as Int32Array); return { n, day, second, nanos }; }
  const per = t.kind === 'Date64' ? 1e3 : unitPerSecond((t as TimestampType).unit), perDay = per * DAY_SECONDS, toNanos = 1e9 / per, d = v.data as WideData;
  if (d instanceof Float64Array) {
    for (let i = 0; i < n; i++) {
      const x = d[i]!, k = Math.floor(x / perDay), r = x - k * perDay, s = Math.floor(r / per);
      day[i] = k; second[i] = s; nanos[i] = (r - s * per) * toNanos;
    }
    return { n, day, second, nanos };
  }
  // Long division of the two 32-bit halves, 16 bits at a time: every step is exact in a double, and no BigInt is made.
  const b = d as BigInt64Array, w = new Int32Array(b.buffer, b.byteOffset, n * 2), isNs = per === 1e9, div = isNs ? per : perDay;
  for (let i = 0; i < n; i++) {
    const hi = w[2 * i + HI]!, lo = w[2 * i + LO]!, q1 = Math.floor(hi / div);
    const a = (hi - q1 * div) * 65536 + (lo >>> 16), q2 = Math.floor(a / div), c = (a - q2 * div) * 65536 + (lo & 65535), q3 = Math.floor(c / div);
    const q = (q1 * 65536 + q2) * 65536 + q3, r = c - q3 * div;
    if (isNs) { const k = Math.floor(q / DAY_SECONDS); day[i] = k; second[i] = q - k * DAY_SECONDS; nanos[i] = r; } else { const s = Math.floor(r / per); day[i] = q; second[i] = s; nanos[i] = (r - s * per) * toNanos; }
  }
  return { n, day, second, nanos };
}
/** Moves a UTC clock to the wall time of a zone, in place. Returns the offsets that were added. */
export function toWallTime(c: Clock, zone: Zone): Int32Array {
  const { n, day, second } = c, offsets = new Int32Array(n);
  for (let i = 0; i < n; i++) {
    const off = zone.offsetAtUtc(day[i]! * DAY_SECONDS + second[i]!), s = second[i]! + off, k = Math.floor(s / DAY_SECONDS);
    offsets[i] = off; second[i] = s - k * DAY_SECONDS; day[i] = day[i]! + k;
  }
  return offsets;
}
/** Clears the rows whose day is outside chrono's calendar. */
export function inCalendar(c: Clock, valid: Uint8Array | null): Uint8Array | null {
  let out: Uint8Array | null = null;
  for (let i = 0; i < c.n; i++) if (!(c.day[i]! >= MIN_DAY && c.day[i]! <= MAX_DAY)) { out ??= new Uint8Array(c.n).fill(1); out[i] = 0; }
  return andValidity(valid, out);
}
const zoneOf = (t: DataType): Zone | null => {
  if (t.kind !== 'Timestamp' || t.tz === null) return null;
  try { return getZone(t.tz); } catch { throw execErr(`failed on timezone ${t.tz}: ParserError("Invalid timezone \\"${t.tz}\\": failed to parse timezone")`); }
};
/** Builds a timestamp column from seconds and nanoseconds since the epoch, rounding toward zero. Values must fit in 64 bits. */
export function fromSeconds(t: TimestampType, sec: Float64Array, nanos: Int32Array | null, valid: Uint8Array | null): Vector {
  const n = sec.length, per = unitPerSecond(t.unit);
  if (per === 1e9) {
    const out = allocBig(t, n) as BigInt64Array, w = new Int32Array(out.buffer, out.byteOffset, n * 2);
    for (let i = 0; i < n; i++) {
      if (valid !== null && valid[i] === 0) continue;
      const s = sec[i]!, a = Math.floor(s / 65536), p = a * 1e9, hi = Math.floor(p / 65536), lo = (p - hi * 65536) * 65536 + (s - a * 65536) * 1e9 + (nanos === null ? 0 : nanos[i]!), carry = Math.floor(lo / TWO32);
      w[2 * i + HI] = hi + carry; w[2 * i + LO] = lo - carry * TWO32;
    }
    return new Vector(t, n, out, valid);
  }
  const out = new Float64Array(n), k = 1e9 / per;
  let big = false;
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    const ns = nanos === null ? 0 : nanos[i]!, x = sec[i]! * per + (sec[i]! < 0 ? Math.ceil(ns / k) : Math.floor(ns / k));
    out[i] = x;
    if (x > MAX_SAFE || x < -MAX_SAFE) big = true;
  }
  return big ? mapWide(t, n, valid, (i) => ((BigInt(sec[i]!) * NS_PER_SEC + BigInt(nanos === null ? 0 : nanos[i]!)) / BigInt(k))) : new Vector(t, n, out, valid);
}

/** The date of a day number as `year * 512 + month * 32 + day`: loops over dates then need no objects. */
function computeCivil(days: number): number {
  const z = days + 719468, era = Math.floor(z / 146097), doe = z - era * 146097;
  const yoe = ((doe - ((doe / 1460) | 0) + ((doe / 36524) | 0) - ((doe / 146096) | 0)) / 365) | 0;
  const doy = doe - (365 * yoe + (yoe >> 2) - ((yoe / 100) | 0)), mi = ((5 * doy + 2) / 153) | 0, m = mi < 10 ? mi + 3 : mi - 9;
  return (yoe + era * 400 + (m <= 2 ? 1 : 0)) * 512 + m * 32 + doy - (((153 * mi + 2) / 5) | 0) + 1;
}
/** Results of `computeCivil` for the days from 1900 to 2099, filled in as they are needed. */
const SEEN = new Int32Array(73049), SEEN_FROM = -25567;
export function civil(days: number): number {
  const k = days - SEEN_FROM;
  if (k < 0 || k >= 73049) return computeCivil(days);
  const c = SEEN[k]!;
  return c !== 0 ? c : (SEEN[k] = computeCivil(days));
}
const yearOf = (day: number): number => civil(day) >> 9;
/** Days since the previous `first` (0 is Sunday). */
const since = (day: number, first: number): number => { const r = (day + 4 - first) % 7; return r < 0 ? r + 7 : r; };

// ------------------------------------------------------------------------------------------------------------ date_part

const PART_NAMES = {
  Year: 'y yr yrs year years', YearISO: 'isoyear', Quarter: 'qtr quarter quarters', Month: 'mon mons month months', Week: 'w week weeks', WeekISO: 'isoweek', Day: 'd day days',
  DayOfWeekSunday0: 'dow dayofweek', DayOfWeekSunday1: 'dow1 dayofweek1', DayOfWeekMonday0: 'isodow0', DayOfWeekMonday1: 'isodow', DayOfYear: 'doy dayofyear',
  Hour: 'h hr hrs hour hours', Minute: 'm min mins minute minutes', Second: 's sec secs second seconds',
  Millisecond: 'ms msec msecs msecond mseconds millisecond milliseconds', Microsecond: 'us usec usecs usecond useconds microsecond microseconds', Nanosecond: 'nanosecond nanoseconds',
} as const;
type Part = keyof typeof PART_NAMES;
export const PARTS = new Map((Object.keys(PART_NAMES) as Part[]).flatMap((p) => PART_NAMES[p].split(' ').map((s) => [s, p] as const)));
/** Units per second of the parts below a second. */
const SUBSECOND: Partial<Record<Part, number>> = { Millisecond: 1e3, Microsecond: 1e6, Nanosecond: 1e9 };
const SECONDS_IN: Partial<Record<Part, number>> = { Second: 1, Minute: 60, Hour: 3600, Day: 86400, Week: 604800 };

/** Parts of a calendar date, from its day number. */
const CALENDAR: Partial<Record<Part, (day: number) => number>> = {
  Year: yearOf,
  Quarter: (d) => ((((civil(d) >> 5) & 15) + 2) / 3) | 0,
  Month: (d) => (civil(d) >> 5) & 15,
  Day: (d) => civil(d) & 31,
  YearISO: (d) => yearOf(d - since(d, 1) + 3), // the year of the week's Thursday
  Week: isoWeekOf, WeekISO: isoWeekOf,
  DayOfWeekSunday0: (d) => since(d, 0), DayOfWeekSunday1: (d) => since(d, 0) + 1, DayOfWeekMonday0: (d) => since(d, 1), DayOfWeekMonday1: (d) => since(d, 1) + 1,
  DayOfYear: (d) => d - daysFromCivil(yearOf(d), 1, 1) + 1,
};
function isoWeekOf(d: number): number { const thursday = d - since(d, 1) + 3; return (((thursday - daysFromCivil(yearOf(thursday), 1, 1)) / 7) | 0) + 1; }

const unquote = (s: string): string => (s.length > 1 && /^['"]/.test(s) && /['"]$/.test(s) ? s.slice(1, -1) : s);

function datePart(part: string, v: Vector): Vector {
  const key = unquote(part).toLowerCase(), p = PARTS.get(key);
  if (p !== undefined) return field(p, v);
  if (key === 'epoch') return epoch(v);
  if (key === 'timezone' || key === 'timezone_hour' || key === 'timezone_minute') return zonePart(key, v);
  throw execErr(`Date part '${part}' not supported`);
}
export function field(p: Part, v: Vector): Vector {
  const t = v.type, n = v.length, valid = v.validity, unsupported = (): Error => computeErr(`${p} does not support: ${typeToString(t)}`);
  const per = SUBSECOND[p], out = per === 1e9 ? new Float64Array(n) : new Int32Array(n), type = per === 1e9 ? D.Int64 : D.Int32;
  switch (t.kind) {
    case 'Date32': case 'Date64': case 'Timestamp': {
      if (t.kind !== 'Timestamp' && per !== undefined) return new Vector(type, n, out, valid);
      const c = clock(v), zone = zoneOf(t), f = CALENDAR[p], { day, second, nanos } = c;
      // Without a zone, hours to seconds need no calendar and so have no limits.
      const ok = t.kind === 'Timestamp' && zone === null && f === undefined && per === undefined ? valid : inCalendar(c, valid);
      if (zone !== null) toWallTime(c, zone);
      if (f !== undefined) for (let i = 0; i < n; i++) out[i] = f(day[i]!);
      else if (per !== undefined) { const k = 1e9 / per; for (let i = 0; i < n; i++) out[i] = (second[i]! % 60) * per + Math.floor(nanos[i]! / k); }
      else if (p === 'Hour') for (let i = 0; i < n; i++) out[i] = second[i]! / 3600;
      else if (p === 'Minute') for (let i = 0; i < n; i++) out[i] = (second[i]! / 60) % 60;
      else for (let i = 0; i < n; i++) out[i] = second[i]! % 60;
      return new Vector(type, n, out, ok);
    }
    case 'Time32': case 'Time64': {
      const ticks = unitPerSecond(t.unit), size = SECONDS_IN[p], max = ticks * DAY_SECONDS, d = v.data as WideData;
      if (per === undefined && (size === undefined || size > 3600)) throw unsupported();
      let ok = valid;
      const cycle = p === 'Hour' ? 24 : 60;
      for (let i = 0; i < n; i++) {
        const x = Number(d[i]!);
        if (!(x >= 0 && x < max)) { if (ok === valid) ok = valid === null ? new Uint8Array(n).fill(1) : valid.slice(); ok![i] = 0; continue; }
        out[i] = per === undefined ? Math.floor(x / (ticks * size!)) % cycle : per >= ticks ? (x % (60 * ticks)) * (per / ticks) : Math.floor((x % (60 * ticks)) / (ticks / per));
      }
      return new Vector(type, n, out, ok);
    }
    case 'Interval': {
      const f = intervalPart(p, t.unit);
      if (f === null) throw unsupported();
      const d = v.data as IntervalValue[];
      for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) out[i] = f(d[i]!);
      return new Vector(type, n, out, valid);
    }
    case 'Duration': {
      if (p === 'Nanosecond') return castVector(castVector(v, D.Duration('Nanosecond'), { safe: true }), D.Int64);
      const ticks = unitPerSecond(t.unit), size = SECONDS_IN[p];
      if (per === undefined && size === undefined) throw unsupported();
      const k = per === undefined ? 1 / (ticks * size!) : per / ticks, d = v.data as WideData, big = isBig(d), up = Math.round(k), down = Math.round(1 / k);
      let ok = valid;
      for (let i = 0; i < n; i++) {
        const x = big ? Number(k >= 1 ? (d[i] as bigint) * BigInt(up) : (d[i] as bigint) / BigInt(down)) : k >= 1 ? (d[i] as number) * up : Math.trunc((d[i] as number) / down);
        if (x > 2147483647 || x < -2147483648) { if (ok === valid) ok = valid === null ? new Uint8Array(n).fill(1) : valid.slice(); ok![i] = 0; } else out[i] = x;
      }
      return new Vector(type, n, out, ok);
    }
    default: throw per === undefined ? unsupported() : internalErr(`${p} does not support ${typeToString(t)}`);
  }
}
function intervalPart(p: Part, unit: IntervalUnit): ((v: IntervalValue) => number) | null {
  if (unit !== 'DayTime') { if (p === 'Year') return (v) => v.months / 12; if (p === 'Month') return (v) => v.months % 12; }
  if (unit === 'YearMonth') return null;
  const per = SUBSECOND[p];
  if (per !== undefined) { const k = BigInt(1e9 / per); return (v) => Number((v.nanos % 60_000_000_000n) / k); }
  switch (p) {
    case 'Week': return (v) => v.days / 7;
    case 'Day': return (v) => v.days;
    case 'Hour': return (v) => Number(v.nanos / 3_600_000_000_000n);
    case 'Minute': return (v) => Number((v.nanos / 60_000_000_000n) % 60n);
    case 'Second': return (v) => Number((v.nanos / NS_PER_SEC) % 60n);
    default: return null;
  }
}
/** Seconds since the epoch, or in total. */
function epoch(v: Vector): Vector {
  const n = v.length, out = new Float64Array(n), t = v.type, d = v.data;
  if (t.kind === 'Null') throw execErr('Cannot convert Null to epoch');
  if (t.kind === 'Interval') {
    const iv = d as IntervalValue[];
    for (let i = 0; i < n; i++) if (v.validity === null || v.validity[i] === 1) { const x = iv[i]!; out[i] = x.months * 30 * DAY_SECONDS + x.days * DAY_SECONDS + (t.unit === 'DayTime' ? Number(x.nanos / 1_000_000n) / 1e3 : Number(x.nanos) / 1e9); }
  } else if (t.kind === 'Date32') { const x = d as Int32Array; for (let i = 0; i < n; i++) out[i] = x[i]! * DAY_SECONDS; } else {
    const per = t.kind === 'Date64' ? 1e3 : unitPerSecond((t as TimestampType).unit);
    if (d instanceof BigInt64Array) { const w = new Int32Array(d.buffer, d.byteOffset, n * 2); for (let i = 0; i < n; i++) out[i] = (w[2 * i + HI]! * TWO32 + (w[2 * i + LO]! >>> 0)) / per; } else { const x = d as Float64Array | Int32Array; for (let i = 0; i < n; i++) out[i] = x[i]! / per; }
  }
  return new Vector(D.Float64, n, out, v.validity);
}
function zonePart(part: string, v: Vector): Vector {
  if (v.type.kind !== 'Timestamp') throw execErr(`Date part '${part}' is only supported for timestamps with a timezone, got ${typeToString(v.type)}`);
  const zone = zoneOf(v.type);
  if (zone === null) throw execErr(`Date part '${part}' is not supported for timezone-naive timestamps, got ${typeToString(v.type)}`);
  const c = clock(v), ok = inCalendar(c, v.validity), out = toWallTime(c, zone);
  if (part === 'timezone_hour') for (let i = 0; i < out.length; i++) out[i] = out[i]! / 3600;
  else if (part === 'timezone_minute') for (let i = 0; i < out.length; i++) out[i] = (out[i]! % 3600) / 60;
  return new Vector(D.Int32, v.length, out, ok);
}

const text = exactly(native.String), nullableField = (name: string, t: DataType, nullable = true): Field => new Field(name, t, nullable);
const date_part: ScalarFunction = {
  name: 'date_part', aliases: ['datepart'],
  doc: doc('Returns the specified part of the date as an integer.', 'date_part(part, expression)', "SELECT date_part('year', now());"),
  signature: signature(sig.oneOf(
    sig.coercible(text, implicitly('Timestamp', [native.String], native.Timestamp('Nanosecond'))), sig.coercible(text, exactly(native.Date)),
    sig.coercible(text, exactly('Time')), sig.coercible(text, exactly('Interval')), sig.coercible(text, exactly('Duration')),
  )),
  returnType: (a) => date_part.returnField!(a).type,
  returnField({ fields, scalars }) {
    const part = constantText(scalars[0]);
    if (!part) throw execErr('date_part requires non-empty constant string');
    const key = unquote(part).toLowerCase();
    return key === 'epoch' ? nullableField('date_part', D.Float64, fields[1]!.nullable) : nullableField('date_part', PARTS.get(key) === 'Nanosecond' ? D.Int64 : D.Int32);
  },
  invoke([part, value]) {
    const p = constantText(part);
    if (p === null) throw execErr('First argument of `DATE_PART` must be non-null scalar Utf8');
    return onColumn(value!, (v) => datePart(p, v));
  },
  /** `date_part('year', x) = 2024` holds from the start of 2024 to the start of 2025. */
  preimage([part, x], constant, info) {
    if (PARTS.get(unquote(literalText(part!) ?? '').toLowerCase()) !== 'Year' || constant.kind !== 'literal' || constant.value.type.kind !== 'Int32' || constant.value.isNull) return null;
    const t = info.typeOf(x!), year = constant.value.value as number;
    if (t.kind !== 'Date32' && t.kind !== 'Date64' && t.kind !== 'Timestamp') return null;
    const lower = startOfDay(daysFromCivil(year, 1, 1), t), upper = startOfDay(daysFromCivil(year + 1, 1, 1), t);
    return lower === null || upper === null ? null : { arg: x!, lower, upper };
  },
};
/** Text of a string literal. */
export const literalText = (e: Expr): string | null => (e.kind === 'literal' ? constantText(e.value) : null);
/** The first instant of a day as a date or timestamp, or null when the type cannot hold it. */
function startOfDay(day: number, t: DataType): Scalar | null {
  if (!(day >= MIN_DAY && day <= MAX_DAY)) return null;
  if (t.kind === 'Date32') return new Scalar(t, day);
  if (t.kind === 'Date64') return new Scalar(t, day * DAY_SECONDS * 1e3);
  const { unit, tz } = t as TimestampType, midnight = day * DAY_SECONDS;
  let zone: Zone | null = null, sec = midnight;
  if (tz !== null) try { zone = getZone(tz); } catch { /* counts as UTC */ }
  if (zone !== null) {
    const offsets = localOffsets(zone, midnight);
    // When the clocks skip midnight, the day starts at the moment they do.
    sec -= offsets.length > 0 ? Math.max(...offsets) : zone.offsetAtUtc(midnight - DAY_SECONDS);
    if (offsets.length === 0 && sec + zone.offsetAtUtc(sec) < midnight) return null;
  }
  return unit === 'Nanosecond' && !fitsNanos(sec, 0) ? null : new Scalar(t, norm(BigInt(sec) * BigInt(unitPerSecond(unit))));
}

// ----------------------------------------------------------------------------------------------------------- date_trunc

const TRUNC_PARTS: readonly Part[] = ['Microsecond', 'Millisecond', 'Second', 'Minute', 'Hour', 'Day', 'Week', 'Month', 'Quarter', 'Year'];
/** First day of the week, month, quarter or year that holds a day. */
const FIRST_DAY: Partial<Record<Part, (day: number) => number>> = {
  Hour: (d) => d, Day: (d) => d,
  Week: (d) => d - since(d, 1),
  Month: (d) => d - (civil(d) & 31) + 1,
  Quarter: (d) => { const c = civil(d); return daysFromCivil(c >> 9, 1 + 3 * (((((c >> 5) & 15) - 1) / 3) | 0), 1); },
  Year: (d) => daysFromCivil(yearOf(d), 1, 1),
};
/** Ticks per `p`, for parts of fixed length; 1 or less when nothing finer is stored. */
const ticksIn = (p: Part, per: number): number => (SUBSECOND[p] === undefined ? per * SECONDS_IN[p]! : per / SUBSECOND[p]!);

/** Rounds every value down to a multiple of `unit` ticks, or toward zero for times of day. */
function floorTicks(v: Vector, unit: number, part: Part): Vector {
  const t = v.type, n = v.length, valid = v.validity, d = v.data as WideData | Int32Array;
  if (unit <= 1) return v;
  if (d instanceof Int32Array) { const out = new Int32Array(n); for (let i = 0; i < n; i++) out[i] = d[i]! - (d[i]! % unit); return new Vector(t, n, out, valid); }
  if (d instanceof Float64Array) {
    const out = new Float64Array(n);
    let least = 0;
    if (t.kind === 'Time64') for (let i = 0; i < n; i++) out[i] = d[i]! - (d[i]! % unit);
    else for (let i = 0; i < n; i++) { const x = Math.floor(d[i]! / unit) * unit; out[i] = x; if (x < least) least = x; }
    if (least >= -MAX_SAFE) return new Vector(t, n, out, valid);
  } else if (t.kind === 'Timestamp' && t.unit === 'Nanosecond') {
    const b = d as BigInt64Array, { second, nanos } = clock(v), src = new Int32Array(b.buffer, b.byteOffset, n * 2), out = allocBig(t, n) as BigInt64Array, w = new Int32Array(out.buffer, out.byteOffset, n * 2);
    const seconds = unit >= 1e9 ? unit / 1e9 : 0;
    let low = false;
    for (let i = 0; i < n; i++) {
      // Subtract the remainder from the two 32-bit halves.
      const rest = seconds === 0 ? nanos[i]! % unit : (second[i]! % seconds) * 1e9 + nanos[i]!, up = Math.floor(rest / TWO32);
      const lo = (src[2 * i + LO]! >>> 0) - (rest - up * TWO32), hi = src[2 * i + HI]! - up - (lo < 0 ? 1 : 0);
      w[2 * i + LO] = lo; w[2 * i + HI] = hi;
      if (hi < -2147483648) low = true;
    }
    if (!low) return new Vector(t, n, out, valid);
  }
  const u = BigInt(unit);
  return mapWide(t, n, valid, (i) => {
    const x = BigInt(d[i]!), y = t.kind === 'Time64' ? x - (x % u) : floorDivBig(x, u) * u;
    if (y < I64_MIN) throw execErr(`Timestamp ${x} out of range after truncating to ${part}`);
    return y;
  });
}
function truncateTimestamp(v: Vector, part: Part): Vector {
  const t = v.type as TimestampType, zone = zoneOf(t), size = SECONDS_IN[part] ?? 0;
  if (size <= 60 && part in { Second: 1, Minute: 1, Millisecond: 1, Microsecond: 1 } || (zone === null && (part === 'Hour' || part === 'Day'))) return floorTicks(v, ticksIn(part, unitPerSecond(t.unit)), part);
  // Everything else goes through nanoseconds, so it is limited to their range.
  const c = clock(v), { n, day, second, nanos } = c, valid = v.validity, sec = new Float64Array(n), first = FIRST_DAY[part]!;
  const inNanos = (i: number): bigint => BigInt(v.get(i) as number) * TICK_NS[t.unit];
  const outside = (i: number): Error => execErr(`Timestamp ${inNanos(i)} out of range after truncating to ${part.toLowerCase()}`);
  if (t.unit !== 'Nanosecond') for (let i = 0; i < n; i++) if ((valid === null || valid[i] === 1) && !fitsNanos(day[i]! * DAY_SECONDS + second[i]!, nanos[i]!)) throw execErr(`Timestamp ${String(v.get(i))} out of range`);
  const offsets = zone === null ? null : toWallTime(c, zone);
  let local = NaN, offset = 0, instant = 0; // the last wall time looked up
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    let s = first(day[i]!) * DAY_SECONDS;
    if (part === 'Hour') s += second[i]! - (second[i]! % 3600);
    if (zone !== null) {
      if (s !== local || offsets![i] !== offset) { local = s; offset = offsets![i]!; instant = resolve(zone, s, offset); }
      s = instant;
    }
    if (!(s >= -9223372036)) throw outside(i);
    sec[i] = s;
  }
  return fromSeconds(t, sec, null, valid);
}
/** The instant of a truncated wall time. In an overlap the original offset wins; a gap counts from three hours before. NaN when there is none. */
function resolve(zone: Zone, local: number, offset: number): number {
  const found = localOffsets(zone, local);
  if (found.length > 0) return local - (found.length > 1 && found[0] !== offset ? found[1]! : found[0]!);
  const before = localOffsets(zone, local - 10800);
  return before.length === 1 ? local - before[0]! : NaN;
}

const date_trunc: ScalarFunction = {
  name: 'date_trunc', aliases: ['datetrunc'], ordering: dateTruncOrder,
  doc: doc('Truncates a timestamp or time value to a specified precision.', 'date_trunc(precision, expression)', "SELECT date_trunc('month', now());"),
  signature: signature(sig.oneOf(
    sig.coercible(text, implicitly('Timestamp', [native.String, native.Date], native.Timestamp('Nanosecond'))), sig.coercible(text, exactly('Time')),
  )),
  returnType: ({ types }) => (types[1]!.kind === 'Null' ? NS : types[1]!),
  returnField: (a) => nullableField('date_trunc', date_trunc.returnType(a), a.fields[1]!.nullable),
  invoke([precision, value]) {
    const name = constantText(precision)?.toLowerCase();
    if (name === undefined) throw execErr('Granularity of `date_trunc` must be non-null scalar Utf8');
    const part = PARTS.get(name);
    if (part === undefined || !TRUNC_PARTS.includes(part)) throw execErr(`Unsupported date_trunc granularity: '${name}'. Supported granularities are: microsecond, millisecond, second, minute, hour, day, week, month, quarter, year`);
    const t = value!.type;
    if (t.kind === 'Null') return Scalar.null(NS);
    if (!isTimeOfDay(t)) return onColumn(value!, (v) => truncateTimestamp(v, part));
    if (TRUNC_PARTS.indexOf(part) > 4) throw execErr(`date_trunc does not support '${name}' granularity for Time types. Valid values are: hour, minute, second, millisecond, microsecond`);
    return onColumn(value!, (v) => floorTicks(v, ticksIn(part, unitPerSecond((t as TimestampType).unit)), part));
  },
  /** `date_trunc('month', x) = '2024-05-01'` holds from the start of May to the start of June. */
  preimage([precision, x], constant, info) {
    const part = PARTS.get(literalText(precision!)?.toLowerCase() ?? '');
    if (part === undefined || !TRUNC_PARTS.includes(part) || constant.kind !== 'literal' || constant.value.isNull) return null;
    const c = constant.value, at = BigInt(isTimeOfDay(c.type) || c.type.kind === 'Timestamp' ? (c.value as number) : 0);
    if (x!.kind === 'cast' && !x!.safe && typeEquals(x!.type, NS) && typeEquals(c.type, NS)) {
      const inner = info.typeOf(x!.expr), day = Number(at / NS_PER_DAY);
      const next = (inner.kind === 'Date32' || inner.kind === 'Date64') && at % NS_PER_DAY === 0n && FIRST_DAY[part in SUBDAY ? 'Day' : part]!(day) === day ? nextDay(day, part) : null;
      if (next !== null) return { arg: x!.expr, lower: startOfDay(day, inner)!, upper: startOfDay(next, inner)! };
    }
    const t = info.typeOf(x!);
    if (!typeEquals(t, c.type) || !(t.kind === 'Timestamp' || t.kind === 'Time32' || t.kind === 'Time64')) return null;
    const upper = t.kind === 'Timestamp' ? nextBucket(at, t, part) : nextTick(at, t.unit, part);
    return upper === null ? null : { arg: x!, lower: c, upper: new Scalar(t, norm(upper)) };
  },
};
const SUBDAY = { Microsecond: 1, Millisecond: 1, Second: 1, Minute: 1, Hour: 1 };
const MONTHS_IN: Partial<Record<Part, number>> = { Month: 1, Quarter: 3, Year: 12 };
/** First day of the next day, week, month, quarter or year. `day` is the first of one. */
function nextDay(day: number, part: Part): number {
  const months = MONTHS_IN[part], c = civil(day);
  if (months === undefined) return day + (part === 'Week' ? 7 : 1);
  const m = ((c >> 5) & 15) - 1 + months;
  return daysFromCivil((c >> 9) + Math.floor(m / 12), (m % 12) + 1, 1);
}
/** Where the hour or shorter part that starts at `x` ends, or null when none starts there. */
function nextTick(x: bigint, unit: TimeUnit, part: Part): bigint | null {
  const step = BigInt(Math.max(1, Math.floor(ticksIn(part, unitPerSecond(unit)))));
  return !(part in SUBDAY) || x % step !== 0n ? null : x + step;
}
/** Where the part that starts at the instant `x` ends, or null when none starts there or its length is not certain. */
function nextBucket(x: bigint, t: TimestampType, part: Part): bigint | null {
  const { tz } = t, tick = TICK_NS[t.unit], zoned = tz !== null && tz.toLowerCase() !== 'utc' && tz !== '+00:00';
  if (zoned && !(part in SUBDAY)) return null;
  const cut = (y: bigint): bigint => {
    if (zoned && part === 'Minute') { const off = BigInt(zoneOf(t)!.offsetAtUtc(Number(floorDivBig(y * tick, NS_PER_SEC)))) * (NS_PER_SEC / tick), min = (60n * NS_PER_SEC) / tick; return floorDivBig(y + off, min) * min - off; }
    return BigInt(truncateTimestamp(new Scalar(t, norm(y)).toVector(1), part).get(0) as number);
  };
  try {
    if (!fits64(x * tick) || cut(x) !== x) return null;
    const next = part in SUBDAY ? x + BigInt(Math.max(1, Math.floor(ticksIn(part, unitPerSecond(t.unit))))) : (BigInt(nextDay(Number((x * tick) / NS_PER_DAY), part)) * NS_PER_DAY) / tick;
    return !fits64(next * tick) || cut(next - 1n) !== x || cut(next) !== next ? null : next;
  } catch (e) { if (e instanceof DataFusionError) return null; throw e; }
}

// ------------------------------------------------------------------------------------------------------------- date_bin

const TWO52 = 2 ** 52, OUT_OF_BINS = 'DATE_BIN timestamp out of range';
const fits64 = (x: bigint): boolean => x >= I64_MIN && x <= I64_MAX;

/** Puts values in bins of `stride` nanoseconds that start at `origin`. */
function binNanos(v: Vector, stride: bigint, origin: bigint): Vector {
  const t = v.type, unit = (t as TimestampType).unit, scale = TICK_NS[unit], n = v.length, valid = v.validity, d = v.data as WideData | Int32Array, time = isTimeOfDay(t);
  if (!time && !isBig(d as WideData) && stride % scale === 0n && origin % scale === 0n) {
    const w = Number(stride / scale), o = Number(origin / scale), x = d as Float64Array, out = new Float64Array(n);
    let far = Math.abs(o) >= TWO52 || w >= TWO52;
    for (let i = 0; i < n; i++) { const y = x[i]! - o; if (y >= TWO52 || y <= -TWO52) far = true; out[i] = Math.floor(y / w) * w + o; }
    if (!far) return new Vector(t, n, out, valid);
  }
  if (unit === 'Nanosecond' && !time && d instanceof BigInt64Array) {
    const whole = stride % NS_PER_SEC === 0n && origin % NS_PER_SEC === 0n, part = NS_PER_SEC % stride === 0n && origin % stride === 0n;
    if (whole || part) {
      const { day, second, nanos } = clock(v), sec = new Float64Array(n), w = Number(stride / NS_PER_SEC), o = Number(origin / NS_PER_SEC), k = Number(stride);
      for (let i = 0; i < n; i++) {
        const s = day[i]! * DAY_SECONDS + second[i]!;
        if (whole) { sec[i] = Math.floor((s - o) / w) * w + o; nanos[i] = 0; } else { sec[i] = s; nanos[i] = nanos[i]! - (nanos[i]! % k); }
        if (!fitsNanos(sec[i]!, nanos[i]!) && (valid === null || valid[i] === 1)) throw execErr(OUT_OF_BINS);
      }
      return fromSeconds(t as TimestampType, sec, nanos, valid);
    }
  }
  const bin = (i: number): bigint => floorDivBig(BigInt(d[i]!) * scale - origin, stride) * stride + origin;
  if (time) {
    const out = new Array<Raw>(n);
    for (let i = 0; i < n; i++) { const b = valid !== null && valid[i] === 0 ? null : (bin(i) % NS_PER_DAY) / scale; out[i] = b === null || !fits64(b) ? null : norm(b); }
    return Vector.from(t, out);
  }
  return mapWide(t, n, valid, (i) => { const b = bin(i) / scale; if (!fits64(b)) throw execErr(OUT_OF_BINS); return b; });
}
/** Puts timestamps in bins of `stride` months that start at `origin`. */
function binMonths(v: Vector, stride: number, origin: bigint): Vector {
  const n = v.length, valid = v.validity, { day, second, nanos } = clock(v), sec = new Float64Array(n), t = v.type as TimestampType;
  const oSec = Number(floorDivBig(origin, NS_PER_SEC)), oNanos = Number(origin - BigInt(oSec) * NS_PER_SEC), oDay = Math.floor(oSec / DAY_SECONDS), oTime = oSec - oDay * DAY_SECONDS;
  const oc = civil(oDay), oMonth = (oc >> 9) * 12 + ((oc >> 5) & 15) - 1, oDom = oc & 31;
  const start = (months: number): number => { const m = oMonth + months, y = Math.floor(m / 12), mo = m - y * 12 + 1; return daysFromCivil(y, mo, Math.min(oDom, daysInMonth(y, mo))); };
  let last = NaN, first = 0; // start of the bin looked up last
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    const c = civil(day[i]!), bin = Math.floor(((c >> 9) * 12 + ((c >> 5) & 15) - 1 - oMonth) / stride) * stride;
    if (bin !== last) { last = bin; first = start(bin); }
    const k = day[i]! - first || second[i]! - oTime || nanos[i]! - oNanos, b = k < 0 ? start(bin - stride) : first, s = b * DAY_SECONDS + oTime;
    if (!(day[i]! >= MIN_DAY && day[i]! <= MAX_DAY && b >= MIN_DAY && b <= MAX_DAY && (t.unit !== 'Nanosecond' || fitsNanos(s, oNanos)))) throw execErr(OUT_OF_BINS);
    sec[i] = s;
  }
  return fromSeconds(t, sec, oNanos === 0 ? null : new Int32Array(n).fill(oNanos), valid);
}

const date_bin: ScalarFunction = {
  name: 'date_bin', ordering: dateBinOrder,
  doc: doc(`
Calculates time intervals and returns the start of the interval nearest to the specified timestamp. Use \`date_bin\` to downsample time series data by grouping rows into time-based "bins" or "windows" and applying an aggregate or selector function to each window.

For example, if you "bin" or "window" data into 15 minute intervals, an input timestamp of \`2023-01-01T18:18:18Z\` will be updated to the start time of the 15 minute bin it is in: \`2023-01-01T18:15:00Z\`.

For timestamp inputs, binning beyond the supported numeric or calendar range returns an error. A NULL source or interval still produces NULL.
`, 'date_bin(interval, expression[, origin_timestamp])', "SELECT date_bin(INTERVAL '15 minutes', time) FROM t;"),
  signature: signature(sig.oneOf(...UNITS.flatMap((u) => {
    const mdn = D.Interval('MonthDayNano'), dt = D.Interval('DayTime'), out: TypeSignature[] = [], zones = [null, TIMEZONE_WILDCARD];
    for (const iv of [mdn, dt]) for (const z of zones) out.push(sig.exact(iv, D.Timestamp(u, z), D.Timestamp('Nanosecond', z)));
    for (const iv of [mdn, dt]) for (const z of zones) out.push(sig.exact(iv, D.Timestamp(u, z)));
    const small = u === 'Second' || u === 'Millisecond', time = small ? D.Time32(u) : D.Time64(u);
    for (const iv of small ? [mdn, dt] : [dt, mdn]) out.push(sig.exact(iv, time, time), sig.exact(iv, time));
    return out;
  }))),
  returnType: ({ types }) => types[1]!,
  invoke([step, value, from]) {
    if (!(step instanceof Scalar)) throw notImpl('DATE_BIN only supports literal values for the stride argument, not arrays');
    const t = value!.type, iv = step.value as IntervalValue | null, time = isTimeOfDay(t);
    if (iv === null) return Scalar.null(t);
    if (iv.months !== 0 && (iv.days !== 0 || iv.nanos !== 0n)) throw notImpl('DATE_BIN stride does not support combination of month, day and nanosecond intervals');
    const stride = iv.months !== 0 ? BigInt(iv.months) : BigInt(iv.days) * NS_PER_DAY + iv.nanos;
    if (!fits64(stride)) throw execErr('DATE_BIN stride argument is too large');
    if (from !== undefined && !(from instanceof Scalar)) throw notImpl('DATE_BIN only supports literal values for the origin argument, not arrays');
    if (from?.value === null) throw execErr(`DATE_BIN expects origin argument to be a TIMESTAMP with nanosecond precision or a TIME but got ${typeToString(from.type)}`);
    if (time && (iv.months > 0 || (iv.months === 0 && stride >= NS_PER_DAY))) throw execErr('DATE_BIN stride for TIME input must be less than 1 day');
    if (stride <= 0n) throw execErr('DATE_BIN stride must be greater than zero');
    const origin = from === undefined ? 0n : BigInt(from.value as number) * (time ? TICK_NS[(t as TimestampType).unit] : 1n);
    return onColumn(value!, (v) => (iv.months !== 0 ? binMonths(v, iv.months, origin) : binNanos(v, stride, origin)));
  },
};

// ------------------------------------------------------------------------------------------- from and to numbers and text

/** Reads text with a chrono format. A time without an offset is in `zone`, or UTC. */
function parseFormatted(s: string, format: string, zone: Zone | null): ParsedTimestamp {
  const fail = (why: string): Error => execErr(`Error parsing timestamp from '${s}' using format '${format}': ${why}`);
  let body = s, fmt = format, named: Zone | null = null;
  if (fmt.trimEnd().endsWith(' %Z')) {
    const m = /^([^]*) ([^ ]*)$/.exec(s.trimEnd());
    if (m) {
      body = m[1]!;
      fmt = fmt.slice(0, -3);
      try { if (/^[+-]/.test(m[2]!)) throw 0; named = getZone(m[2]!); } catch { throw fail('failed to parse timezone'); }
    }
  } else if (fmt.includes('%Z')) throw fail("'%Z' is only supported at the end of the format string preceded by a space");
  const p = strptime(body, fmt);
  if (typeof p === 'string') throw fail(p);
  const at = named === null ? p.toInstant() : instantIn(p, named);
  if (typeof at !== 'string') return at;
  const local = p.toLocal(0), date = typeof local === 'string' ? p.toDate() : 0;
  if (typeof date === 'string') throw fail(date);
  const [sec, nanos] = typeof local === 'string' ? [date * DAY_SECONDS, 0] : [local.days * DAY_SECONDS + local.sec, local.nanos];
  const offsets = zone === null ? [0] : localOffsets(zone, sec);
  if (offsets.length !== 1) throw fail(at);
  return { sec: sec - offsets[0]!, nanos };
}
/** The instant of a parsed local time in a named zone. */
function instantIn(p: ParsedParts, zone: Zone): ParsedTimestamp | string {
  const { epoch, offset } = p.parts, l = p.toLocal(epoch === undefined ? 0 : zone.offsetAtUtc(epoch));
  if (typeof l === 'string') return l;
  const sec = l.days * DAY_SECONDS + l.sec, found = localOffsets(zone, sec).filter((o) => offset === undefined || offset === o);
  return found.length === 1 ? { sec: sec - found[0]!, nanos: l.nanos } : found.length === 0 ? 'no possible date and time matching input' : 'input is not enough for unique date and time';
}
function nanosOf(p: ParsedTimestamp): bigint {
  const ns = toNanos(p);
  if (!fits64(ns)) throw execErr(NANO_RANGE.slice('Parser error: '.length));
  return ns;
}

const checkFormats = (args: readonly Datum[], name: string): void => {
  if (args.length === 0) throw execErr(`${name} function requires 1 or more arguments, got 0`);
};
const checkText = (args: readonly Datum[], name: string): void => {
  args.forEach((a, i) => { if (i > 0 && !isString(a.type)) throw execErr(`${name} function unsupported data type at index ${i}: ${typeToString(a.type)}`); });
};
/** Parses text with the first format that works for each row. Null formats are skipped, and with no format left the result is null. */
function parseWith(args: readonly Datum[], ctx: CallContext, t: DataType, name: string, one: (s: string, format: string) => Raw): Datum {
  if (args[0] instanceof Scalar && args[0].value !== null) {
    const k = args.findIndex((a) => a instanceof Vector);
    if (k > 0) throw execErr(`Unsupported data type Array(StringArray) for function ${name}, arg # ${k}`);
  }
  return mapRows(args, ctx, (s, ...formats) => {
    if (s === null) return null;
    let error: unknown;
    for (const f of formats) if (f !== null) try { return one(s as string, f as string); } catch (e) { error = e; }
    if (error !== undefined) throw error;
    return null;
  }, t);
}

/** `to_timestamp` and its variants with a fixed unit. `zone` is the session's time zone. */
function toTimestamp(name: string, unit: TimeUnit, zone: string | null, description: string): ScalarFunction {
  const t = D.Timestamp(unit, zone), scale = TICK_NS[unit], fail = (d: DataType): Error => execErr(`Unsupported data type ${typeToString(d)} for function ${name}`);
  const invoke = (args: readonly Datum[], ctx: CallContext): Datum => {
    checkFormats(args, name);
    checkText(args, 'to_timestamp');
    const a = args[0]!, from = a.type;
    if (isString(from)) {
      const z = zone === null ? null : getZone(zone), ticks = (p: ParsedTimestamp): Raw => norm(nanosOf(p) / scale);
      if (args.length > 1) return parseWith(args, ctx, t, name, (s, f) => ticks(parseFormatted(s, f, z)));
      return mapStrict(args, ctx, (s: string) => { const p = parseTimestamp(s, z); if (typeof p === 'string') throw arrowErr(`Parser error: ${p}`); return ticks(p); }, t);
    }
    if (from.kind === 'Null' || from.kind === 'Timestamp') return castTo(a, t);
    if (name !== 'to_timestamp') {
      if (isFloat(from)) return castTo(castTo(a, D.Int64), t);
      if (isInteger(from) || isDecimal(from)) return castTo(a, t);
      throw fail(from);
    }
    // Plain to_timestamp reads numbers as seconds, fractions included.
    if (isInteger(from)) return castTo(castTo(a, D.Timestamp('Second')), t);
    if (isFloat(from)) return onColumn(a, (v) => {
      const d = v.plain().data as NumData;
      return mapWide(t, v.length, v.validity, (i) => {
        const x = Math.trunc(d[i]! * 1e9);
        return x >= 9223372036854775807 ? I64_MAX : x <= -9223372036854775808 ? I64_MIN : Math.abs(x) <= MAX_SAFE ? x + 0 : x === x ? BigInt(x) : 0;
      });
    });
    if (!isDecimal(from)) throw fail(from);
    const dec = from.kind === 'Decimal128' ? a : castTo(a, D.Decimal128(38, 9)), s = from.kind === 'Decimal128' ? from.scale : 9, power = 10n ** BigInt(Math.abs(9 - s));
    return mapStrict([dec], ctx, (x: number | bigint) => {
      const b = BigInt(x), ns = s <= 9 ? b * power : b / power;
      if (!fits64(ns)) throw execErr(`Decimal value ${b} with scale ${s} overflows timestamp nanoseconds`);
      return norm(ns);
    }, t);
  };
  return { name, ...(name !== 'to_timestamp' && { ordering: toTimestampOrder }), doc: doc(description, `${name}(expression[, ..., format_n])`, `SELECT ${name}('2023-01-31T09:26:56.123456789-05:00');`), signature: signature(sig.variadicAny), returnType: () => t, invoke };
}

const to_date: ScalarFunction = {
  name: 'to_date',
  doc: doc(`Converts a value to a date (\`YYYY-MM-DD\`).
Supports strings, numeric and timestamp types as input.
Strings are parsed as YYYY-MM-DD (e.g. '2023-07-20') if no [Chrono format](https://docs.rs/chrono/latest/chrono/format/strftime/index.html)s are provided.
Integers and doubles are interpreted as days since the unix epoch (\`1970-01-01T00:00:00Z\`).
Returns the corresponding date.

Note: \`to_date\` returns Date32, which represents its values as the number of days since unix epoch(\`1970-01-01\`) stored as signed 32 bit value. The largest supported date value is \`9999-12-31\`.`, 'to_date(expression[, format1, ..., format_n])', "SELECT to_date('2023/01/31', '%Y-%m-%d', '%Y/%m/%d');"),
  signature: signature(sig.variadicAny),
  returnType: () => D.Date32,
  invoke(args, ctx) {
    checkFormats(args, 'to_date');
    checkText(args, 'to_date');
    const a = args[0]!, t = a.type;
    if (isString(t)) {
      if (args.length > 1) return parseWith(args, ctx, D.Date32, 'to_date', (s, f) => { const p = parseFormatted(s, f, null); return Math.floor((p.sec + Math.floor(p.nanos / 1e9)) / DAY_SECONDS); });
      return mapStrict(args, ctx, (s: string) => { const d = parseDate(s); if (d === null) throw arrowErr('Parser error: Unable to cast to Date32 for converting from i64 to i32 failed'); return d; });
    }
    switch (t.kind) {
      case 'Null': case 'Int32': case 'Int64': case 'Date32': case 'Date64': case 'Timestamp': return castTo(a, D.Date32);
      default:
        if (isInteger(t)) return castTo(castTo(a, D.Int32), D.Date32);
        if (isFloat(t) || isDecimal(t)) return castTo(castTo(a, D.Int64), D.Date32);
        throw execErr(`Unsupported data type ${typeToString(t)} for function to_date`);
    }
  },
};

const TIME_FORMATS = ['%H:%M:%S%.f', '%H:%M:%S', '%H:%M'];
const to_time: ScalarFunction = {
  name: 'to_time',
  doc: doc(`Converts a value to a time (\`HH:MM:SS.nnnnnnnnn\`).
Supports strings and timestamps as input.
Strings are parsed as \`HH:MM:SS\`, \`HH:MM:SS.nnnnnnnnn\`, or \`HH:MM\` if no [Chrono format](https://docs.rs/chrono/latest/chrono/format/strftime/index.html)s are provided.
Timestamps will have the time portion extracted.
Returns the corresponding time.

Note: \`to_time\` returns Time64(Nanosecond), which represents the time of day in nanoseconds since midnight.`, 'to_time(expression[, format1, ..., format_n])', "SELECT to_time('02:30 PM', '%I:%M %p');"),
  signature: signature(sig.variadicAny),
  returnType: () => D.Time64('Nanosecond'),
  invoke(args, ctx) {
    checkFormats(args, 'to_time');
    checkText(args, 'to_time');
    const a = args[0]!, t = a.type;
    if (t.kind === 'Null') return Scalar.null(ctx.returnType);
    if (t.kind === 'Timestamp') return castTo(a, ctx.returnType);
    if (!isString(t)) throw execErr(`Unsupported data type ${typeToString(t)} for function to_time`);
    const formats = args.length === 1 ? TIME_FORMATS : args.slice(1).flatMap((f, i) => {
      if (f instanceof Vector) throw execErr(`to_time format argument ${i + 2} must be a scalar, not an array`);
      return f.value === null ? [] : [f.value as string];
    });
    return mapStrict([a], ctx, (s: string) => {
      for (const f of formats) {
        const p = strptime(s, f), at = typeof p === 'string' ? p : p.toTime();
        if (typeof at !== 'string') return at.sec * 1e9 + at.nanos;
      }
      throw execErr(`Error parsing '${s}' as time. Tried formats: [${formats.map((f) => JSON.stringify(f)).join(', ')}]`);
    });
  },
};

const to_unixtime: ScalarFunction = {
  name: 'to_unixtime', ordering: toUnixtimeOrder,
  doc: doc(`
Converts a value to seconds since the unix epoch (\`1970-01-01T00:00:00\`).
Supports strings, dates, timestamps, integer, unsigned integer, and float types as input.
Strings are parsed as RFC3339 (e.g. '2023-07-20T05:44:00')
if no [Chrono formats](https://docs.rs/chrono/latest/chrono/format/strftime/index.html) are provided.
Integers, unsigned integers, and floats are interpreted as seconds since the unix epoch (\`1970-01-01T00:00:00\`).`, 'to_unixtime(expression[, ..., format_n])', "SELECT to_unixtime('2020-09-08T12:00:00+00:00');"),
  signature: signature(sig.variadicAny),
  returnType: () => D.Int64,
  invoke(args, ctx) {
    checkFormats(args, 'to_unixtime');
    const a = args[0]!, t = a.type;
    if (args.length > 1) {
      if (!isString(t)) throw execErr(`to_unixtime function only accepts format arguments with string input, got ${args.length} arguments`);
      checkText(args, 'to_unixtime');
    }
    if (isString(t)) return castTo(toTimestamp('to_timestamp_seconds', 'Second', ctx.session.timeZone, '').invoke(args, ctx), D.Int64);
    if (t.kind === 'Date32' || t.kind === 'Date64') return castTo(castTo(a, D.Timestamp('Second')), D.Int64);
    if (t.kind === 'Timestamp') return castTo(castTo(a, D.Timestamp('Second', t.tz)), D.Int64);
    if (t.kind === 'Null' || isInteger(t) || isFloat(t)) return castTo(a, D.Int64);
    throw execErr(`Unsupported data type ${typeToString(t)} for function to_unixtime`);
  },
};

/** First and last second chrono can represent. */
const MIN_SECOND = MIN_DAY * DAY_SECONDS, MAX_SECOND = MAX_DAY * DAY_SECONDS + 86399;
const fromUnixtime = (sessionZone: string | null): ScalarFunction => ({
  name: 'from_unixtime', ordering: fromUnixtimeOrder,
  doc: doc(`
Converts an integer to a timestamp with second precision (\`Timestamp(Second)\`).
The integer is interpreted as the number of seconds since the unix epoch
(\`1970-01-01T00:00:00Z\`).

If the optional \`timezone\` argument is omitted, the timestamp is returned in the
session time zone (\`datafusion.execution.time_zone\`), which is unset (i.e.
timezone-naive) by default.`, 'from_unixtime(expression[, timezone])', "SELECT from_unixtime(1599572549, 'America/New_York');"),
  signature: signature(sig.oneOf(sig.exact(D.Int64, D.Utf8), sig.exact(D.Int64))),
  returnType({ types, scalars }) {
    if (types.length === 1) return D.Timestamp('Second', sessionZone);
    const zone = constantText(scalars[1]);
    if (!zone) throw execErr('from_unixtime requires its second argument to be a constant string');
    return D.Timestamp('Second', zone);
  },
  invoke([value, zoneArg]) {
    if (value!.type.kind !== 'Int64') throw execErr(`Unsupported data type ${typeToString(value!.type)} for function from_unixtime`);
    const name = zoneArg === undefined ? sessionZone : constantText(zoneArg);
    if (zoneArg !== undefined && name === null) throw execErr(`Unsupported data type ${typeToString(zoneArg.type)} for function from_unixtime`);
    let zone: Zone | null = null;
    if (name !== null) try { zone = getZone(name); } catch { /* reported when the value is used */ }
    return onColumn(value!, (v) => {
      const d = v.data as WideData;
      if (zone !== null) for (let i = 0; i < d.length; i++) {
        const s = Number(d[i]!);
        // Only instants within a day of the calendar's ends can have a wall time outside it.
        if ((s >= MIN_SECOND + DAY_SECONDS && s <= MAX_SECOND - DAY_SECONDS) || s < MIN_SECOND || s > MAX_SECOND || (v.validity !== null && v.validity[i] === 0)) continue;
        const local = s + zone.offsetAtUtc(s);
        if (local < MIN_SECOND || local > MAX_SECOND) throw execErr(`Cannot convert ${s} to a timestamp in timezone "${name}" for function from_unixtime: the local date and time is outside the supported range`);
      }
      return castVector(v, D.Timestamp('Second', name));
    });
  },
});

/** make_date and make_time: three integers to one, for every row. */
function fromParts(name: string, args: readonly Datum[], ctx: CallContext, f: (a: number, b: number, c: number) => number): Datum {
  if (args.some((a) => a instanceof Scalar && a.value === null)) return Scalar.null(ctx.returnType);
  if (args.every((a) => a instanceof Scalar)) return new Scalar(ctx.returnType, f(...(args.map((a) => a.value) as [number, number, number])));
  const n = ctx.n, [a, b, c] = args.map((x) => (x instanceof Scalar ? x.toVector(n) : x).plain()) as [Vector, Vector, Vector], out = new Int32Array(n);
  const valid = andValidity(andValidity(a.validity, b.validity), c.validity), x = a.data as Int32Array, y = b.data as Int32Array, z = c.data as Int32Array;
  for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) out[i] = f(x[i]!, y[i]!, z[i]!);
  return new Vector(ctx.returnType, n, out, valid);
}
const INT = implicitly(native.Int32, ['Integer', native.String], native.Int32);
const make_date: ScalarFunction = {
  name: 'make_date',
  doc: doc('Make a date from year/month/day component parts.', 'make_date(year, month, day)', 'SELECT make_date(2023, 1, 31);'),
  signature: signature(sig.coercible(INT, INT, INT)),
  returnType: () => D.Date32,
  invoke: (args, ctx) => fromParts('make_date', args, ctx, (y, m, d) => {
    if (m < 1 || m > 12) throw execErr(`Month value '${m}' is out of range`);
    if (d < 1 || d > 31) throw execErr(`Day value '${d}' is out of range`);
    if (y < -262143 || y > 262142 || !validYmd(y, m, d)) throw execErr(`Unable to parse date from ${y}, ${m}, ${d}`);
    return daysFromCivil(y, m, d);
  }),
};
const make_time: ScalarFunction = {
  name: 'make_time',
  doc: doc('Make a time from hour/minute/second component parts.', 'make_time(hour, minute, second)', 'SELECT make_time(13, 23, 1);'),
  signature: signature(sig.coercible(INT, INT, INT)),
  returnType: () => D.Time32('Second'),
  invoke: (args, ctx) => fromParts('make_time', args, ctx, (h, m, s) => {
    if (h < 0 || h > 24) throw execErr(`Hour value '${h}' is out of range`);
    if (m < 0 || m > 60) throw execErr(`Minute value '${m}' is out of range`);
    if (s < 0 || s > 60) throw execErr(`Second value '${s}' is out of range`);
    if (h > 23 || m > 59 || s > 59) throw execErr(`Unable to parse time from ${h}, ${m}, ${s}`);
    return h * 3600 + m * 60 + s;
  }),
};

// --------------------------------------------------------------------------------------------------------------- to_char

/** Prints values of type `t` with a chrono format. Durations know only 'ISO8601' and a readable default. */
function charFormatter(t: DataType, format: string): (v: Raw) => string {
  const o: Partial<FormatOptions> = t.kind === 'Date32' ? { dateFormat: format, datetimeFormat: format } : t.kind === 'Date64' ? { datetimeFormat: format } : isTimeOfDay(t) ? { timeFormat: format }
    : t.kind === 'Timestamp' ? { timestampFormat: format, timestampTzFormat: format } : { durationFormat: format.toUpperCase() === 'ISO8601' ? 'iso8601' : 'pretty' };
  const f = formatter(t, { ...DEFAULT_FORMAT, ...o });
  if (t.kind !== 'Date32') return f;
  // A date with a format that needs the time is printed as midnight.
  const asDateTime = formatter(D.Date64, { ...DEFAULT_FORMAT, datetimeFormat: format });
  let dateOnly = true;
  return (v) => {
    if (dateOnly) try { return f(v); } catch { dateOnly = false; }
    return asDateTime((v as number) * 86400000);
  };
}
const to_char: ScalarFunction = {
  name: 'to_char', aliases: ['date_format'],
  doc: doc('Returns a string representation of a date, time, timestamp or duration based on a [Chrono format](https://docs.rs/chrono/latest/chrono/format/strftime/index.html). This function works with temporal values. For numeric formatting, use a numeric formatter.', 'to_char(expression, format)', "SELECT to_char('2023-03-01'::date, '%d-%m-%Y');"),
  signature: signature(sig.oneOf(
    ...[D.Date32, D.Date64, D.Time64('Nanosecond'), D.Time64('Microsecond'), D.Time32('Millisecond'), D.Time32('Second')].map((t) => sig.exact(t, D.Utf8)),
    ...UNITS.flatMap((u) => [sig.exact(D.Timestamp(u, TIMEZONE_WILDCARD), D.Utf8), sig.exact(D.Timestamp(u), D.Utf8)]),
    ...UNITS.map((u) => sig.exact(D.Duration(u), D.Utf8)),
  )),
  returnType: () => D.Utf8,
  invoke([value, format], ctx) {
    const t = value!.type;
    if (format instanceof Scalar) {
      if (format.value === null) return Scalar.null(D.Utf8);
      const f = charFormatter(t, format.value as string);
      return mapStrict([value!], ctx, (v: Raw) => f(v));
    }
    const seen = new Map<string, (v: Raw) => string>();
    return mapStrict([value!, format!], ctx, (v: Raw, s: string) => {
      let f = seen.get(s);
      if (!f) { if (seen.size > 1000) seen.clear(); seen.set(s, (f = charFormatter(t, s))); }
      return f(v);
    });
  },
};

// ------------------------------------------------------------------------------------------------------------ time zones

/** Wall time in the value's own zone, as a timestamp without a zone. */
function toLocalTime(d: Datum): Datum {
  const t = d.type;
  if (t.kind === 'Null') return Scalar.null(NS);
  if (t.kind !== 'Timestamp') throw internalErr(`to_local_time function requires timestamp argument, got ${typeToString(t)}`);
  if (t.tz === null) return d;
  let zone: Zone;
  try { zone = getZone(t.tz); } catch { throw arrowErr(`Parser error: Invalid timezone "${t.tz}": failed to parse timezone`); }
  return onColumn(d, (v) => wallTime(v, zone));
}
/** The wall time of a zone for each timestamp, as a timestamp without a zone. */
export function wallTime(v: Vector, zone: Zone): Vector {
  const { unit } = v.type as TimestampType, c = clock(v), { n, day, second, nanos } = c, valid = v.validity, sec = new Float64Array(n), ok = inCalendar(c, valid);
  if (ok !== valid) throw execErr('The local time does not exist because there is a gap in the local time.');
  const offsets = toWallTime(c, zone);
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    const s = (sec[i] = day[i]! * DAY_SECONDS + second[i]!);
    if (s < MIN_SECOND || s > MAX_SECOND) throw execErr(`Timezone adjustment of timestamp ${String(v.get(i))} by ${offsets[i]} seconds exceeds Chrono's calendar range`);
    if (unit === 'Nanosecond' && !fitsNanos(s, nanos[i]!)) throw internalErr('Failed to convert DateTime to timestamp in nanosecond. This error may occur if the date is out of range. The supported date ranges are between 1677-09-21T00:12:43.145224192 and 2262-04-11T23:47:16.854775807');
  }
  return fromSeconds(D.Timestamp(unit), sec, nanos, valid);
}
const to_local_time: ScalarFunction = {
  name: 'to_local_time',
  doc: doc(`Converts a timestamp with a timezone to a timestamp without a timezone (with no offset or timezone information). This function handles daylight saving time changes.

A timestamp that already has no timezone is returned unchanged.

\`to_local_time\` uses the timezone that the value already has. To get the wall-clock time in a timezone that you name in the query, use [\`timezone(zone, expression)\`](#timezone) or \`expression AT TIME ZONE zone\`: for a timestamp with a timezone, both return the wall-clock time in \`zone\`, without a timezone.`, 'to_local_time(expression)', "SELECT to_local_time('2024-04-01T00:00:20Z'::timestamp AT TIME ZONE 'Europe/Brussels');"),
  signature: signature(sig.coercible(exactly('Timestamp'))),
  returnType: ({ types: [t] }) => (t!.kind === 'Timestamp' ? D.Timestamp(t!.unit) : NS),
  invoke: ([d]) => toLocalTime(d!),
};

const zoneName = (s: Datum | null | undefined): string => {
  const z = constantText(s);
  if (!z) throw execErr('timezone requires its first argument (the timezone) to be a constant, non-empty string');
  return z;
};
/** What `input AT TIME ZONE zone` first casts its input to. Values that already have a zone then lose it. */
const zoned = (t0: DataType, zone: string): TimestampType => { const t = t0.kind === 'Dictionary' ? t0.value : t0; return D.Timestamp(t.kind === 'Timestamp' ? t.unit : 'Nanosecond', zone); };
const hasZone = (t0: DataType): boolean => { const t = t0.kind === 'Dictionary' ? t0.value : t0; return t.kind === 'Timestamp' && t.tz !== null; };
const timezone: ScalarFunction = {
  name: 'timezone',
  doc: doc(`Converts a timestamp to another timezone. This is the function form of \`expression AT TIME ZONE zone\`, and it follows PostgreSQL and DuckDB:

- A timestamp **with** a timezone is an instant. The result is the wall-clock time of that instant in \`zone\`, as a timestamp **without** a timezone.
- A timestamp **without** a timezone is a wall-clock time. The result is the instant at which that wall-clock time occurs in \`zone\`, as a timestamp **with** the timezone \`zone\`.
- Any other type (for example a string) is converted as for a timestamp without a timezone.

The result keeps the time unit of a timestamp input.`, 'timezone(zone, expression)', "SELECT timezone('America/Denver', TIMESTAMP '2001-02-16 20:38:40');"),
  signature: signature(sig.coercible(text, exactly('Any'))),
  returnType: ({ types, scalars }) => { const t = zoned(types[1]!, zoneName(scalars[0])); return hasZone(types[1]!) ? D.Timestamp(t.unit) : t; },
  returnField: (a) => nullableField('timezone', timezone.returnType(a), a.fields[1]!.nullable),
  schemaName([zone, input]) {
    const z = zone!.kind === 'literal' ? constantText((zone as LiteralExpr).value) : null;
    return `${input!.outName} AT TIME ZONE ${z === null ? zone!.outName : `'${z}'`}`;
  },
  invoke([zone, input]) {
    const from = input!.type, d = castTo(input!, zoned(from, zoneName(zone)));
    return hasZone(from) ? toLocalTime(d) : d;
  },
};

// ------------------------------------------------------------------------------------------------------- the current time

/** The query's start as seconds since the epoch on the session's clock, and nanoseconds. An unknown zone counts as UTC. */
function wallClock(s: FunctionSession): [number, number] {
  const sec = Number(floorDivBig(s.now, NS_PER_SEC)), nanos = Number(s.now - BigInt(sec) * NS_PER_SEC);
  let offset = 0;
  if (s.timeZone !== null) try { offset = getZone(s.timeZone).offsetAtUtc(sec); } catch { /* UTC */ }
  return [sec + offset, nanos];
}
/** A function without arguments whose value is fixed when the query starts, so that planning replaces it by a literal. */
const constant = (f: Omit<ScalarFunction, 'signature' | 'invoke'>, value: (s: FunctionSession) => Raw): ScalarFunction => ({
  ...f, signature: signature(sig.nullary, 'stable'),
  invoke: (_, ctx) => new Scalar(ctx.returnType, value(ctx.session)),
  simplify: (_: readonly Expr[], info: SimplifyInfo) => (info.keepNow ? null : new LiteralExpr(new Scalar(f.returnType({ fields: [], types: [], scalars: [] }), value(info.session)))),
});
const current_date = constant({
  name: 'current_date', aliases: ['today'],
  doc: doc(`
Returns the current date in the session time zone.

The \`current_date()\` return value is determined at query time and will return the same date, no matter when in the query plan the function executes.
`, 'current_date()'),
  returnType: () => D.Date32,
}, (s) => Math.floor(wallClock(s)[0] / DAY_SECONDS));
const current_time = constant({
  name: 'current_time',
  doc: doc(`
Returns the current time in the session time zone.

The \`current_time()\` return value is determined at query time and will return the same time, no matter when in the query plan the function executes.

The session time zone can be set using the statement 'SET datafusion.execution.time_zone = desired time zone'. The time zone can be a value like +00:00, 'Europe/London' etc.
`, 'current_time()'),
  returnType: () => D.Time64('Nanosecond'),
}, (s) => { const [sec, nanos] = wallClock(s); return (sec - Math.floor(sec / DAY_SECONDS) * DAY_SECONDS) * 1e9 + nanos; });
const now = (zone: string | null): ScalarFunction => constant({
  name: 'now', aliases: ['current_timestamp'],
  doc: doc(`
Returns the current timestamp in the system configured timezone (None by default).

The \`now()\` return value is determined at query time and will return the same timestamp, no matter when in the query plan the function executes.
`, 'now()'),
  returnType: () => D.Timestamp('Nanosecond', zone),
  returnField: () => nullableField('now', D.Timestamp('Nanosecond', zone), false),
}, (s) => norm(s.now));

/** The original's text for `to_timestamp` and its variants. */
const timestampDoc = (digits: string, unit: string, note = '', utc = ', or UTC if no session time zone is set.\n'): string => `
Converts a value to a timestamp (\`YYYY-MM-DDT00:00:00${digits}<TZ>\`) in the session time zone. Supports strings,
integer, unsigned integer, and double types as input. Strings are parsed as RFC3339 (e.g. '2023-07-20T05:44:00')
if no [Chrono formats](https://docs.rs/chrono/latest/chrono/format/strftime/index.html) are provided.${' '}
Strings that parse without a time zone are treated as if they are in the
session time zone${utc}Integers, unsigned integers, and doubles are interpreted as ${unit} since the unix epoch (\`1970-01-01T00:00:00Z\`).
${note}
The session time zone can be set using the statement \`SET TIMEZONE = 'desired time zone'\`.
The time zone can be a value like +00:00, 'Europe/London' etc.
`;
const NANOSECOND_NOTE = `
Note: \`to_timestamp\` returns \`Timestamp(ns, TimeZone)\` where the time zone is the session time zone. The supported range
for integer input is between\`-9223372037\` and \`9223372036\`. Supported range for string input is between
\`1677-09-21T00:12:44.0\` and \`2262-04-11T23:47:16.0\`. Please use \`to_timestamp_seconds\`
for the input outside of supported bounds.
`;
/**
 * All functions of this file, for a session time zone (`datafusion.execution.time_zone`). The zone is part of the type that
 * `now`, `to_timestamp*` and `from_unixtime` return, so build them again when it changes.
 */
export const datetimeFunctionsFor = (zone: string | null): readonly ScalarFunction[] => [
  current_date, current_time, date_bin, date_part, date_trunc, fromUnixtime(zone), make_date, make_time, now(zone), timezone, to_char, to_date, to_local_time, to_time, to_unixtime,
  toTimestamp('to_timestamp', 'Nanosecond', zone, timestampDoc('.000000', 'seconds', NANOSECOND_NOTE)),
  toTimestamp('to_timestamp_seconds', 'Second', zone, timestampDoc('', 'seconds')),
  toTimestamp('to_timestamp_millis', 'Millisecond', zone, timestampDoc('.000', 'milliseconds')),
  toTimestamp('to_timestamp_micros', 'Microsecond', zone, timestampDoc('.000000', 'microseconds')),
  toTimestamp('to_timestamp_nanos', 'Nanosecond', zone, timestampDoc('.000000000', 'nanoseconds', '', '. ')),
];
export const datetimeFunctions: readonly ScalarFunction[] = datetimeFunctionsFor(null);
