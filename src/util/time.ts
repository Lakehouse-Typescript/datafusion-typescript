import { arrowErr } from './errors.ts';
import { I64_MAX, I64_MIN } from './num.ts';

export const DAY_SECONDS = 86400;
export const NS_PER_SEC = 1_000_000_000n;
export const NS_PER_DAY = 86_400_000_000_000n;

/** An Arrow interval. DayTime intervals keep their milliseconds in `nanos`. */
export class IntervalValue {
  readonly months: number;
  readonly days: number;
  readonly nanos: bigint;
  constructor(months: number, days: number, nanos: bigint) {
    this.months = months;
    this.days = days;
    this.nanos = nanos;
  }
  neg(): IntervalValue { return new IntervalValue(-this.months + 0, -this.days + 0, -this.nanos); }
  equals(o: IntervalValue): boolean { return this.months === o.months && this.days === o.days && this.nanos === o.nanos; }
  get isZero(): boolean { return this.months === 0 && this.days === 0 && this.nanos === 0n; }
}

export const floorDiv = (a: number, b: number): number => Math.floor(a / b);
export const mod = (a: number, b: number): number => { const r = a % b; return r < 0 ? r + b : r + 0; };
export const floorDivBig = (a: bigint, b: bigint): bigint => { const q = a / b; return a % b < 0n ? q - 1n : q; };

/** Days since 1970-01-01 for a proleptic Gregorian date. */
export function daysFromCivil(y: number, m: number, d: number): number {
  const yy = m <= 2 ? y - 1 : y;
  const era = Math.floor(yy / 400);
  const yoe = yy - era * 400;
  const doy = Math.floor((153 * (m + (m > 2 ? -3 : 9)) + 2) / 5) + d - 1;
  const doe = yoe * 365 + Math.floor(yoe / 4) - Math.floor(yoe / 100) + doy;
  return era * 146097 + doe - 719468;
}
export interface Civil { y: number; m: number; d: number }
export function civilFromDays(z0: number): Civil {
  const z = z0 + 719468;
  const era = Math.floor(z / 146097);
  const doe = z - era * 146097;
  const yoe = Math.floor((doe - Math.floor(doe / 1460) + Math.floor(doe / 36524) - Math.floor(doe / 146096)) / 365);
  const doy = doe - (365 * yoe + Math.floor(yoe / 4) - Math.floor(yoe / 100));
  const mp = Math.floor((5 * doy + 2) / 153);
  const d = doy - Math.floor((153 * mp + 2) / 5) + 1;
  const m = mp < 10 ? mp + 3 : mp - 9;
  return { y: yoe + era * 400 + (m <= 2 ? 1 : 0), m, d };
}
export const isLeap = (y: number): boolean => (y % 4 === 0 && y % 100 !== 0) || y % 400 === 0;
const MDAYS = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
export const daysInMonth = (y: number, m: number): number => (m === 2 && isLeap(y) ? 29 : MDAYS[m - 1]!);
export function validYmd(y: number, m: number, d: number): boolean { return m >= 1 && m <= 12 && d >= 1 && d <= daysInMonth(y, m); }
/** Adds months, clamping the day to the target month's length. */
export function addMonthsToDays(days: number, months: number): number {
  const c = civilFromDays(days);
  const t = c.y * 12 + (c.m - 1) + months;
  const y = Math.floor(t / 12), m = t - y * 12 + 1;
  return daysFromCivil(y, m, Math.min(c.d, daysInMonth(y, m)));
}
export const weekday = (days: number): number => mod(days + 4, 7); // 0 = Sunday
export function isoWeek(days: number): { year: number; week: number } {
  const dow = mod(days + 3, 7); // 0 = Monday
  const thursday = days - dow + 3;
  const y = civilFromDays(thursday).y;
  return { year: y, week: Math.floor((thursday - daysFromCivil(y, 1, 1)) / 7) + 1 };
}

const p2 = (n: number): string => (n < 10 ? '0' + n : String(n));
export function formatYear(y: number): string {
  if (y >= 0 && y <= 9999) return String(y).padStart(4, '0');
  return (y < 0 ? '-' : '+') + String(Math.abs(y)).padStart(4, '0');
}
export function formatDate(days: number): string {
  const c = civilFromDays(days);
  return `${formatYear(c.y)}-${p2(c.m)}-${p2(c.d)}`;
}
/** Fraction of a second: none, or 3, 6 or 9 digits. */
export function formatFrac(nanos: number): string {
  if (nanos === 0) return '';
  const s = String(nanos).padStart(9, '0');
  return '.' + (s.endsWith('000000') ? s.slice(0, 3) : s.endsWith('000') ? s.slice(0, 6) : s);
}
export function formatTime(secOfDay: number, nanos: number): string {
  const h = Math.floor(secOfDay / 3600), m = Math.floor(secOfDay / 60) % 60, s = secOfDay % 60;
  return nanos >= 1e9 ? `${p2(h)}:${p2(m)}:60${formatFrac(nanos - 1e9)}` : `${p2(h)}:${p2(m)}:${p2(s)}${formatFrac(nanos)}`;
}

// ---------------------------------------------------------------------------------------------------------- time zones

interface Zone { offsetAtUtc(sec: number): number; name: string; abbrev(sec: number): string }
const zones = new Map<string, Zone | null>();
const FIXED_RE = /^(?:UTC|GMT)?([+-])(\d{2}):?(\d{2})?$/;

class NamedZone implements Zone {
  readonly name: string;
  private readonly fmt: Intl.DateTimeFormat;
  private readonly years = new Map<number, { at: number[]; off: number[] }>();
  constructor(name: string) {
    this.name = name;
    this.fmt = new Intl.DateTimeFormat('en-US', { timeZone: name, hourCycle: 'h23', year: 'numeric', month: 'numeric', day: 'numeric', hour: 'numeric', minute: 'numeric', second: 'numeric', era: 'short' });
  }
  private raw(sec: number): number {
    let y = 0, mo = 0, d = 0, h = 0, mi = 0, s = 0, bc = false;
    for (const p of this.fmt.formatToParts(sec * 1000)) {
      switch (p.type) {
        case 'year': y = +p.value; break;
        case 'month': mo = +p.value; break;
        case 'day': d = +p.value; break;
        case 'hour': h = +p.value; break;
        case 'minute': mi = +p.value; break;
        case 'second': s = +p.value; break;
        case 'era': bc = p.value.startsWith('B'); break;
      }
    }
    return daysFromCivil(bc ? 1 - y : y, mo, d) * 86400 + h * 3600 + mi * 60 + s - sec;
  }
  private year(y: number): { at: number[]; off: number[] } {
    let t = this.years.get(y);
    if (t) return t;
    const start = daysFromCivil(y, 1, 1) * 86400, end = daysFromCivil(y + 1, 1, 1) * 86400;
    const at = [start], off = [this.raw(start)];
    const step = 13 * 86400;
    let lo = start, loOff = off[0]!;
    while (lo < end) {
      const hi = Math.min(lo + step, end);
      const hiOff = this.raw(hi);
      if (hiOff !== loOff) {
        let a = lo, b = hi;
        while (b - a > 1) { const m = Math.floor((a + b) / 2); if (this.raw(m) === loOff) a = m; else b = m; }
        at.push(b); off.push(hiOff);
      }
      lo = hi; loOff = hiOff;
    }
    t = { at, off };
    this.years.set(y, t);
    return t;
  }
  offsetAtUtc(sec: number): number {
    const s = Math.floor(sec);
    if (s > 8.64e12 || s < -8.64e12) return 0;
    const t = this.year(civilFromDays(Math.floor(s / 86400)).y);
    let i = t.at.length - 1;
    while (i > 0 && t.at[i]! > s) i--;
    return t.off[i]!;
  }
  abbrev(sec: number): string {
    const parts = new Intl.DateTimeFormat('en-US', { timeZone: this.name, timeZoneName: 'short' }).formatToParts(sec * 1000);
    const v = parts.find((p) => p.type === 'timeZoneName')?.value ?? '';
    return /^GMT[+-]/.test(v) ? formatOffset(this.offsetAtUtc(sec), false).replace(/00$/, '') : v;
  }
}

/** Looks up a zone by IANA name or fixed offset; throws for unknown names. */
export function getZone(tz: string): Zone {
  let z = zones.get(tz);
  if (z === undefined) {
    const m = FIXED_RE.exec(tz);
    if (m && !tz.startsWith('UTC') && !tz.startsWith('GMT')) {
      const off = (m[1] === '-' ? -1 : 1) * (Number(m[2]) * 3600 + Number(m[3] ?? 0) * 60);
      z = Number(m[2]) > 23 || Number(m[3] ?? 0) > 59 ? null : { name: tz, offsetAtUtc: () => off, abbrev: () => formatOffset(off, true) };
    } else if (tz === 'UTC' || tz === 'Z' || tz === 'Etc/UTC') {
      z = { name: tz, offsetAtUtc: () => 0, abbrev: () => 'UTC' };
    } else {
      try { z = /^[+-]/.test(tz) || tz === '' ? null : new NamedZone(tz); } catch { z = null; }
      if (z && !validZoneCase(tz)) z = null;
    }
    zones.set(tz, z);
  }
  if (z === null) throw arrowErr(`Parser error: Invalid timezone "${tz}": failed to parse timezone`);
  return z;
}
/** chrono-tz names are case sensitive; Intl's are not. */
function validZoneCase(tz: string): boolean { return /^[A-Z]/.test(tz) || tz === 'localtime'; }
export function formatOffset(sec: number, colon: boolean): string {
  const a = Math.abs(sec);
  const h = Math.floor(a / 3600), m = Math.floor(a / 60) % 60, s = a % 60;
  return `${sec < 0 ? '-' : '+'}${p2(h)}${colon ? ':' : ''}${p2(m)}${s ? (colon ? ':' : '') + p2(s) : ''}`;
}
/** Offset for a wall-clock second. `ambiguous` picks the earlier/later reading; 'none' returns null for gaps and overlaps. */
export function localToOffset(zone: Zone, localSec: number, policy: 'earliest' | 'none' = 'earliest'): number | null {
  const a = zone.offsetAtUtc(localSec - 86400), b = zone.offsetAtUtc(localSec + 86400);
  const cands: number[] = [];
  for (const off of a === b ? [a] : [a, b]) if (zone.offsetAtUtc(localSec - off) === off) cands.push(off);
  const mid = zone.offsetAtUtc(localSec - a);
  if (mid !== a && mid !== b && zone.offsetAtUtc(localSec - mid) === mid) cands.push(mid);
  if (cands.length === 1) return cands[0]!;
  if (cands.length === 0) return policy === 'none' ? null : null;
  return policy === 'none' ? null : Math.max(...cands);
}

// ------------------------------------------------------------------------------------------------------------- parsing

const TS_RE = /^(\d{4})-(\d{2})-(\d{2})(?:([Tt ])(?:(\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?|(\d{2})(\d{2})(\d{2})))?(.*)$/s;
export interface ParsedTimestamp { /** Seconds since the epoch, UTC. */ sec: number; nanos: number }
const NANO_RANGE = 'Parser error: The dates that can be represented as nanoseconds have to be between 1677-09-21T00:12:44.0 and 2262-04-11T23:47:16.854775804';

/** Parses arrow's timestamp grammar. Text without an offset is read in `tz` (UTC by default). Returns an error string on failure. */
export function parseTimestamp(s: string, tz: Zone | null = null): ParsedTimestamp | string {
  const err = (c: string) => `Error parsing timestamp from '${s}': ${c}`;
  if (s.length < 10) return err('timestamp must contain at least 10 characters');
  const m = TS_RE.exec(s);
  if (!m) return err('error parsing date');
  const y = +m[1]!, mo = +m[2]!, d = +m[3]!;
  if (!validYmd(y, mo, d)) return err('error parsing date');
  let rest = m[12]!;
  let sec = daysFromCivil(y, mo, d) * 86400, nanos = 0;
  const local = (): ParsedTimestamp | string => {
    if (!tz) return { sec, nanos };
    const off = localToOffset(tz, sec, 'none');
    return off === null ? err('error computing timezone offset') : { sec: sec - off, nanos };
  };
  if (m[4] === undefined) {
    if (rest === '') return local();
    return err(/^[Tt ]/.test(rest) ? 'error parsing time' : 'invalid timestamp separator');
  }
  const hh = +(m[5] ?? m[9])!, mi = +(m[6] ?? m[10])!;
  let ss = +(m[7] ?? m[11])!;
  if (hh > 23 || mi > 59 || ss > 60) return err('error parsing time');
  if (m[8] !== undefined) nanos = Number(m[8].slice(0, 9).padEnd(9, '0'));
  else if (rest.startsWith('.')) return err('error parsing time');
  if (ss === 60) { ss = 59; nanos += 1e9; }
  sec += hh * 3600 + mi * 60 + ss;
  if (rest === '') return local();
  if (rest === 'Z' || rest === 'z') return { sec, nanos };
  rest = rest.trimStart();
  let zone: Zone;
  try { zone = getZone(rest); } catch (e) { return (e as Error).message.replace(/^Arrow error: Parser error: /, ''); }
  const off = localToOffset(zone, sec, 'none');
  return off === null ? err('error computing timezone offset') : { sec: sec - off, nanos };
}

export function toNanos(t: ParsedTimestamp): bigint { return BigInt(t.sec) * NS_PER_SEC + BigInt(t.nanos); }
export function checkNanoRange(n: bigint): bigint {
  if (n > I64_MAX || n < I64_MIN) throw arrowErr(NANO_RANGE);
  return n;
}
export { NANO_RANGE };

const DATE_RE = /^(\d{4})-(\d{1,2})-(\d{1,2})$/;
export function parseDate(str: string): number | null {
  let s = str;
  for (let pass = 0; pass < 2; pass++) {
    const r = parseDate1(s);
    if (r !== null) return r;
    const t = str.trim();
    if (t === s) return null;
    s = t;
  }
  return null;
}
function parseDate1(s: string): number | null {
  if (s[0] === '+' || s[0] === '-') {
    const m = /^([+-]\d{4,})-(\d{1,2})-(\d{1,2})$/.exec(s);
    if (!m) return null;
    const y = +m[1]!, mo = +m[2]!, d = +m[3]!;
    if (!validYmd(y, mo, d)) return null;
    const days = daysFromCivil(y, mo, d);
    return Math.abs(days) > 2147483647 ? null : days;
  }
  if (s.length > 10) {
    const t = parseTimestamp(s);
    return typeof t === 'string' ? null : Math.floor(t.sec / 86400);
  }
  let m = DATE_RE.exec(s);
  if (!m) { m = /^(\d{4})(\d{2})(\d{2})$/.exec(s); if (!m) return null; }
  const y = +m[1]!, mo = +m[2]!, d = +m[3]!;
  return validYmd(y, mo, d) ? daysFromCivil(y, mo, d) : null;
}

const TIME_RE = /^(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?( [AaPp][Mm])?$/;
/** Nanoseconds since midnight, or null. */
export function parseTime(str: string): bigint | null {
  const m = TIME_RE.exec(str) ?? TIME_RE.exec(str.trim());
  if (!m) return null;
  let h = +m[1]!;
  const mi = +m[2]!;
  let s = +(m[3] ?? 0), n = Number((m[4] ?? '').slice(0, 9).padEnd(9, '0'));
  if (m[5]) {
    if (h < 1 || h > 12) return null;
    const pm = m[5][1]!.toLowerCase() === 'p';
    h = h === 12 ? (pm ? 12 : 0) : pm ? h + 12 : h;
  }
  if (s === 60) { s = 59; n += 1e9; }
  if (h > 23 || mi > 59 || s > 59) return null;
  return BigInt(h * 3600 + mi * 60 + s) * NS_PER_SEC + BigInt(n);
}

type IUnit = 'Century' | 'Decade' | 'Year' | 'Month' | 'Week' | 'Day' | 'Hour' | 'Minute' | 'Second' | 'Millisecond' | 'Microsecond' | 'Nanosecond';
const IUNITS: Record<string, IUnit> = {};
for (const [u, names] of Object.entries({
  Century: 'c cent cents century centuries', Decade: 'dec decs decade decades', Year: 'y yr yrs year years', Month: 'mon mons month months',
  Week: 'w week weeks', Day: 'd day days', Hour: 'h hr hrs hour hours', Minute: 'm min mins minute minutes', Second: 's sec secs second seconds',
  Millisecond: 'ms msec msecs msecond mseconds millisecond milliseconds', Microsecond: 'us usec usecs usecond useconds microsecond microseconds',
  Nanosecond: 'nanosecond nanoseconds',
})) for (const n of names.split(' ')) IUNITS[n] = u as IUnit;
export const intervalUnit = (s: string): IUnit | undefined => IUNITS[s.toLowerCase()];

const E15 = 10n ** 15n;
/** Parses interval text such as `1 year 2.5 days 3 hours`. Fractions spill into smaller units as in PostgreSQL. */
export function parseInterval(value: string, defaultUnit: IUnit = 'Month'): IntervalValue {
  const bad = (extra = '') => arrowErr(`Parser error: Invalid input syntax for type interval: ${JSON.stringify(value)}${extra}`);
  const words = value.split(/\s/u);
  const pairs: [string, string | null][] = [];
  for (let i = 0; i < words.length; i++) {
    const w = words[i]!;
    const at = w.search(/[^0-9.-]/);
    if (at >= 0) pairs.push([w.slice(0, at), w.slice(at)]);
    else if (i + 1 < words.length) pairs.push([w, words[++i]!]);
    else pairs.push([w, null]);
  }
  let months = 0n, days = 0n, nanos = 0n;
  const seen = new Set<IUnit>();
  const parsed: [bigint, bigint, IUnit, string][] = [];
  for (const [a, u] of pairs) {
    const m = /^(-?)(\d*)(?:\.(\d{1,15}))?$/.exec(a);
    const unit = u === null ? defaultUnit : intervalUnit(u);
    if (!m || (m[2] === '' && m[3] === undefined) || !unit) throw bad();
    const neg = m[1] === '-';
    const int = BigInt(m[2] || '0');
    if (int > I64_MAX) throw bad();
    const frac = BigInt((m[3] ?? '').padEnd(15, '0'));
    parsed.push([neg ? -int : int, neg ? -frac : frac, unit, u ?? '']);
  }
  for (const [i, f, unit, raw] of parsed) {
    if (seen.has(unit)) throw bad(`. Repeated type '${raw}'`);
    seen.add(unit);
    switch (unit) {
      case 'Century': months += i * 1200n + (f * 12n) / 10n ** 13n; break;
      case 'Decade': months += i * 120n + (f * 12n) / 10n ** 14n; break;
      case 'Year': months += i * 12n + (f * 12n) / E15; break;
      case 'Month': months += i; days += (f * 3n) / 10n ** 14n; break;
      case 'Week': days += i * 7n; nanos += (f * 7n * 24n * 36n) / 10n ** 4n; break;
      case 'Day': days += i; nanos += (f * 24n * 36n) / 10n ** 4n; break;
      case 'Hour': nanos += i * 3_600_000_000_000n + (f * 36n) / 10n ** 4n; break;
      case 'Minute': nanos += i * 60_000_000_000n + (f * 6n) / 10n ** 5n; break;
      case 'Second': nanos += i * NS_PER_SEC + f / 10n ** 6n; break;
      case 'Millisecond': nanos += i * 1_000_000n + f / 10n ** 9n; break;
      case 'Microsecond': nanos += i * 1000n + f / 10n ** 12n; break;
      case 'Nanosecond': nanos += i + f / E15; break;
    }
    if (months > 2147483647n || months < -2147483648n) throw arrowErr(`Parser error: Unable to represent ${i} ${raw} as months in a signed 32-bit integer`);
    if (days > 2147483647n || days < -2147483648n) throw arrowErr(`Parser error: Unable to represent ${i} ${raw} in a signed 32-bit integer`);
    if (nanos > I64_MAX || nanos < I64_MIN) throw arrowErr(`Arithmetic overflow: Overflow happened on: ${i} * ${raw}`);
  }
  return new IntervalValue(Number(months), Number(days), nanos);
}

// ------------------------------------------------------------------------------------------------- strftime / strptime

const MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
const WEEKDAYS = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];

export interface FormatInput { days: number | null; secOfDay: number | null; nanos: number; offset: number | null; zoneName: string | null; epochSec: number | null }

/** chrono's strftime. Throws when the format needs a part the value does not have. */
export function strftime(fmt: string, v: FormatInput): string {
  const fail = (): never => { throw arrowErr(`Cast error: Format error`); };
  let out = '';
  const day = (): number => v.days ?? fail();
  const sod = (): number => v.secOfDay ?? fail();
  const pad = (n: number, w: number, p: string, def: string): string => {
    const c = p === '' ? def : p;
    if (c === '-') return String(n);
    const s = String(Math.abs(n)).padStart(w, c === '_' ? ' ' : '0');
    return n < 0 ? '-' + s : s;
  };
  for (let i = 0; i < fmt.length; i++) {
    const c = fmt[i]!;
    if (c !== '%') { out += c; continue; }
    let f = fmt[++i];
    if (f === undefined) return fail();
    let p = '';
    if (f === '-' || f === '_' || f === '0') { p = f; f = fmt[++i]; if (f === undefined) return fail(); }
    switch (f) {
      case 'Y': { const y = civilFromDays(day()).y; out += p === '-' ? String(y) : p === '_' ? String(y).padStart(4) : formatYear(y); break; }
      case 'C': out += pad(Math.floor(civilFromDays(day()).y / 100), 2, p, '0'); break;
      case 'y': out += pad(mod(civilFromDays(day()).y, 100), 2, p, '0'); break;
      case 'q': out += String(Math.floor((civilFromDays(day()).m - 1) / 3) + 1); break;
      case 'm': out += pad(civilFromDays(day()).m, 2, p, '0'); break;
      case 'b': case 'h': out += MONTHS[civilFromDays(day()).m - 1]!.slice(0, 3); break;
      case 'B': out += MONTHS[civilFromDays(day()).m - 1]!; break;
      case 'd': out += pad(civilFromDays(day()).d, 2, p, '0'); break;
      case 'e': out += pad(civilFromDays(day()).d, 2, p, '_'); break;
      case 'a': out += WEEKDAYS[weekday(day())]!.slice(0, 3); break;
      case 'A': out += WEEKDAYS[weekday(day())]!; break;
      case 'w': out += String(weekday(day())); break;
      case 'u': out += String(weekday(day()) || 7); break;
      case 'U': { const d = day(), y0 = daysFromCivil(civilFromDays(d).y, 1, 1); out += pad(Math.floor((d - y0 + 7 - weekday(d)) / 7), 2, p, '0'); break; }
      case 'W': { const d = day(), y0 = daysFromCivil(civilFromDays(d).y, 1, 1); out += pad(Math.floor((d - y0 + 7 - mod(weekday(d) - 1, 7)) / 7), 2, p, '0'); break; }
      case 'G': out += formatYear(isoWeek(day()).year); break;
      case 'g': out += pad(mod(isoWeek(day()).year, 100), 2, p, '0'); break;
      case 'V': out += pad(isoWeek(day()).week, 2, p, '0'); break;
      case 'j': { const d = day(); out += pad(d - daysFromCivil(civilFromDays(d).y, 1, 1) + 1, 3, p, '0'); break; }
      case 'D': case 'x': out += strftime('%m/%d/%y', v); break;
      case 'F': out += strftime('%Y-%m-%d', v); break;
      case 'v': out += strftime('%e-%b-%Y', v); break;
      case 'H': out += pad(Math.floor(sod() / 3600), 2, p, '0'); break;
      case 'k': out += pad(Math.floor(sod() / 3600), 2, p, '_'); break;
      case 'I': out += pad(Math.floor(sod() / 3600) % 12 || 12, 2, p, '0'); break;
      case 'l': out += pad(Math.floor(sod() / 3600) % 12 || 12, 2, p, '_'); break;
      case 'P': out += sod() >= 43200 ? 'pm' : 'am'; break;
      case 'p': out += sod() >= 43200 ? 'PM' : 'AM'; break;
      case 'M': out += pad(Math.floor(sod() / 60) % 60, 2, p, '0'); break;
      case 'S': out += pad((sod() % 60) + (v.nanos >= 1e9 ? 1 : 0), 2, p, '0'); break;
      case 'f': sod(); out += String(v.nanos % 1e9).padStart(9, '0'); break;
      case '.': {
        const n = fmt[i + 1];
        if (n === 'f') { sod(); out += formatFrac(v.nanos % 1e9); i++; break; }
        if ((n === '3' || n === '6' || n === '9') && fmt[i + 2] === 'f') { sod(); out += '.' + String(v.nanos % 1e9).padStart(9, '0').slice(0, +n); i += 2; break; }
        return fail();
      }
      case '3': case '6': case '9': if (fmt[i + 1] !== 'f') return fail(); sod(); out += String(v.nanos % 1e9).padStart(9, '0').slice(0, +f); i++; break;
      case 'R': out += strftime('%H:%M', v); break;
      case 'T': case 'X': out += strftime('%H:%M:%S', v); break;
      case 'r': out += strftime('%I:%M:%S %p', v); break;
      case 'Z': if (v.offset === null) return fail(); out += v.zoneName !== null ? getZone(v.zoneName).abbrev(v.epochSec!) : formatOffset(v.offset, true); break;
      case 'z': if (v.offset === null) return fail(); out += formatOffset(v.offset, false); break;
      case ':': {
        if (v.offset === null) return fail();
        if (fmt[i + 1] === 'z') { out += formatOffset(v.offset, true); i++; break; }
        if (fmt[i + 1] === ':' && fmt[i + 2] === 'z') { const o = formatOffset(v.offset, true); out += o.length === 6 ? o + ':00' : o; i += 2; break; }
        return fail();
      }
      case '#': if (fmt[i + 1] !== 'z' || v.offset === null) return fail(); { const o = formatOffset(v.offset, false); out += o.endsWith('00') ? o.slice(0, 3) : o; } i++; break;
      case 'c': out += strftime('%a %b %e %H:%M:%S %Y', v); break;
      case '+': out += strftime('%Y-%m-%dT%H:%M:%S%.f%:z', v); break;
      case 's': if (v.epochSec === null) return fail(); out += String(v.epochSec); break;
      case 't': out += '\t'; break;
      case 'n': out += '\n'; break;
      case '%': out += '%'; break;
      default: return fail();
    }
  }
  return out;
}

export interface ParsedParts { days: number | null; secOfDay: number | null; nanos: number; offset: number | null; zone: string | null }
/** chrono's strptime. Returns the parts, or chrono's error text. */
export function strptime(s: string, fmt: string): ParsedParts | string {
  let pos = 0;
  let year: number | null = null, century: number | null = null, y2: number | null = null, month: number | null = null, dom: number | null = null, doy: number | null = null;
  let isoY: number | null = null, isoW: number | null = null, wd: number | null = null;
  let hour: number | null = null, hour12: number | null = null, pm: boolean | null = null, min: number | null = null, sec: number | null = null, nanos = 0, hasNanos = false;
  let offset: number | null = null, epoch: number | null = null, zone: string | null = null;
  const INVALID = 'input contains invalid characters', SHORT = 'premature end of input', RANGE = 'input is out of range';
  let err: string | null = null;
  const num = (max: number, signed = false): number => {
    while (/\s/.test(s[pos] ?? '')) pos++;
    if (pos >= s.length) { err ??= SHORT; return 0; }
    const m = (signed ? /^[+-]?\d+/ : /^\d+/).exec(s.slice(pos, pos + (signed && /[+-]/.test(s[pos]!) ? 20 : max)));
    if (!m) { err ??= INVALID; return 0; }
    pos += m[0].length;
    return +m[0];
  };
  const chk = (v: number, lo: number, hi: number): number => { if (v < lo || v > hi) err ??= RANGE; return v; };
  const name = (names: string[]): number => {
    const rest = s.slice(pos).toLowerCase();
    for (let k = 0; k < names.length; k++) {
      const n = names[k]!.toLowerCase();
      if (rest.startsWith(n)) { pos += n.length; return k; }
      if (rest.startsWith(n.slice(0, 3))) { pos += 3; return k; }
    }
    err ??= rest.length < 3 ? SHORT : INVALID;
    return 0;
  };
  const frac = (n: number | null): void => {
    const m = /^\d+/.exec(n === null ? s.slice(pos) : s.slice(pos, pos + n));
    if (!m || (n !== null && m[0].length < n)) { err ??= pos >= s.length ? SHORT : INVALID; return; }
    pos += m[0].length;
    nanos = Number(m[0].slice(0, 9).padEnd(9, '0')); hasNanos = true;
  };
  const off = (): void => {
    while (/\s/.test(s[pos] ?? '')) pos++;
    const m = /^([+-])(\d{2}):?(\d{2})?|^[Zz]|^(?:UTC|utc)/.exec(s.slice(pos));
    if (!m) { err ??= pos >= s.length ? SHORT : INVALID; return; }
    pos += m[0].length;
    offset = m[1] ? (m[1] === '-' ? -1 : 1) * (+m[2]! * 3600 + +(m[3] ?? 0) * 60) : 0;
  };
  const lit = (c: string): void => {
    if (/\s/.test(c)) { while (/\s/.test(s[pos] ?? '')) pos++; return; }
    if (pos >= s.length) { err ??= SHORT; return; }
    if (s[pos] !== c) { err ??= INVALID; return; }
    pos++;
  };
  const run = (f: string): void => {
    for (let i = 0; i < f.length && !err; i++) {
      const c = f[i]!;
      if (c !== '%') { lit(c); continue; }
      let k = f[++i];
      if (k === '-' || k === '_' || k === '0') k = f[++i];
      switch (k) {
        case 'Y': year = num(4, true); break;
        case 'C': century = num(2); break;
        case 'y': y2 = num(2); break;
        case 'm': month = chk(num(2), 1, 12); break;
        case 'b': case 'h': case 'B': month = name(MONTHS) + 1; break;
        case 'd': case 'e': dom = chk(num(2), 1, 31); break;
        case 'a': case 'A': wd = name(WEEKDAYS); break;
        case 'w': wd = num(1); break;
        case 'u': wd = num(1) % 7; break;
        case 'j': doy = chk(num(3), 1, 366); break;
        case 'G': isoY = num(4, true); break;
        case 'V': isoW = chk(num(2), 1, 53); break;
        case 'U': case 'W': num(2); break;
        case 'D': case 'x': run('%m/%d/%y'); break;
        case 'F': run('%Y-%m-%d'); break;
        case 'v': run('%e-%b-%Y'); break;
        case 'H': case 'k': hour = chk(num(2), 0, 23); break;
        case 'I': case 'l': hour12 = chk(num(2), 1, 12); break;
        case 'p': case 'P': { const t = s.slice(pos, pos + 2).toLowerCase(); if (t === 'am' || t === 'pm') { pm = t === 'pm'; pos += 2; } else err ??= t.length < 2 ? SHORT : INVALID; break; }
        case 'M': min = chk(num(2), 0, 59); break;
        case 'S': sec = chk(num(2), 0, 60); break;
        case 'f': frac(null); break;
        case '.': {
          const n = f[i + 1];
          if (n === 'f') { i++; if (s[pos] === '.') { pos++; frac(null); } } else { i += 2; if (s[pos] === '.') { pos++; frac(Number(n)); } }
          break;
        }
        case '3': case '6': case '9': i++; frac(Number(k)); break;
        case 'R': run('%H:%M'); break;
        case 'T': case 'X': run('%H:%M:%S'); break;
        case 'r': run('%I:%M:%S %p'); break;
        case 'z': off(); break;
        case ':': i++; if (f[i] === ':') i++; off(); break;
        case '#': i++; off(); break;
        case 'Z': { const m = /^[A-Za-z][A-Za-z0-9_+-]*(?:\/[A-Za-z0-9_+-]+)*/.exec(s.slice(pos)); if (m) { pos += m[0].length; zone = m[0]; } else err ??= SHORT; break; }
        case 'c': run('%a %b %e %H:%M:%S %Y'); break;
        case '+': run('%Y-%m-%dT%H:%M:%S%.f%:z'); break;
        case 's': epoch = num(20, true); break;
        case 't': case 'n': lit(' '); break;
        case '%': lit('%'); break;
        default: err = 'bad or unsupported format string';
      }
    }
  };
  run(fmt);
  if (err) return err;
  if (pos < s.length) return 'trailing input';
  if (epoch !== null) return { days: Math.floor(epoch / 86400), secOfDay: mod(epoch, 86400), nanos: hasNanos ? nanos : 0, offset: offset ?? 0, zone };
  let y: number | null = year;
  const y2v = y2 as number | null;
  if (y === null && y2v !== null) y = century !== null ? century * 100 + y2v : y2v < 70 ? 2000 + y2v : 1900 + y2v;
  let days: number | null = null;
  if (y !== null && month !== null && dom !== null) { if (!validYmd(y, month, dom)) return RANGE; days = daysFromCivil(y, month, dom); }
  else if (y !== null && doy !== null) { if (doy === 366 && !isLeap(y)) return RANGE; days = daysFromCivil(y, 1, 1) + doy - 1; }
  else if (isoY !== null && isoW !== null && wd !== null) { const jan4 = daysFromCivil(isoY, 1, 4); days = jan4 - mod(weekday(jan4) - 1, 7) + (isoW - 1) * 7 + mod(wd - 1, 7); }
  if (days !== null && wd !== null && weekday(days) !== wd) return 'no possible date and time matching input';
  let h: number | null = hour;
  if (h === null && hour12 !== null && pm !== null) h = (hour12 % 12) + (pm ? 12 : 0);
  let sod: number | null = null;
  if (h !== null && min !== null) {
    let ss = (sec as number | null) ?? 0;
    if (ss === 60) { ss = 59; nanos += 1e9; }
    sod = h * 3600 + min * 60 + ss;
  }
  return { days, secOfDay: sod, nanos, offset, zone };
}


