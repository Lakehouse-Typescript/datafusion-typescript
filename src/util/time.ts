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
/** The first and the last day that the original's calendar knows. */
export const MIN_DAY = -96_465_292, MAX_DAY = 95_026_236;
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

export interface Zone { readonly name: string; /** Seconds to add to UTC to get local time, at a UTC instant. */ offsetAtUtc(sec: number): number }
const zones = new Map<string, Zone | null>();
const FIXED_RE = /^([+-])(\d{2})(?::?(\d{2}))?$/;

const OLDEST = -1e10, NEWEST = 4102444799;
class NamedZone implements Zone {
  readonly name: string;
  private readonly fmt: Intl.DateTimeFormat;
  private readonly years = new Map<number, { at: number[]; off: number[]; end: number }>();
  // The answer for the last instant asked about, and the span it holds for.
  private from = 0;
  private to = 0;
  private current = 0;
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
  private year(y: number): { at: number[]; off: number[]; end: number } {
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
    t = { at, off, end };
    this.years.set(y, t);
    return t;
  }
  offsetAtUtc(sec: number): number {
    if (sec >= this.from && sec < this.to) return this.current;
    // Like chrono-tz, keep the offset of the end of 2099 from then on, and local mean time before zones existed.
    const s = Math.min(Math.max(Math.floor(sec), OLDEST), NEWEST), t = this.year(civilFromDays(Math.floor(s / 86400)).y);
    let i = t.at.length - 1;
    while (i > 0 && t.at[i]! > s) i--;
    this.from = s === OLDEST ? -Infinity : t.at[i]!;
    this.to = s === NEWEST ? Infinity : (t.at[i + 1] ?? t.end);
    return (this.current = t.off[i]!);
  }
}

/** Looks up a zone by IANA name or fixed offset; throws for unknown names. */
export function getZone(tz: string): Zone {
  let z = zones.get(tz);
  if (z === undefined) {
    const m = FIXED_RE.exec(tz);
    if (m) {
      const off = (m[1] === '-' ? -1 : 1) * (Number(m[2]) * 3600 + Number(m[3] ?? 0) * 60);
      z = Math.abs(off) >= 86400 ? null : { name: tz, offsetAtUtc: () => off };
    } else if (tz === 'UTC' || tz === 'Etc/UTC') {
      z = { name: tz, offsetAtUtc: () => 0 };
    } else {
      try { z = /^[A-Z]/.test(tz) && zoneCase(tz) ? new NamedZone(tz) : null; } catch { z = null; }
    }
    zones.set(tz, z);
  }
  if (z === null) throw arrowErr(`Parser error: Invalid timezone "${tz}": failed to parse timezone`);
  return z;
}
/** chrono-tz names are case sensitive and Intl's are not, so compare with the spelling Intl gives back where it keeps the name. */
function zoneCase(tz: string): boolean {
  const known = new Intl.DateTimeFormat('en-US', { timeZone: tz }).resolvedOptions().timeZone;
  return known === tz || known.toLowerCase() !== tz.toLowerCase();
}
export function formatOffset(sec: number, colon: boolean): string {
  const a = Math.abs(sec);
  const h = Math.floor(a / 3600), m = Math.floor(a / 60) % 60, s = a % 60;
  return `${sec < 0 ? '-' : '+'}${p2(h)}${colon ? ':' : ''}${p2(m)}${s ? (colon ? ':' : '') + p2(s) : ''}`;
}
/** The offsets with which a wall-clock second exists, the earlier instant first: none in a gap, two in an overlap. */
export function localOffsets(zone: Zone, localSec: number): readonly number[] {
  const a = zone.offsetAtUtc(localSec - 86400), b = zone.offsetAtUtc(localSec + 86400), found: number[] = [];
  for (const off of a === b ? [a] : [a, b]) if (zone.offsetAtUtc(localSec - off) === off) found.push(off);
  const mid = zone.offsetAtUtc(localSec - a);
  if (mid !== a && mid !== b && zone.offsetAtUtc(localSec - mid) === mid) found.push(mid);
  return found.length > 1 ? found.sort((x, y) => y - x) : found;
}
/** The offset used when a wall-clock second is read as an instant: the later one in an overlap, and the one before the change in a gap. */
export function resolveLocal(zone: Zone, localSec: number): number { return localOffsets(zone, localSec).at(-1) ?? localOffsets(zone, localSec - 86400)[0] ?? zone.offsetAtUtc(localSec); }
/** Offset for a wall-clock second. In an overlap, 'earliest' takes the earlier instant and 'none' gives null. Null in a gap. */
export function localToOffset(zone: Zone, localSec: number, policy: 'earliest' | 'none' = 'earliest'): number | null {
  const found = localOffsets(zone, localSec);
  return found.length === 1 || (found.length > 1 && policy === 'earliest') ? found[0]! : null;
}

// ------------------------------------------------------------------------------------------------------------- parsing

const TS_RE = /^(\d{4})-(\d{2})-(\d{2})(?:([Tt ])(?:(\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?|(\d{2})(\d{2})(\d{2})(?!.?\d)|(\d{2}):(\d{2})(?![\d:.])))?(.*)$/s;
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
  let rest = m[14]!;
  let sec = daysFromCivil(y, mo, d) * 86400, nanos = 0;
  const local = (): ParsedTimestamp => ({ sec: tz ? sec - resolveLocal(tz, sec) : sec, nanos });
  if (m[4] === undefined) {
    if (rest === '') return local();
    return err(/^[Tt ]/.test(rest) ? 'error parsing time' : 'invalid timestamp separator');
  }
  const hh = +(m[5] ?? m[9] ?? m[12])!, mi = +(m[6] ?? m[10] ?? m[13])!;
  let ss = +(m[7] ?? m[11] ?? 0);
  if (hh > 23 || mi > 59 || ss > 60) return err('error parsing time');
  if (m[8] !== undefined) nanos = Number(m[8].slice(0, 9).padEnd(9, '0'));
  else if (m[7] !== undefined && rest.startsWith('.')) return err('error parsing time');
  if (ss === 60) { ss = 59; nanos += 1e9; }
  sec += hh * 3600 + mi * 60 + ss;
  if (rest === '') return local();
  if (rest === 'Z' || rest === 'z') return { sec, nanos };
  rest = rest.trimStart();
  let zone: Zone;
  try { zone = getZone(rest); } catch (e) { return (e as Error).message.replace(/^Arrow error: Parser error: /, ''); }
  return { sec: sec - resolveLocal(zone, sec), nanos };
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
  const checked = (v: bigint, what: string): bigint => { if (v > I64_MAX || v < I64_MIN) throw arrowErr(`Arithmetic overflow: Overflow happened on: ${what}`); return v; };
  const times = (i: bigint, k: bigint): bigint => checked(i * k, `${i} * ${k}`);
  for (const [i, f, unit, raw] of parsed) {
    const before = nanos;
    if (seen.has(unit)) throw bad(`. Repeated type '${raw}'`);
    seen.add(unit);
    switch (unit) {
      case 'Century': months += i * 1200n + (f * 12n) / 10n ** 13n; break;
      case 'Decade': months += i * 120n + (f * 12n) / 10n ** 14n; break;
      case 'Year': months += i * 12n + (f * 12n) / E15; break;
      case 'Month': months += i; days += (f * 3n) / 10n ** 14n; break;
      case 'Week': days += i * 7n; nanos += (f * 7n * 24n * 36n) / 10n ** 4n; break;
      case 'Day': days += i; nanos += (f * 24n * 36n) / 10n ** 4n; break;
      case 'Hour': nanos += times(i, 3_600_000_000_000n) + (f * 36n) / 10n ** 4n; break;
      case 'Minute': nanos += times(i, 60_000_000_000n) + (f * 6n) / 10n ** 5n; break;
      case 'Second': nanos += times(i, NS_PER_SEC) + f / 10n ** 6n; break;
      case 'Millisecond': nanos += times(i, 1_000_000n) + f / 10n ** 9n; break;
      case 'Microsecond': nanos += times(i, 1000n) + f / 10n ** 12n; break;
      case 'Nanosecond': nanos += i + f / E15; break;
    }
    if (months > 2147483647n || months < -2147483648n) throw arrowErr(`Parser error: Unable to represent ${i} ${raw} as months in a signed 32-bit integer`);
    if (days > 2147483647n || days < -2147483648n) throw arrowErr(`Parser error: Unable to represent ${i} ${raw} in a signed 32-bit integer`);
    checked(nanos, `${before} + ${nanos - before}`);
  }
  return new IntervalValue(Number(months), Number(days), nanos);
}

// ------------------------------------------------------------------------------------------------- strftime / strptime

const MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
const WEEKDAYS = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];

/** One piece of a chrono format: literal text, white space, or a specifier. `pad` applies to numbers; '' means none. */
type FormatItem = { readonly kind: 'text'; readonly text: string } | { readonly kind: 'space'; readonly text: string } | { readonly kind: 'spec'; readonly spec: string; readonly pad: '' | '0' | ' ' } | { readonly kind: 'error' };
const EXPAND: Readonly<Record<string, string>> = { D: '%m/%d/%y', x: '%m/%d/%y', F: '%Y-%m-%d', v: '%e-%b-%Y', R: '%H:%M', T: '%H:%M:%S', X: '%H:%M:%S', r: '%I:%M:%S %p', c: '%a %b %e %H:%M:%S %Y' };
const ITEM_RE = /%(?:([-_0]?)([CyqmdeUWVGgYjHkIlMSfuws])|(\.f|\.?[369]f|:{0,3}z|#z|[aAbhBpPZ+])|([DxFvRTXrc])|([tn%]))|%[-_0#]?[^]?|\s+|[^%\s]+/gu;
const formats = new Map<string, readonly FormatItem[]>();

function formatItems(fmt: string): readonly FormatItem[] {
  let items = formats.get(fmt);
  if (items) return items;
  items = [...fmt.matchAll(ITEM_RE)].flatMap((m): readonly FormatItem[] => {
    const [text, pad, num, fixed, group, char] = m;
    if (num) return [{ kind: 'spec', spec: num, pad: pad === '-' || (!pad && 'quws'.includes(num)) ? '' : pad === '_' || (!pad && 'ekl'.includes(num)) ? ' ' : '0' }];
    if (fixed) return [{ kind: 'spec', spec: fixed, pad: '' }];
    if (group) return formatItems(EXPAND[group]!);
    if (char) return [char === '%' ? { kind: 'text', text: '%' } : { kind: 'space', text: char === 't' ? '\t' : '\n' }];
    return [text.startsWith('%') ? { kind: 'error' } : /^\s/.test(text) ? { kind: 'space', text } : { kind: 'text', text }];
  });
  if (formats.size > 100) formats.clear();
  formats.set(fmt, items);
  return items;
}

/** What there is to print. `epochSec` is UTC; a missing part makes specifiers that need it fail. */
export interface FormatInput { days: number | null; secOfDay: number | null; nanos: number; offset: number | null; zoneName: string | null; epochSec: number | null }

const TWO_DIGITS = Array.from({ length: 100 }, (_, i) => String(i).padStart(2, '0'));

/** chrono's strftime. Throws when the format is malformed or needs a part the value does not have. */
export function strftime(fmt: string, v: FormatInput): string {
  let out = '', date: { y: number; m: number; d: number } | null = null;
  for (const it of formatItems(fmt)) {
    if (it.kind === 'text' || it.kind === 'space') { out += it.text; continue; }
    if (it.kind === 'error') throw arrowErr('Cast error: Format error');
    // The most common specifiers, without the general code below.
    if (it.pad === '0') {
      const { spec } = it, s = v.secOfDay;
      if (v.days !== null && (spec === 'Y' || spec === 'm' || spec === 'd')) {
        const c = (date ??= civilFromDays(v.days));
        if (spec !== 'Y') { out += TWO_DIGITS[spec === 'm' ? c.m : c.d]!; continue; }
        if (c.y >= 1000 && c.y <= 9999) { out += c.y; continue; }
      } else if (s !== null && v.nanos < 1e9 && (spec === 'H' || spec === 'M' || spec === 'S')) { out += TWO_DIGITS[spec === 'H' ? (s / 3600) | 0 : spec === 'M' ? ((s / 60) | 0) % 60 : s % 60]!; continue; }
    }
    const day = (): number => { if (v.days === null) throw arrowErr('Cast error: Format error'); return v.days; };
    const sod = (): number => { if (v.secOfDay === null) throw arrowErr('Cast error: Format error'); return v.secOfDay; };
    const off = (): number => { if (v.offset === null) throw arrowErr('Cast error: Format error'); return v.offset; };
    const civil = (): { y: number; m: number; d: number } => (date ??= civilFromDays(day()));
    const pad = (n: number, w: number): string => (it.pad === '' ? String(n) : n < 0 && it.pad === '0' ? `-${String(-n).padStart(w - 1, '0')}` : String(n).padStart(w, it.pad));
    const year = (y: number): string => {
      if (y >= 0 && y <= 9999) return pad(y, 4);
      const sign = y < 0 ? '-' : '+', a = String(Math.abs(y));
      return it.pad === '0' ? sign + a.padStart(4, '0') : it.pad === ' ' ? (sign + a).padStart(5) : sign + a;
    };
    const nanos = (digits: number): string => { sod(); return String(v.nanos % 1e9).padStart(9, '0').slice(0, digits); };
    switch (it.spec) {
      case 'Y': out += year(civil().y); break;
      // chrono keeps the century in one byte and does not expect more than two digits.
      case 'C': { const c = Math.floor(civil().y / 100) & 255; out += c < 10 ? pad(c, 2) : String.fromCharCode(48 + Math.floor(c / 10)) + (c % 10); break; }
      case 'y': out += pad(mod(civil().y, 100), 2); break;
      case 'G': out += year(isoWeek(day()).year); break;
      case 'g': out += pad(mod(isoWeek(day()).year, 100), 2); break;
      case 'V': out += pad(isoWeek(day()).week, 2); break;
      case 'q': out += String(Math.ceil(civil().m / 3)); break;
      case 'm': out += pad(civil().m, 2); break;
      case 'b': case 'h': out += MONTHS[civil().m - 1]!.slice(0, 3); break;
      case 'B': out += MONTHS[civil().m - 1]!; break;
      case 'd': case 'e': out += pad(civil().d, 2); break;
      case 'a': out += WEEKDAYS[weekday(day())]!.slice(0, 3); break;
      case 'A': out += WEEKDAYS[weekday(day())]!; break;
      case 'w': out += String(weekday(day())); break;
      case 'u': out += String(weekday(day()) || 7); break;
      case 'U': case 'W': out += pad(weekOfYear(day(), it.spec === 'U' ? 0 : 1), 2); break;
      case 'j': out += pad(dayOfYear(day()), 3); break;
      case 'H': case 'k': out += pad(Math.floor(sod() / 3600), 2); break;
      case 'I': case 'l': out += pad(Math.floor(sod() / 3600) % 12 || 12, 2); break;
      case 'P': out += sod() >= 43200 ? 'pm' : 'am'; break;
      case 'p': out += sod() >= 43200 ? 'PM' : 'AM'; break;
      case 'M': out += pad(Math.floor(sod() / 60) % 60, 2); break;
      case 'S': out += pad((sod() % 60) + (v.nanos >= 1e9 ? 1 : 0), 2); break;
      case 'f': sod(); out += pad(v.nanos % 1e9, 9); break;
      case '.f': sod(); out += formatFrac(v.nanos % 1e9); break;
      case '.3f': case '.6f': case '.9f': out += '.' + nanos(+it.spec[1]!); break;
      case '3f': case '6f': case '9f': out += nanos(+it.spec[0]!); break;
      case 'Z': out += formatOffset(off(), true); break; // arrow's zones have no abbreviations
      case 'z': case ':z': out += minutesOffset(off(), it.spec === ':z'); break;
      case '::z': { const o = formatOffset(off(), true); out += o.length === 6 ? o + ':00' : o; break; }
      case ':::z': out += formatOffset(off(), false).slice(0, 3); break;
      case '+': out += `${year(civil().y).padStart(4, '0')}-${p2(civil().m)}-${p2(civil().d)}T${formatTime(sod(), v.nanos)}${minutesOffset(off(), true)}`; break;
      case 's': if (v.epochSec === null) throw arrowErr('Cast error: Format error'); out += pad(v.epochSec, 9); break;
      default: throw arrowErr('Cast error: Format error'); // %#z only parses
    }
  }
  return out;
}
/** An offset rounded to whole minutes. */
const minutesOffset = (sec: number, colon: boolean): string => formatOffset(Math.sign(sec) * Math.floor((Math.abs(sec) + 30) / 60) * 60, colon);
const dayOfYear = (days: number): number => days - daysFromCivil(civilFromDays(days).y, 1, 1) + 1;
/** Week of the year, where week 1 starts at the first Sunday (`first` 0) or Monday (1). */
const weekOfYear = (days: number, first: 0 | 1): number => Math.floor((dayOfYear(days) - mod(weekday(days) - first, 7) + 6) / 7);

const OUT_OF_RANGE = 'input is out of range', IMPOSSIBLE = 'no possible date and time matching input', NOT_ENOUGH = 'input is not enough for unique date and time';
const INVALID = 'input contains invalid characters', TOO_SHORT = 'premature end of input', TOO_LONG = 'trailing input', BAD_FORMAT = 'bad or unsupported format string';
type PartName = 'year' | 'century' | 'year2' | 'isoYear' | 'isoYear2' | 'quarter' | 'month' | 'weekSun' | 'weekMon' | 'isoWeek' | 'weekday' | 'ordinal' | 'day' | 'half' | 'hour12' | 'minute' | 'second' | 'nanos' | 'epoch' | 'offset';

/** The numbers found in a text, and the dates and times they stand for. Methods return chrono's error text on failure. */
export class ParsedParts {
  readonly parts: Partial<Record<PartName, number>> = {};

  /** Records a number. False when the same part already has another value. */
  put(name: PartName, v: number): boolean {
    const old = this.parts[name];
    this.parts[name] = v;
    return old === undefined || old === v;
  }
  /** Days since the epoch. */
  toDate(): number | string {
    const p = this.parts;
    const full = (y: number | undefined, c: number | undefined, r: number | undefined): number | undefined | string => {
      if (c === undefined && r === undefined) return y;
      if (y !== undefined) return y >= 0 && (c ?? Math.floor(y / 100)) === Math.floor(y / 100) && (r ?? y % 100) === y % 100 ? y : IMPOSSIBLE;
      return r === undefined ? NOT_ENOUGH : c === undefined ? r + (r < 70 ? 2000 : 1900) : c * 100 + r;
    };
    const y = full(p.year, p.century, p.year2), iy = full(p.isoYear, undefined, p.isoYear2);
    if (typeof y === 'string') return y;
    if (typeof iy === 'string') return iy;
    let d: number;
    if (y !== undefined && (y > 262142 || y < -262143)) return p.month !== undefined && p.day !== undefined || p.ordinal !== undefined ? OUT_OF_RANGE : NOT_ENOUGH;
    if (y !== undefined && p.month !== undefined && p.day !== undefined) { if (!validYmd(y, p.month, p.day)) return OUT_OF_RANGE; d = daysFromCivil(y, p.month, p.day); }
    else if (y !== undefined && p.ordinal !== undefined) { if (p.ordinal === 366 && !isLeap(y)) return OUT_OF_RANGE; d = daysFromCivil(y, 1, 1) + p.ordinal - 1; }
    else if (y !== undefined && (p.weekSun !== undefined || p.weekMon !== undefined) && p.weekday !== undefined) {
      const first = p.weekSun !== undefined ? 0 : 1, jan1 = daysFromCivil(y, 1, 1);
      d = jan1 + mod(first - weekday(jan1), 7) + ((p.weekSun ?? p.weekMon!) - 1) * 7 + mod(p.weekday - first, 7);
      if (civilFromDays(d).y !== y) return IMPOSSIBLE;
    } else if (iy !== undefined && p.isoWeek !== undefined && p.weekday !== undefined) {
      const jan4 = daysFromCivil(iy, 1, 4);
      d = jan4 - mod(weekday(jan4) - 1, 7) + (p.isoWeek - 1) * 7 + mod(p.weekday - 1, 7);
      if (isoWeek(d).year !== iy) return OUT_OF_RANGE;
    } else return NOT_ENOUGH;
    // Everything else that was given must agree with the date.
    const c = civilFromDays(d), iso = isoWeek(d);
    const facts: Partial<Record<PartName, number>> = {
      year: c.y, century: Math.floor(c.y / 100), year2: mod(c.y, 100), month: c.m, day: c.d, quarter: Math.ceil(c.m / 3), ordinal: dayOfYear(d), weekday: weekday(d),
      isoYear: iso.year, isoYear2: mod(iso.year, 100), isoWeek: iso.week, weekSun: weekOfYear(d, 0), weekMon: weekOfYear(d, 1),
    };
    for (const k of Object.keys(facts) as PartName[]) if (p[k] !== undefined && p[k] !== facts[k]) return IMPOSSIBLE;
    return d;
  }
  /** Seconds since midnight, and nanoseconds. A leap second is second 59 with nanoseconds of 1e9 or more. */
  toTime(): { sec: number; nanos: number } | string {
    const { half, hour12, minute, second, nanos } = this.parts;
    if (half === undefined || hour12 === undefined || minute === undefined || (nanos !== undefined && second === undefined)) return NOT_ENOUGH;
    const leap = second === 60;
    return { sec: (half * 12 + hour12) * 3600 + minute * 60 + (leap ? 59 : (second ?? 0)), nanos: (nanos ?? 0) + (leap ? 1e9 : 0) };
  }
  /** Wall-clock date and time at a UTC offset. A Unix timestamp (`%s`) fills in what is missing. */
  toLocal(offset: number): { days: number; sec: number; nanos: number } | string {
    const d = this.toDate(), t = this.toTime(), epoch = this.parts.epoch;
    if (typeof d === 'number' && typeof t !== 'string') {
      const at = d * 86400 + t.sec - offset;
      return epoch !== undefined && epoch !== at && !(t.nanos >= 1e9 && epoch === at + 1) ? IMPOSSIBLE : { days: d, ...t };
    }
    if (epoch === undefined) return typeof d === 'string' ? d : (t as string);
    if (d === OUT_OF_RANGE || d === IMPOSSIBLE) return d;
    let ts = epoch + offset;
    if (Math.abs(ts) > 8.3e12) return OUT_OF_RANGE;
    const q = new ParsedParts();
    Object.assign(q.parts, this.parts);
    if (q.parts.second === 60) { const s = mod(ts, 60); if (s === 0) ts--; else if (s !== 59) return IMPOSSIBLE; } else if (!q.put('second', mod(ts, 60))) return IMPOSSIBLE;
    const days = Math.floor(ts / 86400), sod = ts - days * 86400, hour = Math.floor(sod / 3600);
    if (!(q.put('year', civilFromDays(days).y) && q.put('ordinal', dayOfYear(days)) && q.put('half', hour >= 12 ? 1 : 0) && q.put('hour12', hour % 12) && q.put('minute', Math.floor(sod / 60) % 60))) return IMPOSSIBLE;
    const d2 = q.toDate(), t2 = q.toTime();
    return typeof d2 === 'string' ? d2 : typeof t2 === 'string' ? t2 : { days: d2, ...t2 };
  }
  /** The instant, when the text has an offset or a Unix timestamp. */
  toInstant(): { sec: number; nanos: number } | string {
    const { offset, epoch } = this.parts;
    if (offset === undefined && epoch === undefined) return NOT_ENOUGH;
    const l = this.toLocal(offset ?? 0);
    if (typeof l === 'string') return l;
    return Math.abs(offset ?? 0) >= 86400 ? OUT_OF_RANGE : { sec: l.days * 86400 + l.sec - (offset ?? 0), nanos: l.nanos };
  }
}

/** Specifiers that read a number: width, smallest and largest value, and the part to set. */
const NUMBERS: Readonly<Record<string, readonly [number, number, number, PartName]>> = {
  Y: [4, -2147483648, 2147483647, 'year'], G: [4, -2147483648, 2147483647, 'isoYear'], C: [2, 0, 99, 'century'], y: [2, 0, 99, 'year2'], g: [2, 0, 99, 'isoYear2'], q: [1, 1, 4, 'quarter'],
  m: [2, 1, 12, 'month'], d: [2, 1, 31, 'day'], e: [2, 1, 31, 'day'], U: [2, 0, 53, 'weekSun'], W: [2, 0, 53, 'weekMon'], V: [2, 1, 53, 'isoWeek'], w: [1, 0, 6, 'weekday'], u: [1, 1, 7, 'weekday'],
  j: [3, 1, 366, 'ordinal'], H: [2, 0, 23, 'hour12'], k: [2, 0, 23, 'hour12'], I: [2, 1, 12, 'hour12'], l: [2, 1, 12, 'hour12'], M: [2, 0, 59, 'minute'], S: [2, 0, 60, 'second'], f: [9, 0, 999999999, 'nanos'], s: [20, 0, Infinity, 'epoch'],
};

/** chrono's strptime. Returns the parts found in `s`, or chrono's error text. */
export function strptime(s: string, fmt: string): ParsedParts | string {
  const p = new ParsedParts();
  let at = 0;
  const skip = (): void => { while (at < s.length && /\s/.test(s[at]!)) at++; };
  const digits = (min: number, max: number): number | string => {
    if (s.length - at < min) return TOO_SHORT;
    let v = 0, k = 0;
    for (; k < max && at + k < s.length; k++) { const c = s.charCodeAt(at + k) - 48; if (c < 0 || c > 9) break; v = v * 10 + c; }
    if (k < min) return s.length - at <= k ? TOO_SHORT : INVALID;
    at += k;
    return k > 15 && BigInt(s.slice(at - k, at)) > I64_MAX ? OUT_OF_RANGE : v;
  };
  const number = (spec: string): string | null => {
    const [width, lo, hi, part] = NUMBERS[spec]!;
    skip();
    let v: number | string;
    if ((spec === 'Y' || spec === 'G') && (s[at] === '-' || s[at] === '+')) { const neg = s[at++] === '-'; v = digits(1, 99); if (neg && typeof v === 'number') v = -v; } else v = digits(1, width);
    if (typeof v === 'string') return v;
    if (v < lo || v > hi) return OUT_OF_RANGE;
    if (part === 'weekday') v %= 7;
    if (part === 'hour12') { if ((spec === 'H' || spec === 'k') && !p.put('half', v >= 12 ? 1 : 0)) return IMPOSSIBLE; v %= 12; }
    return p.put(part, v) ? null : IMPOSSIBLE;
  };
  const name = (names: readonly string[], part: PartName, base: number, long: boolean): string | null => {
    if (s.length - at < 3) return TOO_SHORT;
    const head = s.slice(at, at + 3).toLowerCase(), k = names.findIndex((x) => x.slice(0, 3).toLowerCase() === head);
    if (k < 0) return INVALID;
    const n = names[k]!;
    at += long && s.slice(at, at + n.length).toLowerCase() === n.toLowerCase() ? n.length : 3;
    return p.put(part, k + base) ? null : IMPOSSIBLE;
  };
  const fraction = (width: number | null): string | null => {
    const start = at, v = digits(width ?? 1, width ?? 9);
    if (typeof v === 'string') return v;
    const n = v * 10 ** (9 - (at - start));
    if (width === null) while (at < s.length && s[at]! >= '0' && s[at]! <= '9') at++;
    return p.put('nanos', n) ? null : IMPOSSIBLE;
  };
  /** `+05:30`, `+0530`; also `Z` when `zulu`, and `+05` when `short`. */
  const zone = (zulu: boolean, short: boolean): string | null => {
    skip();
    if (zulu && (s[at] === 'Z' || s[at] === 'z')) { at++; return p.put('offset', 0) ? null : IMPOSSIBLE; }
    if (at >= s.length) return TOO_SHORT;
    const c = s[at]!;
    if (c !== '+' && c !== '-' && c !== '−') return INVALID;
    at++;
    if (s.length - at < 2) return TOO_SHORT;
    const h = digits(2, 2);
    if (typeof h === 'string') return h;
    while (at < s.length && /[:\s]/.test(s[at]!)) at++;
    let m: number | string = 0;
    if (s.length - at >= 2) { m = digits(2, 2); if (typeof m === 'string') return m; if (m > 59) return OUT_OF_RANGE; } else if (!short || at < s.length) return TOO_SHORT;
    return p.put('offset', (c === '+' ? 1 : -1) * (h * 3600 + m * 60)) ? null : IMPOSSIBLE;
  };
  const literal = (t: string): string | null => {
    if (s.length - at < t.length) return TOO_SHORT;
    if (!s.startsWith(t, at)) return INVALID;
    at += t.length;
    return null;
  };
  const rfc3339 = (): string | null => {
    const steps = (specs: string): string | null => { for (const c of specs) { const e = NUMBERS[c] ? number(c) : (skip(), literal(c)); if (e) return e; } return null; };
    const e = steps('Y-m-d');
    if (e) return e;
    if (at >= s.length) return TOO_SHORT;
    if (!'tT '.includes(s[at]!)) return INVALID;
    at++;
    const e2 = steps('H:M:S') ?? (s[at] === '.' ? (at++, fraction(null)) : null);
    if (e2) return e2;
    skip();
    if (s.slice(at, at + 3).toUpperCase() === 'UTC') { at += 3; return p.put('offset', 0) ? null : IMPOSSIBLE; }
    return zone(true, false);
  };
  for (const it of formatItems(fmt)) {
    let e: string | null = null;
    if (it.kind === 'error') return BAD_FORMAT;
    if (it.kind === 'space') skip();
    else if (it.kind === 'text') e = literal(it.text);
    else if (NUMBERS[it.spec]) e = number(it.spec);
    else switch (it.spec) {
      case 'b': case 'h': case 'B': e = name(MONTHS, 'month', 1, it.spec === 'B'); break;
      case 'a': case 'A': e = name(WEEKDAYS, 'weekday', 0, it.spec === 'A'); break;
      case 'p': case 'P': {
        const t = s.slice(at, at + 2).toLowerCase();
        if (t.length < 2) return TOO_SHORT;
        if (t !== 'am' && t !== 'pm') return INVALID;
        at += 2;
        e = p.put('half', t === 'pm' ? 1 : 0) ? null : IMPOSSIBLE;
        break;
      }
      case '.f': if (s[at] === '.') { at++; e = fraction(null); } break;
      case '.3f': case '.6f': case '.9f': if (s[at] === '.') { at++; e = fraction(+it.spec[1]!); } break;
      case '3f': case '6f': case '9f': e = fraction(+it.spec[0]!); break;
      case 'Z': while (at < s.length && !/\s/.test(s[at]!)) at++; break;
      case '+': e = rfc3339(); break;
      default: e = zone(it.spec === '#z', it.spec === '#z');
    }
    if (e !== null) return e;
  }
  return at < s.length ? TOO_LONG : p;
}
