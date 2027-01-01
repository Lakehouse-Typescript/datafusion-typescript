import { type DataType, type StructType, type UnionType, type TimeUnit, debugStr, typeToString, unitPerSecond } from './datatype.ts';
import { Vector, Scalar, type Raw, UnionValue } from './vector.ts';
import { formatDecimal, I64_MIN, ryuFloat, rustF16 } from '../util/num.ts';
import { IntervalValue, formatDate, formatTime, strftime, getZone, formatOffset } from '../util/time.ts';
import { castErr } from '../util/errors.ts';

/** How values are written as text. Formats of dates and times are those of `strftime`; null stands for the standard one. */
export interface FormatOptions {
  null: string;
  safe: boolean;
  dateFormat: string | null;
  datetimeFormat: string | null;
  timestampFormat: string | null;
  timestampTzFormat: string | null;
  timeFormat: string | null;
  durationFormat: 'pretty' | 'iso8601';
  quotedStrings?: boolean;
}
/** Arrow's own defaults, used when casting to text. */
export const DEFAULT_FORMAT: FormatOptions = { null: '', safe: true, dateFormat: null, datetimeFormat: null, timestampFormat: null, timestampTzFormat: null, timeFormat: null, durationFormat: 'pretty' };

/** Splits a tick count into whole seconds and nanoseconds within the second. */
export function splitTicks(v: number | bigint, unit: TimeUnit): [number, number] {
  if (typeof v === 'number') {
    const k = unitPerSecond(unit);
    const s = Math.floor(v / k);
    return [s, (v - s * k) * (1e9 / k)];
  }
  const k = BigInt(unitPerSecond(unit));
  let s = v / k, r = v % k;
  if (r < 0n) { r += k; s -= 1n; }
  return [Number(s), Number(r) * (1e9 / Number(k))];
}

const MAX_SEC = 8210266876799, MIN_SEC = -8334601228800; // chrono's representable range
function dateTimeText(sec: number, nanos: number): string {
  const days = Math.floor(sec / 86400);
  return `${formatDate(days)}T${formatTime(sec - days * 86400, nanos)}`;
}
export function formatTimestamp(v: number | bigint, unit: TimeUnit, tz: string | null, fmt: string | null): string {
  const [sec, nanos] = splitTicks(v, unit);
  if (sec > MAX_SEC || sec < MIN_SEC) throw castErr(`Failed to convert ${v} to datetime for Timestamp(${{ Second: 's', Millisecond: 'ms', Microsecond: 'µs', Nanosecond: 'ns' }[unit]}${tz === null ? '' : `, ${debugStr(tz)}`})`);
  if (tz === null) {
    if (fmt === null) return dateTimeText(sec, nanos);
    const days = Math.floor(sec / 86400);
    return strftime(fmt, { days, secOfDay: sec - days * 86400, nanos, offset: null, zoneName: null, epochSec: sec });
  }
  const zoned = getZone(tz).offsetAtUtc(sec);
  // Old local mean times have offsets with seconds, which the text form has no room for: those print in UTC.
  const off = fmt === null && zoned % 60 !== 0 ? 0 : zoned, local = sec + off;
  if (fmt === null) return dateTimeText(local, nanos) + (off === 0 ? 'Z' : formatOffset(off, true));
  const days = Math.floor(local / 86400);
  return strftime(fmt, { days, secOfDay: local - days * 86400, nanos, offset: off, zoneName: tz, epochSec: sec });
}

const pad9 = (n: bigint | number, w: number): string => String(n).padStart(w, '0');
function formatDuration(v0: number | bigint, unit: TimeUnit, style: 'pretty' | 'iso8601'): string {
  const v = BigInt(v0);
  if (unit === 'Second' && (v > 9223372036854775n || v < -9223372036854775n)) return '<invalid>';
  if (unit === 'Millisecond' && v === I64_MIN) return '<invalid>';
  const scale = unit === 'Second' ? 0 : unit === 'Millisecond' ? 3 : unit === 'Microsecond' ? 6 : 9;
  const k = 10n ** BigInt(scale);
  if (style === 'iso8601') {
    const neg = v < 0n, a = neg ? -v : v;
    const s = a / k, ns = (a % k) * 10n ** BigInt(9 - scale);
    if (a === 0n) return 'P0D';
    const frac = ns === 0n ? '' : '.' + pad9(ns, 9).replace(/0+$/, '');
    return `${neg ? '-' : ''}PT${s}${frac}S`;
  }
  const secs = v / k, sub = v - secs * k, mins = secs / 60n, hours = mins / 60n, days = hours / 24n;
  const s = secs - mins * 60n, m = mins - hours * 60n, h = hours - days * 24n;
  if (scale === 0) return `${days} days ${h} hours ${m} mins ${s} secs`;
  const abs = (x: bigint) => (x < 0n ? -x : x);
  return sub < 0n ? `${days} days ${h} hours ${m} mins -${abs(s)}.${pad9(-sub, scale)} secs` : `${days} days ${h} hours ${m} mins ${s}.${pad9(sub, scale)} secs`;
}
export function formatInterval(iv: IntervalValue, unit: 'YearMonth' | 'DayTime' | 'MonthDayNano'): string {
  if (unit === 'YearMonth') { const y = Math.floor(iv.months / 12); return `${y} years ${iv.months - y * 12} mons`; }
  if (iv.isZero) return '0 secs';
  const parts: string[] = [];
  if (iv.months !== 0) parts.push(`${iv.months} mons`);
  if (iv.days !== 0) parts.push(`${iv.days} days`);
  if (iv.nanos !== 0n) {
    const k = unit === 'DayTime' ? 1000n : 1_000_000_000n;
    const v = unit === 'DayTime' ? iv.nanos / 1_000_000n : iv.nanos;
    const secs = v / k, mins = secs / 60n, hours = mins / 60n;
    const s = secs - mins * 60n, m = mins - hours * 60n, sub = v % k;
    if (hours !== 0n) parts.push(`${hours} hours`);
    if (m !== 0n) parts.push(`${m} mins`);
    if (s !== 0n || sub !== 0n) parts.push(`${s < 0n || sub < 0n ? '-' : ''}${s < 0n ? -s : s}.${pad9(sub < 0n ? -sub : sub, unit === 'DayTime' ? 3 : 9)} secs`);
  }
  return parts.join(' ');
}
const hexBytes = Array.from({ length: 256 }, (_, n) => n.toString(16).padStart(2, '0'));
export function toHex(b: Uint8Array): string {
  // A buffer view costs more than a few lookups for short binary keys.
  if (b.length >= 16) return Buffer.from(b.buffer, b.byteOffset, b.byteLength).toString('hex');
  let s = '';
  for (let i = 0; i < b.length; i++) s += hexBytes[b[i]!]!;
  return s;
}

type Fmt = (v: Raw) => string;
/** Builds a formatter for non-null values of a type; nested nulls print as `opts.null`. */
export function formatter(t: DataType, opts: FormatOptions = DEFAULT_FORMAT): Fmt {
  const nullable = (f: Fmt): Fmt => (v) => (v === null ? opts.null : f(v));
  switch (t.kind) {
    case 'Null': return () => opts.null;
    case 'Boolean': return (v) => (v ? 'true' : 'false');
    case 'Float16': return (v) => rustF16(v as number);
    case 'Float32': return (v) => ryuFloat(v as number, true);
    case 'Float64': return (v) => ryuFloat(v as number);
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': { const s = t.scale; return (v) => formatDecimal(v as number, s); }
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': return opts.quotedStrings ? (v) => debugStr(v as string) : (v) => v as string;
    case 'Binary': case 'LargeBinary': case 'BinaryView': case 'FixedSizeBinary': return (v) => toHex(v as Uint8Array);
    case 'Date32': return opts.dateFormat === null ? (v) => { if ((v as number) > 95_026_236 || (v as number) < -96_465_292) throw castErr(`Failed to convert ${v as number} to temporal for Date32`); return formatDate(v as number); } : (v) => strftime(opts.dateFormat!, { days: v as number, secOfDay: null, nanos: 0, offset: null, zoneName: null, epochSec: null });
    case 'Date64': return (v) => { const [s] = splitTicks(v as number, 'Millisecond'); if (s > MAX_SEC || s < MIN_SEC) throw castErr(`Failed to convert ${v as number} to temporal for Date64`); return formatTimestamp(v as number, 'Millisecond', null, opts.datetimeFormat); };
    case 'Time32': case 'Time64': { const u = t.unit; return (v) => { const [s, n] = splitTicks(v as number, u); if (s < 0 || s >= 86400) throw castErr(`Failed to convert ${v as number} to temporal for ${typeToString(t)}`); return opts.timeFormat === null ? formatTime(s, n) : strftime(opts.timeFormat, { days: null, secOfDay: s, nanos: n, offset: null, zoneName: null, epochSec: null }); }; }
    case 'Timestamp': { const { unit, tz } = t, f = tz === null ? opts.timestampFormat : opts.timestampTzFormat; return (v) => formatTimestamp(v as number, unit, tz, f); }
    case 'Duration': { const u = t.unit; return (v) => formatDuration(v as number, u, opts.durationFormat); }
    case 'Interval': { const u = t.unit; return (v) => formatInterval(v as IntervalValue, u); }
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': case 'FixedSizeList': {
      const f = nullable(formatter(t.item.type, opts));
      return (v) => { const x = v as Vector, parts = new Array<string>(x.length); for (let i = 0; i < parts.length; i++) parts[i] = f(x.get(i)); return `[${parts.join(', ')}]`; };
    }
    case 'Struct': {
      const fs = t.fields.map((f) => [f.name, nullable(formatter(f.type, opts))] as const);
      return (v) => `{${fs.map(([n, f], i) => `${n}: ${f((v as readonly Raw[])[i]!)}`).join(', ')}}`;
    }
    case 'Map': {
      const [k, x] = (t.entries.type as StructType).fields, fk = nullable(formatter(k!.type, opts)), fv = nullable(formatter(x!.type, opts));
      return (v) => { const e = v as Vector, parts: string[] = []; const p = e.plain(); for (let i = 0; i < p.length; i++) parts.push(`${fk(p.children[0]!.get(i))}: ${fv(p.children[1]!.get(i))}`); return `{${parts.join(', ')}}`; };
    }
    case 'Union': {
      const fs = new Map((t as UnionType).fields.map(([id, f]) => [id, [f.name, nullable(formatter(f.type, opts))] as const]));
      return (v) => { const u = v as UnionValue, f = fs.get(u.typeId)!; return `{${f[0]}=${f[1](u.value)}}`; };
    }
    case 'Dictionary': return formatter(t.value, opts);
    case 'RunEndEncoded': return formatter(t.values.type, opts);
    default: return (v) => String(v);
  }
}
/** Formats a value using `opts.null` for null. During table rendering, `safe` displays formatting exceptions as `ERROR: ...` and continues. */
export function formatValue(t: DataType, v: Raw, opts: FormatOptions = DEFAULT_FORMAT): string {
  if (v === null) return opts.null;
  return formatter(t, opts)(v);
}
export const scalarText = (s: Scalar): string => (s.isNull ? 'NULL' : formatValue(s.type, s.value));


/** Renders rows as DataFusion's `+---+` table. */
export function prettyTable(names: readonly string[], columns: readonly Vector[], opts: FormatOptions = DEFAULT_FORMAT, types = false): string {
  const cells = columns.map((c) => {
    const f = formatter(c.type, opts), out = new Array<string[]>(c.length);
    for (let i = 0; i < c.length; i++) {
      const v = c.get(i);
      let s: string;
      try { s = v === null ? opts.null : f(v); } catch (e) { if (!opts.safe) throw e; s = `ERROR: ${(e as Error).message.replace(/^Arrow error: /, '')}`; }
      out[i] = s.split('\n');
    }
    return out;
  });
  const heads = names.map((n, k) => (types ? `${n}\n${typeToString(columns[k]!.type)}` : n).split('\n'));
  const width = heads.map((h, k) => {
    let w = 0;
    for (const x of h) w = Math.max(w, textWidth(x));
    for (const c of cells[k]!) for (const l of c) w = Math.max(w, textWidth(l));
    return w;
  });
  const rule = `+${width.map((w) => '-'.repeat(w + 2)).join('+')}+`;
  const line = (row: string[][]): string => {
    const h = Math.max(1, ...row.map((c) => c.length));
    const ls: string[] = [];
    for (let j = 0; j < h; j++) ls.push(`|${row.map((c, k) => { const s = c[j] ?? ''; return ` ${s}${' '.repeat(width[k]! - textWidth(s))} `; }).join('|')}|`);
    return ls.join('\n');
  };
  if (names.length === 0) return '++\n++';
  const n = columns[0]?.length ?? 0;
  const out = [rule, line(heads), rule];
  for (let i = 0; i < n; i++) out.push(line(cells.map((c) => c[i]!)));
  out.push(rule);
  return out.join('\n');
}
const WIDE = /[\u1100-\u115f\u2e80-\u303e\u3041-\u33ff\u3400-\u4dbf\u4e00-\u9fff\ua000-\ua4cf\uac00-\ud7a3\uf900-\ufaff\ufe30-\ufe6f\uff00-\uff60\uffe0-\uffe6]|[\ud83c-\ud83e][\udc00-\udfff]|[\ud840-\ud87f][\udc00-\udfff]/g;
const ASCII = /^[\x20-\x7e]*$/;
/** Terminal columns a string takes up. */
export function textWidth(s: string): number {
  if (ASCII.test(s)) return s.length;
  let w = 0;
  for (const ch of s.replace(/[\u0300-\u036f\u200b-\u200f\ufe00-\ufe0f]/g, '')) { void ch; w++; }
  return w + (s.match(WIDE)?.length ?? 0);
}

