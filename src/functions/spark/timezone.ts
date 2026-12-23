// Ported from the datafusion-spark crate of Apache DataFusion (Apache-2.0).
/* The time zone names of Java, which has more of them than the IANA database. */
import { execErr } from '../../util/errors.ts';
import { DAY_SECONDS, civilFromDays, daysFromCivil, getZone, weekday, type Zone } from '../../util/time.ts';

const HOUR = 3600;
/** Short names with the rules of a region. */
const REGIONS: Readonly<Record<string, string>> = {
  ACT: 'Australia/Darwin', AET: 'Australia/Sydney', AGT: 'America/Argentina/Buenos_Aires', ART: 'Africa/Cairo', AST: 'America/Anchorage', BET: 'America/Sao_Paulo',
  BST: 'Asia/Dhaka', CAT: 'Africa/Harare', CNT: 'America/St_Johns', CST: 'America/Chicago', CTT: 'Asia/Shanghai', EAT: 'Africa/Addis_Ababa', ECT: 'Europe/Paris',
  IET: 'America/Indiana/Indianapolis', IST: 'Asia/Kolkata', JST: 'Asia/Tokyo', MIT: 'Pacific/Apia', NET: 'Asia/Yerevan', NST: 'Pacific/Auckland', PLT: 'Asia/Karachi',
  PNT: 'America/Phoenix', PRT: 'America/Puerto_Rico', PST: 'America/Los_Angeles', SST: 'Pacific/Guadalcanal', VST: 'Asia/Ho_Chi_Minh',
};
/** Names that stand for the same offset all year, in hours. */
const FIXED: Readonly<Record<string, number>> = {
  Z: 0, UTC: 0, GMT: 0, UT: 0, EST: -5, HST: -10, MST: -7,
  'SystemV/AST4': -4, 'SystemV/EST5': -5, 'SystemV/CST6': -6, 'SystemV/MST7': -7, 'SystemV/PST8': -8, 'SystemV/YST9': -9, 'SystemV/HST10': -10,
};
/** Names with the daylight saving time of the United States in 1976, and their offset in winter. */
const SYSTEM_V: Readonly<Record<string, number>> = {
  'SystemV/AST4ADT': -4, 'SystemV/EST5EDT': -5, 'SystemV/CST6CDT': -6, 'SystemV/MST7MDT': -7, 'SystemV/PST8PDT': -8, 'SystemV/YST9YDT': -9,
};

const fixed = (name: string, offset: number): Zone => ({ name, offsetAtUtc: () => offset });
/** The last Sunday up to a day. */
const sundayBefore = (day: number): number => day - weekday(day);
/** Summer time lasts from the last Sunday in April to the last Sunday in October, but for two years with an oil crisis. */
function systemV(name: string, winter: number): Zone {
  const summer = winter + HOUR;
  let from = 0, to = 0, start = 0, end = 0;
  return {
    name,
    offsetAtUtc(sec) {
      if (!(sec >= from && sec < to)) {
        const { y } = civilFromDays(Math.floor(sec / DAY_SECONDS)), at = (day: number, offset: number): number => day * DAY_SECONDS + 2 * HOUR - offset;
        from = daysFromCivil(y, 1, 1) * DAY_SECONDS; to = daysFromCivil(y + 1, 1, 1) * DAY_SECONDS;
        start = at(y === 1974 ? daysFromCivil(y, 1, 6) : y === 1975 ? daysFromCivil(y, 2, 23) : sundayBefore(daysFromCivil(y, 4, 30)), winter);
        end = y < 1900 ? start : at(sundayBefore(y === 1974 ? daysFromCivil(y, 11, 30) : daysFromCivil(y, 10, 31)), summer);
      }
      return sec >= start && sec < end ? summer : winter;
    },
  };
}

const OFFSET = /^([+-])(?:(\d{1,2})|(\d\d)(\d\d)(\d\d)?|(\d{1,2}):(\d{1,2})|(\d{1,2}):(\d\d):(\d\d))$/;
/** Seconds of an offset such as `+5`, `-0530` or `+05:30:15`, up to 18 hours. */
function parseOffset(s: string): number | null {
  const m = OFFSET.exec(s);
  if (m === null) return null;
  const h = Number(m[2] ?? m[3] ?? m[6] ?? m[8]), min = Number(m[4] ?? m[7] ?? m[9] ?? 0), sec = Number(m[5] ?? m[10] ?? 0), all = h * HOUR + min * 60 + sec;
  return min > 59 || sec > 59 || all > 18 * HOUR ? null : m[1] === '-' ? 0 - all : all;
}
const zones = new Map<string, Zone>();
/** Finds a time zone by its name in Java; throws for unknown ones. */
export function sparkZone(name: string): Zone {
  let z = zones.get(name);
  if (z === undefined) zones.set(name, (z = parseZone(name)));
  return z;
}
function parseZone(name: string): Zone {
  if (name === 'ROC') throw execErr(`Unknown timezone '${name}'`);
  if (Object.hasOwn(FIXED, name)) return fixed(name, FIXED[name]! * HOUR);
  if (Object.hasOwn(SYSTEM_V, name)) return systemV(name, SYSTEM_V[name]! * HOUR);
  const offset = /^(?:UTC|GMT|UT)?([+-].*)$/s.exec(name)?.[1];
  if (offset === undefined) return getZone(Object.hasOwn(REGIONS, name) ? REGIONS[name]! : name);
  const seconds = parseOffset(offset);
  if (seconds === null) throw execErr(`Invalid timezone offset '${offset}'`);
  return fixed(name, seconds);
}
