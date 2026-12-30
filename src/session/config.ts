import type { FunctionSession } from '../functions/types.ts';
import { DataFusionError, configErr, planErr } from '../util/errors.ts';
import { parseFloatStrict } from '../util/num.ts';
import { getZone } from '../util/time.ts';
import { dialectSetting } from '../sql/dialect.ts';
import { explainFormat, metricCategories, metricLevel } from '../logical/explain-options.ts';
import { SETTINGS, type SettingName } from './settings.ts';

export type { SettingName } from './settings.ts';
/** Name of a setting, with or without its `datafusion.` prefix. */
export type SettingKey = SettingName | `datafusion.${SettingName}`;

const GROUPS: Record<string, string> = { catalog: 'CatalogOptions', execution: 'ExecutionOptions', optimizer: 'OptimizerOptions', sql_parser: 'SqlParserOptions', explain: 'ExplainOptions', format: 'FormatOptions', spark: 'SparkOptions' };
const known = (k: string): k is SettingName => Object.hasOwn(SETTINGS, k);
export const external = (why: string, value: string, type: string): DataFusionError => new DataFusionError('EXTERNAL', why).context(`Error parsing '${value}' as ${type}`, 'CONFIGURATION');
const LIMITS: Record<string, readonly [bigint, bigint]> = { usize: [0n, (1n << 64n) - 1n], u64: [0n, (1n << 64n) - 1n], u32: [0n, (1n << 32n) - 1n], i32: [-(1n << 31n), (1n << 31n) - 1n], i64: [-(1n << 63n), (1n << 63n) - 1n], u8: [0n, 255n] };
/** Reads an integer the way Rust does. */
export function int(s: string, type: keyof typeof LIMITS): bigint {
  const [lo, hi] = LIMITS[type]!;
  if (s === '') throw external('cannot parse integer from empty string', s, type);
  if (!(lo < 0n ? /^[+-]?\d+$/ : /^\+?\d+$/).test(s)) throw external('invalid digit found in string', s, type);
  const n = BigInt(s.replace(/^\+/, ''));
  if (n < lo || n > hi) throw external(`number too ${n > hi ? 'large' : 'small'} to fit in target type`, s, type);
  return n;
}
function oneOf(s: string, all: Readonly<Record<string, string>>, message: (s: string) => string): string {
  const v = all[s.toLowerCase()];
  if (v === undefined) throw configErr(message(s));
  return v;
}
const same = (...names: readonly string[]): Record<string, string> => Object.fromEntries(names.map((n) => [n, n]));
const LEVELS: Record<string, readonly [number, number] | null> = { uncompressed: null, snappy: null, gzip: [0, 9], brotli: [0, 11], lz4: null, zstd: [0, 22], lz4_raw: null };
const SIZES: Record<string, number> = { K: 1024, M: 1024 ** 2, G: 1024 ** 3 };
/** Bytes in a size such as `512K`, `1.5G` or `256MB`. Without a unit, it is a number of bytes. */
export function parseSize(name: string, s: string): number {
  if (s.trim() === '') throw planErr(`Empty limit value found for '${name}'`);
  if (/^\d+$/.test(s)) return Number(s);
  const chars = [...(/[KMG]B$/.test(s) ? s.slice(0, -1) : s)], unit = chars[chars.length - 1]!, n = parseFloatStrict(chars.slice(0, -1).join(''));
  if (n === null) throw planErr(`Failed to parse number from '${name}', limit '${s}'`);
  if (n < 0 || Object.is(n, -0) || n === Infinity) throw planErr(`Limit value should be positive finite number for '${name}'`);
  if (SIZES[unit] === undefined) throw planErr(`Unsupported unit '${unit}' in '${name}', limit '${s}'. Unit must be one of: 'K', 'M', 'G'`);
  return Math.trunc(n * SIZES[unit]);
}
function sizeText(n: number): string {
  for (const u of ['G', 'M', 'K']) if (n >= SIZES[u]!) return `${Math.floor(n / SIZES[u]!)}${u}`;
  return String(n);
}
const MAX = LIMITS['u64']![1];
/** Seconds in a duration such as `90s` or `1m30s`. */
export function parseTtl(name: string, s: string): bigint {
  if (s.trim() === '') throw planErr(`Duration should not be empty or blank for '${name}'`);
  let mins: bigint | null = null, secs: bigint | null = null;
  for (const part of s.match(/[^ms]*[ms]|[^ms]+$/g) ?? []) {
    const chars = [...part], unit = chars[chars.length - 1]!, digits = chars.slice(0, -1).join('');
    if (!/^\+?\d+$/.test(digits) || BigInt(digits.replace('+', '')) > MAX) throw planErr(`Failed to parse number from duration '${part}' for '${name}'`);
    const n = BigInt(digits.replace('+', ''));
    if (unit === 'm' && mins === null && secs === null) mins = n;
    else if (unit === 's' && secs === null) secs = n;
    else throw planErr(`Invalid duration unit: '${unit}'. The unit must be either 'm' (minutes), or 's' (seconds), and be in the correct order for '${name}'`);
  }
  if (mins !== null && mins * 60n > MAX) throw planErr(`Duration has overflowed allowed maximum limit due to 'mins * 60' when setting '${name}'`);
  const all = (mins ?? 0n) * 60n + (secs ?? 0n);
  if (all > MAX) throw planErr(`Duration has overflowed allowed maximum limit due to 'mins * 60 + secs' when setting '${name}'`);
  if (all === 0n) throw planErr(`Duration must be greater than 0 seconds for '${name}'`);
  return all;
}
/** Checks a value and returns it in its usual spelling. */
function check(name: SettingName, type: string, s: string): string {
  switch (type.replace('?', '')) {
    case 'bool': { const l = s.toLowerCase(); if (l !== 'true' && l !== 'false') throw external('provided string was not `true` or `false`', l, 'bool'); return l; }
    case 'usize': { const n = String(int(s, 'usize')); return n === '0' && (name === 'execution.target_partitions' || name === 'execution.planning_concurrency') ? String(globalThis.navigator?.hardwareConcurrency ?? 1) : n; }
    case 'u64': return String(int(s, 'u64'));
    case 'i32': return String(int(s, 'i32'));
    case 'f64': { const n = parseFloatStrict(s); if (n === null) throw external(s === '' ? 'cannot parse float from empty string' : 'invalid float literal', s, 'f64'); return String(n); }
    case 'positive': { const n = int(s, 'usize'); if (n === 0n) throw configErr('value must be greater than 0'); return String(n); }
    case 'two': { const n = int(s, 'usize'); if (n < 2n) throw configErr('value must be at least 2'); return String(n); }
    case 'percent': { const n = int(s, 'i64'); if (n < 0n || n > 100n) throw configErr(`value must be between 0 and 100, got ${n}`); return String(n); }
    case 'groupBytes': {
      let n: bigint;
      try { n = int(s, 'usize'); } catch { throw configErr(`Invalid max_row_group_bytes: '${s}'. Expected a positive integer.`); }
      if (n === 0n) throw configErr('max_row_group_bytes must be greater than 0');
      return String(n);
    }
    case 'zone': try { getZone(s); return s; } catch { throw configErr(`Invalid time zone: ${s}. Valid values are UTC offsets such as +08:00 or IANA time zone names such as Asia/Taipei`); }
    case 'dialect': return dialectSetting(s);
    case 'spill': return oneOf(s, { ...same('zstd', 'lz4_frame', 'uncompressed'), '': 'uncompressed' }, (x) => `Invalid Spill file compression type: ${x.toLowerCase()}. Expected one of: zstd, lz4_frame, uncompressed`);
    case 'unit': return oneOf(s, same('ns', 'us', 'ms', 's'), (x) => `Invalid parquet coerce_int96 setting: ${x.toLowerCase()}. Expected one of: ns, us, ms, s`);
    case 'range': return oneOf(s, same('start_offset', 'midpoint'), (x) => `Invalid parquet row group range assignment: ${x.toLowerCase()}. Expected one of: start_offset, midpoint`);
    case 'writer': return oneOf(s, same('1.0', '2.0'), (x) => `Invalid parquet writer version: ${x.toLowerCase()}. Expected one of: 1.0, 2.0`);
    case 'stats': return oneOf(s, same('none', 'chunk', 'page'), (x) => `Invalid parquet statistics setting: ${x.toLowerCase()}. Expected one of: none, chunk, page`);
    case 'encoding': return oneOf(s, same('plain', 'plain_dictionary', 'rle', 'bit_packed', 'delta_binary_packed', 'delta_length_byte_array', 'delta_byte_array', 'rle_dictionary', 'byte_stream_split', 'alp'), (x) => `Unknown or unsupported parquet encoding: ${x}. Valid values are: plain, plain_dictionary, rle, bit_packed, delta_binary_packed, delta_length_byte_array, delta_byte_array, rle_dictionary, byte_stream_split, and alp.`);
    case 'codec': {
      const l = s.replaceAll("'", '').toLowerCase(), i = l.indexOf('('), codec = i < 0 ? l : l.slice(0, i), rest = i < 0 ? null : /^(\d+)\)$/.exec(l.slice(i + 1));
      if (i >= 0 && !rest) throw configErr(`Could not parse compression string. Got codec: ${codec} and unknown level from ${l}`);
      const range = LEVELS[codec], level = rest ? Number(rest[1]) : null;
      if (range === undefined) throw configErr(`Unknown or unsupported parquet compression: ${s}. Valid values are: uncompressed, snappy, gzip(level), brotli(level), lz4, zstd(level), and lz4_raw.`);
      if (range === null) { if (level !== null) throw configErr(`Compression ${codec} does not support specifying a level`); return codec; }
      if (level === null) throw configErr(`${codec} compression requires specifying a level such as ${codec}(4)`);
      if (level < range[0] || level > range[1]) throw configErr(`Invalid compression level ${level} for ${codec}. Expected a level between ${range[0]} and ${range[1]}`);
      return `${codec}(${level})`;
    }
    case 'plan': return explainFormat(s);
    case 'level': return metricLevel(s);
    case 'categories': { const c = metricCategories(s); return c === null ? 'all' : c.length === 0 ? 'none' : c.join(','); }
    case 'duration': return oneOf(s, same('pretty', 'iso8601'), (x) => `Invalid duration format: ${x}. Valid values are pretty or iso8601`);
    case 'dedup': return oneOf(s, { exception: 'EXCEPTION', last_win: 'LAST_WIN' }, (x) => `Invalid MapKeyDedupPolicy: ${x}. Expected one of: EXCEPTION, LAST_WIN`);
    case 'size': return sizeText(parseSize(`datafusion.${name}`, s));
    case 'ttl': { const n = parseTtl(`datafusion.${name}`, s); return `${n / 60n}m${n % 60n}s`; }
    case 'fanIn': if (!/^\+?\d+$/.test(s)) throw planErr(`Failed to parse non-negative integer from 'datafusion.${name}', value '${s}': ${s === '' ? 'cannot parse integer from empty string' : 'invalid digit found in string'}`); return String(BigInt(s.replace('+', '')));
    default: return s;
  }
}
/** A setting with its value and what it is for. */
export interface SettingEntry { readonly name: string; readonly value: string | null; readonly description: string }
const DYNAMIC: readonly SettingName[] = ['optimizer.enable_dynamic_filter_pushdown', 'optimizer.enable_topk_dynamic_filter_pushdown', 'optimizer.enable_join_dynamic_filter_pushdown', 'optimizer.enable_aggregate_dynamic_filter_pushdown'];

/** The settings of a session, as `SET` and `SHOW` see them. */
export class Config {
  private values: Map<SettingName, string | null>;
  /** Sizes as they were given: the text of a setting has only whole units. */
  private readonly sizes: Map<SettingName, number>;
  constructor(settings: Partial<Record<SettingKey, string | number | boolean>> = {}, from?: Config) {
    this.values = new Map(from?.values);
    this.sizes = new Map(from?.sizes);
    for (const [k, v] of Object.entries(settings)) if (v !== undefined) this.set(k.startsWith('datafusion.') ? k : `datafusion.${k}`, String(v));
  }
  clone(): Config { return new Config({}, this); }
  /** Whether the caller has set a value for this option. */
  isSet(key: SettingName): boolean { return this.values.has(key); }
  /** Value as text; null when the setting has none. Unknown names give null. */
  get(key: SettingKey | (string & {})): string | null {
    const k = key.startsWith('datafusion.') ? key.slice(11) : key;
    if (!known(k)) return null;
    const v = this.values.get(k);
    return v === undefined ? SETTINGS[k][1] : v;
  }
  bool(key: SettingName): boolean { return this.get(key) === 'true'; }
  /** A size in bytes, or null if there is no limit. */
  bytes(key: SettingName): number | null { const n = this.sizes.get(key), v = this.get(key); return n !== undefined ? n : v === null || v === 'unlimited' ? null : parseSize(key, v); }
  num(key: SettingName): number { return Number(this.get(key) ?? Number.NaN); }
  /** Sets `datafusion.<name>`; throws when the name is unknown or the value does not fit. */
  set(key: string, value: string): void {
    if (key.startsWith('datafusion.runtime.')) {
      const k = key.slice(11);
      if (!known(k)) throw planErr(`Unknown runtime configuration: ${key}`);
      this.values.set(k, check(k, SETTINGS[k][0], value));
      if (SETTINGS[k][0] === 'size') this.sizes.set(k, parseSize(key, value));
      return;
    }
    const dot = key.indexOf('.');
    if (dot < 0) throw configErr(`could not find config namespace for key "${key}"`);
    if (key.slice(0, dot) !== 'datafusion') throw configErr(`Could not find config namespace "${key.slice(0, dot)}"`);
    if (key === 'datafusion.optimizer.enable_dynamic_filter_pushdown') {
      if (value !== 'true' && value !== 'false') throw configErr(`Failed to parse '${value}' as bool: provided string was not \`true\` or \`false\``);
      for (const k of DYNAMIC) this.values.set(k, value);
      return;
    }
    try { this.assign(key.slice(11), value); } catch (e) { throw e instanceof DataFusionError ? e.context(`Error setting config ${key}`) : e; }
  }
  /** Sets a value by the name without `datafusion.`. Errors do not say which setting it was. */
  assign(name: string, value: string): void {
    const k = this.find(name, false);
    this.values.set(k, check(k, SETTINGS[k][0], value));
  }
  reset(key: string): void {
    if (key.startsWith('datafusion.runtime.')) {
      const k = key.slice(11);
      if (!known(k)) throw planErr(`Unknown runtime configuration: ${key}`);
      this.values.delete(k);
      this.sizes.delete(k);
      return;
    }
    const dot = key.indexOf('.');
    if (dot < 0) throw configErr(`could not find config namespace for key "${key}"`);
    if (key.slice(0, dot) !== 'datafusion') throw configErr(`Could not find config namespace "${key.slice(0, dot)}"`);
    if (!key.slice(11).includes('.')) throw configErr(`could not find config field for key "${key}"`);
    this.values.delete(this.find(key.slice(11), true));
  }
  /** Finds a setting, or tells which part of the name is wrong. */
  private find(k: string, strict: boolean): SettingName {
    if (known(k)) return k;
    const parts = k.split('.');
    for (let i = parts.length - 1; i > 0; i--) {
      const p = parts.slice(0, i).join('.');
      if (!known(p)) continue;
      if (!strict) return p;
      const t = TYPE_NAMES[SETTINGS[p][0]] ?? 'String';
      throw configErr(`Config field ${/^Config(NonZero|MinTwo|Filter)/.test(t) ? `${FIELD_NAMES[t]} is` : 'is'} a scalar ${t} and does not have nested field "${parts.slice(i).join('.')}"`);
    }
    const group = GROUPS[parts[0]!];
    if (group === undefined) throw configErr(`Config value "${parts[0]}" not found on ConfigOptions`);
    if (parts[0] === 'execution' && parts[1] === 'parquet') throw parts[2] === 'content_defined_chunking' ? configErr(`Config value "${parts[3] ?? ''}" not found on ParquetCdcOptions`) : configErr(`Config value "${parts[2] ?? ''}" not found on ParquetOptions`);
    throw configErr(`Config value "${parts[1] ?? ''}" not found on ${group}`);
  }
  entries(): SettingEntry[] { return (Object.keys(SETTINGS) as SettingName[]).map((k) => ({ name: `datafusion.${k}`, value: this.get(k), description: SETTINGS[k][2] })); }
}
const TYPE_NAMES: Record<string, string> = { bool: 'bool', string: 'String', usize: 'usize', f64: 'f64', u64: 'u64', i32: 'i32', positive: 'ConfigNonZeroUsize', two: 'ConfigMinTwoUsize', percent: 'ConfigFilterSelectivity', 'string?': 'String', 'usize?': 'usize', 'zone?': 'Option<ConfigTimeZone>' };
const FIELD_NAMES: Record<string, string> = { ConfigNonZeroUsize: 'batch_size', ConfigMinTwoUsize: 'max_buffered_batches_per_output_file', ConfigFilterSelectivity: 'default_filter_selectivity' };
/** What functions know about the session while a query runs. A class, so that plans which refer to it can go to other threads. */
export class QuerySession implements FunctionSession {
  readonly now: bigint = BigInt(Date.now()) * 1_000_000n;
  readonly timeZone: string | null;
  private readonly config: Config;
  constructor(config: Config) { this.config = config; this.timeZone = config.get('execution.time_zone'); }
  get(key: string): string | null { return this.config.get(key); }
}
