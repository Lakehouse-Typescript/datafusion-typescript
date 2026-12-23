/* Random tables that have every common type. */
import { DataType as D, Field, Schema, type DataType } from '../../src/arrow/datatype.ts';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { Vector, type Raw } from '../../src/arrow/vector.ts';
import { IntervalValue } from '../../src/util/time.ts';
import type { TableData } from './oracle.ts';
import { Rng } from './rng.ts';

/** What the query generator knows about a column. */
export interface Column { readonly name: string; readonly kind: string; readonly type: DataType }
export interface Table extends TableData { readonly columns: readonly Column[]; readonly rows: number }

const STRINGS = ['', ' ', 'a', 'A', 'abc', 'ABC', 'aBc def', 'foo', 'bar', 'foobar', 'x,y,z', 'a%b', 'a_b', '100', '-7', '3.5', '1e3', 'true', '2024-02-29', '2024-01-31T12:34:56', 'ünïcödé', 'ß', '日本語', '😀', 'a😀b', 'e\u0301', '\t tab ', 'line\nbreak', "it's", '"q"', '\\d+', 'NaN', 'zzzzzzzzzzzzzzzzzzzz', 'a long string that does not fit inline'];
const DAY = 86400;
const DAYS = [0, -1, 1, 59, 365, 10957, 11016, 19723, 19782, 19783, 19792, 19800, 20000, -719162, 2932896, 18321, 18322];
const SECS = [0, -1, 1, 1709210096, 1710054000, 1710057600, 1730613600, 1730610000, 86399, 1704067199, 951782400, -62135596800 + DAY, 253402300799 - DAY, 1719792000, 4102444800, 1234567890];
const FLOATS = [0, -0, 1, -1, 0.5, -0.5, 1.5, 2.5, -2.5, 0.125, 3.75, 100, -100.25, 1024, 7, 12345.625];
const EXTREME = [NaN, NaN, Infinity, -Infinity, 0, -0, 1.5, 1e300, -1e300, 5e-324, 2 ** 53, 2 ** 53 + 2, 9.223372036854776e18, -9.223372036854776e18, 1.8446744073709552e19, 1.7976931348623157e308, 1e-7, 1e21, 0.1, 0.30000000000000004, 1 / 3];
const f16 = new Set([0, -0, 1, -1, 0.5, -0.5, 1.5, 2.5, -2.5, 0.125, 3.75, 100, -100.25, 1024, 7]);

type Make = (r: Rng) => Raw;
const ints = (lo: bigint, hi: bigint): Make => {
  const edge = [lo, hi, lo + 1n, hi - 1n, 0n, 1n, 2n, 3n, 7n, 10n, 12n, 100n, -1n, -2n, -10n].filter((x) => x >= lo && x <= hi).map((x) => (x >= -9007199254740991n && x <= 9007199254740991n ? Number(x) : x));
  return (r) => (r.chance(0.12) ? r.pick(edge) : r.range(lo < 0n ? -5 : 0, 12));
};
const decimal = (p: number, scale: number): Make => (r) => {
  const max = 10n ** BigInt(p) - 1n;
  let v = r.chance(0.08) ? (r.chance(0.5) ? max : -max) : r.chance(0.3) ? BigInt(r.range(-3, 5)) * 10n ** BigInt(Math.max(0, scale)) : BigInt(r.range(-99999, 99999)) * (scale > 3 ? 10n ** BigInt(scale - 2) + 1n : 1n);
  if (v > max || v < -max) v %= max;
  return v >= -9007199254740991n && v <= 9007199254740991n ? Number(v) : v;
};
const near: Make = (r) => (r.chance(0.5) ? r.range(-9, 9) : r.pick([5e15, 5e15 + 1, 2 ** 53 - 1, 2 ** 52 + 1, -5e15, 1 - 2 ** 53]));
const scaled = (pool: readonly number[], per: number, frac: boolean): Make => (r) => { const x = BigInt(r.pick(pool)) * BigInt(per) + (frac && r.chance(0.4) ? BigInt(r.pick([1, 123, 500, 999])) * BigInt(per / 1000) : 0n); return x >= -9007199254740991n && x <= 9007199254740991n ? Number(x) : x; };
const NS_SECS = SECS.filter((s) => Math.abs(s) < 9e9);
const str: Make = (r) => r.pick(STRINGS), date: Make = (r) => (r.chance(0.6) ? r.pick(DAYS) : 19700 + r.int(60)), bytes: Make = (r) => (r.chance(0.3) ? new Uint8Array(r.pick([[], [0], [255, 254], [0xc3, 0x28], [1, 2, 3, 4, 5]])) : new Uint8Array(Buffer.from(r.pick(STRINGS))));
const UNIT = { Second: 1, Millisecond: 1e3, Microsecond: 1e6, Nanosecond: 1e9 } as const;
export const makers: Record<string, [string, DataType, Make]> = {
  i8: ['int', D.Int8, ints(-128n, 127n)], i16: ['int', D.Int16, ints(-32768n, 32767n)], i32: ['int', D.Int32, ints(-2147483648n, 2147483647n)], i64: ['int', D.Int64, ints(-(2n ** 63n), 2n ** 63n - 1n)],
  u8: ['int', D.UInt8, ints(0n, 255n)], u16: ['int', D.UInt16, ints(0n, 65535n)], u32: ['int', D.UInt32, ints(0n, 4294967295n)], u64: ['int', D.UInt64, ints(0n, 2n ** 64n - 1n)],
  f16: ['float', D.Float16, (r) => { for (;;) { const x = r.pick(FLOATS); if (f16.has(x)) return x; } }], f32: ['float', D.Float32, (r) => r.pick(FLOATS)], f64: ['float', D.Float64, (r) => (r.chance(0.5) ? r.pick(FLOATS) : r.range(-40, 40) / 8)], fx: ['xfloat', D.Float64, (r) => r.pick(EXTREME)],
  d1: ['dec', D.Decimal128(10, 2), decimal(10, 2)], d2: ['dec', D.Decimal128(38, 10), decimal(38, 10)], d3: ['dec', D.Decimal256(50, 5), decimal(50, 5)], d4: ['dec', D.Decimal32(5, 1), decimal(5, 1)], d5: ['dec', D.Decimal64(15, 3), decimal(15, 3)], d6: ['dec', D.Decimal128(20, 0), decimal(20, 0)],
  // Each value fits into a double, but sums and products of them do not.
  near: ['int', D.Int64, near], dnear: ['dec', D.Decimal128(38, 2), near],
  b: ['bool', D.Boolean, (r) => r.chance(0.5)], s: ['str', D.Utf8, str], sv: ['str', D.Utf8View, str], sl: ['str', D.LargeUtf8, str],
  dt: ['date', D.Date32, date], dt64: ['date', D.Date64, (r) => (date(r) as number) * 86400000],
  ts_s: ['ts', D.Timestamp('Second'), scaled(SECS, 1, false)], ts_ms: ['ts', D.Timestamp('Millisecond'), scaled(SECS, 1e3, true)], ts_us: ['ts', D.Timestamp('Microsecond'), scaled(SECS, 1e6, true)], ts_ns: ['ts', D.Timestamp('Nanosecond'), scaled(NS_SECS, 1e9, true)],
  tz_utc: ['tz', D.Timestamp('Microsecond', 'UTC'), scaled(SECS, 1e6, true)], tz_ny: ['tz', D.Timestamp('Nanosecond', 'America/New_York'), scaled(NS_SECS, 1e9, true)], tz_off: ['tz', D.Timestamp('Millisecond', '+05:30'), scaled(SECS, 1e3, true)],
  tm_s: ['time', D.Time32('Second'), (r) => r.int(DAY)], tm: ['time', D.Time64('Nanosecond'), (r) => r.int(DAY) * 1e9 + r.pick([0, 0, 1, 999, 123456789])],
  iv_ym: ['iv', D.Interval('YearMonth'), (r) => new IntervalValue(r.range(-14, 14), 0, 0n)], iv_dt: ['iv', D.Interval('DayTime'), (r) => new IntervalValue(0, r.range(-3, 40), BigInt(r.range(-5, 100000)) * 1000000n)], iv: ['iv', D.Interval('MonthDayNano'), (r) => new IntervalValue(r.pick([0, 0, 1, -1, 12]), r.pick([0, 0, 1, 30, -2]), BigInt(r.pick([0, 0, 1, 3600, -60])) * 1000000000n)],
  du: ['dur', D.Duration('Millisecond'), (r) => r.pick([0, 1, -1, 1000, 86400000, 3661001, -999])], du_ns: ['dur', D.Duration('Nanosecond'), (r) => r.pick([0, 1, -1, 1000, 86400000, 3661001, -999])],
  x: ['bin', D.Binary, bytes], xl: ['bin', D.LargeBinary, bytes], xv: ['bin', D.BinaryView, bytes], xf: ['bin', D.FixedSizeBinary(3), (r) => new Uint8Array([r.int(3), r.int(2) * 255, 65])],
};
const maybe = (p: number, m: Make): Make => (r) => (r.chance(p) ? null : m(r));
const listOf = (item: DataType, m: Make, max = 4): Make => (r) => Vector.from(item, Array.from({ length: r.int(max + 1) }, () => (r.chance(0.2) ? null : m(r))));
const mapOf = (k: DataType, v: DataType, mk: Make, mv: Make): Make => {
  const t = D.Struct([new Field('key', k, false), new Field('value', v, true)]);
  return (r) => { const seen = new Map<string, Raw>(); for (let i = r.int(4); i > 0; i--) { const x = mk(r); seen.set(String(x), x); } return Vector.from(t, [...seen.values()].map((x) => [x, r.chance(0.2) ? null : mv(r)])); };
};
const small: Make = (r) => r.range(-3, 6), word: Make = (r) => r.pick(['a', 'b', 'c', 'ab', '', 'ü', '😀', 'B']);
const POINT = D.Struct([new Field('a', D.Int64), new Field('b', D.Utf8), new Field('c', D.List(D.Int32))]), PAIR = D.Struct([new Field('x', D.Int32), new Field('y', D.Utf8View)]);
export const STRUCTS: Record<string, readonly (readonly [string, string])[]> = { point: [['a', 'int'], ['b', 'str'], ['c', 'list:int']], pair: [['x', 'int'], ['y', 'str']] };
export const nestedMakers: Record<string, [string, DataType, Make]> = {
  li: ['list:int', D.List(D.Int64), listOf(D.Int64, small)], lf: ['list:float', D.List(D.Float64), listOf(D.Float64, (r) => r.pick(FLOATS))], ls: ['list:str', D.List(D.Utf8), listOf(D.Utf8, word)], ll: ['list:str', D.LargeList(D.Utf8View), listOf(D.Utf8View, word)],
  lli: ['list:list:int', D.List(D.List(D.Int32)), listOf(D.List(D.Int32), listOf(D.Int32, small, 3), 3)], lf3: ['list:float', D.FixedSizeList(D.Float64, 3), (r) => Vector.from(D.Float64, [r.range(-4, 4), r.range(0, 9) / 2, r.chance(0.1) ? null : r.range(1, 5)])], li2: ['list:int', D.FixedSizeList(D.Int32, 2), (r) => Vector.from(D.Int32, [small(r), small(r)])],
  ld: ['list:date', D.List(D.Date32), listOf(D.Date32, date, 3)], ldec: ['list:dec', D.List(D.Decimal128(10, 2)), listOf(D.Decimal128(10, 2), decimal(5, 2), 3)],
  st: ['struct:point', POINT, (r) => [maybe(0.2, small)(r), maybe(0.2, word)(r), maybe(0.2, listOf(D.Int32, small, 3))(r)]], lst: ['list:struct:pair', D.List(PAIR), listOf(PAIR, (r) => [maybe(0.2, small)(r), maybe(0.2, word)(r)], 3)],
  m: ['map:str:int', D.Map(D.Utf8, D.Int64), mapOf(D.Utf8, D.Int64, word, small)], mi: ['map:int:str', D.Map(D.Int32, D.Utf8), mapOf(D.Int32, D.Utf8, small, word)],
  ds: ['str', D.Dictionary(D.Int32, D.Utf8), str], dl: ['str', D.Dictionary(D.UInt8, D.LargeUtf8), word], di: ['int', D.Dictionary(D.Int16, D.Int64), small], ddt: ['date', D.Dictionary(D.Int8, D.Date32), date],
  re: ['str', D.RunEndEncoded(D.Int32, D.Utf8), word], nul: ['null', D.Null, () => null],
};
const ALL = { ...makers, ...nestedMakers };
function table(r: Rng, name: string, rows: number, cols: readonly string[], partitions: number): Table {
  const fields = [new Field('id', D.Int64, false), ...cols.map((c) => new Field(c, ALL[c]![1], true))], schema = new Schema(fields), first = r.range(0, 5);
  const share = cols.map(() => r.pick([0, 0.1, 0.25, 0.25, 0.5])), columns = [Vector.from(D.Int64, Array.from({ length: rows }, (_, i) => first + i)), ...cols.map((c, k) => { const [, t, m] = ALL[c]!, g = maybe(share[k]!, m); return Vector.from(t, Array.from({ length: rows }, () => g(r))); })];
  const all = new RecordBatch(schema, columns, rows), parts: RecordBatch[][] = Array.from({ length: partitions }, () => []);
  for (let at = 0, k = 0; at < rows; k++) { const n = Math.min(rows - at, r.range(1, Math.ceil(rows / partitions / 1.5))); parts[k % partitions]!.push(all.slice(at, n)); at += n; }
  return { name, schema, partitions: parts, rows, columns: [{ name: 'id', kind: 'int', type: D.Int64 }, ...cols.map((c): Column => ({ name: c, kind: ALL[c]![0], type: ALL[c]![1] }))] };
}
export function makeTables(seed: number): Table[] {
  const r = new Rng(seed * 7919 + 13);
  return [
    table(r, 'nums', 40, ['i8', 'i16', 'i32', 'i64', 'u8', 'u16', 'u32', 'u64', 'f16', 'f32', 'f64', 'fx', 'd1', 'd2', 'd3', 'd4', 'd5', 'd6', 'b', 's', 'sv', 'sl', 'near', 'dnear'], 3),
    table(r, 'times', 35, ['i32', 'dt', 'dt64', 'ts_s', 'ts_ms', 'ts_us', 'ts_ns', 'tz_utc', 'tz_ny', 'tz_off', 'tm_s', 'tm', 'iv_ym', 'iv_dt', 'iv', 'du', 'du_ns', 'x', 'xl', 'xv', 'xf', 's'], 2),
    table(r, 'nested', 30, ['i32', 'li', 'lf', 'ls', 'll', 'lli', 'lf3', 'li2', 'ld', 'ldec', 'st', 'lst', 'm', 'mi', 'ds', 'dl', 'di', 'ddt', 're', 'nul', 'sv'], 2),
    table(r, 'empty', 0, ['i32', 'i64', 'f64', 'd1', 's', 'sv', 'dt', 'ts_ns', 'li', 'b', 'st'], 1),
    table(r, 'one', 1, ['i32', 'i64', 'f64', 'd1', 's', 'sv', 'dt', 'ts_ns', 'li', 'b'], 1),
    table(r, 'big', 150, ['i8', 'i32', 'i64', 'f64', 'd1', 'sv', 'dt', 'ts_ns', 'b', 'ds'], 4),
  ];
}
