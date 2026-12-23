import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType as D, type DataType } from '../../src/arrow/datatype.ts';
import { Scalar, type Raw } from '../../src/arrow/vector.ts';
import { cast } from '../../src/arrow/cast.ts';
import { cmpScalar } from '../../src/arrow/scalar.ts';
import { IntervalValue } from '../../src/util/time.ts';
import { F32_MAX, nextDown, nextUp, roundTowards } from '../../src/util/rounding.ts';
import { norm } from '../../src/util/num.ts';
import { Interval, cardinalityRatio, equalizeIntervals, negateBounds, propagateArithmetic, propagateComparison, satisfyGreater } from '../../src/logical/interval.ts';
import { NullableInterval as N } from '../../src/logical/nullable-interval.ts';

const TYPES: Record<string, DataType> = { bool: D.Boolean, i8: D.Int8, i16: D.Int16, i32: D.Int32, i64: D.Int64, u8: D.UInt8, u16: D.UInt16, u32: D.UInt32, u64: D.UInt64, f32: D.Float32, f64: D.Float64, date: D.Date32, date64: D.Date64, ts: D.Timestamp('Second'), tsn: D.Timestamp('Nanosecond'), dec: D.Decimal128(10, 2) };
const iv = (t: DataType, lower: Raw, upper: Raw): Interval => Interval.of(new Scalar(t, lower), new Scalar(t, upper));
/** Reads one bound: `_` is open, `MAX` the largest float, a trailing `^` or `v` the next float up or down. */
function bound(t: DataType, s: string): Raw {
  if (s === '_') return null;
  if (s === 'true' || s === 'false') return s === 'true';
  if (t.kind !== 'Float32' && t.kind !== 'Float64') return norm(BigInt(s));
  const f32 = t.kind === 'Float32', at = /[v^]$/.exec(s)?.[0], x = s.replace(/[v^]$/, '').replace('MAX', String(f32 ? F32_MAX : Number.MAX_VALUE)), v = f32 ? Math.fround(Number(x)) : Number(x);
  return at === undefined ? v : (at === '^' ? nextUp : nextDown)(v, f32);
}
function read(t: DataType, s: string): Interval | null {
  if (s === 'none') return null;
  if (s === 'TRUE' || s === 'FALSE' || s === 'TRUE_OR_FALSE') return Interval[s];
  const [lo, hi] = s.split('..') as [string, string];
  return iv(t, bound(t, lo), bound(t, hi));
}
/** Calls `f` with the cells of every line of a table, which starts with the type of its intervals. */
function each(table: string, f: (cells: string[], at: (s: string) => Interval, t: DataType, line: string) => void): void {
  for (const line of table.trim().split('\n').map((l) => l.trim())) {
    const space = line.indexOf(' '), t = TYPES[line.slice(0, space)]!;
    f(line.slice(space + 1).split(' | '), (s) => read(t, s)!, t, line);
  }
}
const same = (got: Interval | null, want: Interval | null, line: string): void => assert.ok(got === null || want === null ? got === want : got.equals(want), `${line}: got ${got}`);

/** Products and quotients of floats may be wider than the listed range, never narrower. */
function covers(got: Interval, want: Interval, line: string): void {
  assert.ok(got.lower.isNull || cmpScalar(got.lower, want.lower)! <= 0, `${line}: got ${got}`);
  assert.ok(got.upper.isNull || cmpScalar(got.upper, want.upper)! >= 0, `${line}: got ${got}`);
}

type BinaryOp = 'gt' | 'gtEq' | 'equal' | 'intersect' | 'union' | 'contains' | 'add' | 'sub' | 'mul' | 'div';
const TABLES: Record<BinaryOp, string> = {
  gt: `
    i64 1000.._ | _..999 | TRUE
    i64 1000..1000 | _..999 | TRUE
    i64 501..1000 | 500..500 | TRUE
    i64 -1000..1000 | _..-1500 | TRUE
    f32 0^..0^ | 0..0 | TRUE
    f32 -1..-1 | -1v..-1v | TRUE
    i64 1000..2000 | 1000..1000 | TRUE_OR_FALSE
    i64 500..1000 | 500..1000 | TRUE_OR_FALSE
    i64 1000.._ | 1000.._ | TRUE_OR_FALSE
    i64 _.._ | _.._ | TRUE_OR_FALSE
    f32 0..0^ | 0..0 | TRUE_OR_FALSE
    f32 -1..-1 | -1v..-1 | TRUE_OR_FALSE
    i64 1000..1000 | 1000..1000 | FALSE
    i64 500..1000 | 1000.._ | FALSE
    i64 _..1000 | 1000..1500 | FALSE
    u8 0..0 | _.._ | FALSE
    f32 0v..0 | 0..0 | FALSE
    f32 -1..-1 | -1..-1^ | FALSE
  `,
  gtEq: `
    i64 1000.._ | _..1000 | TRUE
    i64 1000..1000 | _..1000 | TRUE
    i64 500..1000 | 500..500 | TRUE
    i64 -1000..1000 | _..-1500 | TRUE
    u64 _.._ | 0..0 | TRUE
    f32 0..0 | 0..0 | TRUE
    f32 -1..-1^ | -1v..-1 | TRUE
    i64 999..2000 | 1000..1000 | TRUE_OR_FALSE
    i64 500..1000 | 500..1001 | TRUE_OR_FALSE
    i64 0.._ | 1000.._ | TRUE_OR_FALSE
    i64 _.._ | _.._ | TRUE_OR_FALSE
    f32 0v..0 | 0..0 | TRUE_OR_FALSE
    f32 -1..-1 | -1v..-1^ | TRUE_OR_FALSE
    i64 1000..1000 | 2000..2000 | FALSE
    i64 500..999 | 1000.._ | FALSE
    i64 _..1000 | 1001..1500 | FALSE
    f32 0v..0v | 0..0 | FALSE
    f32 -1..-1 | -1^..-1^ | FALSE
  `,
  equal: `
    i64 1000..1000 | 1000..1000 | TRUE
    u64 0..0 | 0..0 | TRUE
    f32 MAX..MAX | MAX..MAX | TRUE
    f64 -MAX..-MAX | -MAX..-MAX | TRUE
    i64 _.._ | _.._ | TRUE_OR_FALSE
    i64 0..0 | 0..1000 | TRUE_OR_FALSE
    f32 100..200 | 0..1000 | TRUE_OR_FALSE
    f32 0v..0 | 0..0 | TRUE_OR_FALSE
    f32 -1..-1 | -1v..-1^ | TRUE_OR_FALSE
    i64 1000..1000 | 2000..2000 | FALSE
    i64 500..999 | 1000.._ | FALSE
    i64 _..1000 | 1001..1500 | FALSE
    f32 0v..0v | 0..0 | FALSE
    f32 -1..-1 | -1^..-1^ | FALSE
  `,
  intersect: `
    i64 1000.._ | _.._ | 1000.._
    i64 1000.._ | _..1000 | 1000..1000
    i64 1000.._ | _..2000 | 1000..2000
    i64 1000..2000 | 1000.._ | 1000..2000
    i64 1000..2000 | 1000..1500 | 1000..1500
    i64 1000..2000 | 500..1500 | 1000..1500
    i64 _.._ | _.._ | _.._
    u64 _..2000 | 500.._ | 500..2000
    u64 0..0 | 0.._ | 0..0
    f32 1000.._ | _..1000 | 1000..1000
    f32 1000..1500 | 0..1500 | 1000..1500
    f64 -1000..1500 | -1500..2000 | -1000..1500
    f64 16..32 | 32..64 | 32..32
    i64 1000.._ | _..0 | none
    i64 1000.._ | _..999 | none
    i64 1500..2000 | 1000..1499 | none
    i64 0..1000 | 2000..3000 | none
    f32 1v..1v | 1..1 | none
    f32 1^..1^ | 1..1 | none
  `,
  union: `
    i64 1000.._ | _.._ | _.._
    i64 1000.._ | _..1000 | _.._
    i64 1000.._ | _..2000 | _.._
    i64 1000..2000 | 1000.._ | 1000.._
    i64 1000..2000 | 1000..1500 | 1000..2000
    i64 1000..2000 | 500..1500 | 500..2000
    i64 _.._ | _.._ | _.._
    i64 1000.._ | _..0 | _.._
    i64 1000.._ | _..999 | _.._
    i64 1500..2000 | 1000..1499 | 1000..2000
    i64 0..1000 | 2000..3000 | 0..3000
    u64 _..2000 | 500.._ | 0.._
    u64 0..0 | 0.._ | 0.._
    f32 1000.._ | _..1000 | _.._
    f32 1000..1500 | 0..1500 | 0..1500
    f32 1v..1v | 1..1 | 1v..1
    f32 1^..1^ | 1..1 | 1..1^
    f64 -1000..1500 | -1500..2000 | -1500..2000
    f64 16..32 | 32..64 | 16..64
  `,
  contains: `
    i64 _.._ | _.._ | TRUE
    i64 1500..2000 | 1501..1999 | TRUE
    i64 1000.._ | _.._ | TRUE_OR_FALSE
    i64 1000..2000 | 500..1500 | TRUE_OR_FALSE
    f64 16..32 | 32..64 | TRUE_OR_FALSE
    i64 1000.._ | _..0 | FALSE
    i64 1500..2000 | 1000..1499 | FALSE
    f32 1v..1v | 1..1 | FALSE
    f32 1^..1^ | 1..1 | FALSE
  `,
  add: `
    i64 100..200 | _..200 | _..400
    i64 100..200 | 200.._ | 300.._
    i64 _..200 | 100..200 | _..400
    i64 200.._ | 100..200 | 300.._
    i64 100..200 | -300..150 | -200..350
    f32 MAX..MAX | 11..11 | MAX.._
    f32 -MAX..-MAX | -10..10 | _..-340282330000000000000000000000000000000
    f32 -MAX..-MAX | -10..-10 | _..-MAX
    f32 1..MAX | MAX..MAX | MAX.._
    f32 -MAX..-MAX | MAX..MAX | -0..0
    i64 100.._ | _..200 | _.._
    f64 _..100 | _..200 | _..300
  `,
  sub: `
    i32 2147483647..2147483647 | 11..11 | 2147483636..2147483636
    i64 100..200 | _..200 | -100.._
    i64 100..200 | 200.._ | _..0
    i64 _..200 | 100..200 | _..100
    i64 200.._ | 100..200 | 0.._
    i64 100..200 | -300..150 | -50..500
    i64 -9223372036854775808..-9223372036854775808 | -10..-10 | -9223372036854775798..-9223372036854775798
    i64 1..9223372036854775807 | 9223372036854775807..9223372036854775807 | -9223372036854775806..0
    i64 -9223372036854775808..-9223372036854775808 | 9223372036854775807..9223372036854775807 | _..-9223372036854775808
    u32 2..10 | 4..6 | _..6
    u32 2..10 | 20..30 | _..0
    f32 -MAX..-MAX | -10..10 | _..-340282330000000000000000000000000000000
    f64 100.._ | _..200 | -100.._
    i64 _..100 | _..200 | _.._
  `,
  mul: `
    i64 1..2 | _..2 | _..4
    i64 1..2 | 2.._ | 2.._
    i64 _..2 | 1..2 | _..4
    i64 2.._ | 1..2 | 2.._
    i64 1..2 | -3..15 | -6..30
    i64 -0..0 | _..0 | _.._
    i64 -9223372036854775807..-9223372036854775807 | -10..10 | _.._
    u32 1..2 | 0..1 | 0..2
    u32 _..2 | 0..1 | _..2
    u32 _..2 | 1..2 | _..4
    u32 _..2 | 1.._ | _.._
    u32 _.._ | 0.._ | _.._
    f32 MAX..MAX | 11..11 | MAX.._
    f32 -MAX..-MAX | -10..-10 | MAX.._
    f32 1..MAX | MAX..MAX | MAX.._
    f32 -MAX..-MAX | MAX..MAX | _..-MAX
    f32 -0..0 | MAX.._ | _.._
    f32 0..0 | MAX.._ | 0.._
    f64 1.._ | _..2 | _.._
    f64 _..1 | _..2 | _.._
    f64 -0..-0 | 1..2 | -0..-0
    f64 0..0 | 1..2 | 0..0
    f64 -0..0 | 1..2 | -0..0
    f64 -0..1 | 1..2 | -0..2
    f64 0..1 | 1..2 | 0..2
    f64 -0..1 | -1..2 | -1..2
    f64 _.._ | -0..0 | _.._
    f64 _..10 | -0..0 | _.._
  `,
  div: `
    i64 -3..0 | -2..-1 | 0..3
    i64 -3..0 | 1..2 | -3..0
    i64 0..3 | -2..-1 | -3..0
    i64 0..3 | 1..2 | 0..3
    i64 -3..-1 | -3..0 | 0.._
    i64 1..3 | -3..0 | _..0
    i64 -3..-1 | 0..3 | _..0
    i64 1..3 | 0..3 | 0.._
    i64 -6..6 | -3..0 | _.._
    i64 -6..6 | 0..3 | _.._
    i64 0..0 | 0..0 | _.._
    u32 0..0 | 0..5 | 0..0
    u32 0..0 | 0..0 | _.._
    u32 0..5 | 0..5 | 0.._
    u32 1..5 | 0..5 | 0.._
    u64 0..0 | 0..5 | 0..0
    u64 0..0 | 0..0 | _.._
    i64 100..200 | 1..2 | 50..200
    i64 -200..-100 | -2..-1 | 50..200
    i64 100..200 | -2..-1 | -200..-50
    i64 -200..-100 | 1..2 | -200..-50
    i64 -200..100 | 1..2 | -200..100
    i64 -100..200 | 1..2 | -100..200
    i64 10..20 | _.._ | _.._
    i64 -100..200 | -1..2 | _.._
    i64 -100..200 | -2..1 | _.._
    i64 100..200 | 0..1 | 100.._
    i64 100..200 | _..0 | _..0
    i64 100..200 | 0..0 | _.._
    i64 0..1 | 100..200 | 0..0
    u32 1..2 | 0..0 | _.._
    u32 10..20 | _..2 | 5.._
    u32 10..20 | 0..2 | 5.._
    u32 10..20 | 0..0 | _.._
    u64 12..48 | 10..20 | 0..4
    u64 12..48 | _..2 | 6.._
    u64 12..48 | 0..2 | 6.._
    u64 _..48 | 0..2 | _.._
    f32 MAX..MAX | -0.1..0.1 | _.._
    f32 -MAX.._ | 0.1..0.1 | _.._
    f32 -10..10 | -0.1..-0.1 | -100..100
    f32 -10..MAX | _.._ | _.._
    f32 -MAX..10 | 1.._ | -MAX..10
    f32 -0..0 | MAX.._ | -0..0
    f32 -0..0 | _..-0 | _.._
    f32 0..0 | MAX.._ | 0..0
    f32 1..2 | 0..4 | 0.25.._
    f32 1..2 | -4..-0 | _..-0.25
    f64 -4..2 | 10..20 | -0.4..0.2
    f64 -0..-0 | _..-0 | 0.._
    f64 1..2 | _.._ | 0.._
  `,
};
for (const op of Object.keys(TABLES) as BinaryOp[]) {
  test(`interval ${op}`, () => {
    each(TABLES[op], ([a, b, want], at, t, line) => {
      const l = at(a!), r = at(b!), w = read(t, want!);
      const got = l[op](r);
      if ((op === 'mul' || op === 'div') && t.kind.startsWith('Float')) covers(got!, w!, line);
      else same(got, w, line);
      if (op === 'gt') same(r.lt(l), w, line);
      if (op === 'gtEq') same(r.ltEq(l), w, line);
      if (op === 'equal') same(r.equal(l), w, line);
    });
  });
}

test('shrinking both sides of a comparison', () => {
  each(`
    i64 1000.._ | _..1000 | >= | 1000.._ | _..1000
    i64 _..1000 | 1000.._ | >= | 1000..1000 | 1000..1000
    i64 1000.._ | _..1000 | > | 1000.._ | _..1000
    i64 0..1000 | 500..1500 | >= | 500..1000 | 500..1000
    i64 500..1500 | 0..1000 | >= | 500..1500 | 0..1000
    i64 0..1000 | 500..1500 | > | 501..1000 | 500..999
    i64 500..1500 | 0..1000 | > | 500..1500 | 0..1000
    i64 _.._ | 1..1 | > | 2.._ | 1..1
    i64 _.._ | 1..1 | >= | 1.._ | 1..1
    i64 1..1 | _.._ | > | 1..1 | _..0
    i64 1..1 | _.._ | >= | 1..1 | _..1
    f32 -1000..1000 | -500..500 | > | -500^..1000 | -500..500
    f32 -500..500 | -1000..1000 | >= | -500..500 | -1000..500
    f32 -500..500 | -1000..1000 | > | -500..500 | -1000..500v
    f64 -1000..1000 | -500..500 | >= | -500..1000 | -500..500
    i64 0..0 | -0..0 | >= | 0..0 | -0..0
    i64 -0..0 | -0..-0 | >= | -0..0 | -0..-0
    f64 0..0 | -0..0 | >= | 0..0 | -0..0
    f64 0..0 | -0..0 | > | 0..0 | -0..-0
    f64 -0..0 | -0..-0 | >= | -0..0 | -0..-0
    f64 -0..0 | -0..-0 | > | 0..0 | -0..-0
    i64 0.._ | -0.._ | >= | 0.._ | -0.._
    i64 0.._ | -0.._ | > | 1.._ | -0.._
    f64 0.._ | -0.._ | >= | 0.._ | -0.._
    f64 0.._ | -0.._ | > | 0.._ | -0.._
    i64 _..1000 | 1000.._ | > | none
    f32 -1000..1000 | 1500..2000 | > | none
    i64 0..0 | -0..0 | > | none
    i64 -0..0 | -0..-0 | > | none
  `, ([a, b, op, l, r], at, t, line) => {
    const got = satisfyGreater(at(a!), at(b!), op === '>');
    if (l === 'none') assert.equal(got, null, line);
    else { same(got![0], read(t, l!), line); same(got![1], read(t, r!), line); }
  });
});
test('superset', () => {
  each(`
    i32 10..50 | 10..50 | true | false | true
    i32 10..50 | 10..50 | true | false
    i32 _.._ | 10..50 | false | true
    i32 _.._ | _.._ | false | true
    i32 _.._ | _.._ | true | false
    i32 0.._ | 10..50 | false | true
    i32 _..100 | 10..50 | false | true
    i32 0..50 | 25..75 | false | false
    i32 0..50 | 25..75 | true | false
    i32 0..50 | 60..100 | false | false
    i32 20..80 | 0..100 | false | false
    f32 0..100 | 25.5..75.5 | false | true
    f64 0..100 | 0..100 | true | false
    i32 0..100 | 50..50 | false | true
    i32 50..50 | 50..50 | false | true
    i32 50..50 | 50..50 | true | false
    i32 0..50 | 0..25 | false | true
    i32 0..50 | 25..50 | false | true
  `, ([a, b, strict, want], at, _, line) => assert.equal(String(at(a!).isSuperset(at(b!), strict === 'true')), want, line));
});

test('bounds that need no change, are widened, or are refused', () => {
  const made: [DataType, Raw, Raw, string][] = [
    [D.Boolean, null, false, '[false, false]'], [D.Boolean, false, null, '[false, true]'], [D.UInt16, 65535, null, '[65535, NULL]'], [D.Int16, null, -1000, '[NULL, -1000]'],
    [D.Float32, F32_MAX, F32_MAX, '[340282350000000000000000000000000000000, 340282350000000000000000000000000000000]'], [D.Float32, NaN, -F32_MAX, '[NULL, -340282350000000000000000000000000000000]'], [D.Float64, -Infinity, Infinity, '[NULL, NULL]'], [D.UInt8, null, 3, '[0, 3]'],
  ];
  for (const [t, lo, hi, text] of made) assert.equal(String(iv(t, lo, hi)), text);
  const refused: [DataType, Raw, Raw][] = [[D.Float32, Infinity, 100], [D.Float64, 0, -Infinity], [D.Boolean, true, false], [D.Int32, 1000, -2000], [D.UInt64, 1, 0], [D.Float64, 0, -0]];
  for (const [t, lo, hi] of refused) assert.throws(() => iv(t, lo, hi), /is greater than the upper bound/);
  assert.throws(() => Interval.of(Scalar.int64(1), Scalar.utf8('a')), /Endpoints of an Interval should have the same type/);
  assert.equal(String(Interval.symmetricPi(D.Float32)), '[-3.141593, 3.141593]');
  assert.equal(String(Interval.symmetricUnit(TYPES.dec!)), '[-1.00, 1.00]');
  assert.throws(() => Interval.symmetricUnit(D.Decimal128(2, 2)), /Can't represent negative one at scale 2 with precision 2/);
  assert.throws(() => Interval.zero(D.Utf8), /Can't create a zero scalar from data_type "Utf8"/);
});

test('single values', () => {
  const i = iv(D.Int32, 0, 100);
  for (const [v, want] of [[new Scalar(D.Int32, 50), true], [new Scalar(D.Int32, 150), false], [Scalar.float64(50), true], [Scalar.float64(nextDown(100)), true], [Scalar.float64(nextUp(100)), false]] as const) assert.equal(i.containsValue(v), want);
});

test('decimals of different precision and scale', () => {
  const a = (lo: bigint, hi: bigint): Interval => iv(D.Decimal128(38, 10), norm(lo * 10_000_000_000n), norm(hi * 10_000_000_000n)), b = iv(D.Decimal128(20, 0), 5, 20);
  same(a(0n, 10n).intersect(b), a(5n, 10n), 'intersect');
  same(a(0n, 3n).intersect(b), null, 'intersect');
  same(a(0n, 3n).union(b), a(0n, 20n), 'union');
  assert.deepEqual([a(0n, 20n), a(0n, 7n), a(0n, 3n)].map((i) => String(i.contains(b))), ['[true, true]', '[false, true]', '[false, false]']);
  assert.equal(a(0n, 20n).contains(iv(D.Int64, 5, 10)), Interval.TRUE);
  for (const o of [b, iv(D.Int64, 1, 10)]) for (const op of ['mul', 'div'] as const) assert.equal(a(0n, 10n)[op](o).type.kind, 'Decimal128');
});

test('overflow keeps the bound that is still known', () => {
  each(`
    i32 2147483647..2147483647 | 1..1 | + | 2147483647.._
    i32 -2147483648..-2147483648 | -1..-1 | + | _..-2147483648
    i8 100..100 | 2..2 | * | 127.._
    u8 1..5 | 3..10 | - | 0..2
    date -2147483648..0 | 0..0 | = | TRUE_OR_FALSE
  `, ([a, b, op, want], at, t, line) => same(op === '+' ? at(a!).add(at(b!)) : op === '-' ? at(a!).sub(at(b!)) : op === '*' ? at(a!).mul(at(b!)) : at(a!).equal(at(b!)), read(t, want!), line));
});

test('floats round outwards', () => {
  const exact = (op: '+' | '-' | '*' | '/', a: number, b: number, f32: boolean): [number, number] => [roundTowards(op, a, b, false, f32), roundTowards(op, a, b, true, f32)];
  const near = { '+': (a: number, b: number) => a + b, '-': (a: number, b: number) => a - b, '*': (a: number, b: number) => a * b, '/': (a: number, b: number) => a / b };
  const xs = [0.1, 0.2, 1 / 3, -1.5, 1e300, -1e-300, 5e-324, 3, 1e16, -7];
  for (const op of ['+', '-', '*', '/'] as const) for (const a of xs) for (const b of xs) for (const f32 of [false, true]) {
    const [x, y] = f32 ? [Math.fround(a), Math.fround(b)] : [a, b];
    if (!Number.isFinite(x) || !Number.isFinite(y) || (op === '/' && y === 0)) continue;
    const [lo, hi] = exact(op, x, y, f32), n = near[op](x, y), r = f32 ? Math.fround(n) : n;
    assert.ok(lo <= r && r <= hi && (Object.is(lo, hi) || nextUp(lo, f32) === hi || (lo === 0 && hi === 0)), `${x} ${op} ${y}: ${lo} ${hi}`);
  }
  assert.deepEqual(exact('+', 1, -1, false), [-0, 0]);
  assert.deepEqual(exact('*', 1e300, 1e300, false), [Number.MAX_VALUE, Infinity]);
  assert.deepEqual(exact('+', 1, 1e-300, false), [1, 1 + 2 ** -52]);
  assert.deepEqual(exact('*', 1e-200, -1e-200, false), [-5e-324, -0]);
});

test('casting', () => {
  for (const safe of [true, false]) {
    for (const source of [D.Int64, D.Float64, D.Decimal128(10, 0)]) {
      for (const [lo, hi, want] of [[-129, 42, '[NULL, 42]'], [-42, 128, '[-42, NULL]'], [-128, 127, '[-128, 127]'], [128, 129, '[NULL, NULL]'], [null, 42, '[NULL, 42]'], [-42, null, '[-42, NULL]']] as const) {
        assert.equal(String(iv(D.Int64, lo, hi).cast(source, safe).cast(D.Int8, safe)), want);
      }
    }
    assert.equal(String(iv(D.Int64, -1, 42).cast(D.UInt8, safe)), '[0, 42]');
    assert.equal(String(iv(D.Float64, -42.5, 42.5).cast(D.Int8, safe)), '[-42, 42]');
    assert.equal(String(iv(D.Float64, 0, Number.MAX_VALUE).cast(D.Float32, safe)), '[0, NULL]');
  }
  assert.throws(() => iv(D.Utf8, '1', 'x').cast(D.Int8, false), /Cannot cast string 'x' to value of Int8 type/);
  assert.equal(String(iv(D.Utf8, '1', 'x').cast(D.Int8)), '[1, NULL]');
});
test('a cast interval holds every cast value', () => {
  const types = [D.Int8, D.Int32, D.Int64, D.UInt8, D.UInt64, D.Float32, D.Float64, D.Decimal128(3, 0), D.Decimal128(10, 2), D.Decimal128(20, -2), D.Decimal256(30, 3)];
  const samples = [-9223372036854775808n, -16777217n, -129n, -128n, -1n, 0n, 1n, 42n, 127n, 128n, 256n, 16777217n, 9223372036854775807n];
  const safely = (s: Scalar, t: DataType): Scalar => cast(s, t, { safe: true }) as Scalar;
  for (const from of types) {
    const values = samples.map((v) => safely(Scalar.int64(v), from)).filter((s) => !s.isNull);
    for (const to of types) {
      const cells = values.map((v) => safely(v, to));
      for (let a = 0; a < values.length; a++) for (let b = a; b < values.length; b++) {
        const i = Interval.of(values[a]!, values[b]!).cast(to, false);
        for (const c of cells.slice(a, b + 1)) assert.ok(c.isNull || ((i.lower.isNull || cmpScalar(i.lower, c)! <= 0) && (i.upper.isNull || cmpScalar(c, i.upper)! <= 0)), `${from.kind} to ${to.kind}: ${i}`);
      }
    }
  }
});

test('width', () => {
  each(`
    f64 0.25..0.5 | 0.25..0.25
    f64 -0.5..0.25 | 0.75..0.75
    f64 -32..16 | 48..48
    i64 -32..16 | 48..48
    i64 -32.._ | _.._
  `, ([a, w], at, _, line) => assert.equal(cmpScalar(at(a!).width(), at(w!).lower), 0, line));
  assert.equal(String(iv(TYPES.ts!, 5, 25).width().value), '20');
});
test('cardinality', () => {
  each(`
    f64 0.25..0.5 | 4503599627370497
    f64 -32..-16 | 4503599627370497
    f32 0.25..0.5 | 8388609
    f32 -1..-0.5 | 8388609
    f32 -0..0 | 2
    f64 -0.0625..0.0625 | 9178336040581070850
    u64 1..18446744073709551615 | 18446744073709551615
    u64 0..18446744073709551615 | null
    i64 -9223372036854775807..9223372036854775807 | 18446744073709551615
    i64 -9223372036854775808..9223372036854775807 | null
    date 0..10 | 11
    date64 1000..5000 | 4001
    ts 100..200 | 101
    dec 100..110 | 11
    i64 1.._ | null
    bool false..true | null
  `, ([a, n], at, _, line) => assert.equal(String(at(a!).cardinality()), n, line));
  assert.equal(cardinalityRatio(iv(D.Int32, 0, 9), iv(D.Int32, 0, 4)), 0.5);
  assert.equal(cardinalityRatio(iv(D.Int32, 0, null), iv(D.Int32, 0, 4)), 1);
});

test('negation', () => {
  // The least integer stays as it is, so nothing is known about the result when it may occur.
  const cases: [DataType, Raw, Raw, string][] = [
    [D.Int32, -2, 1, '[-1, 2]'], [D.Int32, null, 5, '[NULL, NULL]'], [D.Int8, -128, 5, '[NULL, NULL]'], [D.Int8, -127, null, '[NULL, 127]'], [D.Int64, norm(-(2n ** 63n)), 0, '[NULL, NULL]'],
    [D.Float64, null, 5, '[-5, NULL]'], [D.Float64, null, null, '[NULL, NULL]'], [D.Null, null, null, '[NULL, NULL]'],
  ];
  for (const [t, lo, hi, want] of cases) assert.equal(String(negateBounds(iv(t, lo, hi))), want, `${t.kind} ${lo}..${hi}`);
  assert.throws(() => negateBounds(iv(D.Boolean, false, true)), /Can not run arithmetic negative on scalar value Boolean\(true\)/);
  assert.throws(() => negateBounds(iv(D.UInt32, 0, 5)), /Can not run arithmetic negative on scalar value UInt32\(5\)/);
});

test('working back from a result to its operands', () => {
  const T = D.Timestamp('Nanosecond'), MDN = D.Interval('MonthDayNano'), span = (n: bigint, days = 0): IntervalValue => new IntervalValue(0, days, n);
  const show = (p: [Interval, Interval] | null): string => String(p && p.map(String).join(' '));
  assert.equal(show(propagateArithmetic('+', iv(D.Int32, 0, 10), iv(D.Int32, null, null), iv(D.Int32, 3, 5))), '[-5, 7] [3, 5]');
  assert.equal(show(propagateArithmetic('-', iv(D.Int32, 0, 10), iv(D.Int32, 0, 8), iv(D.Int32, 3, 50))), '[3, 8] [3, 8]');
  assert.equal(show(propagateArithmetic('*', iv(D.Int32, 10, 20), iv(D.Int32, 1, 100), iv(D.Int32, 5, 5))), '[2, 4] [5, 5]');
  assert.equal(show(propagateArithmetic('+', iv(D.Int32, 100, null), iv(D.Int32, 0, 10), iv(D.Int32, 0, 10))), 'null');
  assert.equal(show(propagateArithmetic('+', iv(T, 100, 200), iv(T, 0, 1000), iv(MDN, span(10n), span(20n)))), '[80, 190] [IntervalMonthDayNano { months: 0, days: 0, nanoseconds: 10 }, IntervalMonthDayNano { months: 0, days: 0, nanoseconds: 20 }]');
  assert.equal(show(propagateArithmetic('-', iv(T, 100, 200), iv(T, 0, 1000), iv(MDN, span(0n, 1), span(5n, 1)))), 'null');
  assert.throws(() => propagateArithmetic('%', iv(D.Int32, 0, 1), iv(D.Int32, 0, 1), iv(D.Int32, 0, 1)), /Interval arithmetic does not support the operator %/);

  const l = iv(D.Int32, 0, 10), r = iv(D.Int32, 5, 20), both = '[0, 10] [5, 20]';
  for (const [op, yes, no] of [['=', '[5, 10] [5, 10]', both], ['>', '[6, 10] [5, 9]', '[5, 20] [0, 10]'], ['>=', '[5, 10] [5, 10]', '[5, 20] [0, 10]'], ['<', both, '[5, 10] [5, 10]'], ['<=', both, '[5, 9] [6, 10]']] as const) {
    assert.equal(show(propagateComparison(op, Interval.TRUE, l, r)), yes, op);
    assert.equal(show(propagateComparison(op, Interval.FALSE, l, r)), no, op);
    assert.equal(show(propagateComparison(op, Interval.TRUE_OR_FALSE, l, r)), both, op);
  }
  assert.equal(propagateComparison('=', Interval.FALSE, iv(D.Float64, 0, 0), iv(D.Float64, -0, 0)), null);
  assert.equal(equalizeIntervals(iv(D.Int32, 0, 1), iv(D.Int32, 2, 3)), null);
  assert.throws(() => propagateComparison('+', Interval.TRUE, l, r), /must be a comparison operator/);
});

test('three-valued logic', () => {
  const all = [N.TRUE, N.FALSE, N.UNKNOWN, N.TRUE_OR_FALSE, N.TRUE_OR_UNKNOWN, N.FALSE_OR_UNKNOWN, N.ANY_TRUTH_VALUE];
  /** The truth values an interval stands for, and back. */
  const set = (n: N): (boolean | null)[] => [true, false, null].filter((v) => n.containsValue(Scalar.bool(v)));
  const of = (vs: (boolean | null)[]): N => all.find((n) => { const s = set(n); return s.length === new Set(vs).size && s.every((v) => vs.includes(v)); })!;
  const and = (a: boolean | null, b: boolean | null): boolean | null => (a === false || b === false ? false : a === null || b === null ? null : true);
  const not = (a: boolean | null): boolean | null => (a === null ? null : !a);
  for (const a of all) {
    assert.ok(a.not().equals(of(set(a).map(not))), `NOT ${a}`);
    for (const [name, v] of [['isTrue', true], ['isFalse', false], ['isUnknown', null]] as const) assert.ok(a[name]().equals(of(set(a).map((x) => x === v))), `${name} ${a}`);
    for (const b of all) {
      const every = (f: (x: boolean | null, y: boolean | null) => boolean | null): N => of(set(a).flatMap((x) => set(b).map((y) => f(x, y))));
      assert.ok(a.applyOperator('AND', b).equals(every(and)), `${a} AND ${b}`);
      assert.ok(a.applyOperator('OR', b).equals(every((x, y) => not(and(not(x), not(y))))), `${a} OR ${b}`);
    }
  }
});
test('intervals with nulls', () => {
  const one = N.point(Scalar.int32(1)), nul = N.onlyNull(D.Int32), some = N.maybeNull(iv(D.Int32, 1, 5)), text = (n: N): string => String(n).slice(18);
  assert.equal(text(one.applyOperator('+', some)), '[2, 6] U {NULL}');
  assert.equal(text(one.applyOperator('+', nul)), '{NULL}');
  assert.equal(one.applyOperator('<', nul).type, D.Boolean);
  assert.equal(text(some.applyOperator('<', N.point(Scalar.int32(1)))), '[false, false] U {NULL}');
  for (const [a, b, want] of [[nul, nul, '[false, false]'], [one, nul, '[true, true]'], [one, one, '[false, false]'], [some, nul, '[false, true]'], [some, one, '[false, true]']] as const) {
    assert.equal(text(a.applyOperator('IS DISTINCT FROM', b)), want);
    assert.equal(text(b.applyOperator('IS NOT DISTINCT FROM', a).not()), want);
  }
  assert.equal(text(some.contains(one)), '[true, true] U {NULL}');
  assert.deepEqual([one, nul, some].map((n) => n.containsValue(Scalar.null(D.Int32))), [false, true, true]);
  assert.deepEqual([one, nul, some].map((n) => n.containsValue(Scalar.null(D.Int64))), [false, false, false]);
  assert.deepEqual([one, nul, some].map((n) => n.containsValue(Scalar.null())), [false, true, true]);
  assert.deepEqual([one, nul, some].map((n) => n.singleValue()?.value), [1, null, undefined]);
});
