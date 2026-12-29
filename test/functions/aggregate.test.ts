import { test } from 'node:test';
import assert from 'node:assert/strict';
import { isDeepStrictEqual } from 'node:util';
import { DataType as D, Field, typeEquals, typeToString, type DataType } from '../../src/arrow/datatype.ts';
import { Scalar, Vector, type Raw } from '../../src/arrow/vector.ts';
import { castVector } from '../../src/arrow/cast.ts';
import { sortIndices } from '../../src/arrow/sort.ts';
import { aggregateFunctions, createSliding } from '../../src/functions/aggregate/index.ts';
import { verifyArguments } from '../../src/functions/signature.ts';
import type { Accumulator, AggregateArgs, AggregateFunction } from '../../src/functions/types.ts';
import type { AggregateExpr, Expr } from '../../src/logical/expr.ts';
import { oracle, python, session } from '../support/oracle.ts';

const col = (t: DataType, ...text: (string | null)[]): Vector => castVector(Vector.from(D.Utf8, text), t);
/** Group 0 has a null among its rows, group 1 only nulls, group 2 one row. */
const G = [0, 1, 0, 0, 2, 1, 0, 0];
const T: Record<string, Vector> = {
  i: col(D.Int64, '1', null, '3', null, '7', null, '2', '3'),
  f: col(D.Float64, '1.5', null, '-2', null, 'NaN', null, '4', '-0.0'),
  y: col(D.Float64, '2', null, '1', '5', '3', '8', '7', '4'),
  s: col(D.Utf8, 'b', null, 'a', null, 'é', null, 'zz', 'a'),
  d: col(D.Decimal128(10, 2), '10.50', null, '-3.25', null, '99999999.99', null, '7.10', '0.01'),
  b: col(D.Boolean, 'true', null, 'false', null, 'true', null, 'true', 'true'),
  t: col(D.Timestamp('Millisecond', null), '2020-01-01', null, '1969-12-31T23:59:59.999', null, '2262-01-01', null, '2020-01-02', '2000-02-29'),
  u: col(D.UInt8, '200', null, '100', null, '255', null, '7', '100'),
};

interface Call { f: AggregateFunction; args: AggregateArgs; cols: Vector[]; order: Vector[]; groups: Int32Array }
/** Prepares `name(args [ORDER BY c [DESC]]) [WITHIN GROUP (ORDER BY c [DESC])] [IGNORE NULLS]`, where arguments are columns of `T` or literals. */
function parse(sql: string, table = T, groups = Int32Array.from(G)): Call {
  const [, name, list, by, desc, , value, down, ignore] = /^(\w+)\((.*?)(?: ORDER BY (\w+)( DESC)?)?\)( WITHIN GROUP \(ORDER BY (\w+)( DESC)?\))?( IGNORE NULLS)?$/.exec(sql)!;
  const f = aggregateFunctions.find((x) => x.name === name || x.aliases?.includes(name!))!, n = groups.length;
  const items = [...(value ? [value] : []), ...(list!.match(/'[^']*'|[^,\s]+/g) ?? [])].map((a) => table[a] ?? (a.startsWith("'") ? Scalar.fromVector(col(D.Utf8, a.slice(1, -1)), 0) : a.includes('.') ? Scalar.float64(Number(a)) : Scalar.int64(Number(a))));
  const fields = verifyArguments(f, items.map((a, i) => new Field(`a${i}`, a.type)));
  const typed = items.map((a, i) => { const v = a instanceof Scalar ? a.toVector(1) : a; return typeEquals(v.type, fields[i]!.type) ? v : castVector(v, fields[i]!.type); });
  let cols = typed.map((v, i) => (items[i] instanceof Vector ? v : Scalar.fromVector(v, 0).toVector(n))), order = by ? [table[by]!] : [];
  const orderBy = by || value ? [{ descending: !!(desc ?? down), nullsFirst: !!(desc ?? down) }] : [];
  if (f.orderSensitive && by) { const at = sortIndices([{ values: order[0]!, ...orderBy[0]! }], n); cols = cols.map((v) => v.take(at)); order = order.map((v) => v.take(at)); groups = at.map((i) => groups[i]!); }
  const args: AggregateArgs = {
    argFields: fields, argTypes: fields.map((x) => x.type), scalars: typed.map((v, i) => (items[i] instanceof Vector ? null : Scalar.fromVector(v, 0))),
    returnField: f.returnField?.(fields) ?? new Field(f.name, f.returnType(fields.map((x) => x.type))), distinct: false, ignoreNulls: !!ignore, orderBy, orderByTypes: by ? [table[by]!.type] : [], session,
  };
  return { f, args, cols, order, groups };
}
const feed = (c: Call, acc: Accumulator, from: number, to: number, groups = c.groups, numGroups = 3): void =>
  acc.update(c.cols.map((v) => v.slice(from, to - from)), groups.slice(from, to), numGroups, c.order.length > 0 ? c.order.map((v) => v.slice(from, to - from)) : undefined);
const texts = (v: Vector): (string | null)[] => [...castVector(v, D.Utf8)] as (string | null)[];
function run(sql: string): [string, (string | null)[]] {
  const c = parse(sql), acc = c.f.create(c.args);
  feed(c, acc, 0, 3);
  feed(c, acc, 3, G.length);
  const v = acc.evaluate(3);
  assert.deepEqual(texts(acc.evaluate(3)), texts(v), `${sql}: evaluate changed the state`);
  assert.ok(typeEquals(v.type, c.args.returnField.type), sql);
  return [typeToString(v.type), texts(v)];
}

/** Results per group, as DataFusion 56 gives them (checked against it by the last test when it is available). */
const CASES: [call: string, type: string, groups: (string | null)[]][] = [
  ['count(i)', 'Int64', ['4', '0', '1']],
  ['count(1)', 'Int64', ['5', '2', '1']],
  ['count(i, f)', 'Int64', ['4', '0', '1']],
  ['sum(i)', 'Int64', ['9', null, '7']],
  ['sum(f)', 'Float64', ['3.5', null, 'NaN']],
  ['sum(d)', 'Decimal128(20, 2)', ['14.36', null, '99999999.99']],
  ['sum(u)', 'UInt64', ['407', null, '255']],
  ['avg(i)', 'Float64', ['2.25', null, '7.0']],
  ['mean(f)', 'Float64', ['0.875', null, 'NaN']],
  ['avg(d)', 'Decimal128(14, 6)', ['3.590000', null, '99999999.990000']],
  ['min(i)', 'Int64', ['1', null, '7']],
  ['max(i)', 'Int64', ['3', null, '7']],
  ['min(f)', 'Float64', ['-2.0', null, 'NaN']],
  ['max(f)', 'Float64', ['4.0', null, 'NaN']],
  ['min(s)', 'Utf8', ['a', null, 'é']],
  ['max(s)', 'Utf8', ['zz', null, 'é']],
  ['min(d)', 'Decimal128(10, 2)', ['-3.25', null, '99999999.99']],
  ['max(t)', 'Timestamp(ms)', ['2020-01-02T00:00:00', null, '2262-01-01T00:00:00']],
  ['min(b)', 'Boolean', ['false', null, 'true']],
  ['min(u)', 'UInt8', ['7', null, '255']],
  ['median(f)', 'Float64', ['0.75', null, 'NaN']],
  ['median(d)', 'Decimal128(10, 2)', ['3.55', null, '99999999.99']],
  ['median(i)', 'Float64', ['2.5', null, '7.0']],
  ['percentile_cont(0.25) WITHIN GROUP (ORDER BY y)', 'Float64', ['2.0', '8.0', '3.0']],
  ['percentile_cont(0.25) WITHIN GROUP (ORDER BY y DESC)', 'Float64', ['5.0', '8.0', '3.0']],
  ['quantile_cont(0.9) WITHIN GROUP (ORDER BY d)', 'Decimal128(10, 2)', ['9.48', null, '99999999.99']],
  ['array_agg(i)', 'List(Int64)', ['[1, 3, , 2, 3]', '[, ]', '[7]']],
  ['array_agg(s) IGNORE NULLS', 'List(Utf8)', ['[b, a, zz, a]', null, '[é]']],
  ['array_agg(s ORDER BY y)', 'List(Utf8)', ['[a, b, a, , zz]', '[, ]', '[é]']],
  ['array_agg(i ORDER BY y DESC)', 'List(Int64)', ['[2, , 3, 1, 3]', '[, ]', '[7]']],
  ["string_agg(s, '-')", 'LargeUtf8', ['b-a-zz-a', null, 'é']],
  ["string_agg(s, ', ' ORDER BY y)", 'LargeUtf8', ['a, b, a, zz', null, 'é']],
  ["string_agg(i, '')", 'LargeUtf8', ['1323', null, '7']],
  ['first_value(s)', 'Utf8', ['b', null, 'é']],
  ['first_value(i ORDER BY y)', 'Int64', ['3', null, '7']],
  ['last_value(i)', 'Int64', ['3', null, '7']],
  ['last_value(i) IGNORE NULLS', 'Int64', ['3', null, '7']],
  ['last_value(s ORDER BY f)', 'Utf8', [null, null, 'é']],
  ['any_value(s)', 'Utf8', ['b', null, 'é']],
  ['nth_value(i, 2)', 'Int64', ['3', null, null]],
  ['nth_value(i, -1)', 'Int64', ['3', null, '7']],
  ['nth_value(s, 2 ORDER BY y DESC)', 'Utf8', [null, null, null]],
  ['bit_and(u)', 'UInt8', ['0', null, '255']],
  ['bit_or(u)', 'UInt8', ['239', null, '255']],
  ['bit_xor(i)', 'Int64', ['3', null, '7']],
  ['bool_and(b)', 'Boolean', ['false', null, 'true']],
  ['bool_or(b)', 'Boolean', ['true', null, 'true']],
  ['var(y)', 'Float64', ['5.7', null, null]],
  ['var_samp(i)', 'Float64', ['0.9166666666666666', null, null]],
  ['var_pop(y)', 'Float64', ['4.5600000000000005', '0.0', '0.0']],
  ['stddev(y)', 'Float64', ['2.3874672772626644', null, null]],
  ['stddev_pop(i)', 'Float64', ['0.82915619758885', null, '0.0']],
  ['covar_samp(i, y)', 'Float64', ['-0.16666666666666666', null, null]],
  ['covar_pop(i, y)', 'Float64', ['-0.125', null, '0.0']],
  ['corr(i, y)', 'Float64', ['-0.0657951694959769', null, null]],
  ['regr_slope(i, y)', 'Float64', ['-0.023809523809523798', null, null]],
  ['regr_intercept(i, y)', 'Float64', ['2.3333333333333335', null, null]],
  ['regr_count(i, y)', 'UInt64', ['4', '0', '1']],
  ['regr_r2(i, y)', 'Float64', ['0.0043290043290043255', null, null]],
  ['regr_avgx(i, y)', 'Float64', ['3.5', null, '3.0']],
  ['regr_avgy(i, y)', 'Float64', ['2.25', null, '7.0']],
  ['regr_sxx(i, y)', 'Float64', ['21.0', null, '0.0']],
  ['regr_syy(i, y)', 'Float64', ['2.75', null, '0.0']],
  ['regr_sxy(i, y)', 'Float64', ['-0.4999999999999998', null, '0.0']],
  ['approx_distinct(i)', 'UInt64', ['3', '0', '1']],
  ['approx_distinct(s)', 'UInt64', ['3', '0', '1']],
  ['approx_distinct(u)', 'UInt64', ['3', '0', '1']],
  ['approx_median(y)', 'Float64', ['4.0', '8.0', '3.0']],
  ['approx_percentile_cont(0.2) WITHIN GROUP (ORDER BY y)', 'Float64', ['1.25', '8.0', '3.0']],
  ['approx_percentile_cont(0.8, 50) WITHIN GROUP (ORDER BY i)', 'Float64', ['3.0', null, '7.0']],
  ['approx_percentile_cont_with_weight(u, 0.4) WITHIN GROUP (ORDER BY y)', 'Float64', ['1.721', null, '3.0']],
];

test('results per group', () => { for (const [sql, type, want] of CASES) assert.deepEqual(run(sql), [type, want], sql); });

test('small deviations survive grouped updates, partial merges and retractions', () => {
  const base = 2 ** 52, groups = Int32Array.of(0, 1, 0, 1, 0, 1, 0, 1);
  const data = {
    x: Vector.from(D.Float64, [base, -base, base + 1, -base - 1, base + 2, null, base + 3, null]),
    y: Vector.from(D.Float64, [1, 1, 2, 2, 3, 9, 4, null]),
  };
  for (const [sql, full, first, last] of [
    ['var_samp(x)', 5 / 3, 0.5, 0.5], ['var_pop(x)', 1.25, 0.25, 0.25],
    ['stddev_pop(x)', Math.sqrt(1.25), 0.5, 0.5],
    ['covar_samp(x, y)', 5 / 3, -0.5, 0.5], ['covar_samp(y, x)', 5 / 3, -0.5, 0.5],
    ['covar_pop(x, y)', 1.25, -0.25, 0.25], ['corr(x, y)', 1, -1, 1],
    ['regr_slope(y, x)', 1, -1, 1], ['regr_intercept(y, x)', 1 - base, 1 - base, 1 - base],
  ] as const) {
    const c = parse(sql, data, groups), direct = c.f.create(c.args), merged = c.f.create(c.args);
    feed(c, direct, 0, 8, groups, 2);
    for (const [start, end] of [[0, 4], [4, 6], [6, 8]] as const) {
      const part = c.f.create(c.args);
      feed(c, part, start, end, groups, 2);
      merged.merge!(part.state!(2), Int32Array.of(0, 1), 2);
    }
    for (const acc of [direct, merged]) {
      const [a, b] = acc.evaluate(2);
      assert.ok(typeof a === 'number' && Math.abs(a - full) < 1e-12, `${sql} returned ${a}`);
      assert.equal(b, first, sql);
      acc.retract!(c.cols.map((v) => v.slice(0, 4)), groups.slice(0, 4), 2);
      assert.deepEqual([...acc.evaluate(2)], [last, null], sql);
      feed(c, acc, 0, 4, groups, 2);
      assert.equal(acc.evaluate(2).get(1), first, sql);
    }
  }
});

test('finite group means and covariances survive an overflowing difference', () => {
  const data = { x: Vector.from(D.Float64, [-1e308, 1e308]), y: Vector.from(D.Float64, [0, 1]) };
  for (const [sql, expected] of [
    ['covar_samp(x, y)', 1e308], ['covar_samp(y, x)', 1e308],
    ['regr_avgx(y, x)', 0], ['var_samp(x)', Infinity],
  ] as const) {
    const c = parse(sql, data, new Int32Array(2)), direct = c.f.create(c.args), merged = c.f.create(c.args);
    feed(c, direct, 0, 2, c.groups, 1);
    for (let i = 0; i < 2; i++) {
      const part = c.f.create(c.args);
      feed(c, part, i, i + 1, c.groups, 1);
      merged.merge!(part.state!(1), Int32Array.of(0), 1);
    }
    for (const acc of [direct, merged]) assert.equal(acc.evaluate(1).get(0), expected, sql);
  }
});

test('floating partial states preserve low bits, specials, and counts through repeated merges', () => {
  const x = Vector.from(D.Float64, [1e16, 1, null, 1e308, 1e308, Infinity, -Infinity, NaN, 7, -1e16, -1e308]);
  const groups = Int32Array.of(0, 0, 1, 2, 2, 3, 3, 3, 3, 0, 2);
  for (const sql of ['sum(x)', 'avg(x)']) {
    const c = parse(sql, { x }, groups), partial = c.f.create(c.args), next = c.f.create(c.args), final = c.f.create(c.args);
    feed(c, partial, 0, 9, groups, 4);
    const first = partial.state!(4);
    // Split a state into views with nonzero list offsets, and remap its groups.
    for (const i of [2, 1, 0, 3]) next.merge!(first.map((v) => v.slice(i, 1)), Int32Array.of(3 - i), 4);
    final.merge!(next.state!(4), Int32Array.of(3, 2, 1, 0), 4);
    feed(c, final, 9, 11, groups, 4);
    const d = sql.startsWith('avg') ? 3 : 1;
    assert.deepEqual([...final.evaluate(4)], [1 / d, null, 1e308 / d, NaN]);
    final.retract!([x.slice(5, 3)], groups.slice(5, 8), 4);
    assert.deepEqual([...final.evaluate(4)], [1 / d, null, 1e308 / d, 7]);
    final.retract!([x.slice(8, 1)], groups.slice(8, 9), 4);
    assert.equal(final.evaluate(4).get(3), null);
  }
});

test('two phases give the same result as one', () => {
  for (const [sql, , want] of CASES) {
    const c = parse(sql);
    if (/^approx_(median|per)|^grouping/.test(sql)) continue;
    const final = c.f.create(c.args), renamed = Int32Array.of(2, 0, 1), types = c.f.stateTypes!(c.args);
    for (const [from, to] of [[0, 3], [3, 3], [3, 8]] as const) {
      const part = c.f.create(c.args);
      feed(c, part, from, to, c.groups.map((g) => renamed.indexOf(g)));
      const state = part.state!(3);
      assert.deepEqual(state.map((v) => typeToString(v.type)), types.map(typeToString), sql);
      final.merge!(state, renamed, 3);
    }
    texts(final.evaluate(3)).forEach((x, g) => { if (x !== want[g]) assert.ok(Math.abs(Number(x) - Number(want[g])) < 1e-9, `${sql} group ${g}: ${x} instead of ${want[g]}`); });
  }
});

test('no input', () => {
  for (const [sql] of CASES) {
    const c = parse(sql), v = c.f.create(c.args).evaluate(1), empty = c.f.emptyValue?.(c.args.returnField.type);
    assert.equal(v.length, 1);
    assert.equal(texts(v)[0], empty ? '0' : null, sql);
    assert.equal(c.args.returnField.nullable, empty === undefined, sql);
  }
});

test('sliding frames equal fresh ones', () => {
  const n = 200, table: Record<string, Vector> = {
    i: Vector.from(D.Int64, Array.from({ length: n }, (_, k) => (k % 7 === 3 ? null : (k * 7919) % 101))),
    f: Vector.from(D.Float64, Array.from({ length: n }, (_, k) => (k % 11 === 3 ? null : ((k * 7919) % 101) / 4))),
    y: Vector.from(D.Float64, Array.from({ length: n }, (_, k) => (k * k) % 37)),
    s: Vector.from(D.Utf8, Array.from({ length: n }, (_, k) => (k % 5 === 3 ? null : `s${(k * 31) % 17}`))),
    d: col(D.Decimal128(38, 2), ...Array.from({ length: n }, (_, k) => (k % 13 === 3 ? null : `${k % 2 ? '-' : ''}${'9'.repeat(k % 30)}1.25`))),
  };
  for (const sql of ['count(i)', 'sum(i)', 'sum(d)', 'avg(f)', 'avg(d)', 'min(i)', 'max(i)', 'min(s)', 'max(d)', 'median(f)', 'percentile_cont(0.2) WITHIN GROUP (ORDER BY f)', 'array_agg(s)', 'array_agg(i) IGNORE NULLS',
    'bit_xor(i)', 'var(f)', 'stddev_pop(f)', 'covar_samp(f, y)', 'corr(f, y)', 'regr_slope(f, y)', 'regr_count(f, y)', 'regr_r2(f, y)']) {
    const c = parse(sql, table, new Int32Array(n)), acc = createSliding(c.f, c.args)!;
    for (let hi = 0, lo = 0; hi < n;) {
      const h = Math.min(n, hi + 1 + (hi % 3)), l = Math.max(lo, h - 6 - (h % 4));
      feed(c, acc, hi, h, c.groups, 1);
      if (l > lo) acc.retract!(c.cols.map((v) => v.slice(lo, l - lo)), new Int32Array(l - lo), 1);
      hi = h; lo = l;
      const fresh = c.f.create(c.args);
      feed(c, fresh, lo, hi, c.groups, 1);
      const [a, b] = [texts(acc.evaluate(1))[0], texts(fresh.evaluate(1))[0]];
      assert.ok(a === b || Math.abs(Number(a) - Number(b)) < 1e-6, `${sql} over ${lo}..${hi}: ${a} instead of ${b}`);
    }
  }
  assert.equal(createSliding(parse('bit_and(i)').f, parse('bit_and(i)').args), null);
});

const one = (sql: string, table: Record<string, Vector>): string | null => {
  const n = Object.values(table)[0]!.length, c = parse(sql, table, new Int32Array(n)), acc = c.f.create(c.args);
  feed(c, acc, 0, n, c.groups, 1);
  return texts(acc.evaluate(1))[0]!;
};
test('integers and decimals are exact beyond 2^53, and wrap or fail like DataFusion', () => {
  const ints = (...x: string[]): Record<string, Vector> => ({ x: col(D.Int64, ...x) });
  assert.equal(one('sum(x)', ints('9007199254740992', '1', '1')), '9007199254740994');
  assert.equal(one('sum(x)', ints('9223372036854775807', '1')), '-9223372036854775808');
  assert.equal(one('max(x)', ints('9007199254740993', '9007199254740992')), '9007199254740993');
  assert.equal(one('bit_xor(x)', ints('9223372036854775807', '-1')), '-9223372036854775808');
  const nines = (n: number, t: DataType): Record<string, Vector> => ({ x: col(t, ...Array<string>(n).fill('9'.repeat(38))) });
  assert.equal(one('sum(x)', nines(1, D.Decimal128(38, 0))), '9'.repeat(38));
  assert.equal(one('median(x)', { x: col(D.Decimal128(38, 0), '9'.repeat(38), `-${'9'.repeat(38)}`) }), '0');
  assert.equal(one('sum(x)', nines(3, D.Decimal256(40, 0))), `2${'9'.repeat(37)}7`);
});

test('many groups and rows', () => {
  const n = 20_000, k = 1501, groups = Int32Array.from({ length: n }, (_, i) => (i * 31) % k), x = Vector.from(D.Int64, Array.from({ length: n }, (_, i) => (i * 7919) % 10007));
  const rows: number[][] = Array.from({ length: k }, () => []);
  groups.forEach((g, i) => rows[g]!.push(x.get(i) as number));
  const check = (sql: string, f: (r: number[]) => Raw): void => {
    const c = parse(sql, { x }, groups), acc = c.f.create(c.args);
    for (let i = 0; i < n; i += 4096) feed(c, acc, i, Math.min(n, i + 4096), groups, k);
    const v = acc.evaluate(k), at = (g: number): unknown => { const y = v.get(g); return y instanceof Vector ? [...y] : y; };
    const wrong = rows.findIndex((r, g) => !isDeepStrictEqual(at(g), f(r)));
    assert.equal(wrong, -1, `${sql} group ${wrong}`);
  };
  check('count(x)', (r) => r.length);
  check('sum(x)', (r) => r.reduce((a, b) => a + b, 0));
  check('avg(x)', (r) => r.reduce((a, b) => a + b, 0) / r.length);
  check('min(x)', (r) => Math.min(...r));
  check('max(x)', (r) => Math.max(...r));
  check('array_agg(x)', (r) => r);
  check('first_value(x)', (r) => r[0]!);
  check('last_value(x)', (r) => r[r.length - 1]!);
  check('nth_value(x, -2)', (r) => r[r.length - 2]!);
  check('median(x)', (r) => { const s = [...r].sort((a, b) => a - b), m = (s.length - 1) / 2; return (s[Math.floor(m)]! + s[Math.ceil(m)]!) / 2; });
});

test('approximate functions on larger input', () => {
  const x = Vector.from(D.Int64, Array.from({ length: 30_000 }, (_, i) => (i * 7919) % 10007)), s = castVector(x, D.Utf8);
  assert.equal(one('approx_distinct(x)', { x, s }), '9914');
  assert.equal(one('approx_distinct(s)', { x, s }), '9963');
  assert.equal(one('approx_median(x)', { x, s }), '5003.80765993266');
  assert.equal(one('approx_percentile_cont(0.99) WITHIN GROUP (ORDER BY x)', { x, s }), '9906.51797385621');
  assert.equal(one('approx_percentile_cont(0.1, 20) WITHIN GROUP (ORDER BY x DESC)', { x, s }), '9005.830254930255');
  assert.equal(one('approx_percentile_cont_with_weight(x, 0.3) WITHIN GROUP (ORDER BY x)', { x, s }), '5481.035010413196');
});

test('min and max of nested and dictionary columns', () => {
  const lists = Vector.from(D.List(D.Int64), [[1, 2], [1], null, [1, null], [0, 9, 9]]);
  assert.deepEqual([one('min(x)', { x: lists }), one('max(x)', { x: lists })], ['[0, 9, 9]', '[1, ]']);
  const words = Vector.encoded(D.Utf8, Int32Array.of(2, 0, 1, 2), Vector.from(D.Utf8, ['b', '￮', '😀']));
  // In UTF-8 the emoji sorts after U+FFEE, though its UTF-16 code units are smaller.
  assert.deepEqual([one('min(x)', { x: words }), one('max(x)', { x: words })], ['b', '😀']);
});

test('errors', () => {
  const fails = (sql: string, text: string): void => assert.throws(() => run(sql), (e: Error) => e.message.includes(text) || assert.fail(`${sql}: ${e.message}`), sql);
  fails('percentile_cont(1.5) WITHIN GROUP (ORDER BY f)', 'Error during planning: Percentile value must be between 0.0 and 1.0 inclusive, 1.5 is invalid');
  fails('percentile_cont(f) WITHIN GROUP (ORDER BY f)', "Percentile value for 'PERCENTILE_CONT' must be constant across the aggregation, found differing values -2 and 1.5");
  fails('approx_percentile_cont(0.5, 0) WITHIN GROUP (ORDER BY f)', "Tdigest max_size value for 'APPROX_PERCENTILE_CONT' must be UInt > 0 literal (got data type Int64).");
  fails('nth_value(i, 0)', 'Nth value indices are 1 based. 0 is invalid index');
  fails('string_agg(s, s)', 'This feature is not implemented: string_agg delimiter must be a string literal');
  fails('approx_distinct(f)', "Support for 'approx_distinct' for data type Float64 is not implemented");
  fails('grouping(i)', 'physical plan is not yet implemented for GROUPING aggregate function');
  fails('sum(s)', "Function 'sum' failed to match any signature");
});

test('percentile_cont at the ends becomes min or max', () => {
  const pc = parse('percentile_cont(1.0) WITHIN GROUP (ORDER BY f)').f, value = { kind: 'column' } as unknown as Expr;
  const call = (p: number, asc: boolean): string | null => {
    const e = { func: pc, args: [value, { kind: 'literal', value: Scalar.float64(p) }], orderBy: [{ expr: value, asc, nullsFirst: false }], with: (x: object) => x } as unknown as AggregateExpr;
    const r = pc.simplify!(e, { session, typeOf: () => D.Float64, nullable: () => true }) as unknown as AggregateExpr | null;
    return r === null ? null : `${r.func.name}/${r.args.length}/${r.orderBy.length}`;
  };
  assert.deepEqual([call(0, true), call(1, true), call(0, false), call(1, false), call(0.5, true)], ['min/1/0', 'max/1/0', 'max/1/0', 'min/1/0', null]);
});

test('names, signatures and documentation', () => {
  const names = aggregateFunctions.flatMap((f) => [f.name, ...(f.aliases ?? [])]);
  assert.equal(names.length, 50);
  assert.equal(new Set(names).size, 50);
  for (const f of aggregateFunctions) assert.ok(f.doc && f.doc.description.endsWith('.') && f.doc.syntax.startsWith(`${f.name}(`), f.name);
});

test('the expected results are those of DataFusion', { skip: python === '' && 'DATAFUSION_PYTHON is not set' }, () => {
  const names = Object.keys(T), typed = names.map((c, k) => `arrow_cast(column${k + 2}, '${typeToString(T[c]!.type)}') AS ${c}`);
  const rows = G.map((g, i) => `(${[g, ...names.map((c) => { const x = texts(T[c]!)[i]!; return x === null ? 'NULL' : `'${x}'`; })].join(', ')})`);
  const from = `(SELECT column1 AS g, ${typed.join(', ')} FROM (VALUES ${rows.join(', ')}))`;
  const results = oracle(['SET datafusion.execution.target_partitions = 1', ...CASES.map(([sql]) => `SELECT arrow_typeof(r), arrow_cast(r, 'Utf8') FROM (SELECT g, ${sql} AS r FROM ${from} GROUP BY g) ORDER BY g`)]).slice(1);
  results.forEach((r, k) => { const [sql, type, want] = CASES[k]!; assert.deepEqual(r, { cols: [[type, type, type], want] }, sql); });
});
