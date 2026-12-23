import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType as D, Field, typeToString, type DataType } from '../../src/arrow/datatype.ts';
import { castVector } from '../../src/arrow/cast.ts';
import { Vector } from '../../src/arrow/vector.ts';
import { aggregateFunctions } from '../../src/functions/spark/aggregate.ts';
import type { Accumulator, AggregateArgs } from '../../src/functions/types.ts';
import { session } from '../support/oracle.ts';
import { column, sparkSession } from '../support/spark.ts';

type Cell = string | null;
const col = (t: DataType, text: readonly Cell[]): Vector => castVector(Vector.from(D.Utf8, text as Cell[]), t);
const texts = (v: Vector): Cell[] => [...castVector(v, D.Utf8)] as Cell[];
/** Makes an accumulator of `name` for one argument. */
function start(name: string, t: DataType): Accumulator {
  const f = aggregateFunctions.find((x) => x.name === name)!, type = f.returnType([t]);
  return f.create({ argFields: [new Field('x', t)], argTypes: [t], scalars: [null], returnField: new Field(name, type), distinct: false, ignoreNulls: false, orderBy: [], orderByTypes: [], session, grouped: true } as AggregateArgs);
}
/** Runs rows of `[group, value]` in one go, in two batches cut out of a longer column, and in two parts that are merged. */
function groups(name: string, t: DataType, rows: readonly (readonly [number, Cell])[], numGroups: number): Cell[] {
  const all = [rows[0]!, ...rows, rows[0]!], v = col(t, all.map((r) => r[1])), g = Int32Array.from(all, (r) => r[0]), n = rows.length, half = n >> 1;
  const feed = (a: Accumulator, from: number, count: number): Accumulator => { a.update([v.slice(1 + from, count)], g.slice(1 + from, 1 + from + count), numGroups); return a; };
  const once = texts(feed(start(name, t), 0, n).evaluate(numGroups)), twice = texts(feed(feed(start(name, t), 0, half), half, n - half).evaluate(numGroups)), merged = start(name, t), ids = Int32Array.from({ length: numGroups }, (_, i) => i);
  for (const part of [feed(start(name, t), 0, half), feed(start(name, t), half, n - half)]) merged.merge!(part.state!(numGroups), ids, numGroups);
  assert.deepEqual(twice, once, `${name} in two batches`);
  assert.deepEqual(texts(merged.evaluate(numGroups)), once, `${name} merged`);
  return once;
}

test('avg', async () => {
  assert.deepEqual(groups('avg', D.Float64, [[0, '1'], [1, null], [0, '2.5'], [2, 'NaN'], [0, null], [2, '1']], 4), ['1.75', null, 'NaN', null]);
  assert.deepEqual(await column('SELECT avg(x) FROM (VALUES (1), (2), (4)) t(x)'), { type: 'Float64', rows: ['2.3333333333333335'] });
  assert.deepEqual(await column("SELECT avg(arrow_cast(x, 'Decimal128(5, 1)')) FROM (VALUES (1), (2)) t(x)"), { type: 'Float64', rows: ['1.5'] });
  await assert.rejects(column('SELECT avg(DISTINCT x) + avg(DISTINCT y) FROM (VALUES (1, 2)) t(x, y)'), /DistinctAvgAccumulator/);
  await assert.rejects(column('SELECT avg(x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (VALUES (1), (2)) t(x)'), /retract_batch/);
});

const MAX = '9223372036854775807', MIN = '-9223372036854775808', NINES = '9'.repeat(38);
test('try_sum', async () => {
  assert.deepEqual(groups('try_sum', D.Int64, [[0, '1'], [1, null], [0, '-3'], [2, MAX], [0, null], [2, '-7']], 4), ['-2', null, '9223372036854775800', null]);
  // A sum that does not fit stays null, even if later values would bring it back.
  assert.deepEqual(groups('try_sum', D.Int64, [[0, MAX], [0, '1'], [1, MIN], [1, '-1'], [0, '-1'], [1, '1'], [2, '9007199254740991'], [2, '9007199254740991']], 3), [null, null, '18014398509481982']);
  assert.deepEqual(groups('try_sum', D.Int64, [[0, '9007199254740991'], [0, '2'], [0, '-9007199254740992'], [0, '5']], 1), ['6']);
  assert.deepEqual(groups('try_sum', D.Float64, [[0, '1.5'], [1, null], [0, '2'], [2, 'inf'], [2, '-inf']], 4), ['3.5', null, 'NaN', null]);
  assert.deepEqual(groups('try_sum', D.Decimal128(38, 0), [[0, NINES], [1, NINES], [0, '1'], [1, '-1'], [2, null], [0, '-5']], 3), [null, `${'9'.repeat(37)}8`, null]);
  assert.deepEqual(groups('try_sum', D.Decimal128(5, 2), [[0, '999.99'], [0, '0.02'], [1, null]], 2), ['1000.01', null]);
  const type = (t: DataType): string => { const f = aggregateFunctions.find((x) => x.name === 'try_sum')!; return typeToString(f.returnType(f.coerceTypes!([t]))); };
  assert.deepEqual([D.Null, D.Int8, D.Int32, D.Int64, D.Float32, D.Float64, D.Decimal128(10, 2), D.Decimal128(30, 5)].map(type), ['Float64', 'Int64', 'Int64', 'Int64', 'Float64', 'Float64', 'Decimal128(20, 2)', 'Decimal128(38, 5)']);
  for (const t of [D.Utf8, D.UInt32, D.Date32]) assert.throws(() => type(t), new RegExp(`try_sum: unsupported type: ${typeToString(t)}`));
  await assert.rejects(column('SELECT try_sum(1, 2)'), /try_sum: exactly 1 argument expected, got 2/);
  assert.deepEqual(await column('SELECT try_sum(x) FROM (VALUES (1)) t(x) WHERE x > 5'), { type: 'Int64', rows: [null] });
});

test('collect_list and collect_set', async () => {
  const rows: [number, Cell][] = [[0, 'b'], [1, null], [0, 'a'], [2, 'é'], [0, null], [0, 'b'], [2, 'é']];
  assert.deepEqual(groups('collect_list', D.Utf8, rows, 4), ['[b, a, b]', '[]', '[é, é]', '[]']);
  assert.deepEqual(groups('collect_set', D.Utf8, rows, 4), ['[b, a]', '[]', '[é]', '[]']);
  assert.deepEqual(groups('collect_set', D.Float64, [[0, 'NaN'], [0, 'NaN'], [0, '1'], [0, '1']], 1), ['[NaN, 1.0]']);
  assert.deepEqual(await column('SELECT collect_list(x) FROM (VALUES (1), (NULL), (1)) t(x)'), { type: 'List(Int64)', rows: ['[1, 1]'] });
  for (const f of ['collect_list', 'collect_set']) {
    assert.deepEqual((await column(`SELECT ${f}(x) FROM (VALUES (1)) t(x) WHERE x > 5`)).rows, ['[]']);
    assert.deepEqual(await sparkSession().rows(`SELECT cardinality(${f}(x) FILTER (WHERE x > 5)) FROM (VALUES (1)) t(x)`), [[0]]);
    const s = sparkSession();
    assert.equal(String((await s.rows(`SELECT CAST(${f}(x ORDER BY x DESC) AS VARCHAR) FROM (VALUES (2), (3), (1)) t(x)`))[0]![0]), '[3, 2, 1]');
  }
});

test('collected values leave with the window frame', async () => {
  const over = (f: string): Promise<{ rows: Cell[] }> => column(`SELECT ${f}(v) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (VALUES (1, 'a'), (2, 'a'), (3, NULL), (4, NULL), (5, 'b'), (6, 'a')) t(i, v) ORDER BY i`);
  assert.deepEqual((await over('collect_list')).rows, ['[a]', '[a, a]', '[a]', '[]', '[b]', '[b, a]']);
  assert.deepEqual((await over('collect_set')).rows, ['[a]', '[a]', '[a]', '[]', '[b]', '[b, a]']);
});
