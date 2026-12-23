import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, Field, typeToString } from '../../src/arrow/datatype.ts';
import { Scalar, Vector, toVector } from '../../src/arrow/vector.ts';
import { arrayFunctions } from '../../src/functions/spark/array.ts';
import { StdRng } from '../../src/util/rand.ts';
import { session } from '../support/oracle.ts';
import { column, sparkSession, type Cell } from '../support/spark.ts';

/** The only column of a query, with lists as texts. */
const list = async (call: string): Promise<Cell[]> => (await column(`SELECT array_to_string(${call}, ',', '*')`)).rows;

test('array and array_repeat', async () => {
  for (const [sql, type, text] of [
    ['array(1, 2)', 'List(Int64, field: \'element\')', '1,2'], [`array('a', NULL)`, 'List(Utf8, field: \'element\')', 'a,*'], ['array(1, 2.5)', 'List(Float64, field: \'element\')', '1,2.5'], ['array()', 'List(Null, field: \'element\')', ''], ['array(NULL)', 'List(Null, field: \'element\')', ''],
    [`array_repeat('a', 2)`, 'List(Utf8)', 'a,a'], ['array_repeat(NULL, 2)', 'List(Null)', ''], ['array_repeat(1, 0)', 'List(Int64)', ''], ['array_repeat(1, -1)', 'List(Int64)', ''],
  ] as const) assert.deepEqual([(await column(`SELECT arrow_typeof(${sql})`)).rows[0], (await list(sql))[0]], [type, text], sql);
  const s = sparkSession();
  assert.deepEqual(await s.rows(`SELECT array(array(1)) = array(array(1)), array_repeat(1, NULL) IS NULL`), [[true, true]]);
  await assert.rejects(s.rows(`SELECT array_repeat(1, 'x')`), /count must be an integer type/);
  await assert.rejects(s.rows(`SELECT array_repeat(1)`), /array_repeat function requires 2 arguments, got 1/);
});

test('array_contains gives NULL when a NULL could be the element', async () => {
  const rows = await sparkSession().rows(`SELECT array_contains(l, x), array_contains(l, 2) FROM (VALUES (0, [1, 2], 2), (1, [1, NULL], 2), (2, [1, NULL], 1), (3, NULL, 1), (4, [1], NULL), (5, make_array(), 1)) AS t(i, l, x) ORDER BY i`);
  assert.deepEqual(rows, [[true, true], [null, null], [true, null], [null, null], [null, false], [false, false]]);
});

test('slice', async () => {
  for (const [args, want] of [['1, 2', '1,2'], ['2, 9', '2,3,4'], ['-2, 2', '3,4'], ['-2, 1', '3'], ['4, 1', '4'], ['5, 1', ''], ['-5, 2', ''], ['2, 0', ''], ['1, NULL', null], ['NULL, 1', null]] as const) assert.deepEqual(await list(`slice([1, 2, 3, 4], ${args})`), [want], args);
  const s = sparkSession();
  await assert.rejects(s.rows('SELECT slice([1], 0, 1)'), /Start index must not be zero/);
  await assert.rejects(s.rows('SELECT slice([1], 1, -1)'), /Length must be non-negative, but got -1/);
  assert.deepEqual(await s.rows(`SELECT array_to_string(slice(l, a, b), ',', '*') FROM (VALUES (0, ['a', NULL, 'c'], 2, 2), (1, NULL, 1, 1), (2, ['x', 'y'], -1, 5)) AS t(i, l, a, b) ORDER BY i`), [['*,c'], [null], ['y']]);
  const slice = arrayFunctions.find((f) => f.name === 'slice')!, types = [D.Null, D.Int64, D.Int64], fields = types.map((t) => new Field('a', t));
  const field = slice.returnField!({ fields, types, scalars: [null, null, null] }), out = toVector(slice.invoke([Vector.nulls(D.Null, 1), new Scalar(D.Int64, 1), new Scalar(D.Int64, 3)], { n: 1, returnField: field, returnType: field.type, argFields: fields, session }), 1);
  assert.deepEqual([typeToString(field.type), typeToString(out.type), out.isNull(0)], ['List(Null)', 'List(Null)', true]);
});

test('shuffle', async () => {
  for (const [sql, want] of [['shuffle([1], 1)', '1'], ['shuffle([1, 2, 3, 4, 5], 1)', '1,4,3,2,5'], ['shuffle([1, 2, 3, 4, 5, NULL], 1)', '1,4,*,2,5,3'], [`shuffle(arrow_cast([1, 2, NULL, 3, 4, 5], 'FixedSizeList(6, Int64)'), 1)`, '1,3,5,2,4,*']] as const) assert.deepEqual(await list(sql), [want], sql);
  const rows = await sparkSession().rows(`SELECT array_to_string(shuffle(l, 0), ',', '*'), l IS NULL FROM (VALUES (0, NULL), (1, make_array()), (2, [42]), (3, NULL)) AS t(i, l) ORDER BY i`);
  assert.deepEqual(rows, [[null, true], ['', false], ['42', false], [null, true]]);
  // Without a seed every element is still there once.
  const [[a, b]] = await sparkSession().rows(`SELECT array_to_string(array_sort(shuffle(range(0, 50))), ','), array_to_string(range(0, 50), ',')`) as [[string, string]];
  assert.equal(a, b);
  await assert.rejects(sparkSession().rows('SELECT shuffle([1], x) FROM (VALUES (1), (2)) AS t(x)'), /shuffle seed must be a scalar value, not an array/);
});

test('random numbers of the crate rand', () => {
  const rng = new StdRng(42n), order = Int32Array.from({ length: 1000 }, (_, i) => i);
  for (let i = 0; i < 1000; i++) { const x = rng.below(7); assert.ok(Number.isInteger(x) && x >= 0 && x < 7); }
  rng.shuffle(order, 10, 990);
  assert.deepEqual([...order.subarray(0, 10), ...order.subarray(990)], [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 990, 991, 992, 993, 994, 995, 996, 997, 998, 999]);
  assert.equal(new Set(order).size, 1000);
  assert.notDeepEqual(order, Int32Array.from({ length: 1000 }, (_, i) => i));
});
