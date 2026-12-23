import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, Field, type DataType } from '../../src/arrow/datatype.ts';
import { Scalar, Vector, toVector, type Datum } from '../../src/arrow/vector.ts';
import { miscFunctions } from '../../src/functions/spark/misc.ts';
import { session } from '../support/oracle.ts';
import { check, column, sparkSession } from '../support/spark.ts';

const { Int16, Int32, Int64 } = D, fn = (name: string) => miscFunctions.find((f) => f.name === name)!;
const S = sparkSession();

test('if', async () => {
  await check('if(Boolean, Int64, Int64)', 'Int64', { 'true | 1 | 2': '1', 'false | 1 | 2': '2', 'null | 1 | 2': '2', 'true | null | 2': null });
  assert.deepEqual(await column(`SELECT if(x > 1, x, 0.5) FROM (VALUES (1), (2)) t(x) ORDER BY x`), { type: 'Float64', rows: ['0.5', '2.0'] });
  // Only the chosen side is computed.
  assert.deepEqual(await S.rows('SELECT if(x = 0, 0, 10 / x) FROM (VALUES (0), (5)) t(x) ORDER BY x'), [[0], [2]]);
  await assert.rejects(S.rows('SELECT if(1, 2, 3)'), /For function 'if' Int64 is not a boolean or null/);
  await assert.rejects(S.rows('SELECT if(true, 2)'), /Function 'if' expects 3 arguments but received 2/);
});

test('equal_null', async () => {
  await check('equal_null(Int64, Int64)', 'Boolean', { '1 | 1': 'true', '1 | 2': 'false', '1 | null': 'false', 'null | 1': 'false', 'null | null': 'true' });
  await check('equal_null(Utf8, Utf8)', 'Boolean', { 'a | a': 'true', 'null | null': 'true', ' | null': 'false' });
  await check('equal_null(Float64, Float64)', 'Boolean', { 'NaN | NaN': 'true', '1 | NaN': 'false' });
  await assert.rejects(S.rows('SELECT equal_null([1], 1)'), /For function 'equal_null' List\(Int64\) and Int64 are not comparable/);
  await assert.rejects(S.rows('SELECT equal_null(1)'), /Function 'equal_null' expects 2 arguments but received 1/);
});

test('size', async () => {
  assert.deepEqual(await S.rows(`SELECT size(l), size(arrow_cast(l, 'LargeList(Int64)')) FROM (VALUES (0, [1, NULL]), (1, NULL), (2, make_array())) AS t(i, l) ORDER BY i`), [[2, 2], [-1, -1], [0, 0]]);
  assert.deepEqual(await S.rows(`SELECT size(NULL), size([1, 2]), size(MAP {'a': 1}), size(arrow_cast([1, 2], 'FixedSizeList(2, Int64)'))`), [[-1, 2, 1, 2]]);
  assert.equal(fn('size').returnField!({ fields: [new Field('l', D.List(Int64), true)], types: [D.List(Int64)], scalars: [null] }).nullable, false);
});

/** The rows that `stack` makes for each input row, one list of columns per row. */
function stack(values: readonly Datum[], n: number, rows: number): unknown[][] {
  const args = [new Scalar(Int32, n), ...values], fields = args.map((a) => new Field('a', a.type)), types = args.map((a) => a.type), returnField = fn('stack').returnField!({ fields, types, scalars: args.map((a) => (a instanceof Scalar ? a : null)) });
  const out = toVector(fn('stack').invoke(args, { n: rows, returnField, returnType: returnField.type, argFields: fields, session }), rows).plain(), cols = out.children[0]!.plain().children;
  return Array.from({ length: out.children[0]!.length }, (_, i) => cols.map((c) => c.get(i)));
}
test('stack', async () => {
  assert.deepEqual(stack([Vector.from(Int64, [1, 2]), Vector.from(Int64, [3, null]), new Scalar(Int64, 9)], 2, 2), [[1, 3], [9, null], [2, null], [9, null]]);
  assert.deepEqual(stack([Vector.from(Int64, []), Vector.from(Int64, [])], 2, 0), []);
  assert.deepEqual(stack([new Scalar(Int64, 1), new Scalar(Int64, 2)], 2, 3), [[1], [2], [1], [2], [1], [2]]);
  const ONE = new Scalar(Int64, 1);
  assert.throws(() => stack([ONE], 2147483647, 1), /generating 2147483647 rows for each of 1 input rows exceeds the limit/);
  assert.throws(() => stack([ONE], 1 << 20, 8192), /generating 1048576 rows for each of 8192 input rows exceeds the limit/);
  assert.deepEqual(await S.rows(`SELECT s['col0'], s['col1'] FROM (SELECT unnest(stack(2, 'a', 1, 'b')) AS s) ORDER BY 1`), [['a', 1], ['b', null]]);
});
test('stack finds one type for each column', async () => {
  const types = (values: readonly (readonly [DataType, Scalar | null])[], n: number): string => {
    const all = [[Int32, new Scalar(Int32, n)] as const, ...values], t = fn('stack').returnField!({ fields: all.map(([x]) => new Field('a', x)), types: all.map(([x]) => x), scalars: all.map(([, x]) => x) }).type as DataType & { item: Field };
    return (t.item.type as DataType & { fields: Field[] }).fields.map((f) => `${f.name} ${f.type.kind}`).join(', ');
  };
  // An integer literal of 64 bits counts as one of 32 bits where it fits, but no other literal does.
  assert.equal(types([[Int32, null], [Int64, new Scalar(Int64, 0)]], 2), 'col0 Int32');
  assert.equal(types([[Int64, new Scalar(Int64, 0)], [Int32, null]], 2), 'col0 Int32');
  assert.throws(() => types([[Int32, null], [Int16, new Scalar(Int16, 0)]], 2), /The data type of the column \(0\) do not have the same type: "Int32" \(1\) <> "Int16" \(2\)/);
  assert.throws(() => types([[Int32, null], [Int64, new Scalar(Int64, 3000000000)]], 2), /"Int32" \(1\) <> "Int64" \(2\)/);
  assert.throws(() => types([[Int32, null], [Int64, null]], 2), /"Int32" \(1\) <> "Int64" \(2\)/);
  assert.equal(types([[D.Null, Scalar.null(D.Null)], [Int64, null], [D.Utf8View, null], [Int64, null], [D.Utf8, null]], 3), 'col0 Utf8View, col1 Int64');
  for (const [sql, message] of [['stack(1)', /The `stack` requires > 1 parameters but the actual number is 1/], ['stack(0, 1)', /The `n` must be between \(0, 2147483647\] \(current value = 0\)/], ['stack(NULL, 1)', /The first parameter requires the "INT" type/], [`stack('a', 1)`, /The first parameter requires the "INT" type/], ['stack(x, 1) FROM (VALUES (1), (2)) t(x)', /The first parameter of `stack` must be an integer literal, however "x" is not one/]] as const) await assert.rejects(S.rows(`SELECT ${sql}`), message, sql);
});
