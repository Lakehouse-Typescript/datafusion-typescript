import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, Field, type DataType } from '../../src/arrow/datatype.ts';
import { Vector, toVector, type Raw } from '../../src/arrow/vector.ts';
import { mapFunctions } from '../../src/functions/spark/map.ts';
import type { FunctionSession } from '../../src/functions/types.ts';
import { TestSession } from '../support/engine.ts';
import { nullable, sparkSession, type Cell } from '../support/spark.ts';

const { Int32, Utf8 } = D, DUPLICATE = /\[DUPLICATED_MAP_KEY\] Duplicate map key .* was found, please check the input data\. To allow duplicate keys with last-value-wins semantics, set `datafusion\.spark\.map_key_dedup_policy` to `LAST_WIN`\./;
const fn = (name: string) => mapFunctions.find((f) => f.name === name)!;
/** Lists of the elements from one offset to the next. */
const lists = (type: DataType, elements: readonly Raw[], offsets: readonly number[], valid?: readonly number[]): Vector => Vector.list(D.List(type), Int32Array.from(offsets), Vector.from(type, elements), valid === undefined ? null : Uint8Array.from(valid));
/** The entries of each row, as pairs. */
function fromArrays(keys: Vector, values: Vector, policy: string | null = null): ([unknown, unknown][] | null)[] {
  const types = [keys.type, values.type], fields = types.map((t) => new Field('a', t)), returnField = fn('map_from_arrays').returnField!({ fields, types, scalars: [null, null] }), n = keys.length;
  const session: FunctionSession = { now: 0n, timeZone: null, get: (k) => (k === 'spark.map_key_dedup_policy' ? policy : null) };
  const out = toVector(fn('map_from_arrays').invoke([keys, values], { n, returnField, returnType: returnField.type, argFields: fields, session }), n), [k, v] = out.children[0]!.children;
  return Array.from({ length: n }, (_, i) => (out.isNull(i) ? null : Array.from({ length: out.offsets![i + 1]! - out.offsets![i]! }, (_, j) => [k!.get(out.offsets![i]! + j), v!.get(out.offsets![i]! + j)] as [unknown, unknown])));
}

test('map_from_arrays pairs the elements of each row', () => {
  assert.deepEqual(fromArrays(lists(Int32, [1, 2, 3], [0, 2, 3]), lists(Utf8, ['a', 'b', 'c'], [0, 2, 3])), [[[1, 'a'], [2, 'b']], [[3, 'c']]]);
  assert.deepEqual(fromArrays(lists(Int32, [], [0, 0]), lists(Utf8, [], [0, 0])), [[]]);
  assert.deepEqual(fromArrays(lists(Int32, [1], [0, 1]), lists(Utf8, [null], [0, 1])), [[[1, null]]]);
  // The lists of the two sides may begin at different places.
  const keys = lists(Int32, [99, 98, 97, 1, 2, 3, 96], [0, 3, 5, 6, 7]).slice(1, 2), values = lists(Utf8, ['z', 'a', 'b', 'c', 'y'], [0, 1, 3, 4, 5]).slice(1, 2);
  assert.deepEqual(fromArrays(keys, values), [[[1, 'a'], [2, 'b']], [[3, 'c']]]);
  // The same key in two rows is no duplicate.
  assert.deepEqual(fromArrays(lists(Int32, [1, 1], [0, 1, 2]), lists(Utf8, ['a', 'b'], [0, 1, 2])), [[[1, 'a']], [[1, 'b']]]);
});

test('duplicate keys', () => {
  const twice = lists(Int32, [1, 2, 1, 3, 2], [0, 5]), values = lists(Utf8, ['a', 'b', 'c', 'd', 'e'], [0, 5]);
  for (const policy of [null, 'EXCEPTION', 'exception']) assert.throws(() => fromArrays(twice, values, policy), DUPLICATE);
  for (const policy of ['LAST_WIN', 'last_win']) assert.deepEqual(fromArrays(twice, values, policy), [[[1, 'c'], [2, 'e'], [3, 'd']]]);
  assert.throws(() => fromArrays(lists(Int32, [1, 2, 1, 1], [0, 2, 4]), lists(Utf8, ['a', 'b', 'x', 'y'], [0, 2, 4])), /Duplicate map key 1 was found/);
  assert.throws(() => fromArrays(lists(Utf8, ['k', 'k'], [0, 2]), lists(Utf8, ['a', 'b'], [0, 2])), /Duplicate map key k was found/);
  assert.deepEqual(fromArrays(lists(Int32, [99, 1, 2, 1, 96], [0, 1, 4]).slice(1, 1), lists(Utf8, ['z', 'y', 'a', 'b', 'c'], [0, 2, 5]).slice(1, 1), 'LAST_WIN'), [[[1, 'c'], [2, 'b']]]);
  // NaN equals itself.
  assert.throws(() => fromArrays(lists(D.Float64, [NaN, NaN], [0, 2]), lists(Utf8, ['a', 'b'], [0, 2])), DUPLICATE);
});

test('rows that are NULL are not looked at', () => {
  const keys = lists(Int32, [1, 1, 2, 3], [0, 2, 4], [0, 1]), values = lists(Utf8, ['a', 'b', 'x', 'y'], [0, 2, 4]);
  assert.deepEqual(fromArrays(keys, values), [null, [[2, 'x'], [3, 'y']]]);
  assert.deepEqual(fromArrays(lists(Int32, [1, 2], [0, 1, 2]), lists(Utf8, ['a'], [0, 0, 1], [0, 1])), [null, [[2, 'a']]]);
  assert.throws(() => fromArrays(lists(Int32, [1, 2], [0, 2]), lists(Utf8, ['a'], [0, 1])), /map_deduplicate_keys: keys and values lists in the same row must have equal lengths/);
  assert.throws(() => fromArrays(lists(Int32, [1, null], [0, 2]), lists(Utf8, ['a', 'b'], [0, 2])), /Found unmasked nulls for non-nullable StructArray field "key"/);
});

test('types and nullability', async () => {
  const s = sparkSession(), of = (keys: boolean, values: boolean): Field => { const fields = [new Field('k', D.List(Int32), keys), new Field('v', D.List(Utf8), values)]; return fn('map_from_arrays').returnField!({ fields, types: fields.map((f) => f.type), scalars: [null, null] }); };
  assert.deepEqual([of(false, false), of(true, false), of(false, true)].map((f) => f.nullable), [false, true, true]);
  assert.deepEqual(of(false, false).type, D.Map(Int32, Utf8));
  const entries = (list: boolean, element: boolean): Field => { const f = new Field('e', D.List(new Field('item', D.Struct([new Field('key', Int32, false), new Field('value', Utf8)]), element)), list); return fn('map_from_entries').returnField!({ fields: [f], types: [f.type], scalars: [null] }); };
  assert.deepEqual([entries(false, false), entries(false, true), entries(true, false)].map((f) => [f.nullable, f.type]), [[false, D.Map(Int32, Utf8)], [true, D.Map(Int32, Utf8)], [true, D.Map(Int32, Utf8)]]);
  assert.deepEqual(await s.rows(`SELECT cardinality(map_from_arrays(arrow_cast([1, 2], 'LargeList(Int64)'), arrow_cast(['a', 'b'], 'FixedSizeList(2, Utf8)'))), map_from_arrays(NULL, [1]) IS NULL`), [[2, true]]);
  await assert.rejects(s.rows('SELECT map_from_arrays(1, [1])'), /get_element_type expects List\/LargeList\/FixedSizeList\/Null as argument, got Int64/);
  await assert.rejects(s.rows('SELECT map_from_entries([1])'), /map_from_entries: expected array<struct<key, value>>, got Int64/);
  nullable('str_to_map(Utf8)', false, true);
});

test('map_from_entries', async () => {
  // A NULL among the entries makes the map NULL.
  assert.deepEqual(await sparkSession().rows(`SELECT array_to_string(map_keys(m), ','), array_to_string(map_values(m), ',', '*') FROM (SELECT i, map_from_entries(e) AS m FROM (VALUES
    (0, [struct('a', 1), struct('b', NULL)]), (1, NULL), (2, [struct('a', 1), NULL]), (3, [struct('c', 3)])) AS v(i, e)) WHERE m IS NOT NULL ORDER BY i`), [['a,b', '1,*'], ['c', '3']]);
  await assert.rejects(sparkSession().rows(`SELECT map_from_entries([struct('a', 1), struct('a', 2)])`), DUPLICATE);
});

/** The keys and values of `str_to_map`, in the session's order. */
async function split(args: string, s: TestSession = sparkSession()): Promise<unknown> {
  const [m] = (await s.batches(`SELECT str_to_map(${args})`)).map((b) => b.columns[0]!.plain());
  if (m!.isNull(0)) return null;
  const [k, v] = m!.children[0]!.plain().children, out: [Cell, Cell][] = [];
  for (let i = m!.offsets![0]!; i < m!.offsets![1]!; i++) out.push([k!.get(i) as Cell, v!.get(i) as Cell]);
  return out;
}
test('str_to_map', async () => {
  for (const [args, want] of [
    [`'a:1,b:2'`, [['a', '1'], ['b', '2']]], [`''`, [['', null]]], [`'a'`, [['a', null]]], [`'a:'`, [['a', '']]], [`'a:1:2'`, [['a', '1:2']]], [`',a:1,,b:2,'`, [['a', '1'], ['b', '2']]], [`',,'`, []],
    [`'a=1;b=2', ';'`, [['a=1', null], ['b=2', null]]], [`'a=1;b=2', ';', '='`, [['a', '1'], ['b', '2']]], [`'a->1||b->2', '||', '->'`, [['a', '1'], ['b', '2']]], [`'a.1', '.', '*'`, [['a', null], ['1', null]]],
    [`'é:天,\u{1F680}:x'`, [['é', '天'], ['\u{1F680}', 'x']]], [`'a\u{1F680}', ''`, [['a', null], ['\u{1F680}', null]]], [`'ab', ',', ''`, [['', 'ab']]],
    ['NULL', null], [`'a', NULL`, null], [`'a', ',', NULL`, null],
  ] as const) assert.deepEqual(await split(args), want, args);
  await assert.rejects(split(`'a:1,a:2'`), /Duplicate map key 'a' was found/);
  const last = new TestSession({ 'spark.map_key_dedup_policy': 'LAST_WIN' });
  last.state.useSparkFunctions();
  assert.deepEqual(await split(`'a:1,b:2,a:3'`, last), [['a', '3'], ['b', '2']]);
  assert.deepEqual(await sparkSession().rows(`SELECT cardinality(str_to_map(s, d)) FROM (VALUES ('a:1,b:1', ','), ('a:1;b:1;c', ';'), ('a:1', NULL)) AS t(s, d)`), [[2], [3], [null]]);
});
