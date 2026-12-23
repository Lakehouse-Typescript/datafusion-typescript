import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType as D, Field, isList, typeEquals, typeToString, type DataType, type MapType } from '../../src/arrow/datatype.ts';
import { parseDataType } from '../../src/arrow/type-parser.ts';
import { castVector } from '../../src/arrow/cast.ts';
import { Scalar, Vector, toVector, type Datum, type Raw } from '../../src/arrow/vector.ts';
import { mapFunctions } from '../../src/functions/map.ts';
import { verifyArguments } from '../../src/functions/signature.ts';
import { session } from '../support/oracle.ts';

// Lists are JS arrays, maps arrays of [key, value].
type Js = unknown;
const entry = (t: MapType): readonly DataType[] => (t.entries.type.kind === 'Struct' ? t.entries.type.fields.map((f) => f.type) : []);
function raw(t: DataType, v: Js): Raw {
  if (v === null) return null;
  if (isList(t)) return Vector.from(t.item.type, (v as Js[]).map((x) => raw(t.item.type, x)));
  if (t.kind === 'Map') return Vector.from(t.entries.type, (v as Js[][]).map((e) => e.map((x, i) => raw(entry(t)[i]!, x))));
  return v as Raw;
}
function js(t: DataType, v: Raw): Js {
  if (v === null) return null;
  if (isList(t)) return Array.from(v as Vector, (x) => js(t.item.type, x));
  if (t.kind === 'Map') return Array.from(v as Vector, (e) => (e as readonly Raw[]).map((x, i) => js(entry(t)[i]!, x)));
  return t.kind === 'Struct' ? Object.fromEntries(t.fields.map((f, i) => [f.name, js(f.type, (v as readonly Raw[])[i]!)])) : v;
}
const type = (t: string | DataType): DataType => (typeof t === 'string' ? parseDataType(t) : t);
const k = (t: string | DataType, v: Js): Scalar => new Scalar(type(t), raw(type(t), v));
const col = (t: string | DataType, rows: Js[]): Vector => Vector.from(type(t), rows.map((r) => raw(type(t), r)));

function call(name: string, ...args: Datum[]): { type: string; out: Js[]; field: Field; constant: boolean } {
  const f = mapFunctions.find((x) => x.name === name || x.aliases?.includes(name));
  assert.ok(f, `no function ${name}`);
  const n = args.find((a) => a instanceof Vector)?.length ?? 1, fields = verifyArguments(f, args.map((a) => new Field('x', a.type)));
  const cast = args.map((a, i) => { const t = fields[i]!.type; return typeEquals(a.type, t) ? a : a instanceof Scalar ? Scalar.fromVector(castVector(a.toVector(1), t), 0) : castVector(a, t); });
  const ra = { fields, types: fields.map((x) => x.type), scalars: cast.map((a) => (a instanceof Scalar ? a : null)) };
  const field = f.returnField?.(ra) ?? new Field(name, f.returnType(ra), true), res = f.invoke(cast, { n, returnField: field, returnType: field.type, argFields: fields, session }), v = toVector(res, n);
  assert.equal(typeToString(v.type), typeToString(field.type));
  return { type: typeToString(v.type), out: Array.from(v, (x) => js(v.type, x)), field, constant: res instanceof Scalar };
}
const fails = (text: string, name: string, ...args: Datum[]): void => assert.throws(() => call(name, ...args), (e: Error) => e.message.includes(text) || assert.fail(e.message));
const is = (got: Js, want: Js): void => assert.deepStrictEqual(got, want);
const ints = 'List(Int64)', texts = 'List(Utf8)', M = D.Map(D.Int64, D.Utf8);

test('map from lists', () => {
  const r = call('map', k(ints, [1, 2]), k(texts, ['a', null]));
  is(r.out, [[[1, 'a'], [2, null]]]);
  is(r.type, 'Map("entries": non-null Struct("key": non-null Int64, "value": Utf8), unsorted)');
  is(r.constant, true);
  is(call('map', col(ints, [[1, 2], null, [], [3]]), col(texts, [['a', 'b'], ['z'], [], ['c']])).out, [[[1, 'a'], [2, 'b']], null, [], [[3, 'c']]]);
  is(call('map', col(ints, [[1, 2], [3, 4]]), k(ints, [7, 8])).out, [[[1, 7], [2, 8]], [[3, 7], [4, 8]]]);
  is(call('map', k('List(Float64)', [0, -0]), k(ints, [1, 2])).out, [[[0, 1], [-0, 2]]]);
  is(call('map', k('FixedSizeList(2 x Int64)', [1, 2]), k('LargeList(Int64)', [3, 4])).out, [[[1, 3], [2, 4]]]);
});

test('map does not change its arguments', () => {
  const v = col(ints, [[1], [2], [3]]);
  call('map', col(ints, [[1], null, [3]]), v);
  is(Array.from(v.offsets!), [0, 1, 2, 3]);
});

test('map rejects bad keys and lengths', () => {
  fails('map key cannot be null', 'map', k(ints, [1, null]), k(ints, [1, 2]));
  fails('map key must be unique, duplicate key found: 3', 'map', col(ints, [[1, 2], [3, 3]]), k(ints, [1, 2]));
  fails('map key must be unique, duplicate key found: NaN', 'map', k('List(Float64)', [NaN, NaN]), k(ints, [1, 2]));
  fails('map key must be unique, duplicate key found: [1, 2]', 'map', k('List(Binary)', [Uint8Array.of(1, 2), Uint8Array.of(1, 2)]), k(ints, [1, 2]));
  fails('map key must be unique, duplicate key found: 18262', 'map', k('List(Date32)', [18262, 18262]), k(ints, [1, 2]));
  fails('map key must be unique, duplicate key found: [1]', 'map', k('List(List(Int64))', [[1], [1]]), k(ints, [1, 2]));
  fails('map requires key and value lists to have the same length', 'map', k(ints, [1, 2]), k(ints, [1]));
  fails('map requires key and value lists to have the same length', 'map', col(ints, [[1], [2]]), col(ints, [[1], null]));
  fails('child array #1 for field value has length smaller than expected for struct array (1 < 2)', 'map', col(ints, [[1, 2]]), col(ints, [[1]]));
  fails('map function requires 2 arguments, got 1', 'map', k(ints, [1]));
  fails('Expected list, large_list or fixed_size_list, got Int64', 'map', k('Int64', 1), k(ints, [1]));
});

test('map_keys, map_values and map_entries', () => {
  const m = col(M, [[[1, 'a'], [2, null]], null, [], [[3, 'c']]]).slice(1, 3);
  is(call('map_keys', m).out, [null, [], [3]]);
  is(call('map_values', m).out, [null, [], ['c']]);
  is(call('map_entries', m).out, [null, [], [{ key: 3, value: 'c' }]]);
  is(call('map_keys', m).type, 'List(Int64)');
  is(call('map_entries', m).type, 'List(non-null Struct("key": non-null Int64, "value": Utf8))');
  is(call('map_keys', k(M, [[1, 'a']])).constant, true);
  fails('coercion from List(Int64) to the signature ArraySignature(map_array) failed', 'map_keys', k(ints, [1]));
});

test('map_extract', () => {
  const m = col(M, [[[1, 'a'], [2, null]], null, [], [[3, 'c']]]);
  is(call('map_extract', m, col('Int64', [1, 1, 1, 3])).out, [['a'], null, [], ['c']]);
  is(call('element_at', m, k('Int64', 2)).out, [[null], null, [], []]);
  is(call('map_extract', m, k('Utf8', '3')).out, [[], null, [], ['c']]);
  is(call('map_extract', m, k('Int64', null)).out, [[], null, [], []]);
  is(call('map_extract', m, k('Int64', 1)).type, 'List(Utf8)');
  is(call('map_extract', Scalar.null(), k('Int64', 1)).out, [null]);
  is(call('map_extract', k(D.Map(D.Float64, D.Int64), [[0, 1], [NaN, 2]]), col('Float64', [0, -0, NaN])).out, [[1], [], [2]]);
  is(call('map_extract', k(D.Map(parseDataType(ints), D.Int64), [[[1, 2], 1], [[3], 2]]), k(ints, [3])).out, [[2]]);
  fails('Expected a Map type, got Int64', 'map_extract', k('Int64', 1), k('Int64', 1));
});
