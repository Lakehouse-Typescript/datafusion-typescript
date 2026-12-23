import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType as D, Field, isList, typeEquals, typeToString, type DataType } from '../../src/arrow/datatype.ts';
import { parseDataType } from '../../src/arrow/type-parser.ts';
import { castVector } from '../../src/arrow/cast.ts';
import { Scalar, Vector, toVector, type Datum, type Raw } from '../../src/arrow/vector.ts';
import { arrayFunctions } from '../../src/functions/array.ts';
import { verifyArguments } from '../../src/functions/signature.ts';
import type { SimplifyInfo } from '../../src/functions/types.ts';
import { ColumnExpr, LiteralExpr, ScalarFnExpr, type Expr } from '../../src/logical/expr.ts';
import { IntervalValue } from '../../src/util/time.ts';
import { oracle, python, session } from '../support/oracle.ts';

// ---- a small language for calls: k(type, value) is a constant, col(type, rows) a column; lists are JS arrays, structs objects ----
type Js = unknown;
function raw(t: DataType, v: Js): Raw {
  if (v === null || v === undefined) return null;
  if (isList(t)) return Vector.from(t.item.type, (v as Js[]).map((x) => raw(t.item.type, x)));
  if (t.kind === 'Struct') return t.fields.map((f) => raw(f.type, (v as Record<string, Js>)[f.name]));
  return v as Raw;
}
function js(t: DataType, v: Raw): Js {
  if (v === null) return null;
  if (isList(t)) return Array.from(v as Vector, (x) => js(t.item.type, x));
  if (t.kind === 'Struct') return Object.fromEntries(t.fields.map((f, i) => [f.name, js(f.type, (v as readonly Raw[])[i]!)]));
  return v;
}
const k = (t: string, v: Js): Scalar => { const p = parseDataType(t); return new Scalar(p, raw(p, v)); };
const col = (t: string, rows: Js[]): Vector => { const p = parseDataType(t); return Vector.from(p, rows.map((r) => raw(p, r))); };
const ints = (...rows: Js[]): Vector => col('List(Int64)', rows);
const int = (...v: Js[]): Vector => col('Int64', v);
const NULL = Scalar.null();

function call(name: string, args: Datum[]): { type: string; out: Js[]; field: Field; constant: boolean } {
  const f = arrayFunctions.find((x) => x.name === name || x.aliases?.includes(name));
  assert.ok(f, `no function ${name}`);
  const n = args.find((a) => a instanceof Vector)?.length ?? 1, fields = verifyArguments(f, args.map((a) => new Field('x', a.type)));
  const cast = args.map((a, i) => { const t = fields[i]!.type; return typeEquals(a.type, t) ? a : a instanceof Scalar ? Scalar.fromVector(castVector(a.toVector(1), t), 0) : castVector(a, t); });
  const ra = { fields, types: fields.map((x) => x.type), scalars: cast.map((a) => (a instanceof Scalar ? a : null)) };
  const field = f.returnField?.(ra) ?? new Field(name, f.returnType(ra), true), res = f.invoke(cast, { n, returnField: field, returnType: field.type, argFields: fields, session });
  const v = toVector(res, n);
  assert.equal(typeToString(v.type), typeToString(field.type));
  assert.equal(v.length, n);
  return { type: typeToString(v.type), out: Array.from(v, (x) => js(v.type, x)), field, constant: res instanceof Scalar };
}
const run = (name: string, ...args: Datum[]): Js[] => call(name, args).out;
const typeOf = (name: string, ...args: Datum[]): string => call(name, args).type;
const fails = (text: string | RegExp, name: string, ...args: Datum[]): void => assert.throws(() => call(name, args), (e: Error) => (typeof text === 'string' ? e.message.includes(text) : text.test(e.message)) || assert.fail(`${name}: ${e.message}`));
const is = (got: Js, want: Js): void => assert.deepStrictEqual(got, want);

test('every function has a description, and names do not clash', () => {
  const names = arrayFunctions.flatMap((f) => [f.name, ...(f.aliases ?? [])]);
  is(new Set(names).size, names.length);
  for (const f of arrayFunctions) assert.ok(f.doc && f.doc.description.length > 10 && f.doc.syntax.includes('('), f.name);
  is(arrayFunctions.length, 52);
  for (const a of ['list_push_back', 'list_cat', 'array_contains', 'arrays_overlap', 'array_indexof', 'array_join', 'string_to_list', 'array_extract', 'dot_product', 'list_max', 'make_list']) assert.ok(names.includes(a), a);
});

test('constants give a constant, columns a column', () => {
  is(call('array_append', [k('List(Int64)', [1]), k('Int64', 2)]), { ...call('array_append', [k('List(Int64)', [1]), k('Int64', 2)]), constant: true, out: [[1, 2]] });
  is(call('array_append', [k('List(Int64)', [1]), int(2, 3)]).constant, false);
});

test('make_array', () => {
  is(run('make_array'), [[]]);
  is(typeOf('make_array'), 'List(Null)');
  is(run('make_array', int(1, 2), k('Int64', 7), int(null, 4)), [[1, 7, null], [2, 7, 4]]);
  is(run('make_array', k('Int64', 1), k('Float64', 2.5), NULL), [[1, 2.5, null]]);
  is(typeOf('make_array', k('Struct("a": Int64)', { a: 1 }), k('Struct("a": Float64)', { a: 2 })), 'List(Struct("a": Float64))');
  fails('Failed to unify argument types of make_array: [Int64, Boolean]', 'make_array', k('Int64', 1), k('Boolean', true));
});

test('array_append and array_prepend', () => {
  is(run('array_append', ints([1, 2], [], null, [null]), int(3, null, 5, 6)), [[1, 2, 3], [null], [5], [null, 6]]);
  is(run('array_prepend', int(3, null, 5, 6), ints([1, 2], [], null, [null])), [[3, 1, 2], [null], [5], [6, null]]);
  is(run('list_append', NULL, k('Int64', 1)), [[1]]);
  is(run('array_append', k('List(List(Int64))', [[1]]), k('List(Int64)', null)), [[[1], null]]);
  is(typeOf('array_append', k('List(Int64)', [1]), k('Float64', 2.5)), 'List(Float64)');
  is(typeOf('array_append', k('LargeList(Int64)', [1]), k('Int64', 2)), 'LargeList(Int64)');
  is(typeOf('array_append', col('List(non-null Int64)', [[1]]), int(1)), 'List(Int64)');
  fails('array_append does not support type Int64', 'array_append', k('Int64', 1), k('Int64', 2));
});

test('array_concat', () => {
  is(run('array_concat', ints([1], null, null, []), ints([2, 3], [4], null, null)), [[1, 2, 3], [4], null, []]);
  is(run('array_concat', k('List(Int64)', [1]), k('List(List(Int64))', [[2]]), k('List(List(List(Int64)))', [[[3]]])), [[[[1]], [[2]], [[3]]]]);
  is(typeOf('array_concat', k('List(Int64)', [1]), k('LargeList(Int32)', [2])), 'LargeList(Int64)');
  is(run('array_concat', NULL, NULL), [null]);
  fails('array_concat expects at least one argument', 'array_concat');
  fails('array_concat does not support type Int64', 'array_concat', k('Int64', 1));
  fails('Failed to unify argument types of array_concat: [List(Int64), List(Struct("a": Int64))]', 'array_concat', k('List(Int64)', [1]), k('List(Struct("a": Int64))', []));
});

test('arrays_zip', () => {
  is(run('arrays_zip', ints([1, 2], null, null), col('List(Utf8)', [['a', 'b', 'c'], ['z'], null])), [[{ 1: 1, 2: 'a' }, { 1: 2, 2: 'b' }, { 1: null, 2: 'c' }], [{ 1: null, 2: 'z' }], null]);
  is(typeOf('arrays_zip', k('List(Int64)', [1]), NULL), 'List(Struct("1": Int64, "2": Null))');
  fails('arrays_zip expects array arguments, got Int64', 'arrays_zip', k('Int64', 1));
});

test('array_repeat and array_resize', () => {
  is(run('array_repeat', col('Utf8', ['a', null, 'b', 'c', 'd']), int(2, 1, 0, -1, null)), [['a', 'a'], [null], [], [], null]);
  is(run('array_repeat', k('List(Int64)', [1, 2]), k('Int64', 2)), [[[1, 2], [1, 2]]]);
  is(typeOf('array_repeat', k('LargeList(Int64)', [1]), k('Int64', 2)), 'LargeList(LargeList(Int64))');
  fails('array_repeat: offset 3000000000 exceeds the maximum value for offset type', 'array_repeat', k('Int64', 1), k('Int64', 3e9));
  fails('array_repeat: requested length exceeds maximum array size', 'array_repeat', k('Int64', 1), k('Int64', 9223372036854775807n));
  is(run('array_resize', ints([1, 2, 3], [1], [], null, [1]), int(2, 3, 1, 2, null), k('Int64', 9)), [[1, 2], [1, 9, 9], [9], null, null]);
  is(run('array_resize', ints([1]), int(3)), [[1, null, null]]);
  fails('array_resize: size must not be negative, got -1', 'array_resize', ints([1]), int(-1));
  fails('array_resize: resulting array of 1000000000000000000 elements exceeds the maximum array size', 'array_resize', ints([1]), k('Int64', 1000000000000000000n));
});

test('sizes', () => {
  const nested = col('List(List(Int64))', [[[1, 2], [3]], [], null, [null, [1]], [[1], null]]);
  is(run('array_length', nested), [2, 0, null, 2, 2]);
  is(run('array_length', nested, k('Int64', 2)), [2, null, null, 0, 1]);
  is(run('array_length', nested, k('Int64', 0)), [null, null, null, null, null]);
  is(run('array_dims', nested), [[2, 2], null, null, [2, 0], [2, 1]]);
  is(run('array_ndims', nested), [2, 2, null, 2, 2]);
  is(run('cardinality', nested), [3, 0, null, 1, 1]);
  is(run('empty', nested), [false, true, null, false, false]);
  is(typeOf('array_length', nested), 'UInt64');
  is(run('cardinality', NULL), [null]);
  fails("array_length does not support type 'Null'", 'array_length', NULL);
  fails('array_dims does not support type Null', 'array_dims', NULL);
  fails('array_empty does not support type Null', 'empty', NULL);
});

test('array_has', () => {
  is(run('array_has', ints([1, 2], [], null, [null], [3]), int(2, 1, 1, null, 1)), [true, false, null, null, false]);
  is(run('array_has', ints([1, null], [2], null), k('Int64', 1)), [true, false, null]);
  is(run('array_has', k('List(Utf8)', ['a', null]), col('Utf8', ['a', 'b', null])), [true, false, null]);
  is(run('array_has', ints([1]), k('Int64', null)), [null]);
  is(run('array_has', NULL, k('Int64', 1)), [null]);
  is(run('array_has', col('List(Float64)', [[NaN], [-0], [1]]), col('Float64', [NaN, 0, 1])), [true, false, true]);
  is(run('array_has', col('List(List(Int64))', [[[1, null], [2]]]), k('List(Int64)', [1, null])), [true]);
  is(run('array_has', k('FixedSizeList(2 x Int64)', [1, 2]), int(1, 3)), [true, false]);
});

test('array_has_all and array_has_any', () => {
  const a = ints([1, 2, null], [1], [], null, [1]), b = ints([2, null], [], [], [1], [2, 1]);
  is(run('array_has_all', a, b), [true, true, true, null, false]);
  is(run('array_has_any', a, b), [true, false, false, null, true]);
  is(run('array_has_any', ints(null, [1]), k('List(Int64)', [])), [false, false]);
  is(run('array_has_any', ints([1]), k('List(Int64)', null)), [null]);
  is(run('array_has_all', col('List(Float64)', [[0]]), col('List(Float64)', [[-0]])), [false]);
  fails("array_has does not support type 'Null'.", 'array_has_all', NULL, k('List(Int64)', [1]));
});

test('array_position and array_positions', () => {
  is(run('array_position', ints([1, 2, 2], [1], null, [1, null], []), int(2, 2, 2, null, 1)), [2, null, null, 2, null]);
  is(run('array_position', ints([1, 2, 1], [1, 1, 1]), k('Int64', 1), int(2, 4)), [3, null]);
  is(run('array_positions', ints([1, 2, 2], [1], null, [null, null]), int(2, 2, 2, null)), [[2, 3], [], null, [1, 2]]);
  is(run('array_position', col('List(List(Float64))', [[[1], [-0]]]), k('List(Float64)', [0])), [null]);
  fails('start_from out of bounds: 0', 'array_position', ints([1]), k('Int64', 1), k('Int64', 0));
  fails('start_from out of bounds: 3', 'array_position', ints([1]), k('Int64', 1), int(3));
  fails('array_position expected Int64 for start_from, got NULL', 'array_position', ints([1]), k('Int64', 1), k('Int64', null));
  fails('Nested comparison: Struct("a": Int64) IS NOT DISTINCT FROM Struct("a": Int64) (hint: use make_comparator instead)', 'array_position', col('List(Struct("a": Int64))', [[{ a: 1 }]]), k('Struct("a": Int64)', { a: 1 }));
});

test('array_remove and array_replace', () => {
  const l = ints([1, 2, 2, null, 2], [1], [], null, [2]), two = k('Int64', 2);
  is(run('array_remove', l, two), [[1, 2, null, 2], [1], [], null, []]);
  is(run('array_remove_n', l, two, int(2, 1, 1, 1, -1)), [[1, null, 2], [1], [], null, [2]]);
  is(run('array_remove_all', l, two), [[1, null], [1], [], null, []]);
  is(run('array_remove', ints([1, null]), int(null)), [null]);
  is(run('array_replace', l, two, k('Int64', 9)), [[1, 9, 2, null, 2], [1], [], null, [9]]);
  is(run('array_replace_n', l, two, k('Int64', 9), int(2, 1, 1, 1, null)), [[1, 9, 9, null, 2], [1], [], null, null]);
  is(run('array_replace_all', l, k('Int64', null), int(5, 5, 5, 5, 5)), [[1, 2, 2, 5, 2], [1], [], null, [2]]);
  is(run('array_remove', NULL, k('Int64', 1)), [null]);
  is(call('array_remove', [l, two]).field.name, 'x');
});

test('array_element', () => {
  is(run('array_element', ints([1, 2, 3], [1, 2, 3], [1], [1], null, [1]), int(1, -1, 0, 2, 1, null)), [1, 3, null, null, null, null]);
  is(run('array_element', col('LargeList(Utf8)', [['a']]), k('Int64', 9223372036854775807n)), [null]);
  is(typeOf('array_element', NULL, k('Int64', 1)), 'Null');
  fails('array_element got invalid index: 3000000000', 'array_element', ints([1]), k('Int64', 3e9));
  const f = arrayFunctions.find((x) => x.name === 'array_element')!;
  is(f.schemaName!([new ColumnExpr(null, 'a'), new LiteralExpr(Scalar.int64(1))]), 'a[Int64(1)]');
});

test('array_slice and friends', () => {
  const l = k('List(Int64)', [1, 2, 3, 4, 5]), s = (...i: Js[]): Js => run('array_slice', l, ...i.map((x) => k('Int64', x)))[0];
  is(s(2, 4), [2, 3, 4]); is(s(-3, -1), [3, 4, 5]); is(s(-9, 2), [1, 2]); is(s(0, 0), []); is(s(4, 2), []); is(s(6, 9), []); is(s(2, null), null);
  is(s(1, 5, 2), [1, 3, 5]); is(s(5, 1, -2), [5, 3, 1]); is(s(1, 5, -1), []); is(s(3, 3, -1), [3]);
  is(run('array_slice', ints([1, 2, 3], [], null), int(2, 1, 1), int(3, 1, 1)), [[2, 3], [], null]);
  fails('array_slice got invalid stride: 0, it cannot be 0', 'array_slice', l, k('Int64', 1), k('Int64', 2), k('Int64', 0));
  fails('array_slice got invalid stride: 3000000000', 'array_slice', l, k('Int64', 1), k('Int64', 2), k('Int64', 3e9));
  fails('array_slice does not support type: Null', 'array_slice', NULL, k('Int64', 1), k('Int64', 2));
  is(run('array_pop_front', ints([1, 2], [1], [], null)), [[2], [], [], null]);
  is(run('array_pop_back', ints([1, 2], [1], [], null)), [[1], [], [], null]);
  const f = arrayFunctions.find((x) => x.name === 'array_slice')!, e = [new ColumnExpr(null, 'a'), new ColumnExpr(null, 'b'), new ColumnExpr(null, 'c')];
  is(f.schemaName!(e), 'a[b:c]');
});

test('array_any_value, array_min and array_max', () => {
  const l = ints([null, 3, 1], [], null, [null], [2, 5]);
  is(run('array_any_value', l), [3, null, null, null, 2]);
  is(run('array_min', l), [1, null, null, null, 2]);
  is(run('array_max', l), [3, null, null, null, 5]);
  const f = col('List(Float64)', [[NaN, 1], [0, -0], [-0, 0]]);
  is(run('array_max', f), [NaN, 0, 0]);
  is(run('array_min', f), [1, -0, -0]);
  is(run('array_max', col('List(Utf8)', [['b', 'é', 'a']])), ['é']);
  is(run('array_min', col('List(List(Int64))', [[[1, 2], [0, 5], null]])), [[0, 5]]);
  // A null field makes structs neither greater nor less, so that the first one stays.
  const s = col('List(Struct("a": Int64))', [[{ a: 1 }, { a: null }], [{ a: null }, { a: 1 }], [{ a: 1 }, { a: null }, { a: 2 }]]);
  is(run('array_max', s), [{ a: 1 }, { a: null }, { a: 2 }]);
  is(run('array_min', s), [{ a: 1 }, { a: null }, { a: 1 }]);
  fails('array_max does not support type Null', 'array_max', NULL);
});

test('array_sort', () => {
  const l = ints([3, null, 1, 2], [], null), o = (...a: string[]): Js[] => run('array_sort', l, ...a.map((x) => k('Utf8', x)));
  is(o(), [[null, 1, 2, 3], [], null]);
  is(o('desc'), [[null, 3, 2, 1], [], null]);
  is(o('ASC', 'NULLS LAST'), [[1, 2, 3, null], [], null]);
  is(o('DESC', 'nulls last'), [[3, 2, 1, null], [], null]);
  is(run('array_sort', l, k('Utf8', null)), [null, null, null]);
  is(run('array_sort', col('List(Float64)', [[3, NaN, 0, null, -0]])), [[null, -0, 0, 3, NaN]]);
  is(run('array_sort', col('List(Utf8)', [['b', '😀', '\uffff', 'a']])), [['a', 'b', '\uffff', '😀']]);
  is(run('array_sort', col('List(Int64)', [[3n * 2n ** 60n, 5, -5]])), [[-5, 5, 3458764513820540928n]]);
  const nested = col('List(List(Int64))', [[[1, null], [1, 2], [1], null, [null]]]);
  is(run('array_sort', nested), [[null, [null], [1], [1, null], [1, 2]]]);
  is(run('array_sort', nested, k('Utf8', 'DESC')), [[null, [null], [1, null], [1, 2], [1]]]);
  is(run('array_sort', nested, k('Utf8', 'DESC'), k('Utf8', 'NULLS LAST')), [[[1, 2], [1, null], [1], [null], null]]);
  fails('the second parameter of array_sort expects DESC or ASC', 'array_sort', l, k('Utf8', 'x'));
  fails('the third parameter of array_sort expects NULLS FIRST or NULLS LAST', 'array_sort', l, k('Utf8', 'ASC'), k('Utf8', 'x'));
});

test('array_reverse, array_compact, array_distinct and flatten', () => {
  const l = ints([1, null, 2, 1, null], [], null);
  is(run('array_reverse', l), [[null, 1, 2, null, 1], [], null]);
  is(run('array_compact', l), [[1, 2, 1], [], null]);
  is(run('array_distinct', l), [[1, null, 2], [], null]);
  is(run('array_distinct', col('List(Float64)', [[-0, 0, NaN, NaN]])), [[0, NaN]]);
  is(run('array_distinct', col('List(List(Int64))', [[[1], [1], null, []]])), [[[1], null, []]]);
  is(run('flatten', col('List(List(Int64))', [[[1, 2], null, [3]], null, []])), [[1, 2, 3], null, []]);
  is(run('flatten', col('List(List(List(Int64)))', [[[[1], [2]], [[3]]]])), [[[1], [2], [3]]]);
  is(run('flatten', col('List(FixedSizeList(2 x Int64))', [[[1, 2], null]])), [[1, 2, null, null]]);
  is(run('flatten', l), [[1, null, 2, 1, null], [], null]);
  is(typeOf('flatten', col('List(LargeList(Int64))', [[[1]]])), 'LargeList(Int64)');
});

test('array_union, array_intersect and array_except', () => {
  const a = ints([1, 2, 2, null], [1, 2], [], null, [1, 1]), b = ints([3, 2, null], [2, 1, 5], [1, 1], [1], []);
  is(run('array_union', a, b), [[1, 2, null, 3], [1, 2, 5], [1], null, [1]]);
  is(run('array_intersect', a, b), [[2, null], [2, 1], [], null, []]);
  is(run('array_except', a, b), [[1], [], [], null, [1]]);
  is(run('array_union', col('List(Float64)', [[-0]]), col('List(Float64)', [[0]])), [[0]]);
  is(typeOf('array_union', NULL, NULL), 'List(Null)');
  is(run('array_union', k('List(Int64)', [1]), NULL), [null]);
  is(run('array_union', k('List(Utf8)', ['a']), k('List(Utf8)', ['b', 'a'])), [['a', 'b']]);
});

test('array_to_string and string_to_array', () => {
  const comma = k('Utf8', ',');
  is(run('array_to_string', ints([1, null, 3], [], null), comma), ['1,3', '', null]);
  is(run('array_to_string', ints([1, null, 3], [null]), comma, k('Utf8', '*')), ['1,*,3', '*']);
  is(run('array_to_string', col('List(List(Int64))', [[[1, 2], null, [3]]]), comma, k('Utf8', '-')), ['1,2,-,3']);
  is(run('array_to_string', col('List(Float64)', [[1.5, 2, 1e20, NaN]]), comma), ['1.5,2,100000000000000000000,NaN']);
  is(run('array_to_string', col('List(Boolean)', [[true, false]]), k('Utf8', '')), ['truefalse']);
  is(run('array_to_string', ints([1]), k('Utf8', null)), [null]);
  is(run('array_to_string', col('List(Duration(s))', [[1]]), comma), ['PT1S']);
  fails('Unsupported data type in array_to_string: Struct("a": Int64)', 'array_to_string', col('List(Struct("a": Int64))', [[{ a: 1 }]]), comma);
  is(run('string_to_array', col('Utf8', ['a,b,,c', '', null]), comma), [['a', 'b', '', 'c'], [], null]);
  is(run('string_to_array', k('Utf8', 'h😀é'), k('Utf8', null)), [['h', '😀', 'é']]);
  is(run('string_to_array', k('Utf8', 'abc'), k('Utf8', '')), [['abc']]);
  is(run('string_to_array', k('Utf8', 'a,b'), comma, k('Utf8', 'a')), [[null, 'b']]);
  is(typeOf('string_to_array', k('LargeUtf8', 'a'), comma), 'List(LargeUtf8)');
});

test('range and generate_series', () => {
  const i = (name: string, ...a: Js[]): Js => run(name, ...a.map((x) => k('Int64', x)))[0], day = (m: number, d: number, ns = 0n): Scalar => new Scalar(D.Interval('MonthDayNano'), new IntervalValue(m, d, ns));
  is(i('range', 3), [0, 1, 2]); is(i('generate_series', 3), [0, 1, 2, 3]);
  is(i('range', 2, 5), [2, 3, 4]); is(i('range', 5, 2), []); is(i('range', 5, 2, -1), [5, 4, 3]); is(i('generate_series', 1, 10, 4), [1, 5, 9]); is(i('range', 1, null), null);
  is(i('generate_series', 9223372036854775806n, 9223372036854775807n), [9223372036854775806n, 9223372036854775807n]);
  is(run('range', int(0, 3, null), int(2, 3, 1)), [[0, 1], [], null]);
  fails("step can't be 0 for function range(start [, stop, step])", 'range', k('Int64', 1), k('Int64', 2), k('Int64', 0));
  fails("Range too large to materialize: failed to allocate 9223372036854775807 elements: memory allocation failed because the computed capacity exceeded the collection's maximum", 'range', k('Int64', 9223372036854775807n));
  // 2020-01-31 is day 18292.
  is(run('generate_series', k('Date32', 18292), k('Date32', 18382), day(1, 0)), [[18292, 18321, 18350, 18381]]);
  is(run('range', k('Date32', 5), k('Date32', 3), day(0, -1)), [[5, 4]]);
  is(typeOf('range', k('Utf8', '2020-01-01'), k('Utf8', '2020-01-03'), day(0, 1)), 'List(Date32)');
  fails('Cannot generate date range less than 1 day.', 'range', k('Date32', 0), k('Date32', 3), day(0, 0, 5n));
  fails('Interval argument to range must not have mixed signs', 'range', k('Date32', 0), k('Date32', 3), day(1, -1));
  is(run('range', k('Timestamp(s)', 0), k('Timestamp(ms)', 2000), day(0, 0, 1_000_000_000n)), [[0, 1e9]]);
  is(typeOf('range', k('Timestamp(s, "Europe/Paris")', 0), k('Timestamp(ms)', 2000), day(0, 1)), 'List(Timestamp(ns, "Europe/Paris"))');
  // The clocks change in Paris on 2020-03-29: the second day is 23 hours long.
  is((run('generate_series', k('Timestamp(s, "Europe/Paris")', 1585393200), k('Timestamp(s, "Europe/Paris")', 1585562400), day(0, 1))[0] as (number | bigint)[]).map((x) => Number(BigInt(x) / 1_000_000_000n)), [1585393200, 1585476000, 1585562400]);
  fails('Interval argument to generate_series must not be 0', 'generate_series', k('Timestamp(ns)', 0), k('Timestamp(ns)', 1), day(0, 0));
  is(call('range', [NULL]).type, 'List(Int64)');
  is(run('range', NULL), [null]);
});

test('sums, averages and products', () => {
  const l = ints([1, 2, null], [], null, [null], [4]);
  is(run('array_sum', l), [3, null, null, null, 4]);
  is(run('array_avg', l), [1.5, null, null, null, 4]);
  is(run('array_product', l), [2, null, null, null, 4]);
  is(run('array_sum', col('List(Utf8)', [['1', '2.5']])), [3.5]);
  is(typeOf('array_sum', NULL), 'Float64');
  fails('array_sum does not support type Int64', 'array_sum', k('Int64', 1));
});

test('vector arithmetic', () => {
  is(run('array_add', ints([1, 2], null, [null], []), ints([3, 4], [1], [1], [])), [[4, 6], null, [null], []]);
  is(run('array_subtract', ints([1, 2]), k('List(Int64)', [3, 5])), [[-2, -3]]);
  is(typeOf('array_add', k('List(Int64)', [1]), k('LargeList(Int64)', [1])), 'LargeList(Float64)');
  is(run('array_scale', ints([1, null], null, [2]), col('Float64', [2, 2, null])), [[2, null], null, null]);
  is(run('array_normalize', col('List(Float64)', [[3, 4], [0, 0], [], null, [1, null], [1e200, 1e200]])), [[0.6, 0.8], null, [], null, null, [0.7071067811865475, 0.7071067811865475]]);
  fails('array_add requires both list inputs to have the same length per row, got 1 and 2 at row 1', 'array_add', ints([1], [1]), ints([1], [1, 2]));
  fails('array_scale second argument must be numeric, got Utf8', 'array_scale', ints([1]), k('Utf8', 'x'));
});

test('distances', () => {
  const a = ints([1, 2], [1, null], null, []), b = ints([3, 4], [1, 2], [1], []);
  is(run('array_distance', a, b), [2.8284271247461903, null, null, -0]);
  is(run('inner_product', a, b), [11, null, null, 0]);
  is(run('cosine_distance', a, b), [0.01613008990009257, null, null, null]);
  const f = (...x: number[]): Scalar => k('List(Float64)', x);
  is(run('cosine_distance', f(1e200, 1e200), f(1e200, -1e200)), [1]);
  is(run('cosine_distance', f(1e-200, 2e-200), f(1e-200, 3e-200)), [0.010050506338833531]);
  is(run('array_distance', f(1e200, 0), f(0, 0)), [1e200]);
  fails('Both arrays must have the same length', 'array_distance', ints([1]), ints([1, 2]));
  fails('inner_product requires both list inputs to have the same length, got 1 and 2', 'inner_product', ints([1]), ints([1, 2]));
  fails('array_distance only supports one-dimensional arrays, got List(List(Int64))', 'array_distance', k('List(List(Int64))', [[1]]), k('List(List(Int64))', [[1]]));
});

test('array_has becomes an IN list when no null can get in the way', () => {
  const f = (name: string) => arrayFunctions.find((x) => x.name === name)!, x = new ColumnExpr(null, 'x'), y = new ColumnExpr(null, 'y');
  const info: SimplifyInfo = { session, typeOf: () => D.Int64, nullable: (e: Expr) => e.kind === 'column' };
  const simplify = (list: Expr, needle: Expr): string | null => f('array_has').simplify!([list, needle], info)?.outName ?? null, lit = (v: Js): LiteralExpr => new LiteralExpr(k('List(Int64)', v)), one = new LiteralExpr(Scalar.int64(1));
  is(simplify(lit([1, 2]), x), 'x IN Int64(1), Int64(2)');
  is(simplify(lit([1, null]), x), null);
  is(simplify(lit(null), x), 'Boolean(NULL)');
  is(simplify(y, x), null);
  is(simplify(new ScalarFnExpr(f('make_array'), [one, x]), x), 'x IN Int64(1), x');
  is(simplify(new ScalarFnExpr(f('make_array'), [one, y]), x), null);
});

test('columns that are slices, or stored as positions into others, behave the same', () => {
  // Rows [1, 2] | null, with hidden elements | [] | [3, null]; the elements around them must never show up.
  const valid = Uint8Array.of(1, 1, 0, 1, 1, 1), hidden = Vector.list(D.List(D.Int64), Int32Array.of(0, 2, 4, 6, 6, 8, 9), Vector.from(D.Int64, [7, 7, 1, 2, 7, 7, 3, null, 7]), valid).slice(1, 4);
  const encoded = Vector.encoded(hidden.type, Int32Array.of(2, 1, 0, 3), hidden.take(Int32Array.of(2, 1, 0, 3))), plain = ints([1, 2], null, [], [3, null]);
  const kids = hidden.children[0]!, rev = Int32Array.from(kids, (_, i) => kids.length - 1 - i), inner = Vector.list(hidden.type, hidden.offsets!, Vector.encoded(kids.type, rev, kids.take(rev)), hidden.validity);
  const seven = k('Int64', 7), three = k('Int64', 3), unary = ['array_reverse', 'array_sort', 'array_distinct', 'array_compact', 'array_length', 'cardinality', 'empty', 'array_max', 'array_min', 'array_any_value', 'array_pop_back', 'array_pop_front', 'array_sum', 'array_normalize', 'array_dims'];
  for (const v of [hidden, encoded, inner]) {
    is(Array.from(v, (x) => js(v.type, x)), [[1, 2], null, [], [3, null]]);
    for (const f of unary) is(run(f, v), run(f, plain));
    for (const f of ['array_has', 'array_position', 'array_positions', 'array_remove', 'array_append', 'array_remove_all']) for (const e of [seven, three, int(1, 7, 7, null)]) is(run(f, v, e), run(f, plain, e));
    for (const f of ['array_union', 'array_intersect', 'array_except', 'array_has_all', 'array_has_any', 'array_concat', 'arrays_zip', 'array_add', 'array_distance']) { is(run(f, v, v), run(f, plain, plain)); is(run(f, v, plain), run(f, plain, plain)); }
    is(run('array_slice', v, k('Int64', 2), k('Int64', 9)), [[2], null, [], [null]]);
    is(run('array_replace_all', v, three, seven), [[1, 2], null, [], [7, null]]);
    is(run('array_to_string', v, k('Utf8', ',')), ['1,2', null, '', '3']);
    is(run('make_array', v), [[[1, 2]], [null], [[]], [[3, null]]]);
    is(run('array_resize', v, k('Int64', 3)), [[1, 2, null], null, [null, null, null], [3, null, null]]);
  }
});

test('random lists give what DataFusion gives', { skip: python === '' && 'set DATAFUSION_PYTHON to compare' }, () => {
  let seed = 11;
  const below = (n: number): number => { seed = (Math.imul(seed, 1103515245) + 12345) >>> 0; return (seed >>> 8) % n; }, pick = <T,>(a: readonly T[]): T => a[below(a.length)]!;
  const elements: Record<string, Js[]> = { Int64: [1, 2, 3, null], Utf8: ['a', 'b', 'é', '', null], Boolean: [true, false, null] };
  const list = (t: string): Js => (below(6) === 0 ? null : Array.from({ length: below(6) }, () => pick(elements[t]!)));
  const sql = (t: string, v: Js): string => (v === null ? `arrow_cast(NULL, '${t}')` : Array.isArray(v) ? `arrow_cast(make_array(${v.map((x) => sql(t.slice(5, -1), x)).join(', ')}), '${t}')` : typeof v === 'string' ? `'${v}'` : String(v));
  const queries: string[] = [], ours: string[] = [], names: string[] = [];
  for (const e of Object.keys(elements)) {
    const L = `List(${e})`, shapes: [string[], string[], () => Js[]][] = [
      [['array_sort', 'array_distinct', 'array_reverse', 'array_max', 'array_min', 'array_compact'], [L], () => [list(e)]],
      [['array_append', 'array_has', 'array_position', 'array_positions', 'array_remove', 'array_remove_all'], [L, e], () => [list(e), pick(elements[e]!)]],
      [['array_union', 'array_intersect', 'array_except', 'array_has_all', 'array_has_any', 'array_concat'], [L, L], () => [list(e), list(e)]],
      [['array_slice'], [L, 'Int64', 'Int64'], () => [list(e), pick([-3, -1, 0, 1, 2, 9, null]), pick([-2, -1, 0, 1, 3, 9])]],
      [['array_replace'], [L, e, e], () => [list(e), pick(elements[e]!), pick(elements[e]!)]],
      [['array_to_string'], [L, 'Utf8', 'Utf8'], () => [list(e), ',', pick(['N', null])]],
    ];
    for (const [fns, types, row] of shapes) for (const f of fns) {
      const rows = Array.from({ length: 20 }, row), v = call(f, types.map((t, i) => col(t, rows.map((r) => r[i]))));
      names.push(`${f}(${types.join(', ')})`);
      ours.push(JSON.stringify([v.type, ...castVector(col(v.type, v.out), D.Utf8)]));
      queries.push(`select arrow_typeof(y), arrow_cast(y, 'Utf8') from (select ${f}(${types.map((_, i) => `c${i}`).join(', ')}) y, k from (values ${rows.map((r, i) => `(${i}, ${r.map((x, j) => sql(types[j]!, x)).join(', ')})`).join(', ')}) t(k, ${types.map((_, i) => `c${i}`).join(', ')})) order by k`);
    }
  }
  oracle(queries).forEach((r, i) => is([names[i], 'cols' in r ? JSON.stringify([r.cols[0]![0], ...r.cols[1]!]) : r.error], [names[i], ours[i]]));
});
