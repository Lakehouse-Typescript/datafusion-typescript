import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType as D, Field, isList, typeToString, type DataType } from '../../src/arrow/datatype.ts';
import { parseDataType } from '../../src/arrow/type-parser.ts';
import { castVector } from '../../src/arrow/cast.ts';
import { Scalar, Vector, toVector, type Datum, type Raw } from '../../src/arrow/vector.ts';
import { higherOrderFunctions } from '../../src/functions/higher-order.ts';
import type { LambdaArg } from '../../src/functions/types.ts';
import { session } from '../support/oracle.ts';

type Js = unknown;
const raw = (t: DataType, v: Js): Raw => (v !== null && isList(t) ? Vector.from(t.item.type, (v as Js[]).map((x) => raw(t.item.type, x))) : (v as Raw));
const js = (t: DataType, v: Raw): Js => (v !== null && isList(t) ? Array.from(v as Vector, (x) => js(t.item.type, x)) : v);
const L = parseDataType('List(Int64)');
const ints = (...rows: Js[]): Vector => Vector.from(L, rows.map((r) => raw(L, r)));
const is = (got: Js, want: Js): void => assert.deepStrictEqual(got, want);
const find = (name: string) => higherOrderFunctions.find((x) => x.name === name || x.aliases?.includes(name))!;

type Body = Scalar | ((x: number | null, row: number) => Raw);
/** Calls a function with a lambda written in JS, and notes which elements it saw. */
function call(name: string, list: Datum, returns: DataType, body: Body, nullable = true, n = list instanceof Vector ? list.length : 1): { type: string; out: Js[]; field: Field; seen: Js[] } {
  const f = find(name), t = f.coerceValueTypes([list.type])[0]!, arg = list instanceof Scalar ? Scalar.fromVector(castVector(list.toVector(1), t), 0) : castVector(list, t), seen: Js[] = [];
  is(f.lambdaParameters([new Field('l', t)], 0, [null]).map((p) => p.map((x) => typeToString(x.type))), [[typeToString((t as { item: Field }).item.type)]]);
  const field = f.returnField([{ field: new Field('l', t) }, { lambda: new Field('', returns, nullable) }], [null, null]);
  const lambda: LambdaArg = {
    lambda: true, paramCount: 1,
    evaluate(params, m, rows) {
      is([params.length, params[0]!.length, rows.length], [1, m, m]);
      seen.push(...params[0]!);
      return body instanceof Scalar ? body : Vector.from(returns, Array.from(params[0]!, (x, i) => body(x as number | null, rows[i]!)));
    },
  };
  const v = toVector(f.invoke([arg, lambda], { n, returnField: field, returnType: field.type, argFields: [], session }), n);
  is(typeToString(v.type), typeToString(field.type));
  is(v.length, n);
  return { type: typeToString(v.type), out: Array.from(v, (x) => js(v.type, x)), field, seen };
}
const over = (k: number) => (x: number | null): Raw => (x === null ? null : x > k);
const list = ints([1, 2, 3], [], null, [null, 1], [3, null, 3]);

test('names and descriptions', () => {
  is(higherOrderFunctions.flatMap((f) => [f.name, ...f.aliases!]), ['array_transform', 'list_transform', 'array_filter', 'list_filter', 'array_first', 'list_first', 'array_any_match', 'any_match', 'list_any_match']);
  for (const f of higherOrderFunctions) { assert.ok(f.doc!.description.length > 10); is(f.args, ['value', 'lambda']); }
});

test('array_transform', () => {
  const r = call('array_transform', list, D.Int64, (x) => (x === null ? null : x * 2));
  is(r.out, [[2, 4, 6], [], null, [null, 2], [6, null, 6]]);
  is(r.field.toString(), new Field('', L, true).toString());
  is(call('array_transform', list, D.Boolean, (x) => x === null, false).type, 'List(non-null Boolean)');
  is(call('array_transform', list, D.Int64, (x, row) => (x ?? 0) + 10 * row).out, [[1, 2, 3], [], null, [30, 31], [43, 40, 43]]);
  is(call('array_transform', list, D.Int64, new Scalar(D.Int64, 7)).out, [[7, 7, 7], [], null, [7, 7], [7, 7, 7]]);
  is(call('array_transform', ints([], null), D.Int64, () => assert.fail('must not run')).out, [[], null]);
});

test('array_filter', () => {
  is(call('array_filter', list, D.Boolean, over(1)).out, [[2, 3], [], null, [], [3, 3]]);
  is(call('array_filter', list, D.Boolean, new Scalar(D.Boolean, true)).out, [[1, 2, 3], [], null, [null, 1], [3, null, 3]]);
  is(call('array_filter', list, D.Boolean, new Scalar(D.Boolean, false)).out, [[], [], null, [], []]);
  is(call('array_filter', list, D.Boolean, (x) => x === null).out, [[], [], null, [null], [null]]);
});

test('array_first and array_any_match', () => {
  is(call('array_first', list, D.Boolean, over(1)).out, [2, null, null, null, 3]);
  is(call('array_first', list, D.Boolean, over(1)).type, 'Int64');
  is(call('array_any_match', list, D.Boolean, over(1)).out, [true, false, null, null, true]);
  is(call('any_match', list, D.Boolean, over(9)).out, [false, false, null, null, null]);
  is(call('array_any_match', list, D.Boolean, new Scalar(D.Boolean, null)).out, [null, false, null, null, null]);
});

test('the lambda sees the elements of valid rows only, however the list is stored', () => {
  const hidden = Vector.list(L, Int32Array.of(0, 2, 4, 6, 7), Vector.from(D.Int64, [9, 9, 1, 2, 9, 9, 3]), Uint8Array.of(1, 1, 0, 1)).slice(1, 3);
  const r = call('array_transform', hidden, D.Int64, (x) => x! + 1);
  is([r.out, r.seen], [[[2, 3], null, [4]], [1, 2, 3]]);
  is(call('array_filter', hidden, D.Boolean, over(1)).out, [[2], null, [3]]);
  is(call('array_first', hidden, D.Boolean, over(1)).out, [2, null, 3]);
  is(call('array_transform', new Scalar(L, raw(L, [1, 2])), D.Int64, (x, row) => x! * 10 + row, true, 3).out, [[10, 20], [11, 21], [12, 22]]);
});

test('list types', () => {
  const large = parseDataType('LargeList(Int64)'), fixed = parseDataType('FixedSizeList(2 x Int64)');
  is(call('array_transform', Vector.from(large, [raw(large, [1])]), D.Boolean, over(0)).type, 'LargeList(Boolean)');
  is(call('array_filter', Vector.from(fixed, [raw(fixed, [1, 2]), null]), D.Boolean, over(1)).out, [[2], null]);
  is(call('array_filter', Scalar.null(), D.Boolean, over(1)).out, [null]);
  assert.throws(() => find('array_filter').coerceValueTypes([D.Int64]), /array_filter expected a list as first argument, got Int64/);
  assert.throws(() => find('array_filter').coerceValueTypes([]), /array_filter function requires 1 value arguments, got 0/);
});

test('a predicate must give a boolean, even when there is nothing to test', () => {
  assert.throws(() => call('array_filter', list, D.Int64, (x) => x), /array_filter lambda must return boolean, got Int64/);
  assert.throws(() => call('array_first', ints([]), D.Int64, new Scalar(D.Int64, 1)), /array_first lambda must return boolean, got Int64/);
  assert.throws(() => call('array_any_match', list, D.Null, Scalar.null()), /array_any_match lambda must return boolean, got Null/);
  is(call('array_filter', ints(null), D.Int64, new Scalar(D.Int64, 1)).out, [null]);
});
