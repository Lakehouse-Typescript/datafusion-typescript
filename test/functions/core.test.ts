import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, Field, typeToString, type DataType, type StructType, type UnionType } from '../../src/arrow/datatype.ts';
import { formatValue } from '../../src/arrow/display.ts';
import { parseDataType } from '../../src/arrow/type-parser.ts';
import { Scalar, Vector, toVector, type Datum } from '../../src/arrow/vector.ts';
import { coreFunctions as FUNCTIONS } from '../../src/functions/core.ts';
import type { ScalarFunction, SimplifyInfo } from '../../src/functions/types.ts';
import { ColumnExpr, LiteralExpr, ScalarFnExpr, type Expr } from '../../src/logical/expr.ts';
import { oracle, python, runOurs, session, toSql, type FnCase } from '../support/oracle.ts';

type Cell = string | null;
type Outcome = { type: string; rows: Cell[] } | { error: string };
const find = (name: string): ScalarFunction => FUNCTIONS.find((f) => f.name === name || f.aliases?.includes(name))!;
const done: [FnCase, Outcome][] = [];
/** Runs a call and compares the result, or the start of the error message. `rows` holds arguments as text; those at the positions in `constants` are passed as constants. */
function expect(name: string, types: string, rows: Cell[][], constants: number[], want: Outcome): void {
  const c: FnCase = { fn: find(name), as: name, types: types === '' ? [] : types.split(/, (?![^(]*\))/).map(parseDataType), rows, constants };
  done.push([c, want]);
  const got = runOurs(c), label = `${name}(${types}) on ${JSON.stringify(rows)} with constants [${constants.join()}]`;
  if ('error' in got && 'error' in want && got.error.startsWith(want.error)) return;
  assert.deepEqual(got, want, label);
}
const cells = (types: string, row: string): Cell[] => (types === '' ? [] : row.split(' | ').map((x) => (x === 'null' ? null : x)));
/** Checks a function on columns and on constants. `table` maps the arguments, separated by ' | ', to the result. */
function check(name: string, types: string, type: string, table: Record<string, Cell>, constants: number[] = []): void {
  const rows = Object.keys(table).map((r) => cells(types, r)), want = Object.values(table);
  if (constants.length === 0) expect(name, types, rows, [], { type, rows: want });
  rows.forEach((r, i) => {
    if (constants.length > 0) expect(name, types, [r, r], constants, { type, rows: [want[i]!, want[i]!] });
    expect(name, types, [r], r.map((_, k) => k), { type, rows: [want[i]!] });
  });
}
const fails = (name: string, types: string, row: string, error: string, constants: number[] = []): void => expect(name, types, [cells(types, row)], constants, { error });

test('coalesce, nvl and nvl2', () => {
  check('coalesce', 'Int64, Int64, Int64', 'Int64', { 'null | 2 | 3': '2', '1 | 2 | 3': '1', 'null | null | 3': '3', 'null | null | null': null });
  check('coalesce', 'Int32, Utf8', 'Int32', { 'null | 5': '5', '1 | 6': '1' });
  check('coalesce', 'Utf8, Utf8View', 'Utf8View', { 'null | b': 'b', 'a | null': 'a' });
  check('coalesce', 'Int32, Float64', 'Float64', { '7 | 1.5': '7.0', 'null | 1.5': '1.5' });
  check('coalesce', 'Date32, Timestamp(s)', 'Timestamp(ns)', { '2024-01-01 | null': '2024-01-01T00:00:00', 'null | 2024-01-01T01:00:00': '2024-01-01T01:00:00' });
  check('coalesce', 'Null, Null', 'Null', { 'null | null': null });
  check('coalesce', 'Dictionary(Int32, Utf8), Utf8', 'Dictionary(Int32, Utf8)', { 'null | b': 'b', 'a | c': 'a' });
  fails('coalesce', '', '', "Error during planning: Execution error: Function 'coalesce' user-defined coercion failed with: Execution error: coalesce must have at least one argument");
  fails('coalesce', 'Boolean, Date32', 'true | 2024-01-01', "Error during planning: Execution error: Function 'coalesce' user-defined coercion failed with: Execution error: Fail to find the coerced type, errors: Execution error: Expect to get struct but got Boolean");
  check('nvl', 'Utf8, Utf8', 'Utf8', { 'null | b': 'b', 'a | b': 'a', 'null | null': null });
  check('ifnull', 'Int32, Int64', 'Int64', { 'null | 5': '5', '1 | 5': '1' });
  check('nvl', 'Date32, Date32', 'Date32', { 'null | 2024-01-01': '2024-01-01' });
  fails('nvl', 'Int64', '1', "Error during planning: Execution error: Function 'nvl' user-defined coercion failed with: Execution error: nvl function requires 2 arguments, got 1");
  check('nvl2', 'Int32, Utf8, Utf8', 'Utf8', { 'null | a | b': 'b', '1 | a | b': 'a', '1 | null | b': null });
  check('nvl2', 'Utf8, Int32, Float64', 'Float64', { 'x | 1 | 2.5': '1.0', 'null | 1 | 2.5': '2.5' });
  fails('nvl2', 'Int32, Int32', '1 | 2', "Error during planning: Execution error: Function 'nvl2' user-defined coercion failed with: Execution error: nvl2 function requires 3 arguments, got 2");
});
test('nullif', () => {
  check('nullif', 'Int64, Int64', 'Int64', { '1 | 1': null, '1 | 2': '1', 'null | 1': null, '1 | null': '1' });
  check('nullif', 'Float64, Float64', 'Float64', { 'NaN | NaN': null, '0 | -0.0': '0.0', '1.5 | 1.5': null });
  check('nullif', 'Utf8, Utf8', 'Utf8', { 'a | a': null, 'a | A': 'a' });
  check('nullif', 'Int32, Float64', 'Float64', { '1 | 1': null, '1 | 1.5': '1.0' });
  fails('nullif', 'Int32', '1', "Error during planning: Function 'nullif' expects 2 arguments but received 1");
});
test('greatest and least', () => {
  check('greatest', 'Int64, Int64, Int64', 'Int64', { '1 | 3 | 2': '3', 'null | -5 | null': '-5', 'null | null | null': null, '9007199254740993 | 9007199254740992 | 0': '9007199254740993' });
  check('greatest', 'Float64, Float64', 'Float64', { '1 | NaN': 'NaN', '-0.0 | 0': '0.0', '0 | -0.0': '0.0', '-inf | null': '-inf' });
  check('greatest', 'Utf8, Utf8', 'Utf8', { 'a | B': 'a', '😀 | �': '😀' });
  check('greatest', 'Int32, Float64', 'Float64', { '2 | 1.5': '2.0' });
  check('greatest', 'Decimal128(10, 2), Decimal128(10, 3)', 'Decimal128(11, 3)', { '1.25 | 1.249': '1.250' });
  check('greatest', 'Boolean', 'Boolean', { 'true': 'true' });
  fails('greatest', '', '', "Error during planning: Execution error: Function 'greatest' user-defined coercion failed with: Error during planning: greatest was called without any arguments. It requires at least 1.");
  fails('greatest', 'Boolean, Date32', 'true | 2024-01-01', "Error during planning: Execution error: Function 'greatest' user-defined coercion failed with: Error during planning: Cannot find a common type for arguments to greatest");
  check('least', 'Int64, Int64, Int64', 'Int64', { '1 | 3 | 2': '1', 'null | -5 | null': '-5', 'null | null | null': null });
  check('least', 'Float64, Float64', 'Float64', { '1 | NaN': '1.0', '-0.0 | 0': '-0.0', '0 | -0.0': '-0.0', 'NaN | null': 'NaN' });
  check('least', 'Date32, Date32', 'Date32', { '2024-01-01 | 1969-12-31': '1969-12-31' });
});
test('least and greatest order negative NaN below numbers and positive NaN above them', () => {
  for (const type of ['Float32', 'Float64']) {
    const types = type + ', ' + type;
    check('least', types, type, { '-NaN | 0': 'NaN', '1 | -NaN': 'NaN', 'NaN | -1': '-1.0' });
    check('greatest', types, type, { '-NaN | 0': '0.0', '1 | -NaN': '1.0', 'NaN | -1': 'NaN' });
    check('least', types, type, { 'null | -NaN': 'NaN', '-NaN | -inf': 'NaN' });
    check('greatest', types, type, { 'null | -NaN': 'NaN', '-inf | -NaN': '-inf' });
  }
});
test('casts to a named type', () => {
  check('arrow_cast', 'Int64, Utf8', 'Int16', { '300 | Int16': '300', 'null | Int16': null }, [1]);
  fails('arrow_cast', 'Int64, Utf8', '300 | Int8', "Arrow error: Cast error: Can't cast value 300 to type Int8", [1]);
  check('arrow_try_cast', 'Int64, Utf8', 'Int8', { '300 | Int8': null, '12 | Int8': '12' }, [1]);
  check('arrow_cast', 'Utf8, Utf8', 'Date32', { '2024-01-01 | Date32': '2024-01-01' }, [1]);
  fails('arrow_cast', 'Utf8, Utf8', 'x | Date32', "Arrow error: Cast error: Cannot cast string 'x' to value of Date32 type", [1]);
  check('arrow_try_cast', 'Utf8, Utf8', 'Date32', { 'x | Date32': null }, [1]);
  check('arrow_cast', 'Float64, Utf8', 'Decimal128(10, 2)', { '1.999 | Decimal128(10, 2)': '2.00' }, [1]);
  check('arrow_cast', 'Int64, Utf8', 'Timestamp(ms, "+02:00")', { '1500 | Timestamp(ms, "+02:00")': '1970-01-01T02:00:01.500+02:00' }, [1]);
  check('arrow_cast', 'Utf8, Utf8', 'Dictionary(Int32, Utf8)', { 'a | Dictionary(Int32, Utf8)': 'a' }, [1]);
  check('arrow_cast', 'Utf8, Utf8', 'Duration(s)', { '1 day | Duration(s)': '1 days 0 hours 0 mins 0 secs' }, [1]);
  check('arrow_cast', 'Timestamp(s), Utf8', 'Timestamp(s, "America/New_York")', {
    '2024-03-10T02:30:00 | Timestamp(s, "America/New_York")': '2024-03-10T03:30:00-04:00', '2024-11-03T01:30:00 | Timestamp(s, "America/New_York")': '2024-11-03T01:30:00-05:00',
  }, [1]);
  check('arrow_cast', 'Timestamp(ms), Utf8', 'Date64', { '1969-12-31T23:59:59 | Date64': '1969-12-31T00:00:00' }, [1]);
  fails('arrow_cast', 'Int64, Utf8', '1 | ', 'Execution error: arrow_cast requires its second argument to be a non-empty constant string', [1]);
  fails('arrow_cast', 'Int64, Utf8', '1 | null', 'Execution error: arrow_cast requires its second argument to be a non-empty constant string', [1]);
  fails('arrow_cast', 'Date32, Utf8', '2024-01-01 | Boolean', 'This feature is not implemented: Unsupported CAST from Date32 to Boolean', [1]);
  fails('arrow_cast', 'Int64, Utf8', '1 | Int64', 'Execution error: arrow_cast requires its second argument to be a non-empty constant string');
  fails('arrow_try_cast', 'Date32, Utf8', '2024-01-01 | Boolean', 'This feature is not implemented: Unsupported TRY_CAST from Date32 to Boolean', [1]);
  check('cast_to_type', 'Utf8, Int32', 'Int32', { '12 | null': '12', 'null | 1': null });
  fails('cast_to_type', 'Utf8, Int32', 'x | 1', "Arrow error: Cast error: Cannot cast string 'x' to value of Int32 type");
  check('try_cast_to_type', 'Utf8, Int32', 'Int32', { 'x | 1': null, '12 | 1': '12' });
  check('arrow_typeof', 'Timestamp(ns, "UTC")', 'Utf8', { 'null': 'Timestamp(ns, "UTC")' });
  check('arrow_typeof', 'Decimal128(10, 2)', 'Utf8', { '1': 'Decimal128(10, 2)' });
  check('arrow_typeof', 'Null', 'Utf8', { 'null': 'Null' });
  fails('arrow_typeof', 'Int8, Int8', '1 | 2', "Error during planning: The function 'arrow_typeof' expected 1 arguments but received 2");
});

/** Calls a function on values. Gives the field of the result and its rows as text. */
function call(name: string, args: Datum[], n: number, argFields = args.map((a) => new Field('a', a.type, true))): { field: Field; out: Datum; rows: Cell[] } {
  const f = find(name), ra = { fields: argFields, types: argFields.map((x) => x.type), scalars: args.map((a) => (a instanceof Scalar ? a : null)) };
  const field = f.returnField ? f.returnField(ra) : new Field(name, f.returnType(ra), true), out = f.invoke(args, { n, returnField: field, returnType: field.type, argFields, session });
  assert.equal(typeToString(out.type), typeToString(field.type));
  return { field, out, rows: Array.from(toVector(out, n), (x) => (x === null ? null : formatValue(out.type, x))) };
}
const s = (v: string | null): Scalar => new Scalar(D.Utf8, v);
const a = Vector.from(D.Int32, [1, null, 3]), b = Vector.from(D.Utf8, ['x', 'y', null]);

test('struct and named_struct', () => {
  const plain = call('struct', [a, b, Scalar.int64(7)], 3), named = call('named_struct', [s('a'), a, s('b c'), b], 3);
  assert.equal(typeToString(plain.field.type), 'Struct("c0": Int32, "c1": Utf8, "c2": Int64)');
  assert.deepEqual(plain.rows, ['{c0: 1, c1: x, c2: 7}', '{c0: , c1: y, c2: 7}', '{c0: 3, c1: , c2: 7}']);
  assert.deepEqual([plain.field.nullable, named.field.nullable], [false, false]);
  assert.deepEqual(named.rows, ['{a: 1, b c: x}', '{a: , b c: y}', '{a: 3, b c: }']);
  assert.ok(call('struct', [Scalar.int64(1)], 3).out instanceof Scalar);
  assert.throws(() => call('named_struct', [s('a')], 1), { message: 'Execution error: named_struct requires an even number of arguments, got 1 instead' });
  assert.throws(() => call('named_struct', [b, a], 3), { message: 'Execution error: named_struct requires 0-th (0-indexed) field name as non-empty constant string' });
});
test('get_field', () => {
  const inner = call('named_struct', [s('a'), a], 3).out as Vector, outer = Vector.struct(D.Struct([new Field('s', inner.type)]), [inner], 3, Uint8Array.of(1, 1, 0));
  assert.deepEqual(call('get_field', [outer, s('s'), s('a')], 3).rows, ['1', null, null]);
  assert.deepEqual(call('get_field', [outer, s('s')], 3).rows, ['{a: 1}', '{a: }', null]);
  assert.deepEqual(call('get_field', [Scalar.fromVector(outer, 0), s('s'), s('a')], 1).rows, ['1']);
  const entries = D.Struct([new Field('key', D.Utf8, false), new Field('value', D.Int64)]), map: DataType = { kind: 'Map', entries: new Field('entries', entries, false), sorted: false };
  const m = new Vector(map, 3, new Uint8Array(0), Uint8Array.of(1, 0, 1), Int32Array.of(0, 2, 2, 3), [Vector.struct(entries, [Vector.from(D.Utf8, ['k', 'j', 'j']), Vector.from(D.Int64, [1, 2, 3])], 3)]);
  assert.deepEqual(call('get_field', [m, s('k')], 3).rows, ['1', null, null]);
  assert.deepEqual(call('get_field', [m, s('j')], 3).rows, ['2', null, '3']);
  assert.throws(() => call('get_field', [outer, s('t')], 3), { message: 'Error during planning: Field t not found in struct' });
  assert.throws(() => call('get_field', [a, s('t')], 3), { message: 'Execution error: Cannot access field at argument 1: type Int32 is not Struct, Map, or Null' });
});
test('union_extract and union_tag', () => {
  const fields: UnionType['fields'] = [[1, new Field('int', D.Int32)], [3, new Field('string', D.Utf8)]], ids = Int8Array.of(1, 3, 1);
  const sparse = Vector.union(D.Union(fields, 'Sparse'), ids, null, [Vector.from(D.Int32, [1, 9, 3]), Vector.from(D.Utf8, ['no', 'bar', 'no'])]);
  const dense = Vector.union(D.Union(fields, 'Dense'), ids, Int32Array.of(0, 0, 1), [Vector.from(D.Int32, [1, 3]), Vector.from(D.Utf8, ['bar'])]);
  for (const u of [sparse, dense]) {
    assert.deepEqual(call('union_extract', [u, s('int')], 3).rows, ['1', null, '3']);
    assert.deepEqual(call('union_extract', [u, s('string')], 3).rows, [null, 'bar', null]);
    assert.deepEqual(call('union_tag', [u], 3).rows, ['int', 'string', 'int']);
    assert.deepEqual(call('union_tag', [Scalar.fromVector(u, 1)], 1).rows, ['string']);
  }
  assert.throws(() => call('union_extract', [sparse, s('bool')], 3), { message: 'Execution error: field bool not found on union' });
  assert.throws(() => call('union_extract', [b, s('bool')], 3), { message: 'Execution error: union_extract first argument must be a union, got Utf8 instead' });
  assert.throws(() => call('union_tag', [b], 3), { message: 'Execution error: union_tag only support unions, got Utf8' });
});
test('fields and metadata', () => {
  const tagged = call('with_metadata', [a, s('unit'), s('ms'), s('b'), s('')], 3);
  assert.deepEqual([tagged.field.name, tagged.field.metadata], ['a', { unit: 'ms', b: '' }]);
  assert.deepEqual(call('arrow_metadata', [a], 1, [tagged.field]).rows, ['{b: , unit: ms}']);
  assert.deepEqual(call('arrow_metadata', [a, s('unit')], 1, [tagged.field, new Field('k', D.Utf8)]).rows, ['ms']);
  assert.deepEqual(call('arrow_metadata', [a, s('nope')], 1, [tagged.field, new Field('k', D.Utf8)]).rows, [null]);
  assert.deepEqual(call('arrow_field', [a], 1, [tagged.field]).rows, ['{name: a, data_type: Int32, nullable: true, metadata: {b: , unit: ms}}']);
  assert.throws(() => call('with_metadata', [a, s('unit')], 3), { message: 'Execution error: with_metadata requires the input expression plus at least one (key, value) pair (minimum 3 arguments), got 2' });
  assert.throws(() => call('with_metadata', [a, s(''), s('x')], 3), { message: 'Execution error: with_metadata requires argument 1 (key) to be a non-empty constant string' });
  assert.deepEqual(call('coalesce', [a, a], 3, [tagged.field, new Field('a', D.Int32)]).field.metadata, { unit: 'ms', b: '' });
});
test('version and functions that need a scan', () => {
  assert.match(call('version', [], 1).rows[0]!, /^Apache DataFusion 56\.0\.0, \w+ on \w+$/);
  assert.throws(() => call('input_file_name', [], 1), { message: 'Execution error: input_file_name() is source dependent and cannot be evaluated directly' });
  assert.throws(() => call('file_row_index', [], 1), { message: 'Execution error: file_row_index() is source dependent and cannot be evaluated directly' });
});
test('calls are rewritten at planning time', () => {
  const x = new ColumnExpr(null, 'x'), y = new ColumnExpr(null, 'y'), lit = (v: string): Expr => new LiteralExpr(s(v)), fn = (name: string, ...args: Expr[]): Expr => new ScalarFnExpr(find(name), args);
  const info: SimplifyInfo = { session, typeOf: () => D.Int32, nullable: () => true }, simple = (name: string, ...args: Expr[]): Expr | null => find(name).simplify!(args, info);
  assert.equal(simple('coalesce', x), x);
  assert.equal(simple('coalesce', x, y)!.toString(), 'CASE WHEN x IS NOT NULL THEN x ELSE y END');
  assert.equal(simple('nvl', x, y)!.toString(), 'CASE WHEN x IS NOT NULL THEN x ELSE y END');
  assert.equal(simple('nvl2', x, y, x)!.toString(), 'CASE WHEN x IS NOT NULL THEN y ELSE x END');
  assert.equal(simple('arrow_cast', x, lit('Int32')), x);
  assert.equal(simple('arrow_cast', x, lit('Int64'))!.toString(), 'CAST(x AS Int64)');
  assert.equal(simple('arrow_try_cast', x, lit('Int64'))!.toString(), 'TRY_CAST(x AS Int64)');
  assert.equal(simple('get_field', fn('named_struct', lit('a'), x, lit('b'), y), lit('b')), y);
  assert.equal(simple('get_field', fn('struct', x, y), lit('c0')), x);
  assert.equal(simple('get_field', fn('get_field', x, lit('a')), lit('b'))!.toString(), 'get_field(x, Utf8("a"), Utf8("b"))');
});
test('agrees with DataFusion', { skip: python === '' }, () => {
  // Some functions want constant text written as a plain literal.
  const theirs = oracle(done.map(([c]) => toSql(c).replace(/arrow_cast\(('(?:[^']|'')*'), 'Utf8'\)/g, '$1')));
  theirs.forEach((r, i) => {
    const [c, want] = done[i]!, label = toSql(c);
    if ('error' in r) assert.ok('error' in want && r.error.includes(want.error), `${label}: ${r.error}`);
    else assert.deepEqual({ type: r.cols[0]![0], rows: r.cols[1] }, want, label);
  });
});
