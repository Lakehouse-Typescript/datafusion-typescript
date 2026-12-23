import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, type DataType } from '../../src/arrow/datatype.ts';
import { parseDataType } from '../../src/arrow/type-parser.ts';
import { Scalar, Vector } from '../../src/arrow/vector.ts';
import { mathFunctions as FUNCTIONS } from '../../src/functions/math.ts';
import type { ScalarFunction, SimplifyInfo } from '../../src/functions/types.ts';
import { ColumnExpr, LiteralExpr, type Expr } from '../../src/logical/expr.ts';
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

test('rounding', () => {
  check('abs', 'Float64', 'Float64', { '-1.5': '1.5', '-0.0': '0.0', '-inf': 'inf', 'NaN': 'NaN', 'null': null });
  check('abs', 'Int8', 'Int8', { '-127': '127', '0': '0', 'null': null });
  check('abs', 'Int64', 'Int64', { '-9007199254740993': '9007199254740993', '-9223372036854775807': '9223372036854775807' });
  check('abs', 'UInt64', 'UInt64', { '18446744073709551615': '18446744073709551615' });
  check('abs', 'Decimal128(10, 2)', 'Decimal128(10, 2)', { '-1.25': '1.25', 'null': null });
  fails('abs', 'Int8', '-128', 'Arrow error: Compute error: Int8Array overflow on abs(-128)');
  fails('abs', 'Int32', '-2147483648', 'Arrow error: Compute error: Int32Array overflow on abs(-2147483648)');
  fails('abs', 'Int64', '-9223372036854775808', 'Arrow error: Compute error: Int64Array overflow on abs(-9223372036854775808)');
  fails('abs', 'Utf8', 'a', "Error during planning: Function 'abs' expects Numeric but received String");
  check('ceil', 'Float64', 'Float64', { '1.2': '2.0', '-0.5': '-0.0', '-1.5': '-1.0', 'NaN': 'NaN', 'inf': 'inf', 'null': null });
  check('ceil', 'Decimal128(10, 2)', 'Decimal128(9, 0)', { '1.01': '2', '-1.99': '-1', '0': '0', 'null': null });
  check('ceil', 'Int32', 'Float64', { '7': '7.0' });
  check('ceil', 'Float32', 'Float32', { '16777215.5': '16777216.0' });
  check('floor', 'Float64', 'Float64', { '1.8': '1.0', '-0.5': '-1.0', '-0.0': '-0.0', 'NaN': 'NaN', '-inf': '-inf', 'null': null });
  check('floor', 'Decimal128(10, 2)', 'Decimal128(9, 0)', { '1.99': '1', '-1.01': '-2', 'null': null });
  check('floor', 'Decimal256(60, 5)', 'Decimal256(56, 0)', { '-123456789012345678901234567890.5': '-123456789012345678901234567891' });
  check('round', 'Float64', 'Float64', {
    '0.5': '1.0', '1.5': '2.0', '2.5': '3.0', '-0.5': '-1.0', '-2.5': '-3.0', '0.49999999999999994': '0.0', '4503599627370497.5': '4503599627370498.0', 'NaN': 'NaN', 'inf': 'inf', 'null': null,
  });
  check('round', 'Float64, Int32', 'Float64', {
    '125.2345 | 3': '125.235', '1234.567 | -2': '1200.0', '1.005 | 2': '1.0', '-55.5 | -1': '-60.0', '5 | null': null, 'null | 1': null, '1e300 | 5': '1.0000000000000002e300', '1.5 | 400': 'NaN',
  });
  check('round', 'Float32', 'Float32', { '2.5': '3.0', '-0.4': '-0.0', '0.1': '0.0' });
  check('round', 'Float32, Int32', 'Float32', { '3.14159 | 2': '3.14', '16777216 | -3': '16776999.0' });
  check('round', 'Int64, Int32', 'Int64', { '12345 | -2': '12300', '-15 | -1': '-20', '9007199254740993 | 1': '9007199254740993', '5 | -30': '0' });
  check('round', 'Decimal128(10, 3)', 'Decimal128(10, 0)', { '1.500': '2', '-1.500': '-2', '2.499': '2', 'null': null });
  check('round', 'Decimal128(10, 3), Int32', 'Decimal128(10, 2)', { '1.255 | 2': '1.26', '-1.255 | 2': '-1.26' }, [1]);
  check('round', 'Decimal128(10, 3), Int32', 'Decimal128(10, 3)', { '1.2 | 5': '1.200' }, [1]);
  check('round', 'Decimal128(10, 3), Int32', 'Decimal128(10, 0)', { '155 | -1': '160' }, [1]);
  check('round', 'Decimal64(5, 2), Int32', 'Decimal64(5, 1)', { '999.99 | 1': '1000.0' }, [1]);
  check('trunc', 'Float64', 'Float64', { '1.9': '1.0', '-1.9': '-1.0', '-0.5': '-0.0', 'NaN': 'NaN', '-inf': '-inf', 'null': null });
  check('trunc', 'Float64, Int64', 'Float64', { '1234.5678 | 2': '1234.56', '1234.5678 | -2': '1200.0', '-9.99 | 1': '-9.9', '5.5 | null': null });
  check('trunc', 'Float32', 'Float32', { '3.99': '3.0' });
  check('trunc', 'Decimal128(10, 3), Int64', 'Decimal128(10, 3)', { '1.259 | 2': '1.250', '-1.259 | 1': '-1.200', '155 | -1': '150.000' }, [1]);
  check('trunc', 'Int64', 'Float64', { '12': '12.0' });
  check('signum', 'Float64', 'Float64', { '-3': '-1.0', '0': '0.0', '-0.0': '0.0', 'NaN': 'NaN', 'inf': '1.0', 'null': null });
  check('signum', 'Float32', 'Float32', { '-0.5': '-1.0' });
});
test('roots, powers and logarithms', () => {
  check('sqrt', 'Float64', 'Float64', { '4': '2.0', '2': '1.4142135623730951', '-0.0': '-0.0', 'inf': 'inf', 'NaN': 'NaN', 'null': null });
  fails('sqrt', 'Float64', '-1', 'Execution error: cannot take square root of a negative number');
  check('sqrt', 'Int32', 'Float64', { '9': '3.0' });
  check('cbrt', 'Float64', 'Float64', { '27': '3.0', '-8': '-2.0', 'null': null });
  check('cbrt', 'Float32', 'Float32', { '-64': '-4.0' });
  check('exp', 'Float64', 'Float64', { '0': '1.0', '1': '2.718281828459045', '-inf': '0.0', 'NaN': 'NaN', 'null': null });
  check('ln', 'Float64', 'Float64', { '1': '0.0', 'inf': 'inf', 'null': null });
  check('ln', 'Float64', 'Float64', { '0': '-inf', '-1': 'NaN' });
  check('log2', 'Float64', 'Float64', { '8': '3.0', '0.5': '-1.0', 'null': null });
  check('log10', 'Float64', 'Float64', { '1000': '3.0', '0.01': '-2.0', 'null': null });
  check('log', 'Float64', 'Float64', { '100': '2.0', 'null': null });
  check('log', 'Float64, Float64', 'Float64', { '2 | 64': '6.0', '10 | 1000': '2.9999999999999996', '1 | 5': 'inf', 'null | 1': null, '2 | null': null });
  check('log', 'Float32', 'Float32', { '100': '2.0' });
  check('log', 'Int64', 'Float64', { '1000': '2.9999999999999996' });
  check('log', 'Decimal128(10, 2)', 'Float64', { '100': '2.0' });
  check('log', 'Float64, Decimal128(38, 0)', 'Float64', { '10 | 100000000000000000000000000000000000': '35.0' });
  check('power', 'Int64, Int64', 'Float64', { '2 | 10': '1024.0', '-3 | 3': '-27.0', '0 | 0': '1.0', '2 | null': null });
  check('power', 'Int64, Int64', 'Float64', { '2 | 63': '9.223372036854776e18', '2 | -1': '0.5' });
  check('pow', 'Float64, Float64', 'Float64', { '2 | 0.5': '1.4142135623730951', '-8 | 3': '-512.0', 'NaN | 0': '1.0', '1 | NaN': '1.0', 'null | 2': null });
  fails('pow', 'Float64, Float64', '0 | -1', 'Arrow error: Compute error: zero raised to a negative power is undefined');
  check('power', 'Decimal128(10, 2), Int64', 'Float64', { '2.50 | 2': '6.25', '1.10 | 3': '1.3310000000000004', '5 | 0': '1.0', 'null | 1': null });
  check('power', 'Decimal128(10, 2), Int64', 'Float64', { '2.50 | 40': '8271806125530277.0' });
  check('power', 'Float32, Float32', 'Float64', { '1.1 | 2': '1.210000052452088' });
});
test('trigonometry', () => {
  check('sin', 'Float64', 'Float64', { '0': '0.0', '-0.0': '-0.0', 'NaN': 'NaN', 'null': null });
  check('cos', 'Float64', 'Float64', { '0': '1.0', '-0.0': '1.0', 'NaN': 'NaN', 'null': null });
  check('tan', 'Float64', 'Float64', { '0': '0.0', '-0.0': '-0.0', 'NaN': 'NaN', 'null': null });
  check('asin', 'Float64', 'Float64', { '0': '0.0', '-0.0': '-0.0', 'NaN': 'NaN', 'null': null });
  check('acos', 'Float64', 'Float64', { '0': '1.5707963267948966', '1': '0.0', 'NaN': 'NaN', 'null': null });
  check('atan', 'Float64', 'Float64', { '0': '0.0', '-0.0': '-0.0', 'NaN': 'NaN', 'null': null });
  check('sinh', 'Float64', 'Float64', { '0': '0.0', '-0.0': '-0.0', 'NaN': 'NaN', 'null': null });
  check('cosh', 'Float64', 'Float64', { '0': '1.0', '-0.0': '1.0', 'NaN': 'NaN', 'null': null });
  check('tanh', 'Float64', 'Float64', { '0': '0.0', '-0.0': '-0.0', 'NaN': 'NaN', 'null': null });
  check('asinh', 'Float64', 'Float64', { '0': '0.0', '-0.0': '-0.0', 'NaN': 'NaN', 'null': null });
  check('atanh', 'Float64', 'Float64', { '0': '0.0', '-0.0': '-0.0', 'NaN': 'NaN', 'null': null });
  check('acosh', 'Float64', 'Float64', { '1': '0.0', 'inf': 'inf', 'null': null });
  check('asin', 'Float64', 'Float64', { '1': '1.5707963267948966' });
  check('acosh', 'Float64', 'Float64', { '0.5': 'NaN' });
  check('atanh', 'Float64', 'Float64', { '1': 'inf' });
  check('atan2', 'Float64, Float64', 'Float64', { '1 | 1': '0.7853981633974483', '0 | -1': '3.141592653589793', '-0.0 | -1': '-3.141592653589793', '1 | null': null, 'null | null': null });
  check('atan2', 'Float32, Float32', 'Float32', { '1 | 0': '1.5707964' });
  check('cot', 'Float64', 'Float64', { '0': 'inf', 'null': null });
  check('degrees', 'Float64', 'Float64', { '3.141592653589793': '180.0', 'null': null });
  check('radians', 'Float64', 'Float64', { '180': '3.141592653589793', 'null': null });
  check('degrees', 'Float32', 'Float32', { '1': '57.29578' });
  check('pi', '', 'Float64', { '': '3.141592653589793' });
});
test('integers', () => {
  check('gcd', 'Int64, Int64', 'Int64', { '105 | 30': '15', '-48 | 18': '6', '0 | 0': '0', '0 | -7': '7', '9007199254740993 | 3': '3', '5 | null': null, '-9223372036854775808 | 6': '2' });
  fails('gcd', 'Int64, Int64', '-9223372036854775808 | 0', 'Arrow error: Compute error: Signed integer overflow in GCD(-9223372036854775808, 0)');
  check('lcm', 'Int64, Int64', 'Int64', { '4 | 5': '20', '-6 | 4': '12', '0 | 3': '0', 'null | 1': null });
  fails('lcm', 'Int64, Int64', '9223372036854775807 | 2', 'Arrow error: Compute error: Signed integer overflow in LCM(9223372036854775807, 2)');
  check('factorial', 'Int64', 'Int64', { '0': '1', '1': '1', '5': '120', '20': '2432902008176640000', 'null': null });
  fails('factorial', 'Int64', '21', 'Execution error: Overflow happened on FACTORIAL(21)');
  fails('factorial', 'Int64', '-1', 'Execution error: factorial of a negative number is undefined');
});
test('float tests', () => {
  check('isnan', 'Float64', 'Boolean', { 'NaN': 'true', '1': 'false', 'null': null });
  check('isnan', 'Float32', 'Boolean', { 'NaN': 'true' });
  check('isnan', 'Int32', 'Boolean', { '1': 'false' });
  check('isnan', 'Decimal128(5, 2)', 'Boolean', { '1': 'false' });
  check('iszero', 'Float64', 'Boolean', { '0': 'true', '-0.0': 'true', 'NaN': 'false', '1': 'false', 'null': null });
  check('iszero', 'Decimal128(5, 2)', 'Boolean', { '0': 'true', '0.01': 'false' });
  check('nanvl', 'Float64, Float64', 'Float64', { 'NaN | 2': '2.0', '1 | 2': '1.0', 'null | 2': null, 'NaN | null': null });
  check('nanvl', 'Float32, Float32', 'Float32', { 'NaN | 0.1': '0.1' });
});
test('random gives a different number below 1 for every row', () => {
  const out = find('random').invoke([], { n: 1000, returnType: D.Float64 } as never) as Vector, all = [...out] as number[];
  assert.equal(new Set(all).size, 1000);
  assert.ok(all.every((x) => x >= 0 && x < 1));
});
test('columns stored as BigInts or as positions into a dictionary', () => {
  const run = (name: string, v: Vector, type: DataType, n = v.length): unknown[] => [...(find(name).invoke([v], { n, returnType: type } as never) as Vector)];
  assert.deepEqual(run('abs', new Vector(D.Int64, 3, BigInt64Array.of(-5n, 9007199254740993n, 2n), Uint8Array.of(1, 1, 0)), D.Int64), [5, 9007199254740993n, null]);
  assert.deepEqual(run('abs', Vector.encoded(D.Float64, Int32Array.of(1, 0, 1), Vector.from(D.Float64, [-2, -7]), null), D.Float64), [7, 2, 7]);
});
test('log and power are simplified', () => {
  const x = new ColumnExpr(null, 'x'), lit = (v: number): Expr => new LiteralExpr(Scalar.float64(v));
  const info: SimplifyInfo = { session, typeOf: () => D.Float64, nullable: () => false }, nullable: SimplifyInfo = { ...info, nullable: () => true };
  const simple = (name: string, ...args: Expr[]): string | null => find(name).simplify!(args, info)?.outName ?? null;
  assert.equal(simple('power', x, lit(0)), 'Float64(1)');
  assert.equal(simple('power', x, lit(1)), 'x');
  assert.equal(simple('power', x, lit(3)), null);
  assert.equal(find('power').simplify!([x, lit(0)], nullable), null);
  assert.equal(simple('log', x, new LiteralExpr(Scalar.null(D.Float64))), 'Float64(NULL)');
  assert.equal(simple('log', x, x), null);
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
