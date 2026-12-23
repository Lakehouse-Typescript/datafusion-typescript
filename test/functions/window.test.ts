import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType as D, Field, typeEquals, typeToString, type DataType } from '../../src/arrow/datatype.ts';
import { Scalar, Vector } from '../../src/arrow/vector.ts';
import { castVector } from '../../src/arrow/cast.ts';
import { verifyArguments } from '../../src/functions/signature.ts';
import type { WindowRows } from '../../src/functions/types.ts';
import { windowFunctions } from '../../src/functions/window.ts';
import { oracle, python } from '../support/oracle.ts';

/** One partition ordered by `k`, which has ties. */
const K = [1, 2, 2, 2, 3, 4, 4];
const T: Record<string, [DataType, (string | null)[]]> = {
  i: [D.Int64, ['10', null, '30', null, '50', '60', null]],
  s: [D.Utf8, [null, 'b', 'c', 'd', null, 'f', 'g']],
  z: [D.Null, K.map(() => null)],
};
const column = (c: string): Vector => T[c]![0].kind === 'Null' ? Vector.nulls(D.Null, K.length) : castVector(Vector.from(D.Utf8, T[c]![1]), T[c]![0]);
const literal = (x: string): Scalar => (x === 'NULL' ? Scalar.fromVector(Vector.nulls(D.Null, 1), 0) : x.startsWith("'") ? Scalar.fromVector(Vector.from(D.Utf8, [x.slice(1, -1)]), 0) : x.includes('.') ? Scalar.float64(Number(x)) : Scalar.int64(Number(x)));

const NO_ROWS = new Int32Array(0);
const onePartition = (n: number): WindowRows => ({ n, args: [], closed: n, partStart: new Int32Array(n), partEnd: new Int32Array(n).fill(n), peerStart: NO_ROWS, peerEnd: NO_ROWS, peerIndex: NO_ROWS, frameStart: NO_ROWS, frameEnd: NO_ROWS, anchored: false });
/** A frame of rows relative to the current one, or the default: everything up to the last peer. */
type Frame = [preceding: number, following: number];
function run(call: string, frame?: Frame): [string, (string | null)[]] {
  const [, name, list, ignore] = /^(\w+)\((.*?)\)( IGNORE NULLS)?$/.exec(call)!, n = K.length;
  const f = windowFunctions.find((x) => x.name === name)!, items = (list!.match(/'[^']*'|[^,\s]+/g) ?? []).map((x) => (T[x] ? column(x) : literal(x)));
  const fields = verifyArguments(f, items.map((a, i) => new Field(`a${i}`, a.type)));
  const typed = items.map((a, i) => { const v = a instanceof Scalar ? a.toVector(1) : a; return typeEquals(v.type, fields[i]!.type) ? v : castVector(v, fields[i]!.type); });
  const scalars = typed.map((v, i) => (items[i] instanceof Scalar ? Scalar.fromVector(v, 0) : null)), returnField = f.returnField(fields, 'r');
  const peerStart = Int32Array.from(K, (k) => K.indexOf(k)), peerEnd = Int32Array.from(K, (k) => K.lastIndexOf(k) + 1), within = (x: number): number => Math.min(n, Math.max(0, x));
  const start = Int32Array.from(K, (_, i) => (frame ? within(i - frame[0]) : 0)), end = frame ? Int32Array.from(K, (_, i) => Math.max(start[i]!, within(i + frame[1] + 1))) : peerEnd;
  const args = typed.map((x, i) => scalars[i]?.toVector(n) ?? x), evaluator = f.create({ argFields: fields, scalars, returnField, ignoreNulls: !!ignore, reversed: false });
  const v = evaluator.evaluate({ ...onePartition(n), args, peerStart, peerEnd, peerIndex: Int32Array.from(K, (k) => [...new Set(K)].indexOf(k)), frameStart: start, frameEnd: end, anchored: frame === undefined }, 0, n);
  assert.ok(typeEquals(v.type, returnField.type) && v.length === n, call);
  assert.equal(returnField.name, 'r');
  return [typeToString(v.type), [...castVector(v, D.Utf8)] as (string | null)[]];
}

const CASES: [call: string, type: string, rows: (string | null)[], frame?: Frame][] = [
  ['row_number()', 'UInt64', ['1', '2', '3', '4', '5', '6', '7']],
  ['rank()', 'UInt64', ['1', '2', '2', '2', '5', '6', '6']],
  ['dense_rank()', 'UInt64', ['1', '2', '2', '2', '3', '4', '4']],
  ['percent_rank()', 'Float64', ['0.0', '0.16666666666666666', '0.16666666666666666', '0.16666666666666666', '0.6666666666666666', '0.8333333333333334', '0.8333333333333334']],
  ['cume_dist()', 'Float64', ['0.14285714285714285', '0.5714285714285714', '0.5714285714285714', '0.5714285714285714', '0.7142857142857143', '1.0', '1.0']],
  ['ntile(3)', 'UInt64', ['1', '1', '1', '2', '2', '3', '3']],
  ['ntile(100)', 'UInt64', ['1', '2', '3', '4', '5', '6', '7']],
  ['lag(i)', 'Int64', [null, '10', null, '30', null, '50', '60']],
  ['lag(s, 2)', 'Utf8', [null, null, null, 'b', 'c', 'd', null]],
  ['lag(i, 1, 7)', 'Int64', ['7', '10', null, '30', null, '50', '60']],
  ["lead(s, 2, 'x')", 'Utf8', ['c', 'd', null, 'f', 'g', 'x', 'x']],
  ['lag(i, -1)', 'Int64', [null, '30', null, '50', '60', null, null]],
  ['lead(i, 0)', 'Int64', ['10', null, '30', null, '50', '60', null]],
  ['lead(i, 50)', 'Int64', [null, null, null, null, null, null, null]],
  ['lag(i, NULL)', 'Int64', ['10', null, '30', null, '50', '60', null]],
  ['lag(z, 1, 5)', 'Int64', ['5', null, null, null, null, null, null]],
  ['lead(z)', 'Null', [null, null, null, null, null, null, null]],
  ['lag(i) IGNORE NULLS', 'Int64', [null, '10', '10', '30', '30', '50', '60']],
  ['lead(s) IGNORE NULLS', 'Utf8', ['b', 'c', 'd', 'f', 'f', 'g', null]],
  ['lag(i, 2, 0) IGNORE NULLS', 'Int64', ['0', '0', '0', '10', '10', '30', '50']],
  ['lead(i, 2, 0) IGNORE NULLS', 'Int64', ['50', '50', '60', '60', '0', '0', '0']],
  ['lead(i, 0, 5) IGNORE NULLS', 'Int64', ['10', '5', '30', '5', '50', '60', '5']],
  ['first_value(i)', 'Int64', ['10', '10', '10', '10', '10', '10', '10']],
  ['last_value(i)', 'Int64', ['10', null, null, null, '50', null, null]],
  ['last_value(s) IGNORE NULLS', 'Utf8', [null, 'd', 'd', 'd', 'd', 'g', 'g']],
  ['first_value(s) IGNORE NULLS', 'Utf8', [null, 'b', 'b', 'b', 'b', 'b', 'b']],
  ['nth_value(i, 3)', 'Int64', [null, '30', '30', '30', '30', '30', '30']],
  ['nth_value(i, -2)', 'Int64', [null, '30', '30', '30', null, '60', '60']],
  ['nth_value(i, 0)', 'Int64', [null, null, null, null, null, null, null]],
  ['nth_value(s, 2) IGNORE NULLS', 'Utf8', [null, 'c', 'c', 'c', 'c', 'c', 'c']],
  ['nth_value(i, NULL)', 'Int64', [null, null, null, null, null, null, null]],
  ['first_value(i)', 'Int64', ['10', '10', null, '30', null, '50', '60'], [1, 1]],
  ['last_value(i)', 'Int64', [null, '30', null, '50', '60', null, null], [1, 1]],
  ['first_value(i) IGNORE NULLS', 'Int64', ['10', '10', '30', '30', '50', '50', '60'], [1, 1]],
  ['last_value(s) IGNORE NULLS', 'Utf8', [null, 'b', 'c', 'd', 'd', 'f', 'g'], [2, 0]],
  ['nth_value(s, 2)', 'Utf8', ['b', 'b', 'c', 'd', null, 'f', 'g'], [1, 1]],
  ['nth_value(i, -2) IGNORE NULLS', 'Int64', [null, null, '10', '10', '30', '50', '50'], [3, 0]],
  ['first_value(i)', 'Int64', [null, '30', null, '50', '60', null, null], [-1, 2]],
  ['last_value(i)', 'Int64', [null, '10', null, '30', null, '50', '60'], [2, -1]],
  ['nth_value(i, -1)', 'Int64', [null, null, '10', null, '30', null, '50'], [3, -2]],
];

test('results per row', () => { for (const [call, type, want, frame] of CASES) assert.deepEqual(run(call, frame), [type, want], `${call} ${frame ?? ''}`); });

test('nullability and metadata of the result', () => {
  const field = new Field('x', D.Utf8, false, { unit: 'm' });
  for (const f of windowFunctions) {
    const r = f.returnField(/^(lag|lead|first|last|nth)/.test(f.name) ? [field] : [], 'r'), takesValue = r.type.kind === 'Utf8';
    assert.deepEqual([r.name, r.nullable, r.metadata === field.metadata], ['r', takesValue, takesValue], f.name);
  }
});

test('ntile on more rows than buckets and the reverse', () => {
  const f = windowFunctions.find((x) => x.name === 'ntile')!, returnField = f.returnField([], 'r');
  const tiles = (n: number, k: number): unknown[] => [...f.create({ argFields: [new Field('n', D.Int64)], scalars: [Scalar.int64(k)], returnField, ignoreNulls: false, reversed: false }).evaluate(onePartition(n), 0, n)];
  assert.deepEqual(tiles(10, 4), [1, 1, 1, 2, 2, 2, 3, 3, 4, 4]);
  assert.deepEqual(tiles(3, 5), [1, 2, 3]);
  assert.deepEqual(tiles(4, 2), [1, 1, 2, 2]);
});

const ERRORS: [call: string, text: string][] = [
  ['ntile(0)', 'Execution error: NTILE requires a positive integer'],
  ['ntile(-1)', 'Execution error: NTILE requires a positive integer'],
  ['ntile(NULL)', 'Execution error: NTILE requires a positive integer, but finds NULL'],
  ['ntile(i)', 'This feature is not implemented: There is only support Literal types for field at idx: 0 in Window Function'],
  ['lag(i, i)', 'This feature is not implemented: There is only support Literal types for field at idx: 1 in Window Function'],
  ['lead(i, 1, i)', 'This feature is not implemented: There is only support Literal types for field at idx: 2 in Window Function'],
  ['lag(i, 1.5)', 'Execution error: Expected an integer value'],
  ['nth_value(i)', 'Execution error: Expected a signed integer literal for the second argument of nth_value'],
  ['nth_value(i, 1.5)', 'Execution error: Expected a signed integer literal for the second argument of nth_value'],
];
test('errors', () => { for (const [call, text] of ERRORS) assert.throws(() => run(call), (e: Error) => e.message === text || assert.fail(`${call}: ${e.message}`)); });

test('names and documentation', () => {
  assert.deepEqual(windowFunctions.map((f) => f.name).sort(), ['cume_dist', 'dense_rank', 'first_value', 'lag', 'last_value', 'lead', 'nth_value', 'ntile', 'percent_rank', 'rank', 'row_number']);
  for (const f of windowFunctions) assert.ok(f.doc && f.doc.description.endsWith('.') && f.doc.syntax.startsWith(`${f.name}(`), f.name);
});

test('the expected results are those of DataFusion', { skip: python === '' && 'DATAFUSION_PYTHON is not set' }, () => {
  const names = Object.keys(T), rows = K.map((k, i) => `(${[i, k, ...names.map((c) => { const x = T[c]![1][i]!; return x === null ? 'NULL' : `'${x}'`; })].join(', ')})`);
  const from = `(SELECT column1 AS n, column2 AS k, ${names.map((c, j) => (T[c]![0].kind === 'Null' ? `NULL AS ${c}` : `arrow_cast(column${j + 3}, '${typeToString(T[c]![0])}') AS ${c}`)).join(', ')} FROM (VALUES ${rows.join(', ')}))`;
  const bound = (x: number, before: boolean): string => (x === 0 ? 'CURRENT ROW' : `${Math.abs(x)} ${(x > 0) === before ? 'PRECEDING' : 'FOLLOWING'}`);
  const sql = (call: string, frame?: Frame): string => `SELECT arrow_typeof(r), arrow_cast(r, 'Utf8') FROM (SELECT n, ${call} OVER (ORDER BY ${frame ? `k, n ROWS BETWEEN ${bound(frame[0], true)} AND ${bound(frame[1], false)}` : 'k'}) AS r FROM ${from}) ORDER BY n`;
  const results = oracle([...CASES.map(([call, , , frame]) => sql(call, frame)), ...ERRORS.map(([call]) => sql(call))]);
  CASES.forEach(([call, type, want], j) => assert.deepEqual(results[j], { cols: [K.map(() => type), want] }, call));
  ERRORS.forEach(([call, text], j) => { const r = results[CASES.length + j]!; assert.ok('error' in r && r.error.includes(text), `${call}: ${JSON.stringify(r)}`); });
});
