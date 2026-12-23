import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, type DataType } from '../../src/arrow/datatype.ts';
import { Scalar, Vector } from '../../src/arrow/vector.ts';
import { stringFunctions } from '../../src/functions/string.ts';
import { diffCases, python, runOurs, type FnCase } from '../support/oracle.ts';

const { Utf8, LargeUtf8, Utf8View, Int64, Int32, Binary } = D;
const cases: FnCase[] = [];
type Cell = string | null;
const find = (name: string) => stringFunctions.find((f) => f.name === name || f.aliases?.includes(name))!;
/** The rows of a call, or its error message. Every call is also compared with the real DataFusion when that is available. */
function call(name: string, types: DataType[], rows: Cell[][], constants: number[] = []): { type: string; rows: Cell[] } | string {
  const c: FnCase = { fn: find(name), as: name, types, rows, constants };
  cases.push(c);
  const r = runOurs(c);
  return 'error' in r ? r.error : r;
}
const TEXT: [DataType, string][] = [[Utf8, 'Utf8'], [LargeUtf8, 'LargeUtf8'], [Utf8View, 'Utf8View'], [D.Dictionary(Int32, Utf8), 'Dictionary(Int32, Utf8)']];
/** Checks a function of texts and Int64 values, given as rows of arguments and result, for every text type and with constants. */
function check(name: string, shape: string, table: Cell[][], type: (t: string) => string = (t) => t): void {
  for (const [t, label] of TEXT) {
    const types = [...shape].map((s) => (s === 's' ? t : Int64)), rows = table.map((r) => r.slice(0, -1)), want = table.map((r) => r.at(-1)!);
    assert.deepEqual(call(name, types, rows), { type: type(label), rows: want }, `${name} on ${label}`);
    const rest = types.map((_, i) => i).slice(1);
    for (const [i, r] of rows.entries()) assert.deepEqual(call(name, types, [r, r], rest), { type: type(label), rows: [want[i]!, want[i]!] }, `${name} on ${label} with constants ${JSON.stringify(r)}`);
  }
}
const leaf = (t: string): string => (t.startsWith('Dict') ? 'Utf8' : t);
/** Text results of functions that give up dictionaries and views. */
const plain = (t: string): string => (t === 'LargeUtf8' ? t : 'Utf8');
const length = (t: string): string => (t.startsWith('Dict') ? 'Dictionary(Int32, Int32)' : t === 'LargeUtf8' ? 'Int64' : 'Int32');
const bool = (): string => 'Boolean';

test('case conversion', () => {
  check('lower', 's', [['AbC', 'abc'], ['ÅNGSTRÖM', 'ångström'], ['ΑΣ', 'ας'], ['', ''], [null, null], ['日本😀X', '日本😀x']]);
  check('upper', 's', [['aBc', 'ABC'], ['straße', 'STRASSE'], ['ŉ', 'ʼN'], [null, null]]);
});
test('lengths and code points', () => {
  check('ascii', 's', [['abc', '97'], ['', '0'], ['😀', '128512'], ['é', '233'], [null, null]], (t) => (t.startsWith('Dict') ? 'Dictionary(Int32, Int32)' : 'Int32'));
  check('octet_length', 's', [['Ångström', '10'], ['', '0'], ['日本😀', '10'], [null, null]], length);
  check('bit_length', 's', [['datafusion', '80'], ['é', '16'], [null, null]], length);
  assert.deepEqual(call('octet_length', [Binary], [['é'], [null]]), { type: 'Int32', rows: ['2', null] });
});
test('trimming', () => {
  check('btrim', 's', [['  abc  ', 'abc'], ['\t a ', '\t a'], ['   ', ''], [null, null]]);
  check('trim', 'ss', [['xyxabcyx', 'xy', 'abc'], ['😀a😀', '😀', 'a'], ['日a日b', '日b', 'a'], ['abc', '', 'abc'], ['abc', null, null]], leaf);
  check('ltrim', 'ss', [['xyxabcyx', 'xy', 'abcyx'], ['aaa', 'a', '']], leaf);
  check('rtrim', 'ss', [['xyxabcyx', 'xy', 'xyxabc'], [' a ', ' ', ' a']], leaf);
});
test('searching', () => {
  check('contains', 'ss', [['the quick', 'ick', 'true'], ['the quick', 'ICK', 'false'], ['', '', 'true'], [null, 'a', null], ['a', null, null]], bool);
  check('starts_with', 'ss', [['datafusion', 'data', 'true'], ['datafusion', 'fusion', 'false'], ['日本', '日', 'true']], bool);
  check('ends_with', 'ss', [['datafusion', 'soin', 'false'], ['datafusion', 'fusion', 'true'], ['a', '', 'true']], bool);
});
test('replace, repeat and split_part', () => {
  check('replace', 'sss', [['ABabbaBA', 'ab', 'cd', 'ABcdbaBA'], ['aaa', 'a', '$&', '$&$&$&'], ['abc', '', 'x', 'abc'], ['abc', 'b', '', 'ac'], ['abc', null, 'x', null]], plain);
  check('repeat', 'si', [['ab', '3', 'ababab'], ['ab', '0', ''], ['ab', '-1', ''], ['', '5', ''], [null, '2', null]], leaf);
  check('split_part', 'ssi', [['a,b,,c', ',', '2', 'b'], ['a,b,,c', ',', '3', ''], ['a,b,,c', ',', '-1', 'c'], ['a,b,,c', ',', '-4', 'a'], ['a,b,,c', ',', '9', ''], ['a,b,,c', ',', '-9', ''], ['abc', '', '1', 'abc'], ['abc', '', '2', ''], ['aaaa', 'aa', '-2', ''], [null, ',', '1', null]], leaf);
  assert.equal(call('repeat', [Utf8, Int64], [['abc', '9223372036854775807']], [0, 1]), 'Execution error: string size overflow on repeat, max size is 2147483647, but got 18446744073709551615');
  assert.equal(call('split_part', [Utf8, Utf8, Int64], [['a,b', ',', '0']]), 'Execution error: field position must not be zero');
});
test('overlay', () => {
  check('overlay', 'ssii', [['Txxxxas', 'hom', '2', '4', 'Thomas'], ['日本語', 'X', '2', '1', '日X語'], ['abc', 'X', '9', '1', 'abcX'], ['abcdef', 'X', '4', '-2', 'abcXbcdef'], ['abc', null, '1', '1', null]], plain);
  check('overlay', 'ssi', [['Txxxxas', 'hom', '2', 'Thomxas'], ['😀bc', 'xy', '1', 'xyc']], plain);
  assert.equal(call('overlay', [Utf8, Utf8, Int64], [['abc', 'x', '0']]), 'Execution error: overlay start position must be at least 1: 0');
});
test('concat and concat_ws', () => {
  check('concat', 'sss', [['a', 'b', 'c', 'abc'], ['a', null, 'c', 'ac'], [null, null, null, '']], leaf);
  check('concat_ws', 'sss', [['-', 'a', 'b', 'a-b'], ['-', null, 'b', 'b'], ['-', '', '', '-'], [null, 'a', 'b', null], ['', 'a', 'b', 'ab']], leaf);
  // DataFusion 56 fails to plan this one when all the values are constants.
  assert.deepEqual(runOurs({ fn: find('concat_ws'), types: [Utf8, Utf8, Utf8], rows: [['-', null, null]] }), { type: 'Utf8', rows: [''] });
  assert.deepEqual(call('concat', [Utf8, LargeUtf8, Utf8View], [['a', 'b', 'c']]), { type: 'Utf8View', rows: ['abc'] });
  assert.deepEqual(call('concat', [Binary, D.LargeBinary], [['a', 'é'], [null, 'x']]), { type: 'LargeBinary', rows: ['aé', 'x'] });
  assert.deepEqual(call('concat', [Binary, Utf8], [['a', 'b']]), { type: 'Utf8', rows: ['ab'] });
  assert.deepEqual(call('concat', [Utf8, Int64], [['a', '12']]), { type: 'Utf8', rows: ['a12'] });
  assert.match(call('concat', [], [[]]) as string, /concat does not support zero arguments/);
  assert.match(call('concat_ws', [Utf8], [['a']]) as string, /concat_ws expects at least 2 arguments, got 1/);
});
test('levenshtein', () => {
  const long = 'abcdefghij'.repeat(5);
  check('levenshtein', 'ss', [['kitten', 'sitting', '3'], ['', 'abc', '3'], ['abc', 'abc', '0'], ['日本語', '日本', '1'], ['😀a', 'a', '1'], [long, `${long.slice(1)}xyz`, '4'], ['abc', null, null]], (t) => (t === 'LargeUtf8' ? 'Int64' : 'Int32'));
});
test('chr and to_hex', () => {
  assert.deepEqual(call('chr', [Int64], [['128640'], ['65'], ['0'], [null]]), { type: 'Utf8', rows: ['🚀', 'A', '\0', null] });
  for (const bad of ['-1', '1114112', '55296']) assert.equal(call('chr', [Int64], [[bad]]), `Execution error: invalid Unicode scalar value: ${bad}`);
  assert.deepEqual(call('to_hex', [Int64], [['12345689'], ['0'], ['-5'], ['-9223372036854775808'], [null]]), { type: 'Utf8', rows: ['bc6159', '0', 'fffffffffffffffb', '8000000000000000', null] });
  assert.deepEqual(call('to_hex', [D.Int8], [['-1'], ['127']]), { type: 'Utf8', rows: ['ffffffffffffffff', '7f'] });
  assert.deepEqual(call('to_hex', [D.UInt64], [['18446744073709551615']]), { type: 'Utf8', rows: ['ffffffffffffffff'] });
});
test('uuid gives a different version 4 value for every row', () => {
  const out = find('uuid').invoke([], { n: 100, returnType: Utf8 } as never) as Vector, all = [...out] as string[];
  assert.equal(new Set(all).size, 100);
  for (const u of all) assert.match(u, /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
});
test('encoded columns stay encoded, and errors of unused entries do not count', () => {
  const dict = Vector.from(Utf8, ['A', 'B', 'C']), t = D.Dictionary(Int32, Utf8), v = Vector.encoded(t, Int32Array.of(2, 0, 2, 0), dict, null);
  const ctx = { n: 4, returnType: t } as never;
  const out = find('lower').invoke([v], ctx) as Vector;
  assert.ok(out.codes !== null);
  assert.deepEqual([...out], ['c', 'a', 'c', 'a']);
  const codes = Vector.encoded(Int64, Int32Array.of(0, 0), Vector.from(Int64, [65, -1]), null);
  assert.deepEqual([...(find('chr').invoke([codes], { n: 2, returnType: Utf8 } as never) as Vector)], ['A', 'A']);
});
test('constants alone give a constant', () => {
  const out = find('upper').invoke([new Scalar(Utf8, 'a')], { n: 5, returnType: Utf8 } as never);
  assert.ok(out instanceof Scalar);
  assert.equal(out.value, 'A');
});
test('agrees with DataFusion', { skip: python === '' }, () => assert.deepEqual(diffCases(cases), []));
