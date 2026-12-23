import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, type DataType } from '../../src/arrow/datatype.ts';
import { unicodeFunctions } from '../../src/functions/unicode.ts';
import { diffCases, python, runOurs, type FnCase } from '../support/oracle.ts';

const { Utf8, LargeUtf8, Utf8View, Int64, Int32 } = D;
const cases: FnCase[] = [];
type Cell = string | null;
/** The rows of a call, or its error message. Every call is also compared with the real DataFusion when that is available. */
function call(name: string, types: DataType[], rows: Cell[][], constants: number[] = []): { type: string; rows: Cell[] } | string {
  const c: FnCase = { fn: unicodeFunctions.find((f) => f.name === name || f.aliases?.includes(name))!, as: name, types, rows, constants };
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
/** The type of functions that take no dictionaries: those become views. */
const exact = (t: string): string => (t.startsWith('Dict') ? 'Utf8View' : t);
const plain = (t: string): string => (t === 'LargeUtf8' ? t : 'Utf8');
const count = (t: string): string => (t === 'LargeUtf8' ? 'Int64' : 'Int32');
const MAX = '9223372036854775807', MIN = '-9223372036854775808';

test('character_length', () => {
  for (const name of ['character_length', 'char_length', 'length']) check(name, 's', [['Ångström', '8'], ['日本😀', '3'], ['e\u0301', '2'], ['', '0'], [null, null]], (t) => (t.startsWith('Dict') ? 'Dictionary(Int32, Int32)' : count(t)));
  assert.deepEqual(call('length', [Int64], [['-120']]), { type: 'Int32', rows: ['4'] });
});
test('initcap and reverse', () => {
  check('initcap', 's', [['hELLO wORLD', 'Hello World'], ['foo-bar_baz9qux', 'Foo-Bar_Baz9qux'], ['élan ÉTÉ', 'Élan Été'], ['ß', 'SS'], ['', ''], [null, null]]);
  check('reverse', 's', [['datafusion', 'noisufatad'], ['a😀日', '日😀a'], ['e\u0301', '\u0301e'], ['', ''], [null, null]]);
  assert.deepEqual(call('reverse', [Utf8], [['ab'.repeat(5000)]]), { type: 'Utf8', rows: ['ba'.repeat(5000)] });
});
test('left and right', () => {
  check('left', 'si', [['日本語😀x', '4', '日本語😀'], ['abc', '9', 'abc'], ['abc', '0', ''], ['a😀c', '-1', 'a😀'], ['abc', '-9', ''], ['abc', MIN, ''], ['abc', MAX, 'abc'], [null, '1', null], ['abc', null, null]], exact);
  check('right', 'si', [['x日本😀語', '2', '😀語'], ['abc', '9', 'abc'], ['abc', '0', ''], ['a😀c', '-1', '😀c'], ['abc', '-9', ''], ['abc', MIN, ''], [null, '1', null]], exact);
  const text = 'abcdefghijklmnopqrstuvwxyz';
  check('left', 'si', [[text, '20', text.slice(0, 20)], [`${text}😀`, '27', `${text}😀`]], exact);
  check('right', 'si', [[text, '20', text.slice(6)], [`😀${text}`, '27', `😀${text}`]], exact);
});
test('lpad and rpad', () => {
  check('lpad', 'si', [['日本', '4', '  日本'], ['abc', '2', 'ab'], ['abc', '0', ''], ['', '2', '  '], [null, '2', null]], plain);
  check('rpad', 'si', [['日本', '4', '日本  '], ['abc', '2', 'ab'], ['abc', '3', 'abc']], plain);
  check('lpad', 'sis', [['hi', '7', 'xy', 'xyxyxhi'], ['日本😀', '6', '😀é', '😀é😀日本😀'], ['a', '3', '', 'a'], ['a😀bc', '2', 'z', 'a😀'], ['a', '3', null, null]], plain);
  check('rpad', 'sis', [['hi', '7', 'xy', 'hixyxyx'], ['日', '4', '😀é', '日😀é😀']], plain);
  assert.deepEqual(call('lpad', [Utf8, Int64], [['abc', '-1']], [0, 1]), { type: 'Utf8', rows: [''] });
  assert.equal(call('lpad', [Utf8, Int64], [['a', '2147483648']], [0, 1]), 'Execution error: lpad requested length 2147483648 too large, maximum allowed length is 2147483647');
  assert.equal(call('rpad', [Utf8, Int64], [[null, '2147483648']], [0, 1]), 'Execution error: rpad requested length 2147483648 too large, maximum allowed length is 2147483647');
});
test('strpos and find_in_set', () => {
  for (const name of ['strpos', 'instr']) check(name, 'ss', [['datafusion', 'fus', '5'], ['日😀本', '本', '3'], ['abc', 'x', '0'], ['abc', '', '1'], ['', '', '1'], [null, 'a', null], ['a', null, null]], count);
  check('find_in_set', 'ss', [['b', 'a,b,b,c', '2'], ['', 'a,,c', '2'], ['a,b', 'a,b', '0'], ['日', '😀,日', '2'], ['', '', '1'], ['x', null, null]], count);
});
test('substr', () => {
  check('substr', 'si', [['日本語', '2', '本語'], ['abc', '0', 'abc'], ['abc', '-5', 'abc'], ['abc', '4', ''], ['abc', MAX, ''], [null, '1', null]]);
  check('substring', 'sii', [['datafusion', '5', '3', 'fus'], ['a😀bc', '2', '2', '😀b'], ['alphabet', '-1', '4', 'al'], ['alphabet', '0', '1', ''], ['abc', '2', '0', ''], ['abc', '2', MAX, 'bc'], ['abc', '1', null, null]]);
  assert.equal(call('substr', [Utf8, Int64, Int64], [['abc', '1', '-1']]), 'Execution error: negative count not allowed: -1');
  assert.equal(call('substr', [Utf8, Int64], [['abc', MIN]]), `Execution error: start position overflow: ${MIN}`);
  assert.deepEqual(call('substr', [D.Dictionary(D.Int8, Utf8), Int64], [['abc', '2']], [1]), { type: 'Utf8', rows: ['bc'] });
});
test('substr_index and translate', () => {
  check('substr_index', 'ssi', [['www.apache.org', '.', '1', 'www'], ['www.apache.org', '.', '2', 'www.apache'], ['www.apache.org', '.', '-1', 'org'], ['www.apache.org', '.', '-9', 'www.apache.org'], ['www.apache.org', '.', '9', 'www.apache.org'], ['a.b', '.', '0', ''], ['a.b', '', '1', ''], ['aaaa', 'aa', '-1', ''], [null, '.', '1', null]], exact);
  check('translate', 'sss', [['twice', 'wic', 'her', 'there'], ['12345', '143', 'ax', 'a2x5'], ['日本a', '本日', 'x', 'xa'], ['a😀b', '😀b', '日', 'a日'], ['aab', 'aa', 'xy', 'xxb'], ['abc', '', 'x', 'abc'], [null, 'a', 'b', null]], (t) => (t === 'Utf8' ? t : 'Utf8View'));
});
test('agrees with DataFusion', { skip: python === '' }, () => assert.deepEqual(diffCases(cases), []));
