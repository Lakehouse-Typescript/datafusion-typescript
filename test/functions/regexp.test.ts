import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, type DataType } from '../../src/arrow/datatype.ts';
import { regexpFunctions } from '../../src/functions/regexp.ts';
import { compileRegex, forEachMatch, regexIsMatch, regexReplacer } from '../../src/util/regex.ts';
import { diffCases, python, runOurs, type FnCase } from '../support/oracle.ts';

const { Utf8, LargeUtf8, Utf8View, Int64, Int32 } = D;
const cases: FnCase[] = [];
type Cell = string | null;
/** The rows of a call, or its error message. Every call is also compared with the real DataFusion when that is available. */
function call(name: string, types: DataType[], rows: Cell[][], constants: number[] = []): { type: string; rows: Cell[] } | string {
  const c: FnCase = { fn: regexpFunctions.find((f) => f.name === name)!, types, rows, constants };
  cases.push(c);
  const r = runOurs(c);
  return 'error' in r ? r.error : r;
}
/** Checks a function of texts and Int64 values, given as rows of arguments and result, with columns and with constants. */
function check(name: string, shape: string, table: Cell[][], type: (t: string) => string): void {
  for (const [t, label] of [[Utf8, 'Utf8'], [LargeUtf8, 'LargeUtf8'], [Utf8View, 'Utf8View']] as const) {
    const types = [...shape].map((s) => (s === 's' ? t : Int64)), rows = table.map((r) => r.slice(0, -1)), want = table.map((r) => r.at(-1)!);
    assert.deepEqual(call(name, types, rows), { type: type(label), rows: want }, `${name} on ${label}`);
    const rest = types.map((_, i) => i).slice(1);
    for (const [i, r] of rows.entries()) assert.deepEqual(call(name, types, [r, r], rest), { type: type(label), rows: [want[i]!, want[i]!] }, `${name} on ${label} with constants ${JSON.stringify(r)}`);
  }
}
/** The error text of a pattern, or null when it compiles. */
const errorOf = (pattern: string, flags?: string): string | null => { try { compileRegex(pattern, flags); return null; } catch (e) { return (e as Error).message; } };
const spans = (pattern: string, s: string): [number, number][] => { const out: [number, number][] = []; forEachMatch(compileRegex(pattern), s, 0, (m) => { out.push([m.index, m.index + m[0].length]); }); return out; };
const first = (pattern: string, s: string): (string | undefined)[] | null => { const m = compileRegex(pattern).exec(s); return m && [...m]; };

test('regexp_like', () => {
  check('regexp_like', 'ss', [['Köln', '[a-zA-Z]ö[a-zA-Z]{2}', 'true'], ['abc', '^b', 'false'], ['abc', '', 'true'], [null, 'a', null], ['a', null, null]], () => 'Boolean');
  check('regexp_like', 'sss', [['aBc', '(b|d)', 'i', 'true'], ['a\nb', '^b$', 'm', 'true'], ['abc', 'B', null, 'false'], ['abc', 'b', '', 'true']], () => 'Boolean');
  assert.equal(call('regexp_like', [Utf8, Utf8, Utf8], [['a', 'a', 'g']], [0, 1, 2]), 'Error during planning: regexp_like() does not support the "global" option');
});
test('regexp_match', () => {
  const list = (t: string): string => `List(${t})`;
  check('regexp_match', 'ss', [['foobarbequebaz', '(bar)(beque)', '[bar, beque]'], ['foobarbequebaz', 'barb..', '[barbeq]'], ['abc', 'x', null], ['abc', '(a)|(b)', '[a]'], ['abc', '', '[]'], [null, 'a', null]], list);
  check('regexp_match', 'sss', [['ABC', '(b)', 'i', '[B]'], ['abc', '(b)', null, '[b]']], list);
  assert.equal(call('regexp_match', [Utf8, Utf8], [['a', '(']]), 'Execution error: Regular expression did not compile: regex parse error:\n    (\n    ^\nerror: unclosed group');
});
test('regexp_replace', () => {
  check('regexp_replace', 'sss', [['foobarbaz', 'b(..)', 'X\\1Y', 'fooXarYbaz'], ['foobarbaz', 'b(..)', 'X${1}Y$$', 'fooXarY$baz'], ['ab', '(?P<x>a)', '$x$x$xy', 'aab'], ['a', 'a', '$&$`', '$&$`'], [null, 'a', 'b', null], ['a', 'a', null, null]], (t) => t);
  check('regexp_replace', 'ssss', [['foobarbaz', 'b(..)', 'X\\1Y', 'g', 'fooXarYXazY'], ['ABC', '(b)', '<$1>', 'gi', 'A<B>C'], ['abc', 'x*', '-', 'g', '-a-b-c-'], ['日😀', '', '|', 'g', '|日|😀|'], ['aXa', 'x', '-', 'i', 'a-a']], (t) => t);
  const dict = D.Dictionary(Int32, Utf8);
  assert.deepEqual(call('regexp_replace', [dict, Utf8, Utf8], [['aa', 'a', 'b'], ['ca', 'a', 'b'], ['aa', 'a', 'b']], [1, 2]), { type: 'Dictionary(Int32, Utf8)', rows: ['ba', 'cb', 'ba'] });
  assert.deepEqual(call('regexp_replace', [dict, Utf8, Utf8], [['aa', 'a', 'b']], [1]), { type: 'Utf8', rows: ['ba'] });
  assert.deepEqual(call('regexp_replace', [Int64, Utf8, Utf8], [['121', '1', 'x']]), { type: 'Utf8View', rows: ['x21'] });
  assert.match(call('regexp_replace', [Utf8, Utf8], [['a', 'b']]) as string, /regexp_replace expects 3 or 4 arguments, got 2/);
});
test('regexp_count and regexp_instr', () => {
  const int = (): string => 'Int64';
  check('regexp_count', 'ss', [['abcAbAbc', 'abc', '1'], ['日本日', '日', '2'], ['abc', '', '4'], ['abc', null, null]], int);
  check('regexp_count', 'ssi', [['abcabc', 'abc', '2', '1'], ['😀a😀a', 'a', '3', '1'], ['abc', '', '4', '1'], ['abc', '', '5', '0'], ['abc', 'a', null, null]], int);
  check('regexp_count', 'ssis', [['abcAbAbc', 'abc', '1', 'i', '2']], int);
  check('regexp_instr', 'ss', [['ABCDEF', 'C(.)(..)', '3'], ['日😀b', 'b', '3'], ['abc', 'x', '0']], int);
  check('regexp_instr', 'ssii', [['abcabcabc', 'abc', '1', '3', '7'], ['abcabcabc', 'abc', '2', '1', '4'], ['abc', 'b', '9', '1', '0']], int);
  check('regexp_instr', 'ssiisi', [['ABCDEF', 'c(.)(..)', '1', '1', 'i', '2', '5'], ['ABCDEF', 'C(.)(x)?', '1', '1', '', '2', '0'], ['ab', 'b', '1', '1', '', '7', '0']], int);
  assert.equal(call('regexp_count', [Utf8, Utf8, Int64], [['a', 'a', '0']]), 'Execution error: regexp_count() requires start to be 1 based');
  assert.equal(call('regexp_instr', [Utf8, Utf8, Int64], [['a', 'a', '0']]), 'Execution error: regexp_instr() requires start to be 1-based');
  assert.equal(call('regexp_instr', [Utf8, Utf8, Int64, Int64], [['a', 'a', '1', '0']]), 'Execution error: N must be 1 or greater');
});

test('patterns follow the syntax of the Rust crate', () => {
  const yes: [string, string][] = [
    ['(?i)straße', 'STRAẞE'], ['(?i:a)b', 'Ab'], ['a(?-i:B)', 'aB'], ['(?s).', '\n'], ['(?m)^b$', 'a\nb\nc'], ['(?x) a b # note\n c', 'abc'], ['(?R)(?m)^b$', 'a\r\nb\r\n'],
    ['^[[:alpha:]]+$', 'abc'], ['^[[:^digit:]]$', 'x'], ['^\\d$', '٣'], ['^\\w+$', 'é日_1'], ['^\\s$', '\u00a0'], ['\\bé\\b', 'a é b'], ['(?-u:\\b)a', 'éa'], ['\\Aa\\z', 'a'],
    ['^[a-z&&[^aeiou]]$', 'b'], ['^[a-z--c]$', 'b'], ['^[a-c~~b-d]$', 'd'], ['^\\x{1F600}\\x41\\u00e9$', '😀Aé'], ['^\\pL\\p{Lu}\\p{greek}$', 'aAσ'], ['^\\p{ old-persian }$', '𐎠'], ['^[]a]$', ']'], ['^[^]a]$', 'b'], ['^[-a]+$', '-a'],
    ['^a**$', 'aa'], ['^a{ 2 , 3 }$', 'aaa'], ['\\<b\\>', 'a b'], ['\\b{start}b', 'a b'], ['^\\%\\_\\-$', '%_-'], ['(?i)^[^k]$', 's'], ['(?i)^[\\pL&&\\p{ascii}]$', 'ſ'], ['^(?:)$', ''],
  ];
  for (const [p, s] of yes) assert.ok(regexIsMatch(compileRegex(p), s), `${p} matches ${JSON.stringify(s)}`);
  const no: [string, string][] = [['.', '\n'], ['a$', 'a\n'], ['(?-u:\\w)', 'é'], ['(?-u)\\d', '٣'], ['(?i)[^k]', '\u212a'], ['(?i-u)k', '\u212a'], ['^[a-z--c]$', 'c'], ['\\Bé\\B', ' é '], ['a(?i)b|c', 'A']];
  for (const [p, s] of no) assert.ok(!regexIsMatch(compileRegex(p), s), `${p} does not match ${JSON.stringify(s)}`);
  assert.ok(regexIsMatch(compileRegex('B', 'i'), 'abc'));
  assert.equal(compileRegex('same', 'i'), compileRegex('same', 'i'));
});
test('matches are found as in Rust', () => {
  assert.deepEqual(spans('a*', 'baac'), [[0, 0], [1, 3], [4, 4]]);
  assert.deepEqual(spans('(?m)$', 'a😀\nb'), [[3, 3], [5, 5]]);
  assert.deepEqual(spans('\\B', '😀'), [[0, 0], [2, 2]]);
  assert.deepEqual(first('(?:(a)|b)*', 'ab'), ['ab', 'a']);
  assert.deepEqual(first('(?:(\\d*))?x', 'x'), ['x', '']);
  assert.deepEqual(first('(?:x*?)+', 'xx'), ['']);
  assert.deepEqual(first('(|a)*', 'aaa'), ['', '']);
  assert.deepEqual(first('(?U)(a+)(a*?)', 'aaa'), ['aaa', 'a', 'aa']);
  assert.equal(regexReplacer(compileRegex('(?:(a)|b)*c'), '<$1>', true)('abc-bc'), '<a>-<>');
  assert.equal(regexReplacer(compileRegex('(.)(.)'), '$2$1$', true)('abcde'), 'ba$dc$e');
});
test('nested repetitions take linear time', () => {
  const text = `${'a'.repeat(3000)}!`;
  for (const p of ['^(a+)+$', '^([a-z]+\\s?)+$', '^(?:\\w*\\s*)*$', '^(a+|b)*$']) {
    assert.ok(!regexIsMatch(compileRegex(p), text), p);
    assert.ok(regexIsMatch(compileRegex(p), 'aaa'), p);
  }
  assert.deepEqual(first('(a+)+', 'baab'), ['aa', 'aa']);
});
test('patterns are refused with the messages of the Rust crate', () => {
  const mark = (p: string, line: string, message: string): string => `regex parse error:\n    ${p}\n    ${line}\nerror: ${message}`;
  const bad: [string, string, string][] = [
    ['a(b', ' ^', 'unclosed group'], ['a)', ' ^', 'unopened group'], ['*a', '^', 'repetition operator missing expression'], ['a{2,1}', ' ^^^^^', 'invalid repetition count range, the start must be <= the end'], ['a{x}', '  ^', 'repetition quantifier expects a valid decimal'], ['a{1', ' ^^', 'unclosed counted repetition'],
    ['(?=a)', '^^^', 'look-around, including look-ahead and look-behind, is not supported'], ['(?<!a)', '^^^^', 'look-around, including look-ahead and look-behind, is not supported'], ['(a)\\1', '   ^^', 'backreferences are not supported'], ['日\\q', ' ^^', 'unrecognized escape sequence'],
    ['[a', '^', 'unclosed character class'], ['[z-a]', ' ^^^', 'invalid character class range, the start must be <= the end'], ['[a-\\d]', '   ^^', 'invalid range boundary, must be a literal'], ['\\p{Foo}', '^^^^^^^', 'Unicode property not found'], ['\\p{sc=Foo}', '^^^^^^^^^^', 'Unicode property value not found'],
    ['(?ii)a', '  ^^', 'duplicate flag'], ['(?P<n>a)(?P<n>b)', '    ^       ^', 'duplicate capture group name'], ['(?y)', '  ^', 'unrecognized flag'], ['\\x{110000}', '   ^^^^^^', 'hexadecimal literal is not a Unicode scalar value'], ['(?-u).', '     ^', 'pattern can match invalid UTF-8'], ['a\\', ' ^', 'incomplete escape sequence, reached end of pattern prematurely'],
  ];
  for (const [p, line, message] of bad) assert.equal(errorOf(p), mark(p, line, message));
  const rule = '~'.repeat(79);
  assert.equal(errorOf('ab\n(c'), `regex parse error:\n${rule}\n1: ab\n2: (c\n   ^\n${rule}\nerror: unclosed group`);
  assert.equal(errorOf('(b', 'i'), mark('(?i)(b', '    ^', 'unclosed group'));
  assert.equal(errorOf('a{5}'.repeat(3) + '{5}'.repeat(12)), 'Compiled regex exceeds size limit of 10485760 bytes.');
});
test('agrees with DataFusion', { skip: python === '' }, () => assert.deepEqual(diffCases(cases), []));
