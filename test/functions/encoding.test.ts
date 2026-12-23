import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, type DataType } from '../../src/arrow/datatype.ts';
import { encodingFunctions } from '../../src/functions/encoding.ts';
import { diffCases, python, runOurs, type FnCase } from '../support/oracle.ts';

const { Utf8, LargeUtf8, Utf8View, Binary, LargeBinary, BinaryView } = D;
const cases: FnCase[] = [];
type Cell = string | null;
/** Applies `encode` or `decode` with a constant format. Every call is also compared with the real DataFusion when that is available. */
function call(name: string, format: string | null, values: Cell[], type: DataType = Utf8, constants = [1]): { type: string; rows: Cell[] } | string {
  const c: FnCase = { fn: encodingFunctions.find((f) => f.name === name)!, types: [type, Utf8], rows: values.map((v) => [v, format]), constants };
  cases.push(c);
  const r = runOurs(c);
  return 'error' in r ? r.error : r;
}
const failure = (values: string, format: string, constant: boolean): string => call('decode', format, [values], Utf8, constant ? [0, 1] : [1]) as string;

test('encode', () => {
  assert.deepEqual(call('encode', 'base64', ['Azure', 'ab', 'abc', '', '日', null]), { type: 'Utf8', rows: ['QXp1cmU', 'YWI', 'YWJj', '', '5pel', null] });
  assert.deepEqual(call('encode', 'base64pad', ['Azure', 'a', 'abc']), { type: 'Utf8', rows: ['QXp1cmU=', 'YQ==', 'YWJj'] });
  assert.deepEqual(call('encode', 'hex', ['Azure', '日', '']), { type: 'Utf8', rows: ['417a757265', 'e697a5', ''] });
});
test('decode', () => {
  for (const format of ['base64', 'base64pad']) assert.deepEqual(call('decode', format, ['QXp1cmU', 'QXp1cmU=', 'YQ==', 'YQ', 'YQ=', '', null]), { type: 'Binary', rows: ['Azure', 'Azure', 'a', 'a', 'a', '', null] });
  assert.deepEqual(call('decode', 'hex', ['417a757265', '417A757265', '', null]), { type: 'Binary', rows: ['Azure', 'Azure', '', null] });
});
test('result types', () => {
  for (const [t, encoded, decoded] of [[LargeUtf8, 'LargeUtf8', 'LargeBinary'], [Utf8View, 'Utf8', 'Binary'], [Binary, 'Utf8', 'Binary'], [LargeBinary, 'LargeUtf8', 'LargeBinary'], [BinaryView, 'Utf8', 'Binary'], [D.Dictionary(D.Int32, Utf8), 'Utf8', 'Binary']] as const) {
    assert.deepEqual(call('encode', 'hex', ['61'], t), { type: encoded, rows: ['3631'] });
    assert.deepEqual(call('decode', 'hex', ['61'], t), { type: decoded, rows: ['a'] });
  }
});
test('bad input', () => {
  const base64: [string, string][] = [
    ['YWJj?A', 'Invalid symbol 63, offset 4.'], ['YWJjZ', 'Invalid input length: 5'], ['YWJjZB', "Invalid last symbol 0x42 ('B') at offset 5, decoded as 0b00000001."], ['Y===', 'Invalid symbol 61, offset 1.'],
    ['YWJj=ZA=', 'Invalid symbol 61, offset 4.'], ['YWJjZA===', 'Invalid symbol 61, offset 6.'], ['YW=j', 'Invalid symbol 61, offset 2.'], ['YWJjZA\n', 'Invalid symbol 10, offset 6.'], ['é', 'Invalid symbol 195, offset 0.'],
  ];
  for (const [text, message] of base64) {
    assert.equal(failure(text, 'base64', true), `Execution error: Failed to decode value using base64: ${message}`);
    assert.equal(failure(text, 'base64pad', true), `Execution error: Failed to decode value using base64pad: ${message}`);
    assert.equal(failure(text, 'base64', false), `Execution error: Failed to decode from base64: DecodeError: ${message}`);
  }
  for (const [text, message] of [['abc', 'Odd number of digits'], ['zz', "Invalid character 'z' at position 0"], ['a\n', "Invalid character '\\n' at position 1"], ["a'", "Invalid character '\\'' at position 1"]] as const) {
    assert.equal(failure(text, 'hex', true), `Execution error: Failed to decode value using hex: ${message}`);
    assert.equal(failure(text, 'hex', false), `Execution error: Failed to decode from hex: ${message}`);
  }
});
test('the format must be a known constant', () => {
  assert.equal(call('encode', null, ['a']), 'Execution error: Encoding must be a non-null string');
  assert.equal(call('encode', 'rot13', ['a']), "Error during planning: There is no built-in encoding named 'rot13', currently supported encodings are: base64, base64pad, hex");
  assert.equal(call('decode', 'hex', ['61'], Utf8, []), 'This feature is not implemented: Encoding must be a scalar; array specified encoding is not yet supported');
});
test('agrees with DataFusion', { skip: python === '' }, () => assert.deepEqual(diffCases(cases, true), []));
