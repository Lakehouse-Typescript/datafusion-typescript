import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, Field } from '../../src/arrow/datatype.ts';
import { jsonFunctions } from '../../src/functions/spark/json.ts';
import { sparkSession, type Cell } from '../support/spark.ts';

const text = (s: string): string => `'${s.replaceAll("'", "''")}'`;
/** What `json_tuple` gives for the member `a`. Null when the text as a whole is not accepted. */
async function member(json: readonly string[]): Promise<{ readonly whole: boolean; readonly a: Cell }[]> {
  const rows = await sparkSession().rows(`SELECT t IS NOT NULL, t['c0'] FROM (SELECT i, json_tuple(s, 'a') AS t FROM (VALUES ${json.map((s, i) => `(${i}, ${text(s)})`).join(', ')}) AS v(i, s)) ORDER BY i`);
  return rows.map(([whole, a]) => ({ whole: whole as boolean, a: a as Cell }));
}

test('members of an object', async () => {
  const s = sparkSession();
  assert.deepEqual(await s.rows(`SELECT t['c0'], t['c1'], t['c2'], t IS NULL FROM (SELECT json_tuple(column2, 'x', column3, 'é') AS t, column1 AS i FROM VALUES
    (0, '{"x": 1, "y": "b", "é": [1, 2]}', 'y'), (1, '{"x": null}', 'x'), (2, NULL, 'x'), (3, '[1]', 'x'), (4, '{"x": "1"}', NULL), (5, '{}', 'x')) ORDER BY i`), [
    ['1', 'b', '[1,2]', false], [null, null, null, false], [null, null, null, true], [null, null, null, true], ['1', null, null, false], [null, null, null, false],
  ]);
  assert.deepEqual((await s.rows(`SELECT arrow_typeof(json_tuple('{}', 'a', 'b'))`))[0], ['Struct("c0": Utf8, "c1": Utf8)']);
  const [f] = jsonFunctions, fields = [new Field('json', D.Utf8, false), new Field('f', D.Utf8, false)];
  assert.equal(f!.returnField!({ fields, types: [D.Utf8, D.Utf8], scalars: [null, null] }).nullable, true);
  await assert.rejects(s.rows(`SELECT json_tuple('{}')`), /json_tuple requires at least 2 arguments \(json_string, field1\), got 1/);
});

test('values are written in compact form', async () => {
  const cases: Readonly<Record<string, Cell>> = {
    '"text"': 'text', '"\\u00e9\\n\\"\\ud83d\\ude80\\/"': 'é\n"\u{1F680}/', true: 'true', 'false ': 'false', null: null, ' [ 1 , { "b" : "x\\ty" , "a" : null } , [ ] ] ': '[1,{"b":"x\\ty","a":null},[]]',
    '{"b": 1, "a": 2, "b": 3}': '{"b":3,"a":2}', '["\\u0001\\u001f\\b\\f\\u007f/é"]': '["\\u0001\\u001f\\b\\f\u007f/é"]', '{"\\u0061": {}}': '{"a":{}}',
    // Integers stay as they are in 64 bits. Beyond, and with a dot or an exponent, they are floats.
    0: '0', '-0': '-0.0', '-1': '-1', '18446744073709551615': '18446744073709551615', '18446744073709551616': '1.8446744073709552e+19', '-9223372036854775808': '-9223372036854775808', '-9223372036854775809': '-9.223372036854776e+18',
    1.0: '1', '1.0': '1.0', '1.50': '1.5', 1e2: '100', '1e2': '100.0', '1E+2': '100.0', '1e16': '1e+16', '1e15': '1000000000000000.0', '1.5e-7': '1.5e-7', '0.00001': '0.00001', '0.000001': '1e-6', '-0.0': '-0.0', '0e999': '0.0',
    '1e308': '1e+308', '1.7976931348623157e308': '1.7976931348623157e+308', '5e-324': '5e-324', '1e-400': '0.0', '1e-99999999999': '0.0', '0e99999999999': '0.0', '3.14159265358979323846264338327950288': '3.141592653589793',
    [`{${Array.from({ length: 30 }, (_, i) => `"k${i}":${i}`).join(', ')}, "k0": 7, "k29": 8, "k30": 9}`]: `{"k0":7,${Array.from({ length: 28 }, (_, i) => `"k${i + 1}":${i + 1}`).join(',')},"k29":8,"k30":9}`,
    '["\u2028"]': '["\u2028"]',
  };
  const got = await member(Object.keys(cases).map((v) => `{"a":${v}}`));
  assert.deepEqual(Object.fromEntries(Object.keys(cases).map((v, i) => [v, got[i]!.a])), cases);
  assert.ok(got.every((g) => g.whole));
  assert.deepEqual((await member(['{"a":1,"a":"2"}', '{"a":1,"a":null}', '\t{\r\n"a" : 7 } '])).map((g) => g.a), ['2', null, '7']);
});

test('texts that are not JSON', async () => {
  const bad = ['01', '1.', '.5', '+1', '-', '1e', '1e+', '1e309', '1e99999999999', 'NaN', 'nul', 'tru', "'x'", '"x', '"\\x"', '"\\ud800"', '"\\udc00\\ud800"', '"\\ud800\\u0041"', '"\\u12g4"', '"a\nb"', '[1,]', '[1 2]', '[', '{"b"}', '{"b":1,}', '{b:1}', '\u00a01'];
  const texts = [...bad.map((v) => `{"a":${v}}`), '', ' ', '{', '{"a":1}x', '{"a":1}{}', '{"a":1,}', '1', '"a"', 'null', '\uFEFF{"a":1}'];
  assert.deepEqual((await member(texts)).flatMap((g, i) => (g.whole ? [texts[i]] : [])), []);
  // A bad value elsewhere counts too, and so does nesting that is too deep.
  assert.equal((await member(['{"a":1,"b":01}']))[0]!.whole, false);
  const nested = (n: number): string => `{"a":${'['.repeat(n)}${']'.repeat(n)}}`;
  assert.deepEqual((await member([nested(126), nested(127)])).map((g) => g.whole), [true, false]);
});

test('names from a column', async () => {
  assert.deepEqual(await sparkSession().rows(`SELECT t['c0'], t['c1'] FROM (SELECT json_tuple('{"a":1,"b":[2]}', n, arrow_cast(m, 'Utf8View')) AS t, i FROM (VALUES (0, 'a', 'b'), (1, 'b', 'c'), (2, NULL, 'a')) AS v(i, n, m)) ORDER BY i`), [['1', '[2]'], ['[2]', null], [null, '1']]);
});
