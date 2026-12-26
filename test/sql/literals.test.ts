import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataFusionError, SessionContext } from '../../src/index.ts';
import { tokenize } from '../../src/sql/lexer.ts';

test('encoded strings decode Unicode scalars and ASCII byte escapes', async () => {
  const ctx = new SessionContext();
  const q = "SELECT E'\\u0041\\U0001f600\\x42\\103\\450\\xZ''s' AS s";
  assert.deepEqual(await ctx.sql(q).first(), { s: "A😀BC(xZ's" });
  for (const escape of ['\\x0', '\\x80', '\\377', '\\0', '\\u0000', '\\uD800', '\\U00110000', '\\uff']) {
    await assert.rejects(ctx.sql("SELECT E'" + escape + "'").first(), (e) => {
      assert.ok(e instanceof DataFusionError);
      assert.equal(e.code, 'SQL_PARSE');
      assert.match(e.message, /Unterminated encoded string literal at Line: 1, Column: 8/);
      return true;
    });
  }
});

test('Unicode strings distinguish malformed escapes from unsupported values', async () => {
  const ctx = new SessionContext();
  assert.equal(tokenize("U&'\\0041\\+01F600''s\\\\'")[0]!.value, "A😀's\\");
  await assert.rejects(ctx.sql("SELECT U&'\\+01F600'").first(), /Unsupported Value 'UnicodeStringLiteral\("😀"\)'/);
  for (const [sql, text] of [
    ["SELECT U&'\\+110000'", 'Invalid unicode character: 110000 at Line: 1, Column: 19'],
    ["SELECT U&'\\D800'", 'Invalid unicode character: d800 at Line: 1, Column: 16'],
    ["SELECT U&'a\\12'", "Invalid hex digit in escaped unicode string: ' at Line: 1, Column: 16"],
    ["SELECT U&'a\n😀\\z'", 'Invalid hex digit in escaped unicode string: z at Line: 2, Column: 4'],
    ["SELECT U&'\\", 'Unexpected EOF while parsing hex digit in escaped unicode string. at Line: 1, Column: 12'],
    ["SELECT U&'abc", 'Unterminated unicode encoded string literal at Line: 1, Column: 14'],
  ] as const) {
    await assert.rejects(ctx.sql(sql).first(), (e) => {
      assert.ok(e instanceof DataFusionError);
      assert.equal(e.code, 'SQL_PARSE');
      assert.equal(e.detail, 'TokenizerError("' + text + '")');
      return true;
    });
  }
});
