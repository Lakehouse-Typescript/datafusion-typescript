import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataFusionError, SessionContext } from '../../src/index.ts';

test('unsupported lambdas identify the parameter and the exact expression in the query', async () => {
  const ctx = new SessionContext({ settings: { 'sql_parser.dialect': 'databricks' } });
  await assert.rejects(ctx.sql('SELECT array_transform([1], v -> v -> v+1)').first(), (e) => {
    assert.ok(e instanceof DataFusionError);
    assert.equal(e.code, 'NOT_IMPLEMENTED');
    assert.match(e.detail, /params: One\(LambdaFunctionParameter .*Location\(1,34\)\.\.Location\(1,35\)/);
    assert.match(e.detail, /body: BinaryOp .*Location\(1,39\)\.\.Location\(1,40\).*op: Plus.*Number\("1", false\).*Location\(1,41\)\.\.Location\(1,42\)/);
    return true;
  });
  await assert.rejects(ctx.sql('SELECT (a, b) ->\n  a - b').first(), /params: Many.*Location\(2,3\).*op: Minus.*Location\(2,7\)/);
  await assert.rejects(ctx.sql('SELECT lambda x: x').first(), /syntax: LambdaKeyword/);
  assert.deepEqual(await ctx.sql('SELECT array_transform([1,2], x -> x + 1) AS v').first(), { v: [2, 3] });
});
