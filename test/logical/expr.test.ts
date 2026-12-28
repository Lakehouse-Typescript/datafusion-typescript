import assert from 'node:assert/strict';
import { test } from 'node:test';
import { BinaryExpr, ColumnExpr, type Expr } from '../../src/logical/expr.ts';

test('binary column names preserve operand order on deep left and right chains', () => {
  const a = new ColumnExpr(null, 'a'), b = new ColumnExpr(null, 'b');
  let left: Expr = a, right: Expr = b;
  const n = 12000;
  for (let i = 0; i < n; i++) {
    left = new BinaryExpr(left, 'OR', b);
    right = new BinaryExpr(a, 'AND', right);
  }
  assert.equal(left.outName, 'a' + ' OR b'.repeat(n));
  assert.equal(right.schemaName(), 'a AND '.repeat(n) + 'b');
  assert.equal(new BinaryExpr(left, '=', right.alias('flag')).outName, left.outName + ' = flag');
});
