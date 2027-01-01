import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ColumnExpr } from '../../src/logical/expr.ts';
import { sameSet } from '../../src/optimizer/predicates.ts';

test('predicate sets compare structural keys and preserve the list length check', () => {
  const x = new ColumnExpr(null, 'x'), y = new ColumnExpr(null, 'y'), copy = new ColumnExpr(null, 'x');
  assert.ok(sameSet([], []));
  assert.ok(sameSet([x, y], [copy, y]));
  assert.ok(sameSet([x, y], [y, copy]));
  assert.ok(sameSet([x, x, y], [y, y, copy]));
  assert.ok(!sameSet([x], [y]));
  assert.ok(!sameSet([x, y], [x, copy]));
  assert.ok(!sameSet([x], [copy, x]));
});
