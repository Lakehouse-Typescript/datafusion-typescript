import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataFusionError, isDataFusionError } from '../src/error-catalog.ts';

test('DataFusionError matches by class and code', () => {
  const error: unknown = new DataFusionError('PLAN', 'Invalid projection');
  assert.equal(isDataFusionError(error, 'SCHEMA'), false);
  assert.equal(isDataFusionError(error, 'SCHEMA', 'PLAN'), true);
  assert.ok(isDataFusionError(error, 'PLAN'));
  const actual: 'PLAN' = error.code;
  assert.equal(actual, 'PLAN');
  assert.ok(isDataFusionError(error));
  assert.equal(isDataFusionError({ code: 'PLAN' }), false);
  assert.equal(isDataFusionError(null), false);
});
