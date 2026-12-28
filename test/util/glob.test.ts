import assert from 'node:assert/strict';
import { test } from 'node:test';
import { globRegExp } from '../../src/util/glob.ts';

test('hyphens are literal in file names and at either edge of a character class', () => {
  const files = ['orders-1.csv', 'orders_A.csv', 'orders+2.csv', 'orders.3.csv'];
  for (const pattern of ['orders[-_]?.csv', 'orders[_-]?.csv', 'orders[!--.]?.csv']) {
    const expected = pattern.includes('!') ? ['orders_A.csv', 'orders+2.csv'] : files.slice(0, 2);
    assert.deepEqual(files.filter(name => globRegExp(pattern).test(name)), expected, pattern);
  }
  const nested = globRegExp('**/part-(a+b)-?.parquet');
  assert.ok(nested.test('part-(a+b)-📦.parquet'));
  assert.ok(nested.test('year-2026/month-01/part-(a+b)-x.parquet'));
  assert.ok(!nested.test('part-ab-x.parquet'));
});

test('glob ranges use Unicode scalar order across the BMP boundary', () => {
  const files = ['x', '\ue000', '\uffff', '𐀀', '😀', '😁'];
  assert.deepEqual(files.filter(c => globRegExp('[\ue000-😀]').test(c)), files.slice(1, 5));
  assert.deepEqual(files.filter(c => globRegExp('[😀-\ue000]').test(c)), []);
  assert.deepEqual(files.filter(c => globRegExp('[!😀-\ue000]').test(c)), files);
});

test('invalid wildcard syntax still reports the position as a DataFusion error', () => {
  for (const pattern of ['orders-[', 'orders-***', 'orders-**.parquet']) {
    assert.throws(() => globRegExp(pattern), { code: 'EXTERNAL', message: /Pattern syntax error near position/ });
  }
});
