import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType as D } from '../../src/arrow/datatype.ts';
import { DEFAULT_FORMAT, formatter, toHex } from '../../src/arrow/display.ts';
import { I64_MAX, I64_MIN } from '../../src/util/num.ts';

test('duration formatting respects the symmetric millisecond range', () => {
  const ms = formatter(D.Duration('Millisecond'));
  assert.equal(ms(I64_MIN), '<invalid>');
  assert.equal(ms(I64_MIN + 1n), '-106751991167 days -7 hours -12 mins -55.807 secs');
  assert.equal(ms(I64_MAX), '106751991167 days 7 hours 12 mins 55.807 secs');
  const iso = { ...DEFAULT_FORMAT, durationFormat: 'iso8601' as const };
  assert.equal(formatter(D.Duration('Millisecond'), iso)(I64_MIN), '<invalid>');
  assert.equal(formatter(D.Duration('Microsecond'), iso)(I64_MIN), '-PT9223372036854.775808S');
  assert.equal(formatter(D.Duration('Nanosecond'), iso)(I64_MIN), '-PT9223372036.854775808S');
});

test('binary display uses only the visible bytes of a view', () => {
  const bytes = Uint8Array.of(255, 0, 15, 16, 171, 254, 255);
  assert.equal(toHex(bytes.subarray(1, 6)), '000f10abfe');
  assert.equal(toHex(bytes.subarray(3, 3)), '');
  const all = Uint8Array.from({ length: 258 }, (_, i) => i - 1);
  assert.equal(toHex(all.subarray(1, 257)), Array.from({ length: 256 }, (_, i) => i.toString(16).padStart(2, '0')).join(''));
});
