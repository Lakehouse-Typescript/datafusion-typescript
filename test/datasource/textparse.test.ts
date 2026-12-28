import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType as D } from '../../src/arrow/datatype.ts';
import { StringColumn } from '../../src/datasource/textparse.ts';

test('short text dictionary keeps byte boundaries across buffer growth and batches', () => {
  const column = new StringColumn(D.Utf8, true);
  const labels = ['', 'x', 'x\0', 'x\0\0', 'x\0\0\0', 'aé', '💡', 'éabc', '東京', 'Örebro', 'München', '123456789'];
  const values = [...labels, ...Array.from({ length: 1500 }, (_, i) => String(i).padStart(8, '0')), ...labels];
  for (const cells of [values, values.toReversed()]) {
    const b = Buffer.from('prefix' + cells.join('')).subarray(6);
    const P = new Int32Array(2 * cells.length + 1);
    const valid = new Uint8Array(cells.length);
    let end = 0;
    cells.forEach((cell, i) => {
      P[2 * i + 1] = end;
      end += Buffer.byteLength(cell);
      P[2 * i + 2] = end;
      valid[i] = i % 31 === 12 ? 0 : 1;
    });
    const result = column.read({ b, P, base: 1, step: 2, n: cells.length, valid, ascii: false });
    assert.deepEqual([...result], cells.map((cell, i) => valid[i] ? cell : null));
  }
});
