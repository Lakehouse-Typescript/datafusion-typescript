/* node bench/topk-text.ts. Measure Top-K separately from file decoding and planning. */
import assert from 'node:assert/strict';
import { DataType as D } from '../src/arrow/datatype.ts';
import { SortExec } from '../src/exec/sort.ts';
import { batchOf, collect, context, feed, keysOf, schemaOf } from '../test/support/exec.ts';

const n = 262144, size = 8192, fetch = 50, schema = schemaOf({ s: D.Utf8 });
const alphabet = ['x', 'a', 'é', '\ue000', '😊', '😀', '😁', '🍎', '🚲', '中'];
const ids = Array.from({ length: n }, (_, i) => (Math.imul(i, 0x9e3779b9) >>> 0).toString(36).padStart(7, '0'));
for (const [name, key, values] of [
  ['ASCII', '0', ids],
  ['Unicode', '0 desc', ids.map((s, i) => 'product/' + alphabet[i % alphabet.length] + s)],
  ['Empty minimum', '0', ids.map((s, i) => i % 8 === 0 ? '' : s)],
] as const) {
  const batches = Array.from({ length: n / size }, (_, i) => batchOf(schema, [values.slice(i * size, (i + 1) * size)]));
  const order = keysOf(schema, key), times: number[] = [];
  const expected = values.map((s) => Buffer.from(s)).sort(Buffer.compare);
  if (order[0]!.descending) expected.reverse();
  const first = expected.slice(0, fetch).map((b) => b.toString());
  for (let round = 0; round < 24; round++) {
    const { ctx } = context(), sort = new SortExec(order, feed(schema, [() => batches]).plan, { fetch });
    const start = performance.now();
    const result = await collect(sort.execute(0, ctx));
    if (round >= 7) times.push(performance.now() - start);
    assert.deepEqual(result.flatMap((b) => [...b.columns[0]!]), first);
  }
  console.log(name, times.sort((a, b) => a - b)[8]!.toFixed(3), 'ms median');
}
