import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D } from '../../src/arrow/datatype.ts';
import { StreamingTable } from '../../src/catalog/streaming.ts';
import { TestSession } from '../support/engine.ts';
import { batchOf, schemaOf } from '../support/exec.ts';

test('bounded RANGE stays within the non-null keys at both integer limits', async () => {
  for (const size of [1, 3, 64]) {
    const t = new TestSession({ 'execution.target_partitions': 1, 'execution.batch_size': size });
    for (const [type, edge, step] of [
      ['Int8', 127n, 1n], ['Int8', -128n, -1n], ['UInt8', 255n, 1n],
      ['Int64', 2n ** 63n - 1n, 1n], ['Int64', -(2n ** 63n), -1n], ['UInt64', 2n ** 64n - 1n, 1n],
    ] as const) {
      const toward = step > 0n ? 'ASC' : 'DESC', away = step > 0n ? 'DESC' : 'ASC';
      const data = [7n, 2n, 2n, 0n].map((distance, i) => `(${i}, '${edge - step * distance}')`).join(', ');
      const rows = await t.rows(`SELECT
        count(*) OVER (ORDER BY x ${toward} NULLS LAST RANGE BETWEEN CURRENT ROW AND 10 FOLLOWING),
        count(*) OVER (ORDER BY x ${toward} NULLS LAST RANGE BETWEEN 5 FOLLOWING AND 10 FOLLOWING),
        count(*) OVER (ORDER BY x ${away} NULLS FIRST RANGE BETWEEN 10 PRECEDING AND CURRENT ROW),
        count(*) OVER (ORDER BY x ${away} NULLS FIRST RANGE BETWEEN 10 PRECEDING AND 5 PRECEDING)
        FROM (SELECT i, arrow_cast(v, '${type}') x FROM (VALUES ${data}, (4,NULL), (5,NULL)) t(i,v)) ORDER BY i`);
      assert.deepEqual(rows, [
        [4, 3, 4, 3], [3, 0, 3, 0], [3, 0, 3, 0], [1, 0, 1, 0], [2, 2, 2, 2], [2, 2, 2, 2],
      ], `${type} at ${edge}, batch size ${size}`);
    }
  }
});

test('a later key from another partition cannot close an overflowing FOLLOWING frame', async () => {
  const t = new TestSession({ 'execution.target_partitions': 1, 'execution.batch_size': 2 });
  const schema = schemaOf({ x: D.Int8, g: D.Int64 });
  const order = await t.engine.sql("SELECT * FROM (SELECT arrow_cast(1, 'Int8') AS x) ORDER BY x NULLS LAST");
  assert.equal(order.kind, 'sort');
  async function* open() {
    for (const scores of [[120, 121], [122, 124], [125, 127], [null, null]]) yield batchOf(schema, [scores, [0, 1]]);
  }
  const source = new StreamingTable(schema, [{ schema, open }], { infinite: true, sortOrder: order.keys });
  t.state.catalogs.get('datafusion')!.schema('public')!.register!('scores', source);
  const query = 'SELECT x, g, count(*) OVER (PARTITION BY g ORDER BY x NULLS LAST RANGE BETWEEN CURRENT ROW AND 10 FOLLOWING) FROM scores';
  assert.match(await t.explain(query), /mode=\[Linear\]/);
  assert.deepEqual(await t.rows(query), [
    [120, 0, 3], [121, 1, 3], [122, 0, 2], [124, 1, 2], [125, 0, 1], [127, 1, 1], [null, 0, 1], [null, 1, 1],
  ]);
});
