import assert from 'node:assert/strict';
import { test } from 'node:test';
import { sparkFunctions } from '../../src/functions/spark/index.ts';
import { TestSession } from '../support/engine.ts';

const one = async (s: TestSession, sql: string): Promise<unknown> => (await s.rows(`SELECT ${sql}`))[0]![0];

test('a session has the Spark functions only when it asks for them', async () => {
  const plain = new TestSession(), spark = new TestSession();
  spark.state.useSparkFunctions();
  // The day of the week counts from 1 in Spark. Its `concat` keeps a NULL, and `substring` may count from the end.
  for (const [sql, builtin, ours] of [[`concat('a', NULL)`, 'a', null], [`EXTRACT(dow FROM DATE '2026-12-23')`, 3, 4], [`substring('Spark' FROM -2)`, 'Spark', 'rk'], [`substr('Spark', -2)`, 'Spark', 'rk']] as const) assert.deepEqual([await one(plain, sql), await one(spark, sql)], [builtin, ours], sql);
  await assert.rejects(plain.rows(`SELECT luhn_check('0')`), /Invalid function 'luhn_check'/);
  assert.equal(await one(spark, 'abs(-1)'), 1);
});

test('the functions stay when the time zone changes', async () => {
  const s = new TestSession();
  s.state.useSparkFunctions();
  for (const zone of ['+02:00', 'America/New_York']) {
    await s.rows(`SET datafusion.execution.time_zone = '${zone}'`);
    assert.equal(await one(s, `concat('a', NULL)`), null, zone);
    assert.equal(await one(s, `EXTRACT(dow FROM DATE '2026-12-23')`), 4, zone);
    assert.equal(await one(s, 'arrow_typeof(now())'), `Timestamp(ns, "${zone}")`);
  }
});

test('names and aliases are unique', () => {
  const names = [...sparkFunctions.scalar, ...sparkFunctions.aggregate].flatMap((f) => [f.name, ...(f.aliases ?? [])]);
  assert.equal(new Set(names).size, names.length);
});
