import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D } from '../../src/arrow/datatype.ts';
import { type SortColumn, sortIndices } from '../../src/arrow/sort.ts';
import { type Raw, Vector } from '../../src/arrow/vector.ts';
import { sortInSteps } from '../../src/exec/sort-steps.ts';
import { TaskContext } from '../../src/physical/plan.ts';
import { SessionContext, f } from '../../src/index.ts';

let seed = 7;
const random = (): number => { seed = (Math.imul(seed, 1103515245) + 12345) & 0x7fffffff; return seed / 0x7fffffff; };
const pick = <T>(xs: readonly T[]): T => xs[Math.floor(random() * xs.length)]!;
const N = 200_000, WORDS = ['', 'a', 'ab', 'b', '\ud83d\ude00', '\uffee', '\ue000x', 'z\ud83d\ude00', '\u00e9'];
const column = (type: D, make: () => Raw, nulls: boolean): Vector => Vector.from(type, Array.from({ length: N }, () => (nulls && random() < 0.1 ? null : make())));

test('sorting in steps gives the same order as sorting at once', async () => {
  const { state } = new SessionContext(), ctx = new TaskContext(state, state.functionSession());
  const makers: readonly (readonly [D, () => Raw])[] = [
    [D.Utf8, () => pick(WORDS) + pick(WORDS) + Math.floor(random() * 1e6).toString(36)], [D.Utf8, () => pick(WORDS)], [D.Utf8, () => 'same'],
    [D.Float64, () => pick([0, -0, NaN, Infinity, -Infinity, 1.5, random() * 100])], [D.Int32, () => Math.floor(random() * 5)], [D.Decimal128(38, 2), () => BigInt(Math.floor(random() * 1000)) * 10n ** 20n],
    [D.Int64, () => Math.floor(random() * 1e12)],
  ];
  for (let i = 0; i < 12; i++) {
    const cols: SortColumn[] = Array.from({ length: 1 + (i % 3) }, () => { const [type, make] = pick(makers); return { values: column(type, make, random() < 0.5), descending: random() < 0.5, nullsFirst: random() < 0.5 }; });
    assert.deepEqual(await sortInSteps(cols, N, ctx), sortIndices(cols, N), cols.map((c) => `${c.values.type.kind} ${c.descending} ${c.nullsFirst}`).join());
  }
});
test('many first rows are the first rows of all', async () => {
  const ctx = new SessionContext({ settings: { 'execution.target_partitions': 4 } });
  const t = ctx.fromRows(Array.from({ length: 150_000 }, (_, i) => ({ i, s: pick(WORDS) + pick(WORDS), x: pick([0, -0, NaN, 1, 2, null]), n: Math.floor(random() * 1e5) })));
  const all = await t.select((r) => ({ ...r, h: f.md5(r.s) })).cache();
  for (const by of [['s', 'i'], ['n', 'i'], ['x', 's', 'i'], ['h', 'i']] as const) for (const [limit, offset] of [[1900, 0], [2000, 1], [50_000, 100], [149_999, 0], [200_000, 0]] as const) for (const down of [false, true]) {
    const sorted = all.sort((r) => by.map((k) => (down ? r[k].desc() : r[k].asc())));
    const want = (await sorted.toColumns()).i.slice(offset, offset + limit);
    assert.deepEqual((await sorted.limit(limit, offset).toColumns()).i, want, `${by.join()} ${limit} ${offset} ${down}`);
  }
  // Rows that are equal in all keys come in the order in which they were read.
  const one = new SessionContext().fromRows(Array.from({ length: 100_000 }, (_, i) => ({ i, k: i % 3 })));
  assert.deepEqual((await one.sort('k').limit(40_000).toColumns()).i, [0, 1].flatMap((k) => Array.from({ length: 33_334 }, (_, i) => i * 3 + k)).slice(0, 40_000));
});
test('many first rows need memory for them', async () => {
  const query = "SELECT * FROM (SELECT value, md5(CAST(value AS VARCHAR)) AS s FROM generate_series(1, 300000)) ORDER BY s LIMIT 100000";
  await assert.rejects(new SessionContext({ settings: { 'runtime.memory_limit': '1M' } }).sql(query).toRows(), /Resources exhausted: .*TopK/);
  assert.equal(await new SessionContext({ settings: { 'runtime.memory_limit': '100M' } }).sql(query).count(), 100_000);
});
