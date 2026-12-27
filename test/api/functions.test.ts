import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { missing, text } from '../../scripts/functions.ts';
import { type Expr, SessionContext, col, f } from '../../src/index.ts';

test('every built-in function has a typed one, and the file is up to date', () => {
  assert.deepEqual(missing, []);
  assert.equal(readFileSync(new URL('../../src/api/functions.ts', import.meta.url), 'utf8'), text, 'run `node scripts/functions.ts`');
});
test('every function says what it does', () => {
  const parts = text.split(/\n(?=export (?:const|function) )/).slice(1), silent = text.split('\n').flatMap((l, i, all) => (/^export const /.test(l) && all[i - 1] !== ' */' ? [l] : []));
  assert(parts.length > 200);
  assert.deepEqual(silent, []);
});
test('functions with a signature of their own', async () => {
  const ctx = new SessionContext(), df = ctx.fromRows([1, 2, 3, 4].map((x) => ({ x, s: `s${x}`, n: x === 1 ? null : x })));
  assert.deepEqual(await df.aggregate([], (d) => ({
    p: f.approxPercentileCont(d.x, 0.5), w: f.approxPercentileContWithWeight(d.x, d.x, 0.5), q: f.percentileCont(d.x.cast({ kind: 'Float64' }), 0.25), c: f.count(d.n), all: f.count(), s: f.stringAgg(d.s, '-').orderBy(d.x.desc()), v: f.var(d.x), v2: f.varSample(d.x),
  })).toRows(), [{ p: 2.5, w: 19 / 6, q: 1.75, c: 3, all: 4, s: 's4-s3-s2-s1', v: 5 / 3, v2: 5 / 3 }]);
  assert.deepEqual(await df.limit(1).select((d) => ({
    a: f.coalesce(d.n, 7), b: f.nvl(d.n, 8), c: f.nvl2(d.n, 'yes', 'no'), d: f.greatest(d.x, 5), e: f.least(d.x, 5), g: f.arrayAnyMatch([1, 2], (x) => x.gt(1)), h: f.arrayFirst([1, 2, 3], (x) => x.gt(1)), i: f.length(d.s), j: f.pow(2, 3), k: f.getField(f.namedStruct({ a: { b: 5 } }), 'a', 'b'),
  })).toRows(), [{ a: 7, b: 8, c: 'no', d: 5, e: 1, g: true, h: 2, i: 2, j: 8, k: 5 }]);
  const typed: Expr<number> = f.coalesce(col<number | null>('n'), 7);
  void typed;
  // @ts-expect-error a text is no number
  void (() => f.sqrt('x'));
});

test('value aggregates skip null pairs and use ordering to break key ties', async () => {
  for (const partitions of [1, 3]) {
    const ctx = new SessionContext({ settings: { 'execution.target_partitions': partitions, 'execution.batch_size': 2 } });
    const df = ctx.fromRows([
      { name: 'c', score: 1 }, { name: 'b', score: 9 }, { name: 'a', score: 1 }, { name: 'd', score: 9 },
      { name: null, score: 0 }, { name: null, score: 10 }, { name: 'c', score: null },
    ]);
    const summary = (frame: typeof df) => frame.aggregate([], (r) => ({
      low: f.argMin(r.name, r.score).orderBy(r.name.asc()),
      high: f.argMax(r.name, r.score).orderBy(r.name.desc()),
      common: f.mode(r.name), sample: f.variance(r.score),
    }));
    assert.deepEqual(await summary(df).toRows(), [{ low: 'a', high: 'd', common: 'c', sample: 22.8 }]);
    assert.deepEqual(await summary(df.limit(0)).toRows(), [{ low: null, high: null, common: null, sample: null }]);
  }
});
