import { test } from 'node:test';
import assert from 'node:assert/strict';
import type { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D, Field } from '../../src/arrow/datatype.ts';
import { type Raw, Vector } from '../../src/arrow/vector.ts';
import { PartitionedTopKExec } from '../../src/exec/partitioned-topk.ts';
import { SortExec } from '../../src/exec/sort.ts';
import { CHUNK, Scanner } from '../../src/exec/topk.ts';
import { MaxHeap } from '../../src/util/heap.ts';
import { TestSession } from '../support/engine.ts';
import { batchOf, collect, context, feed, keysOf, schemaOf, text } from '../support/exec.ts';

let seed = 3;
const random = (n: number): number => (seed = (seed * 48271) % 2147483647) % n;
const S = schemaOf({ i: D.Int64, f: D.Float64, s: D.Utf8, id: D.Int64 });
const row = (id: number): Raw[] => [random(9) === 0 ? null : random(50), [NaN, 0, -Infinity, null][random(12)] ?? random(40) / 4 - 5, random(9) === 0 ? null : 'xyzé'[random(4)]!.repeat(random(3)), id];
const batches = (rows: readonly (readonly Raw[])[], size: number): RecordBatch[] => Array.from({ length: Math.ceil(rows.length / size) }, (_, b) => { const r = rows.slice(b * size, (b + 1) * size); return batchOf(S, S.fields.map((_f, c) => r.map((x) => x[c]!))); });

test('the first rows are those of a complete sort', async () => {
  for (const keys of [['0'], ['0 desc'], ['1 first'], ['1 desc'], ['2'], ['2 desc first'], ['0', '1 desc'], ['2 first', '0 desc'], ['1', '2 desc', '0 first']]) {
    for (const [n, size, fetch] of [[500, 60, 1], [500, 7, 10], [3000, 1000, 100], [40, 9, 100]] as const) {
      const all = batches(Array.from({ length: n }, (_, i) => row(i)), size), order = keysOf(S, ...keys, '3'), name = `${order} fetch=${fetch}`;
      const run = async (f: number | null): Promise<string[]> => text(await collect(new SortExec(order, feed(S, [() => all]).plan, { fetch: f }).execute(0, context({ 'execution.batch_size': 100 }).ctx))).split(' ');
      assert.deepEqual(await run(fetch), (await run(null)).slice(0, fetch), name);
    }
  }
});
test('a changing Top-K bound does not scan an entire large dictionary for each chunk', () => {
  let reads = 0;
  class Counted extends Vector {
    override get(i: number): Raw { reads++; return super.get(i); }
  }
  const dict = new Counted(D.Int32, 8 * CHUNK, Int32Array.from({ length: 8 * CHUNK }, (_, i) => i));
  const v = Vector.encoded(D.Int32, Int32Array.from({ length: CHUNK }, (_, i) => i), dict);
  const scan = new Scanner(keysOf(S, '0')[0]!, D.Int32);
  for (let i = 0; i < 16; i++) assert.equal(scan.scan(v, CHUNK - i, true, 0, CHUNK), CHUNK - i);
  assert.ok(reads <= 16 * CHUNK, `read ${reads} entries for ${16 * CHUNK} rows`);
});

test('dictionary Top-K agrees with decoded text before and after caching a bound', () => {
  const words = ['a', 'b', 'c', '\ue000', '😀'], codes = Int32Array.of(2, 0, 1, 3, 4, 0, 1, 2);
  for (const key of ['2', '2 first', '2 desc', '2 desc first']) {
    const scan = new Scanner(keysOf(S, key)[0]!, D.Utf8);
    for (const values of [words, [...words].reverse(), ['b', null, 'a', '😀', '\ue000']]) {
      const dict = Vector.from(D.Utf8, values);
      const v = Vector.encoded(D.Utf8, codes, dict, Uint8Array.of(1, 1, 1, 1, 1, 0, 1, 1));
      const plain = v.plain();
      for (const bound of ['b', '\ue000', '😀', null]) for (const strict of [true, false]) {
        for (const [start, end] of [[1, 5], [4, 8], [0, 8]] as const) {
          const rows = (col: Vector) => scan.out.slice(0, scan.scan(col, bound, strict, start, end));
          assert.deepEqual(rows(v), rows(plain), `${key} ${bound} ${strict} [${start}, ${end})`);
        }
      }
    }
  }
});

test('text Top-K compares bounds in UTF-8 byte order across plain and dictionary chunks', () => {
  const words = ['', 'a', 'a\0', 'a\ud7ff', 'a\ue000', 'a\uffff', 'a𐀀', 'a😀', 'a😃', 'a😀b', 'a\u{10ffff}', 'é', '中', '😀', 'z'];
  const dict = Vector.from(D.Utf8, words), codes = Int32Array.from(words, (_, i) => (i * 7) % words.length);
  for (const valid of [null, Uint8Array.from(words, (_, i) => i % 4 === 1 ? 0 : 1)]) {
    const encoded = Vector.encoded(D.Utf8, codes, dict, valid);
    for (const key of ['2', '2 desc', '2 first', '2 desc first']) {
      const k = keysOf(S, key)[0]!, scan = new Scanner(k, D.Utf8);
      for (const bound of words) for (const strict of [false, true]) {
        for (const [from, to] of [[1, 9], [0, words.length]] as const) {
          const expected: number[] = [];
          for (let i = from; i < to; i++) {
            const x = encoded.get(i) as string | null;
            if (x === null) { if (k.nullsFirst) expected.push(i); continue; }
            const cmp = Buffer.compare(Buffer.from(x), Buffer.from(bound)) * (k.descending ? -1 : 1);
            if (strict ? cmp < 0 : cmp <= 0) expected.push(i);
          }
          for (const v of [encoded, encoded.plain()]) {
            const count = scan.scan(v, bound, strict, from, to);
            assert.deepEqual(Array.from(scan.out.subarray(0, count)), expected, JSON.stringify({ key, bound, strict, from, to }));
          }
        }
      }
    }
  }
});

test('a cached dictionary distinguishes positive and negative zero bounds', () => {
  const scan = new Scanner(keysOf(S, '1')[0]!, D.Float64);
  const v = Vector.encoded(D.Float64, Int32Array.of(0, 1), Vector.from(D.Float64, [-0, 0]));
  assert.equal(scan.scan(v, -0, false, 0, 2), 1);
  assert.equal(scan.scan(v, 0, false, 0, 2), 2);
});

test('a better sign of zero wins across batches and partitions even with worse later keys', async () => {
  for (const desc of [false, true]) {
    const first = desc ? -0 : 0, better = desc ? 0 : -0;
    const [a, b] = batches([[1, first, 'a', 0], [1, better, 'z', 1]], 1);
    for (const keys of [[desc ? '1 desc' : '1'], ['0', desc ? '1 desc' : '1', '2']]) {
      const order = keysOf(S, ...keys), { ctx } = context();
      const local = new SortExec(order, feed(S, [() => [a!, b!]]).plan, { fetch: 1 });
      assert.equal((await collect(local.execute(0, ctx)))[0]!.column('id')!.get(0), 1);
      const shared = new SortExec(order, feed(S, [() => [a!], () => [b!]]).plan, { fetch: 1, preserve: true });
      await collect(shared.execute(0, ctx));
      assert.equal(shared.filter!.column(b!).get(0), true);
      assert.equal((await collect(shared.execute(1, ctx)))[0]!.column('id')!.get(0), 1);
    }
  }
});

test('partitions tell each other what is still wanted', async () => {
  const parts = [batches(Array.from({ length: 300 }, (_, i) => [i, 0, 'a', i]), 50), batches(Array.from({ length: 300 }, (_, i) => [299 - i, 0, 'b', i]), 50)];
  const sort = new SortExec(keysOf(S, '0'), feed(S, parts.map((p) => () => p)).plan, { fetch: 3, preserve: true }), { ctx } = context();
  assert.equal(text(await collect(sort.execute(0, ctx))), '0,0.0,a,0 1,0.0,a,1 2,0.0,a,2');
  assert.match(String(sort), /filter=\[i@0 < 2\]/);
  assert.equal(text(await collect(sort.execute(1, ctx))), '0,0.0,b,299 1,0.0,b,298');
  assert.match(String(sort), /filter=\[i@0 < 2\]/);
});
test('the filter follows the worst row', async () => {
  for (const [keys, want] of [
    [['0', '3'], 'i@0 < 7 OR i@0 = 7 AND id@3 < 4'],
    [['0 desc', '3'], 'i@0 > 8 OR i@0 = 8 AND id@3 < 5'],
    [['0 desc first'], 'i@0 IS NULL OR i@0 > 9'],
    [['0 first'], 'i@0 IS NULL OR i@0 < 5'],
    [['2'], 's@2 < b'],
  ] as const) {
    const rows = [[9, 0, 'b', 1], [null, 0, 'a', 2], [5, 0, null, 3], [7, 0, 'c', 4], [8, 0, 'd', 5], [9, 0, 'e', 6]], sort = new SortExec(keysOf(S, ...keys), feed(S, [() => batches(rows, 2)]).plan, { fetch: keys.length === 1 && !keys[0]!.includes('desc') ? 2 : keys[0] === '0 desc' ? 3 : 2 });
    await collect(sort.execute(0, context().ctx));
    assert.ok(String(sort).includes(`filter=[${want}]`), String(sort));
  }
});
test('MaxHeap gives back its items in order', () => {
  for (let round = 0; round < 50; round++) {
    const items = Array.from({ length: random(40) }, () => random(20)), cmp = (a: number, b: number): number => a - b, h = new MaxHeap(cmp, items.slice(0, 5));
    for (const x of items.slice(5)) if (h.size < 10) h.push(x); else if (x < h.max!) h.replaceMax(x);
    assert.deepEqual(h.drain(), items.toSorted(cmp).slice(0, 10));
    assert.equal(h.size, 0);
  }
});

test('the first rows of each group', async () => {
  const P = schemaOf({ g: D.Utf8, v: D.Int64 }), rows: [Raw, Raw][] = [['a', 3], ['b', 1], ['a', 1], [null, 5], ['a', 1], ['b', null], ['a', 2], [null, 4], ['b', 1], ['a', 2], [null, 5], ['b', 0]];
  const run = async (func: 'row_number' | 'rank' | 'dense_rank', limit: number, size: number, ranked: boolean): Promise<string> => {
    const parts = [Array.from({ length: Math.ceil(rows.length / size) }, (_, b) => { const r = rows.slice(b * size, (b + 1) * size); return batchOf(P, [r.map((x) => x[0]), r.map((x) => x[1])]); })];
    return text(await collect(new PartitionedTopKExec(feed(P, parts.map((p) => () => p)).plan, keysOf(P, '0', '1'), 1, limit, func, ranked ? new Field('r', D.UInt64, false) : null).execute(0, context({ 'execution.batch_size': 4 }).ctx)));
  };
  for (const size of [1, 5, 100]) {
    assert.equal(await run('row_number', 2, size, true), 'a,1,1 a,1,2 b,0,1 b,1,2 -,4,1 -,5,2');
    assert.equal(await run('row_number', 1, size, false), 'a,1 b,0 -,4');
    assert.equal(await run('rank', 2, size, true), 'a,1,1 a,1,1 b,0,1 b,1,2 b,1,2 -,4,1 -,5,2 -,5,2');
    assert.equal(await run('rank', 3, size, true), 'a,1,1 a,1,1 a,2,3 a,2,3 b,0,1 b,1,2 b,1,2 -,4,1 -,5,2 -,5,2');
    assert.equal(await run('dense_rank', 2, size, true), 'a,1,1 a,1,1 a,2,2 a,2,2 b,0,1 b,1,2 b,1,2 -,4,1 -,5,2 -,5,2');
  }
});
test('filters on ranks give the same rows with and without the operator', async () => {
  const setup = 'CREATE TABLE t AS SELECT value AS id, value % 23 AS g, (value * 7919) % 101 AS v, CASE WHEN value % 11 = 0 THEN NULL ELSE (value * 31) % 17 END AS n FROM generate_series(1, 2000)';
  const sessions = [false, true].map((on) => new TestSession({ 'optimizer.enable_window_topn': on, 'execution.target_partitions': 3, 'execution.batch_size': 64 }));
  for (const s of sessions) await s.rows(setup);
  for (const func of ['row_number', 'rank', 'dense_rank']) {
    for (const [by, order, what] of [['g', 'v, id', 'r <= 3'], ['g, v % 2', 'n DESC NULLS LAST, id', 'r < 5'], ['n', 'id DESC', '2 >= r'], ['g', func === 'row_number' ? 'v, id' : 'v', 'r = 1']]) {
      const q = `SELECT * FROM (SELECT id, g, ${func}() OVER (PARTITION BY ${by} ORDER BY ${order}) AS r FROM t) WHERE ${what} ORDER BY id`, plain = await sessions[0]!.rows(q);
      assert.deepEqual(await sessions[1]!.rows(q), plain, q);
      assert.ok(plain.length > 0);
      assert.equal((await sessions[1]!.explain(q)).includes('PartitionedTopKExec'), what !== 'r = 1', q);
    }
  }
});
