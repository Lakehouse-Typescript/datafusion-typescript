import { test } from 'node:test';
import assert from 'node:assert/strict';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D, type DataType } from '../../src/arrow/datatype.ts';
import { sortIndices } from '../../src/arrow/sort.ts';
import { type Raw, Vector } from '../../src/arrow/vector.ts';
import { PartialSortExec, SortExec } from '../../src/exec/sort.ts';
import { SortedNumbers } from '../../src/util/sorted-numbers.ts';
import { batchOf, collect, context, feed, keysOf, schemaOf, text } from '../support/exec.ts';
import { TestSession } from '../support/engine.ts';

let seed = 7;
const random = (n: number): number => (seed = (seed * 48271) % 2147483647) % n;
const VALUES: Record<string, [DataType, (() => Raw)]> = {
  tiny: [D.Int8, () => random(256) - 128],
  int: [D.Int32, () => random(100000) - 50000],
  few: [D.Int64, () => random(5)],
  big: [D.Int64, () => BigInt(random(1e9)) * 9_000_000_000n - 4_000_000_000_000_000_000n],
  unsigned: [D.UInt64, () => 18446744073709551615n - BigInt(random(1000))],
  float: [D.Float64, () => [NaN, -0, 0, Infinity, -Infinity, -1.5, 1e-300, 1e300][random(16)] ?? random(1000) / 7 - 70],
  half: [D.Float32, () => Math.fround(random(1000) / 7 - 70)],
  bool: [D.Boolean, () => random(2) === 1],
  string: [D.Utf8, () => ['', 'a', 'a\0', 'ab', 'é', 'z', '𝄞', '\uffff', 'prefix-prefix-1', 'prefix-prefix-2', 'prefix-prefix'][random(22)] ?? `s${random(300)}`],
  view: [D.Utf8View, () => `long common start ${random(300)}`],
  bytes: [D.Binary, () => Uint8Array.from({ length: random(4) }, () => random(3) * 127)],
  decimal: [D.Decimal128(38, 2), () => BigInt(random(1e9)) * 10n ** 20n - 5n * 10n ** 28n],
};
/** The order of two values as defined, in place of as computed. */
const compareText = (a: string, b: string): number => Buffer.compare(Buffer.from(a), Buffer.from(b));
function expected(a: Raw, b: Raw, desc: boolean, first: boolean): number {
  if (a === null || b === null) return a === b ? 0 : (a === null) === first ? -1 : 1;
  const rank = (x: number): number => (x !== x ? 2 : 1), sign = (x: number): number => (Object.is(x, -0) ? -1 : 0);
  const c = typeof a === 'string' ? compareText(a, b as string) : a instanceof Uint8Array ? Buffer.compare(a, b as Uint8Array)
    : typeof a === 'number' && typeof b === 'number' ? rank(a) - rank(b) || (a < b ? -1 : a > b ? 1 : sign(a) - sign(b)) : a < b ? -1 : a > b ? 1 : 0;
  return desc ? -c : c;
}

test('sortIndices orders every type and keeps ties in place', () => {
  const make = (name: string, n: number, nulls: number): Vector => Vector.from(VALUES[name]![0], Array.from({ length: n }, () => (random(100) < nulls ? null : VALUES[name]![1]())));
  const names = Object.keys(VALUES), check = (used: string[], n: number, nulls: number): void => {
    const cols = used.map((c) => ({ values: make(c, n, nulls), descending: random(2) === 1, nullsFirst: random(2) === 1 }));
    const got = Array.from(sortIndices(cols, n)), rows = cols.map((c) => [...c.values]);
    const want = Array.from({ length: n }, (_, i) => i).sort((a, b) => { for (const [k, c] of cols.entries()) { const d = expected(rows[k]![a]!, rows[k]![b]!, c.descending, c.nullsFirst); if (d !== 0) return d; } return a - b; });
    assert.deepEqual(got, want, `${used.join(', ')} (${n} rows, ${nulls}% nulls)`);
  };
  for (const name of names) for (const n of [0, 1, 2, 40, 700]) for (const nulls of [0, 20, 100]) check([name], n, nulls);
  for (let i = 0; i < 40; i++) check(Array.from({ length: 2 + random(2) }, () => names[random(names.length)]!), random(2) === 0 ? 30 : 500, random(2) * 15);
});
test('sortIndices looks through slices and dictionaries', () => {
  const v = Vector.from(D.Utf8, ['x', 'c', null, 'a', 'b', 'c']), col = (values: Vector) => [{ values, descending: false, nullsFirst: false }];
  assert.deepEqual([...sortIndices(col(v.slice(1, 4)), 4)], [2, 3, 0, 1]);
  assert.deepEqual([...sortIndices(col(Vector.encoded(D.Dictionary(D.Int32, D.Utf8), Int32Array.of(2, 0, 1, 0), Vector.from(D.Utf8, ['b', null, 'a']))), 4)], [0, 1, 3, 2]);
});
test('64-bit radix keys preserve sliced values, ties and null payloads', () => {
  const high = 1n << 63n, base = 1n << 53n;
  for (const [type, range] of [
    [D.Int64, [-high, -base - 1n, -1n, 0n, base, base + 1n, high - 1n]],
    [D.UInt64, [0n, base, base + 1n, high, high + 1n, 2n * high - 1n]],
    [D.Int64, [base, base + 1n, base + 0x80000000n, base + 0xffffffffn]],
  ] as const) {
    const n = 257;
    const storage = type.kind === 'UInt64' ? new BigUint64Array(n + 5) : new BigInt64Array(n + 5);
    for (let i = 0; i < storage.length; i++) { storage[i] = range[i % range.length]!; }
    const tie = Vector.from(D.Int32, Array.from({ length: n }, (_, i) => i % 5));
    for (const validity of [null, Uint8Array.from({ length: storage.length }, (_, i) => Number(i % 11 !== 0))]) {
      const values = new Vector(type, storage.length, storage, validity).slice(3, n);
      for (const descending of [false, true]) {
        for (const nullsFirst of [false, true]) {
          const order = Array.from({ length: n }, (_, i) => i).sort((a, b) =>
            expected(values.get(a), values.get(b), descending, nullsFirst) || (b % 5) - (a % 5));
          const sorted = sortIndices([{ values, descending, nullsFirst }, { values: tie, descending: true, nullsFirst: false }], n);
          assert.deepEqual([...sorted], order);
        }
      }
    }
  }
});
test('SortedNumbers keeps ranks while numbers come and go', () => {
  const s = new SortedNumbers(), all: number[] = [], pool = [NaN, -0, 0, 1, Infinity, -Infinity, 2.5];
  for (let i = 0; i < 6000; i++) {
    if (all.length > 0 && random(i < 4000 ? 4 : 2) === 0) s.remove(all.splice(random(all.length), 1)[0]!);
    else { const x = pool[random(30)] ?? random(500) - 250; all.push(x); s.add(x); }
    assert.equal(s.size, all.length);
    if (i % 100 === 0) { const want = [...all].sort((a, b) => expected(a, b, false, false)); for (let k = 0; k < all.length; k += 1 + random(5)) assert.ok(Object.is(s.at(k), want[k]), `rank ${k} after ${i} steps`); }
  }
  s.clear();
  assert.equal(s.size, 0);
});

const S = schemaOf({ a: D.Int64, b: D.Utf8 });
const rows = (...r: readonly [Raw, Raw][]): RecordBatch => batchOf(S, [r.map((x) => x[0]), r.map((x) => x[1])]);
const PARTS = [[rows([3, 'c'], [1, 'a']), rows(), rows([null, 'n'], [2, 'b'])], [rows([1, 'z'])], []];
const input = (order?: ReturnType<typeof keysOf>, parts: readonly (readonly RecordBatch[])[] = PARTS) => feed(S, parts.map((p) => () => p), order === undefined ? {} : { order });

test('SortExec sorts each partition by itself', async () => {
  for (const [keys, options, want] of [
    [['0'], {}, ['1,a 2,b 3,c -,n', '1,z', '']],
    [['0 desc first'], {}, ['-,n 3,c 2,b 1,a', '1,z', '']],
    // Later partitions know what the first one found, and leave out rows that are worse.
    [['0 desc'], { fetch: 2 }, ['3,c 2,b', '', '']],
    [['0 first'], { fetch: 1 }, ['-,n', '', '']],
    [['0'], { fetch: 2 }, ['1,a 2,b', '1,z', '']],
    [['0'], { fetch: 0 }, ['', '', '']],
  ] as const) {
    const plan = new SortExec(keysOf(S, ...keys), input().plan, { preserve: true, ...options }), { ctx } = context({ 'execution.batch_size': 2 });
    for (const [p, w] of want.entries()) assert.equal(text(await collect(plan.execute(p, ctx))), w, `${plan}`);
  }
});
test('sorted output comes in batches of the configured size', async () => {
  const n = 2500, { plan } = feed(S, [() => [batchOf(S, [Array.from({ length: n }, (_, i) => (i * 7) % n), new Array<Raw>(n).fill('x')])]]), { ctx } = context({ 'execution.batch_size': 1000 });
  const out = await collect(new SortExec(keysOf(S, '0'), plan).execute(0, ctx));
  assert.deepEqual(out.map((b) => b.numRows), [1000, 1000, 500]);
  assert.deepEqual(out.flatMap((b) => [...b.columns[0]!]), Array.from({ length: n }, (_, i) => i));
});
test('input that is in order already passes through', async () => {
  const parts = [[rows([1, 'a'], [2, 'b']), rows([3, 'c'])]], { plan, log } = input(keysOf(S, '0'), parts), { ctx } = context();
  assert.equal((await collect(new SortExec(keysOf(S, '0'), plan).execute(0, ctx))).length, 2);
  assert.equal(text(await collect(new SortExec(keysOf(S, '0'), plan, { fetch: 1 }).execute(0, ctx))), '1,a');
  assert.deepEqual(log.closed, [true]);
});
test('the top rows of partly sorted input need only its start', async () => {
  const parts = [[rows([1, 'd'], [1, 'c']), rows([1, 'b'], [2, 'z']), rows([3, 'a'], [4, 'a']), rows([5, 'a'])]], { plan, log } = input(keysOf(S, '0'), parts), { ctx } = context();
  const sort = new SortExec(keysOf(S, '0', '1'), plan, { fetch: 2 });
  assert.match(String(sort), /TopK\(fetch=2\).*sort_prefix=\[a@0 ASC NULLS LAST\]/);
  assert.equal(text(await collect(sort.execute(0, ctx))), '1,b 1,c');
  assert.deepEqual(log, { read: [2], closed: [true] });
});
test('PartialSortExec yields each group once it is complete', async () => {
  let made = 0;
  const endless = function* (): Iterable<RecordBatch> { for (;; made++) yield rows([Math.floor(made / 2), `${made % 2}y`], [Math.floor(made / 2), `${made % 2}x`]); };
  const { plan, log } = feed(S, [endless], { order: keysOf(S, '0'), infinite: true }), { ctx } = context(), sort = new PartialSortExec(keysOf(S, '0', '1'), plan, 1);
  const out: string[] = [];
  for await (const b of sort.execute(0, ctx)) { out.push(text([b])); if (out.length === 3) break; }
  assert.deepEqual(out, ['0,0x 0,0y 0,1x 0,1y', '1,0x 1,0y 1,1x 1,1y', '2,0x 2,0y 2,1x 2,1y']);
  assert.deepEqual(log, { read: [7], closed: [true] });
  const parts = [[rows([1, 'b'], [1, 'a'], [2, 'd'], [2, 'c'], [3, 'x']), rows([3, 'w']), rows([null, 'q'], [null, 'p'])]];
  for (const [fetch, want] of [[null, '1,a 1,b 2,c 2,d 3,w 3,x -,p -,q'], [3, '1,a 1,b 2,c'], [5, '1,a 1,b 2,c 2,d 3,w'], [0, '']] as const) {
    assert.equal(text(await collect(new PartialSortExec(keysOf(S, '0', '1'), input(keysOf(S, '0'), parts).plan, 1, { fetch }).execute(0, ctx))), want);
  }
});
test('closing or cancelling a sort closes its input', async () => {
  for (const fetch of [null, 2]) {
    const endless = function* (): Iterable<RecordBatch> { for (;;) yield rows([1, 'a']); };
    const { plan, log } = feed(S, [endless]), stop = new AbortController(), { ctx } = context({}, stop.signal);
    setTimeout(() => { stop.abort(new Error('stopped')); }, 5);
    await assert.rejects(collect(new SortExec(keysOf(S, '0'), plan, { fetch }).execute(0, ctx)), /stopped/);
    assert.deepEqual(log.closed, [true]);
  }
  const { plan, log } = input(), { ctx } = context({ 'execution.batch_size': 1 });
  for await (const b of new SortExec(keysOf(S, '0'), plan).execute(0, ctx)) { assert.equal(b.numRows, 1); break; }
  assert.equal(log.closed[0], true);
});
test('an error of the input ends the sort', async () => {
  const broken = function* (): Iterable<RecordBatch> { yield rows([1, 'a']); throw new Error('broken'); };
  for (const fetch of [null, 1]) await assert.rejects(collect(new SortExec(keysOf(S, '0'), feed(S, [broken]).plan, { fetch }).execute(0, context().ctx)), /broken/);
});
test('ORDER BY sorts nested values', async () => {
  const t = new TestSession();
  const q = "SELECT arrow_cast(l, 'Utf8') FROM (VALUES ([2, 1]), ([1, NULL]), (NULL), ([1]), ([]), ([1, 5])) v(l) ORDER BY l";
  assert.deepEqual((await t.rows(q)).flat(), ['[]', '[1]', '[1, 5]', '[1, ]', '[2, 1]', null]);
  assert.deepEqual((await t.rows(`${q} DESC`)).flat(), [null, '[2, 1]', '[1, ]', '[1, 5]', '[1]', '[]']);
});
