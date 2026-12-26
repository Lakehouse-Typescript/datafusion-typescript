/* Hash tables for keys, against a Map. */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { type DataType, DataType as D } from '../../src/arrow/datatype.ts';
import { KeyTable, hashRows } from '../../src/arrow/intern.ts';
import { type Raw, Vector } from '../../src/arrow/vector.ts';
import { JoinTable } from '../../src/exec/join-table.ts';
import { random } from '../datasource/parquet-util.ts';

const r = random(3), some = <T>(xs: readonly T[]): T => xs[r(xs.length)]!;
/** Ways to draw keys which lead to different kinds of tables. */
const DRAWS: Readonly<Record<string, { readonly type: DataType; readonly next: () => Raw }>> = {
  few: { type: D.Int64, next: () => r(100) }, dense: { type: D.Int64, next: () => r(5e6) }, wide: { type: D.Int64, next: () => r(2 ** 31) * 512 - 2 ** 39 },
  sparse: { type: D.Int64, next: () => r(3e6) * 40 }, high: { type: D.Int64, next: () => 1e7 + r(4e7) }, negative: { type: D.Int32, next: () => r(1000) - 500 },
  beyond: { type: D.Int64, next: () => (r(50) === 0 ? 2n ** 60n + BigInt(r(1e6)) : r(1000)) }, unsigned: { type: D.UInt64, next: () => (r(3) === 0 ? 2n ** 63n + BigInt(r(500)) : r(500)) },
  float: { type: D.Float64, next: () => some([NaN, Infinity, 0.5, -1.25, r(1e6) / 8]) }, text: { type: D.Utf8, next: () => some(['', 'a', 'é', `k${r(3000)}`, `${'long '.repeat(20)}${r(50)}`]) },
  day: { type: D.Date32, next: () => 9000 + r(2500) }, truth: { type: D.Boolean, next: () => r(2) === 1 }, bytes: { type: D.Binary, next: () => Uint8Array.of(r(40), r(3)) },
};
const column = (kind: string, n: number, nulls = 30): readonly Raw[] => { const { next } = DRAWS[kind]!; return Array.from({ length: n }, () => (r(nulls) === 0 ? null : next())); };
/** Half of the time the same values with a dictionary, which a table looks up in another way. */
function vector(kind: string, values: readonly Raw[], dict: Vector | null): Vector {
  const v = Vector.from(DRAWS[kind]!.type, values);
  if (dict === null) return v;
  const at = new Map(Array.from(dict, (x, i) => [text(x), i]));
  return Vector.encoded(v.type, Int32Array.from(values, (x) => (x === null ? 0 : at.get(text(x))!)), dict, v.validity);
}
const text = (x: Raw): string => (x instanceof Uint8Array ? `x${x.join()}` : `${typeof x} ${String(x)}`);

test('ids of keys', () => {
  for (const [round, kinds] of [...Object.keys(DRAWS).map((k) => [k]), ['few', 'text'], ['dense', 'few'], ['text', 'float', 'day'], ['beyond', 'bytes']].entries()) for (const large of [false, true]) {
    const table = new KeyTable(kinds.map((k) => DRAWS[k]!.type)), ids = new Map<string, number>(), first: string[] = [], at = `${kinds}, ${large ? 'announced' : 'not announced'}`;
    if (large) table.expect(20000);
    // A dictionary that several batches share.
    const pools = kinds.map((k) => { const p = [...new Map(column(k, 700, 1e9).map((x) => [text(x), x])).values()]; return { values: p, dict: Vector.from(DRAWS[k]!.type, p) }; });
    for (let b = 0; b < 9; b++) {
      const n = b === 4 ? 0 : 1 + r(large ? 6000 : 1500), insert = b % 3 !== 2, coded = b % 2 === 1;
      const cols = kinds.map((k, i) => (coded ? Array.from({ length: n }, () => (r(20) === 0 ? null : some(pools[i]!.values))) : column(k, n))), vs = kinds.map((k, i) => vector(k, cols[i]!, coded ? pools[i]!.dict : null));
      const got = insert ? table.intern(vs, n) : table.find(vs, n), want = Array.from({ length: n }, (_, i) => {
        const key = cols.map((c) => text(c[i]!)).join('|'), id = ids.get(key);
        if (id !== undefined || !insert) return id ?? -1;
        ids.set(key, first.length);
        return first.push(key) - 1;
      });
      assert.deepEqual(Array.from(got), want, `${at}, batch ${b}`);
      assert.deepEqual(hashRows(vs, n), hashRows(vs.map((v) => v.plain()), n), `${at}: hashes do not depend on the encoding`);
    }
    assert.equal(table.size, first.length, at);
    const keys = table.keys();
    assert.deepEqual(first.map((_, i) => keys.map((k) => text(k.get(i))).join('|')), first, `${at}, round ${round}`);
  }
});

test('zeros of both signs are one key unless they must differ', () => {
  const v = Vector.from(D.Float64, [0, -0, 1, -0, 0]);
  assert.deepEqual(Array.from(new KeyTable([D.Float64]).intern([v], 5)), [0, 0, 1, 0, 0]);
  assert.deepEqual(Array.from(new KeyTable([D.Float64], true, true).intern([v], 5)), [0, 1, 2, 1, 0]);
});

test('a few join probes do not read a whole dictionary, even after it grows', () => {
  let reads = 0;
  const series = {}, words = Array.from({ length: 4096 }, (_, i) => `key${i}`);
  const dictionary = (n: number): Vector => Vector.ofSeries(D.Utf8, new Proxy(words.slice(0, n), {
    get(target, key) {
      if (typeof key === 'string' && /^\d+$/.test(key)) reads++;
      return Reflect.get(target, key);
    },
  }), series);
  for (const startSmall of [false, true]) {
    const table = JoinTable.of([Vector.from(D.Utf8, ['key1', 'key4095'])], 2, false);
    if (startSmall) table.find([Vector.encoded(D.Utf8, Int32Array.of(1, 0), dictionary(2))], 2);
    const dict = dictionary(words.length);
    reads = 0;
    for (let i = 0; i < 8; i++) {
      const v = Vector.encoded(D.Utf8, Int32Array.of(1, 4095, 2, 1), dict);
      assert.deepEqual(table.find([v], 4), Int32Array.of(0, 1, -1, 0));
    }
    assert.ok(reads <= 32, `read ${reads} entries for 32 probes`);
    // Once enough rows use the dictionary, later batches should use only the codes.
    const codes = Int32Array.from({ length: 512 }, (_, i) => i);
    for (let i = 0; i < 32; i++) {
      const found = table.find([Vector.encoded(D.Utf8, codes, dict)], codes.length);
      assert.equal(found[1], 0);
      assert.equal(found[511], -1);
    }
    assert.ok(reads <= 2 * dict.length, `read ${reads} entries of a repeated dictionary`);
  }
});

test('join probes agree with decoded keys as dictionaries grow, repeat and change', () => {
  const words = ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'];
  for (const nullsMatch of [true, false]) {
    const build = Vector.from(D.Utf8, ['g', 'd', 'a', 'a', null, 'b']);
    const table = JoinTable.of([build], build.length, nullsMatch), plain = JoinTable.of([build], build.length, nullsMatch);
    for (const values of [words, words.toReversed()]) {
      const series = {};
      for (const n of [3, 4, 5, 3, 6, 8, 8]) {
        const dict = Vector.ofSeries(D.Utf8, values.slice(0, n), series);
        const v = Vector.encoded(D.Utf8, Int32Array.of(n - 1, 0, 1, 2), dict, Uint8Array.of(1, 1, 0, 1));
        assert.deepEqual(table.find([v], v.length), plain.find([v.plain()], v.length));
      }
    }
  }
});

test('rows of a join by key', () => {
  for (const kinds of [...Object.keys(DRAWS).map((k) => [k]), ['few', 'negative'], ['text', 'dense']]) for (const nullsMatch of [false, true]) for (const size of [0, 1, 40, 3000]) {
    const at = `${kinds}, ${size} rows${nullsMatch ? ', nulls match' : ''}`, build = kinds.map((k) => column(k, size)), table = JoinTable.of(kinds.map((k, i) => vector(k, build[i]!, null)), size, nullsMatch);
    const rows = new Map<string, number[]>(), key = (cols: readonly (readonly Raw[])[], i: number): string | null => (!nullsMatch && cols.some((c) => c[i] === null) ? null : cols.map((c) => text(c[i]!)).join('|'));
    for (let i = 0; i < size; i++) { const k = key(build, i); if (k !== null) { const l = rows.get(k); if (l === undefined) rows.set(k, [i]); else l.push(i); } }
    assert.equal(table.distinct, rows.size, at);
    assert.equal(table.isUnique, [...rows.values()].every((l) => l.length === 1), at);
    const pools = kinds.map((k, c) => { const p = [...new Map([...column(k, 60, 1e9), ...build[c]!.slice(0, 90).filter((x) => x !== null)].map((x) => [text(x), x])).values()]; return { values: p, dict: Vector.from(DRAWS[k]!.type, p) }; });
    for (let b = 0; b < 3; b++) {
      const n = [900, 30, 25][b]!, coded = b > 0, probe = kinds.map((k, c) => (coded || size > 0 ? Array.from({ length: n }, () => (r(20) === 0 ? null : coded ? some(pools[c]!.values) : some(build[c]!))) : column(k, n)));
      const found = table.find(kinds.map((k, c) => vector(k, probe[c]!, coded ? pools[c]!.dict : null)), n), cursor = { row: 0, at: -1 }, li = new Int32Array(101), ri = new Int32Array(101), got: string[] = [];
      while (cursor.row < n) { const m = table.pairs(found, cursor, li, ri); for (let i = 0; i < m; i++) got.push(`${ri[i]} ${li[i]}`); }
      const want = Array.from({ length: n }, (_, i) => { const k = key(probe, i); return (k === null ? undefined : rows.get(k))?.map((j) => `${i} ${j}`) ?? []; }).flat();
      assert.deepEqual(got, want, `${at}, batch ${b}`);
    }
  }
});
