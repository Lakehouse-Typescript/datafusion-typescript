/* Texts that come again, which are read into one dictionary for the whole file, and what works with such dictionaries. */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D, Field, Schema, type DataType } from '../../src/arrow/datatype.ts';
import { KeyTable, hashRows } from '../../src/arrow/intern.ts';
import { concat, seriesOf, Vector } from '../../src/arrow/vector.ts';
import { JoinTable } from '../../src/exec/join-table.ts';
import { openBytes, random, readAll, writeBytes } from './parquet-util.ts';

const r = random(17), ROWS = 60000;
type Text = string | null;
/** Columns with few, many and ever new texts, and one that changes half way. */
const DRAWS: Readonly<Record<string, (i: number) => Text>> = {
  few: () => `k${r(50)}`, many: () => `customer ${r(3000)}`, unique: (i) => `row ${i} of all`, nulls: () => (r(3) === 0 ? null : `v${r(400)}`),
  odd: () => ['', 'é', '日本', 'a\0b', '\0', '\0\0', '🎈🎈', 'x'.repeat(r(40)), `${'long '.repeat(300)}${r(9)}`][r(9)]!, ordered: (i) => `day ${Math.floor(i / 40)}`, none: () => null,
  short: () => 'abcdefgh'.slice(0, r(9)) + 'ij'.slice(r(3)), late: (i) => (i < ROWS / 2 ? `a${r(9)}` : `new ${i}`), one: () => 'the same',
};
const names = Object.keys(DRAWS), values = names.map((k) => Array.from({ length: ROWS }, (_, i) => DRAWS[k]!(i)));
const file = async (type: DataType, options: Parameters<typeof writeBytes>[2]): Promise<Uint8Array> => {
  const schema = new Schema(names.map((n) => new Field(n, type, true))), batches: RecordBatch[] = [];
  for (let at = 0; at < ROWS; at += 7000) { const n = Math.min(7000, ROWS - at); batches.push(new RecordBatch(schema, values.map((v) => Vector.from(type, v.slice(at, at + n))), n)); }
  return writeBytes(schema, batches, options);
};

test('texts read through a pool', async () => {
  let pooled = 0;
  for (const [type, options] of [
    [D.Utf8, { maxRowGroupSize: 17000, dictionaryPageSizeLimit: 9000 }], [D.Utf8View, { dictionaryEnabled: false, dataPageRowCountLimit: 3000 }], [D.LargeUtf8, { maxRowGroupSize: 9000 }],
    [D.Utf8, { dictionaryEnabled: false, writerVersion: '2.0', encoding: 'DELTA_BYTE_ARRAY' }], [D.Utf8, { dictionaryEnabled: false, encoding: 'DELTA_LENGTH_BYTE_ARRAY', maxRowGroupSize: 20000 }],
  ] as const) {
    const f = await openBytes(await file(type, options));
    for (const batchSize of [8192, 1000]) {
      const all = await readAll(f, { batchSize });
      for (const [i, name] of names.entries()) {
        const vs = all.map((b) => b.columns[i]!), what = `${name} as ${type.kind}, batches of ${batchSize}`;
        assert.deepEqual(vs.flatMap((v) => [...v]), values[i], what);
        for (const v of vs) if (v.dict !== null && v.dict.series !== null) pooled++;
        assert.deepEqual([...concat(vs, type)], values[i], `${what}, joined`);
        assert.ok(vs.every((v) => v.dict === null || v.dict.length <= ROWS / 3), `${what}: too many texts in dictionaries: ${vs.map((v) => [v.length, v.dict?.length, v.dict?.series != null].join("/")).join(" ")}`);
      }
    }
    // Some of the rows, and only the first ones.
    const some: [number, number][] = [[100, 3000], [5000, 5001], [7000, 8900]], part = await readAll(f, { rowGroups: [0], rowRanges: () => some }), head = await readAll(f, { limit: 12345 });
    for (let i = 0; i < names.length; i++) {
      assert.deepEqual(part.flatMap((b) => [...b.columns[i]!]), some.flatMap(([a, b]) => values[i]!.slice(a, b)), names[i]);
      assert.deepEqual(head.flatMap((b) => [...b.columns[i]!]), values[i]!.slice(0, 12345), names[i]);
    }
    await f.close();
  }
  assert.ok(pooled > 500, `only ${pooled} pooled columns`);
});

test('tables and hashes for dictionaries that get longer', async () => {
  const f = await openBytes(await file(D.Utf8, { maxRowGroupSize: 17000, dictionaryPageSizeLimit: 9000, dataPageRowCountLimit: 2000 })), all = await readAll(f, { batchSize: 3000 });
  let versions = 0;
  for (const cols of [['many'], ['few', 'many'], ['nulls', 'short', 'many'], ['odd'], ['late', 'few', 'ordered', 'nulls']]) {
    const at = cols.map((c) => names.indexOf(c)), types = cols.map(() => D.Utf8), a = new KeyTable(types), b = new KeyTable(types);
    const build = at.map((c) => concat(all.slice(0, 4).map((x) => x.columns[c]!.plain()), D.Utf8)), [ja, jb] = [new JoinTable(build, build[0]!.length, false), new JoinTable(build, build[0]!.length, false)];
    const dicts = new Set<unknown>(), series = new Set<unknown>();
    for (const [i, x] of all.entries()) {
      const vs = at.map((c) => x.columns[c]!), plain = vs.map((v) => v.plain()), n = x.numRows;
      for (const v of vs) if (v.dict !== null) { dicts.add(v.dict); series.add(seriesOf(v.dict)); }
      if (i % 4 === 3) assert.deepEqual(a.find(vs, n), b.find(plain, n)); else assert.deepEqual(a.intern(vs, n), b.intern(plain, n));
      assert.deepEqual(hashRows(vs, n), hashRows(plain, n));
      assert.deepEqual(ja.find(vs, n), jb.find(plain, n));
    }
    versions += dicts.size - series.size;
    assert.deepEqual(a.keys().map((v) => [...v]), b.keys().map((v) => [...v]));
  }
  assert.ok(versions > 10, 'no dictionary got longer');
  await f.close();
});
