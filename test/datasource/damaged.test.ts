import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, test } from 'node:test';
import { DataFusionError, SessionContext } from '../../src/index.ts';

const dir = mkdtempSync(join(tmpdir(), 'df-damaged-')), ctx = new SessionContext();
after(() => { rmSync(dir, { recursive: true, force: true }); });
const FLAT = "SELECT v AS i, v * 0.5 AS x, concat('s', v % 7) AS s FROM generate_series(1, 500) g(v)";
const NESTED = `SELECT *, CASE WHEN i % 3 = 0 THEN NULL ELSE [i, i + 1] END AS l, {'a': i, 'b': 't'} AS st, i::decimal(20,3) AS d, to_timestamp(i) AS t FROM (${FLAT})`;

let seed = 1;
const random = (n: number): number => { seed = (seed * 48271) % 2147483647; return seed % n; };
/** Cuts a file off, flips some bits, or writes noise into the middle or near the end, where formats have their metadata. */
function damaged(good: Buffer): Buffer {
  const b = Buffer.from(good), how = random(4), noise = (at: number, n: number): void => { for (let j = at; j < Math.min(b.length, at + n); j++) b[j] = random(256); };
  if (how === 0) return b.subarray(0, random(b.length));
  if (how === 1) for (let j = random(3); j >= 0; j--) { const at = random(b.length); b[at] = b[at]! ^ (1 << random(8)); }
  else if (how === 2) noise(random(b.length), 1 + random(16));
  else noise(Math.max(0, b.length - 1 - random(1500)), 2);
  return b;
}
const FILES: readonly (readonly [name: string, sql: string, read: (path: string) => { toRows(): Promise<unknown> }])[] = [
  ...['snappy', 'zstd(3)', 'gzip(6)', 'brotli(4)', 'lz4_raw', 'uncompressed'].map((codec) => [`${codec}.parquet`, `COPY (${NESTED}) TO '${dir}/${codec}.parquet' OPTIONS ('format.compression' '${codec}', 'format.bloom_filter_on_write' 'true', 'format.max_row_group_size' '200')`, (path: string) => ctx.readParquet(path)] as const),
  ['a.arrow', `COPY (${NESTED}) TO '${dir}/a.arrow'`, (path) => ctx.readArrow(path)],
  ['a.csv', `COPY (${FLAT}) TO '${dir}/a.csv'`, (path) => ctx.readCsv(path)],
  ['a.json', `COPY (${NESTED}) TO '${dir}/a.json'`, (path) => ctx.readJson(path)],
];
for (const [name, sql, read] of FILES) test(`damaged files give errors with a code: ${name}`, async () => {
  await ctx.sql(sql);
  const good = readFileSync(join(dir, name)), path = join(dir, `damaged-${name}`);
  let refused = 0;
  for (let i = 0; i < 25; i++) {
    const at = seed;
    writeFileSync(path, damaged(good));
    try { await read(path).toRows(); } catch (e) { refused++; if (!(e instanceof DataFusionError)) throw new Error(`seed ${at}`, { cause: e }); }
  }
  assert.ok(refused > 0);
});
