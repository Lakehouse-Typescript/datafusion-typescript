import { test } from 'node:test';
import assert from 'node:assert/strict';
import { analyzed, failure, lines, metric, scratch, sessionWith } from '../support/files.ts';

const dir = scratch(), location = `${dir}/t.parquet`;
const COPY = `COPY (SELECT v AS i, CAST((v * 37) % 101 AS INT) AS k, CASE WHEN v % 10 = 3 THEN NULL ELSE concat('s', lpad(CAST(v % 250 AS VARCHAR), 3, '0')) END AS s,
    CASE WHEN v < 200 THEN NULL ELSE v * 0.5 END AS x, DATE '2024-01-01' + CAST(v / 10 AS INT) AS d FROM generate_series(0, 999) g(v))
  TO '${location}' OPTIONS ('format.max_row_group_size' '100', 'format.data_page_row_count_limit' '20', 'format.write_batch_size' '20', 'format.bloom_filter_on_write' 'true')`;
await sessionWith([COPY]);
const TABLE = `CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '${location}'`;

// ---- what is skipped ----

/**
 * A filter, the rows that pass it, and what the real engine reads for it of 10 row groups with 5 pages each: groups and
 * fully matching groups by statistics, groups left by Bloom filters, pages looked at and left, rows that a filter inside
 * the scan drops.
 */
const PRUNED: readonly [string, number, string, string | null, string, number][] = [
  ['i = 555', 1, '10 total → 1 matched', '1 total → 1 matched', '5 total → 1 matched', 19],
  ['i < 30', 30, '10 total → 1 matched', null, '5 total → 2 matched', 10],
  ['i >= 990 OR i < 5', 15, '10 total → 2 matched', null, '10 total → 2 matched', 25],
  ['i BETWEEN 350 AND 420', 71, '10 total → 2 matched', null, '10 total → 5 matched', 29],
  ['NOT (i > 20)', 21, '10 total → 1 matched', null, '5 total → 2 matched', 19],
  ['i IN (5, 505, 5000)', 2, '10 total → 2 matched', '2 total → 2 matched', '10 total → 2 matched', 38],
  ['i <> 7', 999, '10 total → 10 matched -> 9 fully matched', '1 total → 1 matched', '5 total → 5 matched', 1],
  ['-i > -15', 15, '10 total → 1 matched', null, '5 total → 1 matched', 5],
  ['i + 1 < 10', 9, '10 total → 10 matched', null, '0 total → 0 matched', 991],
  ['CAST(i AS DOUBLE) > 995.5', 4, '10 total → 1 matched', null, '5 total → 1 matched', 16],
  ['k = 7', 9, '10 total → 10 matched', '10 total → 9 matched', '45 total → 45 matched', 891],
  ["s = 's007'", 4, '10 total → 4 matched', '4 total → 4 matched', '20 total → 4 matched', 76],
  ["s = 's999'", 0, '0 total → 0 matched', null, '0 total → 0 matched', 0],
  ["s IN ('s001', 's249')", 8, '10 total → 6 matched', '6 total → 6 matched', '30 total → 6 matched', 112],
  ["s LIKE 's00%'", 36, '10 total → 4 matched', null, '20 total → 4 matched', 44],
  ['s IS NULL', 100, '10 total → 10 matched', null, '50 total → 50 matched', 900],
  ['x IS NULL', 200, '10 total → 2 matched', null, '10 total → 10 matched', 0],
  ['x IS NOT NULL', 800, '10 total → 8 matched', null, '40 total → 40 matched', 0],
  ['x < 105.0', 10, '10 total → 1 matched', null, '5 total → 1 matched', 10],
  ['x > 1e9', 0, '0 total → 0 matched', null, '0 total → 0 matched', 0],
  ["d = DATE '2024-02-01'", 10, '10 total → 1 matched', '1 total → 1 matched', '5 total → 1 matched', 10],
  ["d < DATE '2024-01-03' AND k > 50", 9, '10 total → 1 matched', null, '5 total → 1 matched', 11],
  ['i >= 0', 1000, '10 total → 10 matched -> 10 fully matched', null, '0 total → 0 matched', 0],
  ['i % 100 = 0', 10, '10 total → 10 matched', null, '0 total → 0 matched', 990],
];
for (const pushdown of [false, true]) for (const partitions of [1, 3]) {
  test(`skips row groups and pages, ${partitions} partitions, filters ${pushdown ? 'in' : 'above'} the scan`, async () => {
    const s = await sessionWith([TABLE], { 'execution.target_partitions': partitions, 'execution.parquet.pushdown_filters': pushdown, 'optimizer.repartition_file_min_size': 0 });
    for (const [filter, rows, groups, bloom, pages, dropped] of PRUNED) {
      const sql = `SELECT i FROM t WHERE ${filter}`, p = await analyzed(s, sql), all = await lines(await sessionWith([TABLE], { 'execution.parquet.pruning': false }), sql);
      assert.equal(all.length, rows, filter);
      assert.deepEqual((await lines(s, sql)).sort(), all.sort(), filter);
      if (partitions > 1) continue;
      const seen = [metric(p, 'row_groups_pruned_statistics'), metric(p, 'row_groups_pruned_bloom_filter'), metric(p, 'page_index_pages_pruned'), metric(p, 'pushdown_rows_pruned')];
      if (bloom === null) seen[1] = null;
      assert.deepEqual(seen, [groups, bloom, pages, String(pushdown ? dropped : 0)], filter);
    }
  });
}

test('settings switch parts of the pruning off', async () => {
  const pruned = async (setting: string, name: string): Promise<string | null> => metric(await analyzed(await sessionWith([TABLE], { [setting]: false }), "SELECT i FROM t WHERE i = 555 AND s = 's055'"), name);
  assert.equal(await pruned('execution.parquet.pruning', 'row_groups_pruned_statistics'), '10 total → 10 matched');
  assert.equal(await pruned('execution.parquet.enable_page_index', 'page_index_pages_pruned'), '0 total → 0 matched');
  assert.equal(await pruned('execution.parquet.bloom_filter_on_read', 'row_groups_pruned_bloom_filter'), null);
});

test('stops at a limit', async () => {
  const s = await sessionWith([TABLE], { 'execution.target_partitions': 1, 'execution.parquet.pushdown_filters': true }), p = await analyzed(s, 'SELECT i FROM t WHERE i >= 295 LIMIT 105');
  assert.equal(metric(p, 'row_groups_pruned_statistics'), '10 total → 8 matched -> 7 fully matched');
  assert.equal(metric(p, 'output_rows'), '105');
  assert.deepEqual(await lines(s, 'SELECT i FROM t LIMIT 3 OFFSET 120'), ['120', '121', '122']);
});

test('the largest rows are found without reading all groups', async () => {
  const s = await sessionWith([TABLE], { 'execution.target_partitions': 1 }), sql = 'SELECT i, k FROM t ORDER BY i DESC LIMIT 3';
  assert.deepEqual(await lines(s, sql), ['999 98', '998 61', '997 24']);
  const p = await analyzed(s, sql);
  assert.match(p, /predicate=DynamicFilter \[ i@0 IS NULL OR i@0 > 997 \]/);
  assert.equal(metric(p, 'row_groups_pruned_dynamic_filter'), '9');
});

// ---- answers from metadata alone ----

test('counts and bounds come from statistics', async () => {
  const s = await sessionWith([TABLE]);
  assert.deepEqual(await lines(s, 'SELECT count(*), count(s), count(x), min(i), max(i), max(x) FROM t'), ['1000 900 800 0 999 499.5']);
  assert.match(await s.explain('SELECT count(*), count(s), count(x), min(i), max(i), max(x) FROM t'), /PlaceholderRowExec/);
  assert.doesNotMatch(await s.explain('SELECT count(*) FROM t WHERE i > 5'), /PlaceholderRowExec/);
});

// ---- schemas that differ from the file's ----

test('casts columns, fills in missing ones and prunes with both', async () => {
  const s = await sessionWith([`CREATE EXTERNAL TABLE t (d TIMESTAMP, extra INT, i DOUBLE, s VARCHAR) STORED AS PARQUET LOCATION '${location}'`]);
  assert.deepEqual(await lines(s, "SELECT i, extra, s, CAST(d AS DATE) = DATE '2024-02-25' FROM t WHERE i = 555.0"), ['555 null s055 true']);
  assert.deepEqual(await lines(s, 'SELECT count(*) FROM t WHERE extra IS NULL'), ['1000']);
  assert.deepEqual(await lines(s, 'SELECT count(*) FROM t WHERE extra = 1'), ['0']);
  assert.equal(metric(await analyzed(s, 'SELECT i FROM t WHERE i = 555.0'), 'row_groups_pruned_statistics'), '10 total → 1 matched');
});

test('row numbers and file names', async () => {
  const s = await sessionWith([TABLE]);
  assert.deepEqual(await lines(s, 'SELECT i, file_row_index() FROM t WHERE i IN (3, 777)'), ['3 3', '777 777']);
  assert.deepEqual(await lines(s, 'SELECT DISTINCT input_file_name() FROM t'), [location.slice(1)]);
});

test('files that are not Parquet files', async () => {
  const s = await sessionWith([`COPY (SELECT 1 AS a) TO '${dir}/x.csv'`]);
  assert.match(await failure(s, `CREATE EXTERNAL TABLE bad STORED AS PARQUET LOCATION '${dir}/x.csv'`), /^Error when processing Parquet file .*x\.csv\ncaused by\nParquet error: .*Size is smaller than footer/);
});

test('a scan that is given up closes its file', async () => {
  const s = await sessionWith([TABLE]), open = (): number => process.getActiveResourcesInfo().filter((r) => r.includes('File')).length, before = open();
  for await (const b of s.engine.stream(await s.plan('SELECT * FROM t'))) { assert.ok(b.numRows > 0); break; }
  assert.equal(open(), before);
});
