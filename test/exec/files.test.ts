import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { appendFileSync, createWriteStream, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { analyzed, failure, filesIn, lines, metric, scratch, sessionWith } from '../support/files.ts';

const dir = scratch();
const numbers = (from: number, to: number): string[] => Array.from({ length: to - from + 1 }, (_, i) => String(from + i));
const inOrder = (rows: string[]): string[] => rows.sort((a, b) => Number(a) - Number(b));

// ---- parts of files ----

test('files split at any byte give every row once', async () => {
  const text = numbers(1, 40).map((n) => `${n},${'x'.repeat(Number(n) % 7)}`).join('\n'), json = numbers(1, 40).map((n) => `{"a":${n}}`).join('\n');
  mkdirSync(`${dir}/split`);
  writeFileSync(`${dir}/split/no-end.csv`, `a,b\n${text}`);
  writeFileSync(`${dir}/split/crlf.csv`, `a,b\r\n${text.replaceAll('\n', '\r\n')}\r\n`);
  writeFileSync(`${dir}/split/no-end.json`, json);
  writeFileSync(`${dir}/split/end.json`, `${json}\n`);
  for (const f of ['no-end.csv', 'crlf.csv', 'no-end.json', 'end.json']) for (const n of [1, 2, 3, 7, 16, 50, 333]) {
    const s = await sessionWith([`CREATE EXTERNAL TABLE t STORED AS ${f.split('.')[1]} LOCATION '${dir}/split/${f}'`], { 'execution.target_partitions': n, 'optimizer.repartition_file_min_size': 0, 'execution.batch_size': 3 });
    assert.deepEqual(inOrder(await lines(s, 'SELECT a FROM t')), numbers(1, 40), `${f} in ${n} parts`);
    assert.equal((await s.plan('SELECT a FROM t')).properties.partitioning.count > 1, n > 1);
  }
});

test('only large files are split, and never compressed ones or those with line breaks in values', async () => {
  const csv = `${dir}/split/no-end.csv`, parts = async (options: string, minimum: number, file = csv): Promise<number> => (await (await sessionWith([`CREATE EXTERNAL TABLE t STORED AS CSV LOCATION '${file}'${options}`], { 'execution.target_partitions': 4, 'optimizer.repartition_file_min_size': minimum })).plan('SELECT a FROM t')).properties.partitioning.count;
  await sessionWith([`COPY (SELECT 1 AS a) TO '${dir}/split/z.csv.gz' STORED AS CSV OPTIONS ('format.compression' 'gzip')`]);
  assert.deepEqual([await parts('', 0), await parts('', 1000), await parts(" OPTIONS ('format.newlines_in_values' 'true')", 0), await parts(" OPTIONS ('format.compression' 'gzip')", 0, `${dir}/split/z.csv.gz`)], [4, 1, 1, 1]);
});

// ---- what COPY and INSERT leave on disk ----

test('writes files as asked for', async () => {
  const s = await sessionWith([`CREATE TABLE t AS VALUES (1, 'a,b', true), (2, NULL, false)`], { 'execution.target_partitions': 1 }), text = (f: string): string => readFileSync(`${dir}/w/${f}`, 'utf8');
  await s.batches(`COPY t TO '${dir}/w/a.csv'`);
  assert.equal(text('a.csv'), 'column1,column2,column3\n1,"a,b",true\n2,,false\n');
  await s.batches(`COPY t TO '${dir}/w/b.csv' OPTIONS ('format.has_header' 'false', 'format.delimiter' ';', 'format.null_value' 'NIL')`);
  assert.equal(text('b.csv'), '1;a,b;true\n2;NIL;false\n');
  await s.batches(`COPY t TO '${dir}/w/c.json'`);
  assert.equal(text('c.json'), '{"column1":1,"column2":"a,b","column3":true}\n{"column1":2,"column3":false}\n');
  await s.batches(`COPY (SELECT column1 AS a, 'x/y' AS p, column1 * 10 AS q FROM t) TO '${dir}/w/parts/' STORED AS CSV PARTITIONED BY (p, q)`);
  assert.deepEqual(filesIn(`${dir}/w/parts`), ['p=x%2Fy/q=10/*.csv', 'p=x%2Fy/q=20/*.csv']);
  await s.batches('SET datafusion.execution.keep_partition_by_columns = true');
  await s.batches(`COPY (SELECT column1 AS a, 7 AS p FROM t) TO '${dir}/w/kept/' STORED AS CSV PARTITIONED BY (p)`);
  const [kept] = filesIn(`${dir}/w/kept`);
  assert.equal(kept, 'p=7/*.csv');
});

test('starts new files when they have enough rows', async () => {
  const s = await sessionWith([`COPY (SELECT value FROM generate_series(1, 95)) TO '${dir}/many/' STORED AS CSV`], { 'execution.soft_max_rows_per_output_file': 20, 'execution.batch_size': 10, 'execution.minimum_parallel_output_files': 1 });
  assert.equal(filesIn(`${dir}/many`).length, 5);
  await s.batches(`CREATE EXTERNAL TABLE t STORED AS CSV LOCATION '${dir}/many/' OPTIONS ('format.has_header' 'true')`);
  assert.deepEqual(inOrder(await lines(s, 'SELECT value FROM t')), numbers(1, 95));
});

test('nothing is left behind when writing fails', async () => {
  const s = await sessionWith([]);
  assert.match(await failure(s, `COPY (SELECT 10 / (value - 5) AS a FROM generate_series(1, 9)) TO '${dir}/failed.csv'`), /Divide by zero/);
  assert.deepEqual(filesIn(dir).filter((f) => f.startsWith('failed')), []);
});

test('new files of a table are seen by the next query', async () => {
  mkdirSync(`${dir}/grow`);
  writeFileSync(`${dir}/grow/1.csv`, 'a\n1\n');
  const s = await sessionWith([`CREATE EXTERNAL TABLE t STORED AS CSV LOCATION '${dir}/grow/' OPTIONS ('format.has_header' 'true')`]);
  assert.deepEqual(await lines(s, 'SELECT a FROM t'), ['1']);
  writeFileSync(`${dir}/grow/2.csv`, 'a\n2\n');
  assert.deepEqual(await lines(s, 'SELECT a FROM t ORDER BY a'), ['1', '2']);
});

test('dictionaries are kept and distinct values counted if asked for', async () => {
  const s = await sessionWith([`COPY (SELECT concat('v', value % 3) AS s, value AS i FROM generate_series(1, 90)) TO '${dir}/d.parquet' OPTIONS ('format.write_row_group_number_distinct_values' 'true')`], { 'explain.show_statistics': true });
  await s.batches(`CREATE EXTERNAL TABLE d STORED AS PARQUET LOCATION '${dir}/d.parquet'`);
  assert.match((await lines(s, 'EXPLAIN SELECT s FROM d')).join(), /Distinct=Inexact\(3\)/);
  const r = await sessionWith([`CREATE EXTERNAL TABLE d STORED AS PARQUET LOCATION '${dir}/d.parquet'`], { 'execution.parquet.enable_rle_to_dictionary': true });
  assert.deepEqual(await lines(r, "SELECT arrow_typeof(s), count(*) FROM d WHERE s = 'v1' GROUP BY 1"), ['Dictionary(Int32, Utf8) 30']);
});

// ---- order of files ----

test('a declared order spares sorting, and files that overlap are merged', async () => {
  const write = async (name: string, from: number, to: number): Promise<void> => { await sessionWith([`COPY (SELECT value AS a FROM generate_series(${from}, ${to})) TO '${dir}/sorted/${name}.parquet'`]); };
  await write('1', 1, 50); await write('2', 40, 60); await write('3', 51, 80);
  const table = `CREATE EXTERNAL TABLE t STORED AS PARQUET WITH ORDER (a) LOCATION '${dir}/sorted/'`;
  for (const split of [false, true]) {
    const s = await sessionWith([table], { 'execution.target_partitions': 2, 'execution.split_file_groups_by_statistics': split }), sql = 'SELECT a FROM t ORDER BY a', rows = await lines(s, sql);
    assert.deepEqual(rows, inOrder([...numbers(1, 50), ...numbers(51, 80), ...numbers(40, 60)]));
    assert.equal((await s.explain(sql)).includes('SortExec'), !split);
  }
});

// ---- URLs in place of tables ----

test('a query can name files when the session allows it', async () => {
  const s = await sessionWith([`COPY (SELECT 5 AS a, 'x' AS p) TO '${dir}/url/' STORED AS CSV PARTITIONED BY (p) OPTIONS ('format.has_header' 'true')`]), sql = `SELECT * FROM '${dir}/url/'`;
  assert.match(await failure(s, sql), /not found$/);
  s.state.urlTables = true;
  assert.deepEqual(await lines(s, sql), ['5 x']);
  assert.deepEqual(await lines(s, `SELECT count(*) FROM '${dir}/split/*.json'`), ['80']);
  assert.match(await failure(s, `SELECT * FROM '${dir}/url/nothing'`), /not found$/);
  assert.match(await failure(s, 'SELECT * FROM nothing'), /table 'datafusion.public.nothing' not found$/);
});

// ---- tables without an end ----

test('a pipe is read as it is written and stops when a limit is reached', { skip: process.platform === 'win32' }, async () => {
  const pipe = `${dir}/pipe`;
  execFileSync('mkfifo', [pipe]);
  const s = await sessionWith([`CREATE UNBOUNDED EXTERNAL TABLE t (a INT, b VARCHAR) STORED AS CSV LOCATION '${pipe}' OPTIONS ('format.has_header' 'false')`], { 'execution.batch_size': 2 });
  assert.match(await failure(s, 'SELECT a FROM t ORDER BY a'), /Cannot execute pipeline breaking queries/);
  const out = createWriteStream(pipe), rows = lines(s, 'SELECT a, b FROM t WHERE a > 1 LIMIT 3');
  out.on('error', () => { /* The reader leaves before everything is written. */ });
  out.write('1,x\n2,y\n3,z\n4,\n5,q\n6,r\n');
  assert.deepEqual(await rows, ['2 y', '3 z', '4 null']);
  out.destroy();
});
test('inserts append to a stream table', async () => {
  const f = `${dir}/log.csv`;
  writeFileSync(f, '');
  const s = await sessionWith([`CREATE UNBOUNDED EXTERNAL TABLE t (a INT) STORED AS CSV LOCATION '${f}' OPTIONS ('format.has_header' 'false')`]);
  await s.batches('INSERT INTO t VALUES (1), (2)');
  appendFileSync(f, '3\n');
  await s.batches('INSERT INTO t VALUES (4)');
  assert.equal(readFileSync(f, 'utf8'), '1\n2\n3\n4\n');
});

// ---- ending early ----

test('a cancelled scan stops', async () => {
  const s = await sessionWith([`CREATE EXTERNAL TABLE t STORED AS CSV LOCATION '${dir}/split/no-end.csv'`], { 'execution.batch_size': 1 }), stop = new AbortController();
  let seen = 0;
  await assert.rejects(async () => { for await (const b of s.engine.stream(await s.plan('SELECT * FROM t'), { signal: stop.signal })) { seen += b.numRows; stop.abort(); } });
  assert.ok(seen < 40, String(seen));
});

test('metrics tell how much of the files was read', async () => {
  const s = await sessionWith([`CREATE EXTERNAL TABLE t STORED AS CSV LOCATION '${dir}/split/no-end.csv'`], { 'execution.target_partitions': 1 }), p = await analyzed(s, 'SELECT a FROM t');
  assert.deepEqual(['output_rows', 'files_opened', 'files_processed', 'file_open_errors'].map((m) => metric(p, m)), ['40', '1', '1', '0']);
});
