import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, describe, test } from 'node:test';
import { byteSize, parseArgs } from '../../src/cli/args.ts';
import { Shell } from '../../src/cli/shell.ts';
import { complete, statements } from '../../src/cli/split.ts';
import { SessionContext } from '../../src/index.ts';

const dir = mkdtempSync(join(tmpdir(), 'df-cli-')), main = new URL('../../src/cli/main.ts', import.meta.url).pathname;
after(() => { rmSync(dir, { recursive: true, force: true }); });

/** Runs the program. */
const cli = (args: readonly string[], input = '', env: Record<string, string> = {}): Promise<{ out: string; err: string; code: number | null }> => new Promise((resolve, reject) => {
  const p = spawn(process.execPath, [main, ...args], { cwd: dir, env: { ...process.env, HOME: dir, ...env } }), out: Buffer[] = [], err: Buffer[] = [];
  p.stdout.on('data', (b: Buffer) => { out.push(b); });
  p.stderr.on('data', (b: Buffer) => { err.push(b); });
  p.on('error', reject);
  p.on('close', (code) => { resolve({ out: Buffer.concat(out).toString(), err: Buffer.concat(err).toString(), code }); });
  p.stdin.on('error', () => undefined);
  p.stdin.end(input);
});
/** A shell that keeps what it prints. */
const shell = (options: { format?: 'csv' | 'automatic' | 'json'; quiet?: boolean; maxRows?: number | null } = {}): { shell: Shell; take: () => string } => {
  let text = '';
  const s = new Shell(new SessionContext({ settings: { 'catalog.information_schema': true, 'format.null': 'NULL' } }), { write: async (t) => { text += typeof t === 'string' ? t : Buffer.from(t).toString(); }, error: async (t) => { text += `! ${t}`; } }, { format: options.format ?? 'automatic', quiet: options.quiet ?? true, maxRows: options.maxRows === undefined ? 40 : options.maxRows, stdin: null });
  return { shell: s, take: () => { const t = text; text = ''; return t; } };
};

test('options', () => {
  const o = parseArgs(['-c', 'select 1', 'select 2', '-q', '--format=JSON', '-m', '2g', '--maxrows', 'inf', '-c', 'select 3', '-b7', '--spark']);
  assert(typeof o === 'object');
  assert.deepEqual([o.commands, o.quiet, o.format, o.memoryLimit, o.maxRows, o.batchSize, o.spark, o.memoryPool], [['select 1', 'select 2', 'select 3'], true, 'json', String(2 ** 31), null, 7, true, 'greedy']);
  assert.equal(parseArgs(['-qV']), 'version');
  assert.equal(parseArgs(['--help', '--nope']), 'help');
  assert.deepEqual(['1', '1b', '10K', '3 mb', '1TB'].map((s) => byteSize(s, 'x')), ['1', '1', '10240', '3145728', String(2 ** 40)]);
  for (const [args, message] of [
    [['--nope'], /unexpected argument '--nope'/], [['x'], /unexpected argument 'x'/], [['-c'], /a value is required for '--command/], [['-c', ''], /non empty/], [['--format', 'xml'], /possible values: csv/], [['-b', '0'], /Invalid batch size '0'/],
    [['-m', '1x'], /Invalid memory pool size '1x'/], [['-m', '99999999999t'], /too large/], [['--maxrows', '-1'], /value is required/], [['--maxrows', 'x'], /Invalid maxrows x/], [['-q=1'], /unexpected value '1' for '--quiet'/], [['--quiet=1'], /unexpected value/], [['-f', 'a', '-r', 'b'], /cannot be used with/], [['-b', '1', '-b', '2'], /multiple times/],
  ] as const) assert.throws(() => parseArgs(args), message, args.join(' '));
});
test('statements end at semicolons outside of text and comments', () => {
  const sql = "select ';', \"a;b\", `c;d`; -- x; y\n/* ; /* ; */ ; */ select $$;$$, $t$;$$;$t$; ; -- end";
  assert.deepEqual(statements(sql), ["select ';', \"a;b\", `c;d`;", '-- x; y\n/* ; /* ; */ ; */ select $$;$$, $t$;$$;$t$;']);
  assert.deepEqual(['select 1;', 'select 1; -- done', "select 'a;", 'select 1', '/* ; */', 'select $1;', "select 'it''s';", 'select 1; select 2', '/* select 1;'].map(complete), [true, true, false, false, false, true, true, false, false]);
  assert.deepEqual(statements(' \n--x\n'), []);
});
test('lines run when their statement is complete', async () => {
  const { shell: s, take } = shell({ format: 'csv' });
  for (const l of ['create table t as', "  select ';' as a;", '-- nothing', '', 'select a', '-- why; not', 'from t; select 2 as b']) await s.line(l);
  assert.equal(s.waiting, true);
  assert.equal(take(), '');
  await s.line(';');
  assert.equal(take(), 'a\n;\nb\n2\n');
  await s.line('select nope; select 3 as c;');
  assert.equal(take(), '! Schema error: No field named nope.\nc\n3\n');
  await s.line('select 4 as d');
  await s.end();
  assert.equal(take(), 'd\n4\n');
});
test('commands', async () => {
  const { shell: s, take } = shell();
  const run = async (l: string): Promise<string> => { await s.line(l); return take(); };
  await run('create table t (id int not null, name varchar);');
  assert.match(await run('\\d'), /\| datafusion {4}\| public {13}\| t {11}\| BASE TABLE \|/);
  assert.match(await run('\\d t'), /\| id {10}\| Int32 {5}\| NO/);
  assert.match(await run('\\?'), /\\pset \[NAME \[VALUE\]\]/);
  assert.equal(await run('\\quiet'), 'Quiet mode is true\n');
  assert.equal(await run('\\quiet off'), 'Quiet mode set to false\n');
  assert.match(await run('select 1 as x;'), /\| 1 \|\n\+---\+\n1 row\(s\) fetched\. \nElapsed \d+\.\d{3} seconds\.\n\n$/);
  assert.equal(await run('\\quiet t'), 'Quiet mode set to true\n');
  assert.equal(await run('\\pset'), 'Output format is automatic.\n');
  assert.equal(await run('\\pset format tsv'), 'Output format is tsv.\n');
  assert.equal(await run("select 1 as x, 'a\tb' as y;"), 'x\ty\n1\t"a\tb"\n');
  assert.match(await run('\\pset format xml'), /^! Execution error: "xml" is not a valid format type/);
  assert.match(await run('\\h'), /CREATE EXTERNAL TABLE/);
  assert.match(await run('\\h drop table'), /DROP TABLE \[ IF EXISTS \]/);
  assert.match(await run('\\h abs'), /^abs\(numeric_expression\)/);
  assert.match(await run('\\h nope'), /! Execution error: nope is not a supported function/);
  for (const bad of ['\\x', '\\', '\\quiet maybe', '\\q now', '\\pset color on']) assert.match(await run(bad), /^! '\\.*' is not a valid command/);
  writeFileSync(join(dir, 'more.sql'), '#!/usr/bin/env datafusion-ts\n\\pset format json\nselect 7 as x;\n-- last one\nselect 8 as x');
  assert.equal(await run(`\\i ${join(dir, 'more.sql')}`), 'Output format is json.\n[{"x":7}]\n[{"x":8}]\n');
  assert.match(await run('\\i'), /Required filename argument is missing/);
  assert.match(await run('\\i /nope'), /Error opening "\/nope"/);
  await run('\\q');
  assert.equal(s.done, true);
});
test('tables show no more rows than asked for', async () => {
  const sql = 'select value as v from generate_series(1, 20000);';
  for (const [maxRows, want] of [[2, '+---+\n| v |\n+---+\n| 1 |\n| 2 |\n| . |\n| . |\n| . |\n+---+\n'], [0, '']] as const) {
    const { shell: s, take } = shell({ maxRows });
    await s.line(sql);
    assert.equal(take(), want);
    await s.line("explain format indent select 'a' as b;");
    assert(take().split('\n').length > 6);
  }
  const { shell: s, take } = shell({ maxRows: 2, quiet: false });
  await s.line(sql);
  assert.match(take(), /20000 row\(s\) fetched\. \(First 2 displayed\. Use --maxrows to adjust\)\n/);
  const all = shell({ maxRows: null });
  await all.shell.line(sql);
  assert.equal(all.take().split('\n').length, 20005);
  const none = shell();
  await none.shell.line('select 1 as a where false;');
  assert.equal(none.take(), '+---+\n| a |\n+---+\n+---+\n');
  const csv = shell({ format: 'csv' });
  await csv.shell.line('select 1 as a where false;');
  assert.equal(csv.take(), '');
});
test('a statement can be stopped', async () => {
  const { shell: s, take } = shell();
  assert.equal(s.cancel(), false);
  const run = s.line('select count(*) from generate_series(1, 100000000000);');
  setTimeout(() => { assert.equal(s.cancel(), true); }, 30);
  await run;
  assert.equal(take(), '! Cancelled: The query was cancelled\n');
  await s.line('select 1 as a;');
  assert.match(take(), /\| 1 \|/);
});

describe('the program', { concurrency: 4 }, () => {
  test('runs statements and says how it went', async () => {
    assert.deepEqual(await cli(['-q', '--format', 'csv', '-c', 'select 1 as a; select 2 as b', 'select 3 as c']), { out: 'a\n1\nb\n2\nc\n3\n', err: '', code: 0 });
    assert.deepEqual(await cli(['-q', '-c', 'select 1 as a; select nope']), { out: '+---+\n| a |\n+---+\n| 1 |\n+---+\n', err: 'Error: Schema error: No field named nope.\n', code: 1 });
  });
  test('refuses wrong options', async () => {
    const r = await cli(['--formt', 'csv']);
    assert.deepEqual([r.out, r.code], ['', 2]);
    assert.match(r.err, /^error: unexpected argument '--formt' found/);
    assert.match((await cli(['-f', 'nope.sql'])).err, /Invalid file 'nope\.sql'/);
  });
  test('reads statements from standard input', async () => {
    const mixed = await cli(['-q', '--format', 'csv'], 'select 1 as a;\nselect nope;\nselect 2 as b;\n');
    assert.deepEqual([mixed.out, mixed.code], ['a\n1\nb\n2\n', 1], 'goes on after an error, but says that there was one');
    const r = await cli([], "create table t as values (1, 'a'), (null, 'b');\nselect *\nfrom t;\n\\q\nselect 9;");
    assert.match(r.out, /^DataFusion TypeScript CLI v\d+\.\d+\.\d+\n0 row\(s\) fetched\. \nElapsed [\d.]+ seconds\.\n\n\+-+\+-+\+\n\| column1 \| column2 \|\n\+-+\+-+\+\n\| 1 {7}\| a {7}\|\n\| NULL {4}\| b {7}\|\n\+-+\+-+\+\n2 row\(s\) fetched\. \nElapsed [\d.]+ seconds\.\n\n$/);
    assert.deepEqual([r.err, r.code], ['', 0]);
  });
  test('reads a table from standard input', async () => {
    assert.deepEqual(await cli(['-q', '--format', 'nd-json', '-c', "create external table s stored as csv location '/dev/stdin'; select sum(a) as n, max(b) as m from s"], 'a,b\n1,x\n2,y\n'), { out: '{"n":3,"m":"y"}\n', err: '', code: 0 });
    assert.match((await cli(['-q'], "create external table s stored as csv location '/dev/stdin';")).err, /Standard input holds the statements/);
  });
  test('takes settings from the environment, and a file at the start', async () => {
    writeFileSync(join(dir, 'start.sql'), "set datafusion.format.null = 'nichts';\ncreate view v as select null as x;");
    assert.equal((await cli(['-q', '-r', 'start.sql'], 'select x from v;')).out, '+--------+\n| x      |\n+--------+\n| nichts |\n+--------+\n');
    assert.equal((await cli(['-q', '--format', 'csv', '-c', 'show datafusion.execution.batch_size'], '', { DATAFUSION_EXECUTION_BATCH_SIZE: '77' })).out, 'name,value\ndatafusion.execution.batch_size,77\n');
    assert.equal((await cli(['-q', '-c', 'set datafusion.format.types_info = true; select 54'])).out, '+-----------+\n| Int64(54) |\n| Int64     |\n+-----------+\n| 54        |\n+-----------+\n');
  });
  test('knows files, Spark and what is in Parquet files', async () => {
    writeFileSync(join(dir, 'in.csv'), 'k,v\n1,a\n2,b\n');
    assert.equal((await cli(['-q', '--format', 'csv', '--spark', '-c', "select shiftleft(max(k), 2) as s from 'in.csv'"])).out, 's\n8\n');
    assert.equal((await cli(['-q', '--format', 'csv', '-c', "copy (select * from 'in.csv') to 'p.parquet'", "select path_in_schema as p, type as t, stats_min as lo, stats_max as hi from parquet_metadata('p.parquet')",
      "select num_rows as n, num_row_groups as g from parquet_file_metadata('p.parquet')", "select column_id as c, min_value as lo, null_count as z from parquet_page_index('p.parquet')"])).out,
    'count\n2\np,t,lo,hi\n"""k""",INT64,1,2\n"""v""",BYTE_ARRAY,a,b\nn,g\n2,1\nc,lo,z\n0,1,0\n1,a,0\n');
  });
  test('limits memory', async () => {
    const run = (...more: string[]): ReturnType<typeof cli> => cli(['-q', '-m', '1m', ...more, '-c', 'select array_agg(value) from generate_series(1, 1000000)']);
    const [three, none] = await Promise.all([run('--mem-pool-type', 'fair'), run('--top-memory-consumers', '0')]);
    assert.match(three!.err, /^Error: Resources exhausted: Additional allocation failed for .* with top memory consumers \(across reservations\) as:/);
    assert.match(none!.err, /^Error: Resources exhausted: Failed to allocate additional/);
    assert.deepEqual([three!.code, none!.code], [1, 1]);
  });
});
