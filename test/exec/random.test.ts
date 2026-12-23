/* Random queries over random files, answered here and by the real engine, when DATAFUSION_PYTHON points at an interpreter that has it. SEEDS=10-20 chooses others. */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdirSync } from 'node:fs';
import type { DataType } from '../../src/arrow/datatype.ts';
import { formatValue } from '../../src/arrow/display.ts';
import type { Raw } from '../../src/arrow/vector.ts';
import { TestSession } from '../support/engine.ts';
import { scratch } from '../support/files.ts';
import { python } from '../support/oracle.ts';

const PY = `
import sys, json, datafusion
i = json.load(sys.stdin)
c = datafusion.SessionContext()
for q in i["setup"]: c.sql(q).collect()
out = []
for q in i["queries"]:
    rows = []
    for b in c.sql("SELECT * FROM (" + q + ")").collect():
        cs = [x.to_pylist() if str(x.type).startswith(("bool", "timestamp", "double")) else x.cast("string").to_pylist() for x in b.columns]
        for r in zip(*cs): rows.append("|".join("null" if v is None else ("%.12g" % v if isinstance(v, float) else str(v)) for v in r))
    out.append({"rows": sorted(rows), "plan": "\\n".join(x for b in c.sql("EXPLAIN " + q).collect() for x in b.column(1).to_pylist())})
json.dump(out, sys.stdout)
`;
interface Answer { readonly rows: string[]; readonly plan: string }
function text(t: DataType, v: Raw): string {
  if (v === null) return 'null';
  if (t.kind === 'Float64') { const x = Number((v as number).toPrecision(12)); return Object.is(x, -0) ? '-0' : String(x); }
  if (t.kind === 'Boolean') return v ? 'True' : 'False';
  return t.kind === 'Timestamp' ? new Date(Number(v)).toISOString().replace('T', ' ').replace(/\.000Z$/, '').replace(/Z$/, '000') : formatValue(t, v);
}
async function ours(s: TestSession, sql: string): Promise<Answer> {
  const rows = (await s.batches(`SELECT * FROM (${sql})`)).flatMap((b) => Array.from({ length: b.numRows }, (_, i) => b.columns.map((c) => text(c.type, c.get(i))).join('|')));
  return { rows: rows.sort(), plan: (await s.rows(`EXPLAIN ${sql}`)).map((r) => r[1]).join('\n') };
}
/** Files of one directory come in the order of the file system in the original, and here by name. */
const sameFiles = (plan: string): string => plan.replace(/\/\d\.(?=csv|json|parquet|arrow)/g, '/*.');

interface Case { readonly settings: readonly string[]; readonly files: readonly string[]; readonly table: string; readonly queries: readonly string[] }
class Dice {
  private state: number;
  constructor(seed: number) { this.state = seed * 7919 + 17; }
  below(n: number): number { const s = (this.state = (this.state + 0x6d2b79f5) | 0); let t = Math.imul(s ^ (s >>> 15), 1 | s); t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t; return Math.floor((((t ^ (t >>> 14)) >>> 0) / 4294967296) * n); }
  pick<T>(a: readonly T[]): T { return a[this.below(a.length)]!; }
  settings(from: Readonly<Record<string, readonly string[]>>): string[] { return Object.entries(from).map(([k, v]) => `SET datafusion.${k} = ${this.pick(v)}`); }
  /** Conditions joined at random. */
  condition(leaf: () => string, depth: number): string {
    const k = this.below(6);
    if (depth === 0 || k < 2) return leaf();
    return k === 5 ? `NOT (${this.condition(leaf, depth - 1)})` : `(${this.condition(leaf, depth - 1)} ${k === 2 ? 'OR' : 'AND'} ${this.condition(leaf, depth - 1)})`;
  }
}
const COMPARE = ['=', '<', '<=', '>', '>=', '<>'], BOOLS = ['true', 'false'];
const NUMBERS = [-60, -50, -1, 0, 1, 7, 10, 33, 49, 50, 99, 100, 101, 150, 199, 1000, 1100, 1332, 5000];

/** Parquet files with all kinds of layouts, and filters on all their columns. */
function parquetCase(dice: Dice, dir: string, count: number): Case {
  const p = <T>(...a: readonly T[]): T => dice.pick(a), nullEvery = (e: string, k: number): string => (k === 0 ? e : `CASE WHEN v % ${k} = ${dice.below(k)} THEN NULL ELSE ${e} END`);
  const options = { max_row_group_size: ['50', '97', '1000'], data_page_row_count_limit: ['10', '25', '1000'], write_batch_size: ['5', '10', '1024'], dictionary_enabled: BOOLS, bloom_filter_on_write: BOOLS, compression: ['snappy', 'zstd(3)', 'uncompressed', 'lz4_raw'], writer_version: ['1.0', '2.0'], statistics_enabled: ['page', 'page', 'chunk', 'none'] };
  const files = Array.from({ length: 1 + dice.below(4) }, (_, f) => {
    const n = p(1, 60, 200, 333), from = p(0, 100, 1000, -50);
    return `COPY (SELECT ${nullEvery('v', p(0, 0, 9))} AS i, CAST(${nullEvery('(v * 37) % 101', p(0, 2, 7, 1, 40))} AS INT) AS k, CAST(${nullEvery('v * 0.5 - 20', p(0, 5))} AS DOUBLE) AS x, CAST(${nullEvery("concat('s', lpad(CAST((v + 100) % 57 AS VARCHAR), 3, '0'))", p(0, 3, 11))} AS VARCHAR) AS s,
      CAST(${nullEvery("DATE '2024-01-01' + CAST(v / 10 AS INT)", p(0, 8))} AS DATE) AS d, CAST(${nullEvery('v % 23', p(0, 6))} AS DECIMAL(10, 2)) AS m, ${nullEvery('v % 3 = 0', p(0, 4))} AS b, arrow_cast(${nullEvery('v * 1000', p(0, 13))}, 'Timestamp(Millisecond, None)') AS t
      FROM generate_series(${from}, ${from + n - 1}) g(v)) TO '${dir}/${f}.parquet' STORED AS PARQUET OPTIONS (${Object.entries(options).map(([k, v]) => `'format.${k}' '${dice.pick(v)}'`).join(', ')})`;
  });
  const n = (): string => String(dice.pick(NUMBERS)), s = (): string => `'s${String(dice.below(60)).padStart(3, '0')}'`, c = (): string => dice.pick(COMPARE), whole = (): string => p('i', 'k');
  const leaves: (() => string)[] = [
    () => `i ${c()} ${n()}`, () => `k ${c()} ${n()}`, () => `x ${c()} ${n()}.${p('0', '5', '25')}`, () => `s ${c()} ${s()}`, () => `s LIKE '${p('s0%', 's01%', '%5', 's_1%', 's012', 'x%')}'`,
    () => `d ${c()} DATE '${p('2023-12-25', '2024-01-01', '2024-01-05', '2024-01-20', '2024-04-10', '2024-05-01')}'`, () => `m ${c()} ${p('0', '3.5', '22', '7.00', '100')}`, () => p('b', 'NOT b', 'b IS TRUE', 'b IS NOT TRUE', 'b IS UNKNOWN', 'b <> true'),
    () => `t ${c()} TIMESTAMP '1970-01-01 00:0${dice.below(4)}:20'`, () => `${p('i', 'k', 'x', 's', 'd', 'm', 'b', 't')} IS ${p('', 'NOT ')}NULL`, () => `${whole()} ${p('', 'NOT ')}IN (${n()}, ${n()}, ${n()})`, () => `s ${p('', 'NOT ')}IN (${s()}, ${s()}${p('', '', '', ', NULL')})`,
    () => `${whole()} BETWEEN ${n()} AND ${n()}`, () => `-i ${c()} ${n()}`, () => `CAST(${whole()} AS ${p('DOUBLE', 'VARCHAR', 'BIGINT', 'DECIMAL(20,3)')}) ${c()} ${p('50', '7')}`, () => `i % ${p(2, 10)} = ${dice.below(3)}`, () => `${p('i + 1', 'k * 2', 'abs(i)', 'length(s)')} ${c()} ${n()}`, () => `s ${p('IS DISTINCT FROM', 'IS NOT DISTINCT FROM')} ${p(s(), 'NULL')}`,
  ];
  const leaf = (): string => dice.pick(leaves)(), where = (depth: number): string => dice.condition(leaf, depth), maybe = (): string => p('', ` WHERE ${where(1)}`);
  const kinds: (() => string)[] = [
    () => `SELECT count(*), sum(i), min(s), max(s), min(x), max(x), count(b) FROM p WHERE ${where(2)}`, () => `SELECT ${p('min(i), max(i)', 'max(k)', 'min(s), max(d)', 'count(*), count(k)', 'min(x), min(t), max(m)')} FROM p${maybe()}`,
    () => { const o = p('i', 'x', 's', 'd'); return `SELECT ${o} FROM p${maybe()} ORDER BY ${o} ${p('', 'DESC', 'NULLS FIRST', 'DESC NULLS LAST')} LIMIT ${p(1, 3, 20, 500)}`; },
    () => `SELECT ${p('k % 5', 's', 'b', 'd')} AS g, count(*), max(i) FROM p WHERE ${where(1)} GROUP BY 1`, () => `SELECT a.i, b.s FROM p a JOIN p b ON a.${p('i = b.i', 's = b.s', 'k = b.k', 'd = b.d')} WHERE a.x ${c()} ${n()} AND b.i < ${n()} AND a.i < 60`,
    () => `SELECT ${p('i, s', 'k, x, d', 'm, b, t', 's')} FROM p WHERE ${where(3)}`, () => `SELECT * FROM p WHERE ${where(3)}`,
  ];
  const settings = dice.settings({ 'execution.target_partitions': ['1', '2', '4'], 'execution.parquet.pushdown_filters': BOOLS, 'execution.parquet.reorder_filters': BOOLS, 'optimizer.repartition_file_min_size': ['0', '10485760'], 'execution.batch_size': ['1', '10', '8192'], 'execution.parquet.enable_page_index': BOOLS, 'execution.parquet.bloom_filter_on_read': BOOLS });
  return { settings, files, table: `CREATE EXTERNAL TABLE p STORED AS PARQUET LOCATION '${dir}/'`, queries: Array.from({ length: count }, () => dice.pick(kinds)()) };
}
/** Partitioned directories of files of any format. */
function listingCase(dice: Dice, dir: string, count: number): Case {
  const p = <T>(...a: readonly T[]): T => dice.pick(a), format = p('CSV', 'JSON', 'PARQUET', 'ARROW'), text = format === 'CSV' || format === 'JSON', sorted = p(true, false), zip = text ? p('', '', 'gzip', 'zstd', 'bzip2', 'xz') : '';
  const options = [zip && `'format.compression' '${zip}'`, format === 'CSV' && `'format.has_header' '${p('true', 'false')}'`, format === 'CSV' && `'format.delimiter' '${p(',', '|')}'`].filter(Boolean).join(', '), given = options === '' ? '' : ` OPTIONS (${options})`;
  const parts = p<readonly string[]>([], ['y'], ['y', 'c'], ['c']), years = ['y=2021/', 'y=2022/', 'y=10/'], letters = ['c=a/', 'c=b b/', 'c=é/', 'c=/'];
  const directories = parts.length === 0 ? [''] : parts.length === 2 ? years.flatMap((y) => letters.slice(0, 2).map((c) => y + c)) : parts[0] === 'y' ? years : letters, files: string[] = [];
  let at = 0;
  for (const d of directories) for (let f = 0; f < 1 + dice.below(2); f++) {
    const n = p(1, 5, 60, 150);
    mkdirSync(`${dir}/${d}`, { recursive: true });
    files.push(`COPY (SELECT v AS i, CAST(CASE WHEN v % 5 = 1 THEN NULL ELSE (v * 37) % 101 END AS INT) AS k, CAST(v * 0.25 - 20 AS DOUBLE) AS x, CAST(CASE WHEN v % 3 = 1 THEN NULL ELSE concat('s', v % 7, CASE v % 5 WHEN 0 THEN ', "q"' WHEN 1 THEN '|' ELSE '' END) END AS VARCHAR) AS s, CAST(DATE '2024-01-01' + CAST(v AS INT) AS DATE) AS d
      FROM generate_series(${at}, ${at + n - 1}) g(v)${sorted ? ' ORDER BY i' : ''}) TO '${dir}/${d}${f}.${format.toLowerCase()}${{ '': '', gzip: '.gz', zstd: '.zst', bzip2: '.bz2', xz: '.xz' }[zip]!}' STORED AS ${format}${given}`);
    at += n;
  }
  const types = ['i BIGINT', 'k INT', 'x DOUBLE', 's VARCHAR', 'd DATE', ...parts.map((c) => `${c} VARCHAR`)].join(', ');
  const table = `CREATE EXTERNAL TABLE p (${types}) STORED AS ${format}${parts.length === 0 ? '' : ` PARTITIONED BY (${parts.join(', ')})`}${sorted ? ' WITH ORDER (i)' : ''} LOCATION '${dir}/'${given}`;
  const c = (): string => dice.pick(COMPARE), n = (): string => String(dice.pick(NUMBERS));
  const leaf = (): string => {
    const by = p(true, false) ? parts[dice.below(2)] : undefined;
    if (by === 'y') return p(`y ${c()} '${p('2021', '2022', '10', '5')}'`, "y IN ('10', '2022')", "y LIKE '20%'");
    if (by === 'c') return p(`c ${c()} '${p('a', 'b b', 'é', '', 'z')}'`, "c IN ('a', 'z')", 'c IS NULL', "c LIKE 'b%'", 'length(c) = 1');
    return p(`i ${c()} ${n()}`, `k ${c()} ${n()}`, `x ${c()} ${n()}.5`, `s = 's${dice.below(7)}'`, "s LIKE '%q%'", 's IS NULL', `d ${c()} DATE '2024-0${1 + dice.below(9)}-01'`, 'k IS NULL');
  };
  const where = (depth: number): string => dice.condition(leaf, depth), maybe = (): string => p('', ` WHERE ${where(1)}`), key = parts[0] ?? 'd';
  const kinds: (() => string)[] = [
    () => `SELECT count(*), sum(i), min(s), max(x), min(${key}) FROM p WHERE ${where(2)}`, () => `SELECT ${key}, count(*), max(i) FROM p${maybe()} GROUP BY 1`, () => `SELECT i, s FROM p${maybe()} ORDER BY i ${p('', 'DESC', 'ASC NULLS FIRST')} ${p('', 'LIMIT 5', 'LIMIT 3 OFFSET 40')}`,
    () => 'SELECT count(*) FROM p', () => `SELECT ${p('i + k AS z', 'upper(s) AS z', `${key} AS z, i`, '1 AS z')} FROM p WHERE ${where(1)}`, () => `SELECT ${p('*', `${key}, x`, 's, k')} FROM p WHERE ${where(2)}`,
  ];
  const settings = dice.settings({ 'execution.target_partitions': ['1', '2', '4'], 'optimizer.repartition_file_min_size': ['0', '10485760'], 'execution.batch_size': ['1', '10', '8192'], 'execution.split_file_groups_by_statistics': BOOLS, 'optimizer.preserve_file_partitions': ['0', '1'], 'optimizer.prefer_existing_sort': BOOLS });
  return { settings: [...settings, 'SET datafusion.execution.collect_statistics = false'], files, table, queries: Array.from({ length: count }, () => dice.pick(kinds)()) };
}

const [first, last = first] = (process.env['SEEDS'] ?? '1-3').split('-').map(Number) as [number, number?];
for (const [name, make] of [['Parquet files', parquetCase], ['partitioned directories', listingCase]] as const) for (let seed = first; seed <= last; seed++) {
  test(`random queries over ${name}, seed ${seed}`, { skip: python === '' }, async () => {
    const { settings, files, table, queries } = make(new Dice(seed), scratch(), 60), s = new TestSession();
    const r = spawnSync(python, ['-I', '-c', PY], { input: JSON.stringify({ setup: [...settings, ...files, table], queries }), encoding: 'utf8', maxBuffer: 1 << 30 });
    assert.equal(r.status, 0, r.stderr);
    for (const q of [...settings, table]) await s.batches(q);
    for (const [i, theirs] of (JSON.parse(r.stdout) as Answer[]).entries()) {
      const q = queries[i]!, mine = await ours(s, q);
      assert.deepEqual(mine.rows, theirs.rows, q);
      assert.equal(sameFiles(mine.plan), sameFiles(theirs.plan), q);
    }
  });
}
