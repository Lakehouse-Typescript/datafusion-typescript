/*
 * The random tables in files that one engine writes and both read, with queries that push work into the scans:
 *
 *   DATAFUSION_PYTHON=/path/to/python node --test test/fuzz/files.test.ts
 *
 * WORLDS=5-9 chooses other rows and files, and QUERIES=200 the number of queries for each. A failure names both and the query.
 */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { python } from '../support/oracle.ts';
import { scratch } from '../support/files.ts';
import { ORDERS, Orders, SCANS, Scans, copies, inMemory, makeFiles, makeSorted } from './files.ts';
import { Gen } from './gen.ts';
import { type Answer, Oracle, type Settings } from './oracle.ts';
import { Ours, differ, examine } from './run.ts';
import { makeTables } from './tables.ts';

const [from = 0, to = from] = (process.env.WORLDS ?? '1-2').split('-').map(Number), queries = Number(process.env.QUERIES ?? 100), skip = python === '' && 'set DATAFUSION_PYTHON to compare';
for (let world = from; world <= to; world++) test(`tables in files, world ${world}`, { skip }, async (t) => {
  const memory = inMemory(makeTables(world)), real = new Oracle(python, memory), dir = scratch(), failures: string[] = [], engines = new Map<string, Ours>();
  try {
    const files = await makeFiles(world, makeTables(world), dir, real, new Ours(memory, {})), setup = files.map((f) => f.create), tables = files.map((f) => f.table);
    await real.setup(setup);
    const ours = (c: Settings): Ours => { const k = JSON.stringify(c), known = engines.get(k), o = known ?? new Ours(memory, c, setup); if (known === undefined) engines.set(k, o); return o; };
    const check = async (name: string, q: { sql: string; before: readonly string[]; after: readonly string[]; ordered: boolean; cfg: Settings }): Promise<void> => {
      const { theirs, found } = await examine(real, ours, q), wrong = found.filter((f) => f.kind !== 'float');
      if ('error' in theirs) errors++; else rows++;
      if (wrong.length > 0) failures.push(`world ${world}, ${name}: ${wrong[0]!.kind} with settings ${wrong.map((f) => f.cfg)} ${JSON.stringify(q.cfg)}\n${files.filter((f) => q.sql.includes(f.table.name)).map((f) => `${f.how}\n${f.create}`).join('\n')}\n${[...q.before, q.sql].join(';\n')}\n${wrong[0]!.detail}`);
    };
    let rows = 0, errors = 0;
    for (const f of tables) {
      const cols = f.columns.map((c) => `"${c.name}"`).join(', '), back = await real.query(`SELECT ${cols} FROM ${f.name}`, {});
      await check(`all of ${f.name}`, { sql: `SELECT * FROM ${f.name}`, before: [], after: [], ordered: false, cfg: {} });
      // Bytes that are read as texts need not be UTF-8.
      if ('error' in back && !back.error.startsWith('!!unreadable')) failures.push(`world ${world}: the real engine cannot read ${f.name}: ${back.error}`);
    }
    for (let i = 0; i < queries; i++) {
      const s = new Scans(world * 1000 + i), f = tables[i % tables.length]!;
      await check(`scan ${i}`, { ...s.make(f), before: [], after: [], cfg: SCANS[i % 7 % SCANS.length]! });
      if (i % 4 === 0) await check(`query ${i}`, new Gen(world * 1000 + i, tables).make());
    }
    t.diagnostic(`${rows} queries with rows and ${errors} with errors compared`);
  } finally { real.close(); }
  assert.equal(failures.join('\n\n'), '');
});
/** What is in the files of a directory, without the random parts of their names. */
async function contents(real: Oracle, dir: string, text: boolean): Promise<Map<string, unknown>> {
  if (!existsSync(dir)) return new Map();
  const files = readdirSync(dir, { recursive: true, withFileTypes: true }).filter((f) => f.isFile()).map((f) => join(f.parentPath, f.name).slice(dir.length + 1)).sort(), out = new Map<string, unknown>();
  for (const f of files) { const k = f.replace(/[A-Za-z0-9]{16}(?=[_.])/, '*'); out.set(k, text ? readFileSync(join(dir, f), 'utf8') : await real.describe(join(dir, f))); }
  return out;
}
/** The first place where two values differ. */
function place(a: unknown, b: unknown, at = ''): string | null {
  if (typeof a === 'string' && typeof b === 'string' && a !== b) { let i = 0; while (a[i] === b[i]) i++; const part = (s: string): string => JSON.stringify(s.slice(Math.max(0, i - 60), i + 60)); return `${at}, at ${i}: ours ${part(a)}, theirs ${part(b)}`; }
  if (typeof a !== 'object' || typeof b !== 'object' || a === null || b === null) return Object.is(a, b) ? null : `${at}: ours ${JSON.stringify(a)}, theirs ${JSON.stringify(b)}`;
  for (const k of new Set([...Object.keys(a), ...Object.keys(b)])) { const d = place((a as Record<string, unknown>)[k], (b as Record<string, unknown>)[k], `${at}/${k}`); if (d !== null) return d; }
  return null;
}
for (let world = from; world <= to; world++) test(`files as both engines write them, world ${world}`, { skip }, async (t) => {
  const tables = makeTables(world), real = new Oracle(python, tables), ours = new Ours(tables, {}), dir = scratch(), failures: string[] = [];
  let same = 0, errors = 0;
  try {
    for (const [i, c] of [...copies(world, tables), ...copies(world + 5000, tables)].entries()) {
      const at = [`${dir}/ours${i}`, `${dir}/theirs${i}`], a = await ours.query(c.sql.replace('DIR', at[0]!)), b = await real.query(c.sql.replace('DIR', at[1]!), { 'execution.target_partitions': 1 }), fail = (s: string): void => { failures.push(`world ${world}, copy ${i}: ${s}\n${c.sql}`); };
      if ('error' in a || 'error' in b) { errors++; if ('error' in a !== 'error' in b) fail(`ours: ${'error' in a ? a.error.slice(0, 300) : 'no error'}\ntheirs: ${'error' in b ? b.error.slice(0, 300) : 'no error'}`); continue; }
      let x: Map<string, unknown>, y: Map<string, unknown>;
      try { [x, y] = [await contents(real, at[0]!, c.text), await contents(real, at[1]!, c.text)]; } catch (e) { fail(`pyarrow cannot read the files: ${String(e)}`); continue; }
      const names = place([...x.keys()], [...y.keys()]);
      const d = names ?? [...x].map(([k, v]) => place(v, y.get(k), k)).find((e) => e !== null) ?? null;
      if (d === null) same++; else fail(d.slice(0, 700));
    }
    t.diagnostic(`${same} copies with the same files and ${errors} with errors`);
  } finally { real.close(); }
  assert.equal(failures.join('\n\n'), '');
});

/** A plan without the order of files in a group, which is that of the disk if files are grouped by their folder. */
const shapeOf = (s: string): string => s.replace(/\[[^\[\]]*\.(csv|parquet)[^\[\]]*\]/g, (g) => g.slice(1, -1).split(', ').sort().join());
const text = (a: Answer): string => ('error' in a ? `error: ${a.error}` : a.batches.flatMap((b) => Array.from({ length: b.numRows }, (_, i) => String(b.columns[1]!.get(i)))).join('\n'));
for (let world = from; world <= to; world++) test(`tables in sorted files, world ${world}`, { skip }, async (t) => {
  const memory = inMemory(makeTables(world)), real = new Oracle(python, memory), dir = scratch(), failures: string[] = [], engines = new Map<string, Ours>();
  let rows = 0, errors = 0, plans = 0, odd = 0;
  try {
    const files = await makeSorted(world, makeTables(world), dir, world % 2 === 0 ? (q) => new Ours(memory, {}).query(q) : (q) => real.query(q, {})), setup = files.map((f) => f.create);
    await real.setup(setup);
    const ours = (c: Settings): Ours => { const k = JSON.stringify(c), known = engines.get(k), o = known ?? new Ours(memory, c, setup); if (known === undefined) engines.set(k, o); return o; };
    for (let i = 0; i < queries; i++) {
      const f = files[i % files.length]!, q = { ...new Orders(world * 1000 + i).make(f, files), before: [], after: [], cfg: ORDERS[i % ORDERS.length]! }, about = files.filter((x) => q.sql.includes(x.table.name)).map((x) => x.create).join('\n');
      const { theirs, found } = await examine(real, ours, q), wrong = found.filter((x) => x.kind !== 'float');
      if ('error' in theirs) errors++; else rows++;
      if (wrong.length > 0) failures.push(`world ${world}, query ${i}: ${wrong[0]!.kind} with settings ${wrong.map((x) => x.cfg)} ${JSON.stringify(q.cfg)}\n${about}\n${q.sql}\n${wrong[0]!.detail}`);
      // The same rows in memory, where nothing is known about their order.
      const plain = await real.query(q.sql.replace(/\b(FROM|JOIN) (\w+)_\d\b/g, '$1 mem_$2'), {}), unlike = 'error' in theirs || 'error' in plain ? null : differ(theirs, plain, q.ordered, 0);
      if (unlike !== null && unlike.kind !== 'float' && !unlike.kind.endsWith('schema')) {
        // The real engine contradicts itself, as in merge joins of 0.0 with -0.0. This one must then have the rows of memory.
        const mine = await ours(q.cfg).query(q.sql), wrong = 'error' in mine ? { kind: 'error', detail: mine.error } : differ(mine, plain as Exclude<Answer, { error: string }>, q.ordered, 0);
        if (wrong !== null && wrong.kind !== 'float' && !wrong.kind.endsWith('schema')) failures.push(`world ${world}, query ${i}: files give other rows than memory, ${JSON.stringify(q.cfg)}\n${about}\n${q.sql}\n${wrong.detail}`);
        else odd++;
      }
      const c = { ...q.cfg, 'execution.target_partitions': 1 + (i % 3) }, a = text(await ours(c).query(`EXPLAIN ${q.sql}`)), b = text(await real.query(`EXPLAIN ${q.sql}`, c));
      if (a === b || ('optimizer.preserve_file_partitions' in c && shapeOf(a) === shapeOf(b))) plans++; else if (!a.startsWith('error') || !b.startsWith('error')) failures.push(`world ${world}, query ${i}: plan with ${JSON.stringify(c)}\n${about}\n${q.sql}\nours:\n${a}\ntheirs:\n${b}`.replaceAll(dir.slice(1), 'DIR'));
    }
    t.diagnostic(`${rows} queries with rows and ${errors} with errors compared, ${plans} plans the same${odd > 0 ? `, ${odd} times other rows of the real engine for files than for memory` : ''}`);
  } finally { real.close(); }
  assert.equal(failures.join('\n\n'), '');
});
