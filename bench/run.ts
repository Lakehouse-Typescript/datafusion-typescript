/*
 * Times the queries of an SQL file: node bench/run.ts FILE.sql NAME=PATH[,NAME=PATH…] [--threads N] [--reps N] [--only 1,5]
 * Tables are Parquet files or folders. Prints a table with, for each query, the best wall-clock and CPU time in ms, its rows and
 * the memory of the process. `bench/original.py` does the same with DataFusion's Python package.
 */
import { readFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { SessionContext } from '../src/index.ts';

const { values, positionals: [file, tables] } = parseArgs({ allowPositionals: true, options: { threads: { type: 'string', default: '1' }, reps: { type: 'string', default: '3' }, only: { type: 'string' } } });
if (file === undefined || tables === undefined) throw new Error('usage: node bench/run.ts FILE.sql NAME=PATH[,…] [--threads N] [--reps N] [--only 1,5]');

const ctx = new SessionContext({ threads: Number(values.threads) });
for (const t of tables.split(',')) { const [name, path] = t.split('=') as [string, string]; await ctx.registerParquet(name, path); }
const queries = readFileSync(file, 'utf8').replace(/^\s*--.*$/gm, '').split(';').map((q) => q.trim()).filter((q) => q !== '');
const only = values.only?.split(',').map(Number), out: Record<string, { ms: number; cpu: number; rows: number; 'rss MB': number }> = {};
let ms = 0, cpu = 0;
for (const [i, sql] of queries.entries()) {
  if (only !== undefined && !only.includes(i + 1)) continue;
  let best = Infinity, work = Infinity, rows = 0;
  // Views are made and dropped once.
  for (let r = 0; r < (/^(create|drop)/i.test(sql) ? 1 : Number(values.reps)); r++) {
    const from = performance.now(), used = process.cpuUsage();
    rows = 0;
    for await (const b of ctx.sql(sql).batches()) rows += b.numRows;
    const { user, system } = process.cpuUsage(used);
    best = Math.min(best, performance.now() - from);
    work = Math.min(work, (user + system) / 1000);
  }
  out[i + 1] = { ms: Math.round(best), cpu: Math.round(work), rows, 'rss MB': Math.round(process.memoryUsage().rss / 1e6) };
  ms += best;
  cpu += work;
}
console.table(out);
await ctx.close();
console.log(`total ${Math.round(ms)} ms, CPU ${Math.round(cpu)} ms`);
