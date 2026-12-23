/* Temporary files must go however a program ends. */
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, test } from 'node:test';

const dir = mkdtempSync(join(tmpdir(), 'df-left-'));
after(() => { rmSync(dir, { recursive: true, force: true }); });
/** A program that stops in the middle of a query that has files on disk. It prints how many folders there are then. */
const program = (threads: number, end: string): string => `
import { readdirSync } from 'node:fs';
import { SessionContext } from ${JSON.stringify(new URL('../../src/index.ts', import.meta.url).href)};
const ctx = new SessionContext({ threads: ${threads}, settings: { 'runtime.memory_limit': '12M', 'runtime.temp_directory': ${JSON.stringify(dir)}, 'execution.target_partitions': ${threads} } });
const q = ctx.sql("SELECT value, md5(CAST(value AS VARCHAR)) AS s FROM generate_series(1, 400000) ORDER BY s");
for await (const r of q) { process.send(readdirSync(${JSON.stringify(dir)}).length); ${end}; }
`;
async function run(threads: number, end: string, signal?: NodeJS.Signals): Promise<{ readonly folders: number; readonly code: number | null; readonly signal: NodeJS.Signals | null }> {
  const child = spawn(process.execPath, ['--input-type=module', '-e', program(threads, end)], { stdio: ['ignore', 'ignore', 'ignore', 'ipc'] });
  let folders = 0;
  child.on('message', (n) => { folders = Number(n); if (signal !== undefined) child.kill(signal); });
  return new Promise((resolve) => { child.on('exit', (code, by) => { resolve({ folders, code, signal: by }); }); });
}
const wait = 'await new Promise(() => { setInterval(() => {}, 1000); })';
for (const [what, end, signal, want] of [
  ['process.exit', 'process.exit(3)', undefined, 3], ['an error that nobody catches', "throw new Error('stop')", undefined, 1], ['a signal', wait, 'SIGTERM', 'SIGTERM'], ['Ctrl-C', wait, 'SIGINT', 'SIGINT'],
  ['a signal that the program handles', `process.on('SIGINT', () => process.exit(7)); ${wait}`, 'SIGINT', 7],
] as const) test(`no files stay after ${what}`, async () => {
  const r = await run(1, end, signal);
  assert.ok(r.folders > 0, 'there were files');
  assert.equal(r.signal ?? r.code, want);
  assert.deepEqual(readdirSync(dir), []);
});
test('no files of other threads stay', async () => {
  // Whether the query gets as far as its first row depends on which thread takes the memory first, so this ends as soon as there are files.
  const code = `
import { readdirSync } from 'node:fs';
import { SessionContext } from ${JSON.stringify(new URL('../../src/index.ts', import.meta.url).href)};
const dir = ${JSON.stringify(dir)}, ctx = new SessionContext({ threads: 4, settings: { 'runtime.memory_limit': '24M', 'execution.sort_spill_reservation_bytes': 1000000, 'runtime.temp_directory': dir, 'execution.target_partitions': 4 } });
setInterval(() => { const n = readdirSync(dir).length; if (n > 0) { process.send(n); process.exit(5); } }, 1);
for (;;) await ctx.sql("SELECT value, md5(CAST(value AS VARCHAR)) AS s FROM generate_series(1, 400000) ORDER BY s").toColumns().catch(() => {});
`;
  const child = spawn(process.execPath, ['--input-type=module', '-e', code], { stdio: ['ignore', 'ignore', 'ignore', 'ipc'] });
  let folders = 0;
  child.on('message', (n) => { folders = Number(n); });
  assert.equal(await new Promise((resolve) => { child.on('exit', resolve); }), 5);
  assert.ok(folders > 0);
  assert.deepEqual(readdirSync(dir), []);
});
