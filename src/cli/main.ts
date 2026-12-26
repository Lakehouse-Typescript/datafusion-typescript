#!/usr/bin/env node
import { existsSync, readFileSync, statSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { FairSpillPool, GreedyMemoryPool, TrackingPool } from '../exec/memory.ts';
import { SharedMemoryPool } from '../exec/parallel/memory.ts';
import { type SettingKey, SessionContext } from '../index.ts';
import { SETTINGS } from '../session/settings.ts';
import { type CliOptions, UsageError, parseArgs, usage } from './args.ts';
import { parquetFunctions } from './parquet.ts';
import { prompt } from './prompt.ts';
import { type Output, Shell, errorText } from './shell.ts';

const invoked = process.argv[1]?.split(/[\\/]/).pop();
const cli = invoked === 'datafusion-ts' || invoked === 'datafusion-typescript' ? invoked : 'datafusion';
const version = (): string => (JSON.parse(readFileSync(new URL('../../package.json', import.meta.url), 'utf8')) as { version: string }).version;
const put = (to: NodeJS.WriteStream, text: string | Uint8Array): Promise<void> => new Promise((resolve, reject) => { to.write(text, (e) => { if (e) reject(e); else resolve(); }); });
const terminal: Output = { write: (t) => put(process.stdout, t), error: (t) => put(process.stderr, t) };

/** Settings from the environment, such as DATAFUSION_EXECUTION_BATCH_SIZE, with those of the options. */
function settings(o: CliOptions): Record<string, string> {
  const out: Record<string, string> = { 'explain.format': 'tree', 'format.null': 'NULL' };
  for (const name of Object.keys(SETTINGS)) { const v = process.env[`DATAFUSION_${name.toUpperCase().replaceAll('.', '_')}`]; if (v !== undefined) out[name] = v; }
  if (o.batchSize !== null) out['execution.batch_size'] = String(o.batchSize);
  if (o.diskLimit !== null) out['runtime.max_temp_directory_size'] = `${Number(o.diskLimit) / 1024}K`;
  if (o.spark) out['sql_parser.dialect'] = 'spark';
  return { ...out, 'catalog.information_schema': 'true' };
}
async function readStdin(): Promise<Uint8Array> { const parts: Buffer[] = []; for await (const c of process.stdin) parts.push(c as Buffer); return Buffer.concat(parts); }

async function main(): Promise<void> {
  const o = parseArgs(process.argv.slice(2));
  if (o === 'help') return terminal.write(usage(cli));
  if (o === 'version') return terminal.write(`${cli} ${version()}\n`);
  for (const f of [...o.files, ...o.startup ?? []]) if (f !== '-' && (!existsSync(f) || statSync(f).isDirectory())) throw new UsageError(`Invalid file '${f}'`);
  if (o.dataPath !== null) { if (!existsSync(o.dataPath) || !statSync(o.dataPath).isDirectory()) throw new UsageError(`Invalid data directory '${o.dataPath}'`); process.chdir(o.dataPath); }
  if (!o.quiet) await terminal.write(`DataFusion TypeScript CLI v${version()}\n`);
  const limit = o.memoryLimit === null ? null : Number(o.memoryLimit), pool = limit === null ? null : o.memoryPool === 'fair' ? new FairSpillPool(limit) : o.threads === 1 ? new GreedyMemoryPool(limit) : new SharedMemoryPool(limit);
  const ctx = new SessionContext({
    settings: settings(o) as { [K in SettingKey]?: string }, functions: o.spark ? 'spark' : 'datafusion', filesAsTables: true, threads: o.threads,
    ...(pool !== null && { memoryPool: o.topMemoryConsumers === 0 ? pool : new TrackingPool(pool, o.topMemoryConsumers) }),
  });
  try { await run(ctx, o); } finally { await ctx.close(); }
}
async function run(ctx: SessionContext, o: CliOptions): Promise<void> {
  for (const f of parquetFunctions) ctx.register(f);
  const asks = o.commands.length === 0 && o.files.length === 0, isStdin = (f: string): boolean => f === '-' || f === '/dev/stdin' || f === '/dev/fd/0' || f === '/proc/self/fd/0';
  const shell = new Shell(ctx, terminal, { format: o.format, quiet: o.quiet, maxRows: o.maxRows, stdin: asks || o.files.some(isStdin) ? null : readStdin });
  if (!asks) {
    process.on('SIGINT', () => { shell.cancel(); process.exitCode = 130; });
    for (const f of o.files) await shell.file(f);
    for (const c of o.commands) await shell.execute(c);
    if (shell.failed) process.exitCode ??= 1;
    return;
  }
  const home = join(homedir(), '.datafusionrc');
  for (const f of o.startup ?? (existsSync(home) ? [home] : [])) await shell.file(f);
  if (process.stdin.isTTY && process.stdout.isTTY) return prompt(shell);
  for await (const l of createInterface({ input: process.stdin, crlfDelay: Infinity })) { await shell.line(l); if (shell.done) break; }
  if (!shell.done) await shell.end();
  if (shell.failed) process.exitCode ??= 1;
}
// A reader that has enough, such as `head`, closes the pipe.
process.stdout.on('error', (e: NodeJS.ErrnoException) => { process.exit(e.code === 'EPIPE' ? 0 : 1); });
try { await main(); } catch (e) {
  if (e instanceof UsageError) { await terminal.error(`error: ${e.message}\n\nFor more information, try '${cli} --help'.\n`); process.exitCode = 2; } else { await terminal.error(`Error: ${errorText(e)}\n`); process.exitCode ??= 1; }
}
process.stdin.unref?.();
