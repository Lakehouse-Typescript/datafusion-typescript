/*
 * Runs DataFusion's sqllogictest files and reports how many records pass.
 *
 *   DATAFUSION_SLT=<datafusion>/datafusion/sqllogictest node test/slt/run.ts [pattern …] [--jobs N] [--limit SECONDS] [--show N] [--out FILE] [--summary FILE] [--quiet]
 *
 * Patterns are regular expressions for paths below `test_files`. Each file runs in one of N processes.
 */
import { type ChildProcess, fork } from 'node:child_process';
import { globSync, statSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { type Kind, type Outcome, runFile } from './run-file.ts';

const { positionals, values } = parseArgs({
  allowPositionals: true,
  options: { jobs: { type: 'string', default: '2' }, limit: { type: 'string', default: '60' }, show: { type: 'string', default: '5' }, out: { type: 'string' }, summary: { type: 'string' }, quiet: { type: 'boolean', default: false }, worker: { type: 'boolean', default: false } },
});
const base = process.env['DATAFUSION_SLT'];
if (base === undefined) { console.error('Set DATAFUSION_SLT to the datafusion/sqllogictest folder of a DataFusion checkout'); process.exit(2); }

if (values.worker) {
  process.chdir(base);
  // An error nobody waits for belongs to the operator that caused it, but must not end the other files.
  process.on('unhandledRejection', (e) => { process.send!({ stray: String((e as Error)?.stack ?? e) }); });
  process.on('message', (file: string) => { void runFile(base, file).then((outcomes) => process.send!({ file, outcomes }), (e: unknown) => process.send!({ file, error: String((e as Error)?.stack ?? e) })); });
} else await main(resolve(base));

interface FileResult { readonly file: string; readonly outcomes: readonly Outcome[]; readonly error: string | null; readonly ms: number }
async function main(dir: string): Promise<void> {
  const all = globSync('**/*.slt', { cwd: resolve(dir, 'test_files') }).filter((f) => !f.startsWith('scratch/')), wanted = positionals.map((p) => new RegExp(p));
  const files = all.filter((f) => wanted.length === 0 || wanted.some((w) => w.test(f))).sort((a, b) => statSync(resolve(dir, 'test_files', b)).size - statSync(resolve(dir, 'test_files', a)).size);
  const results: FileResult[] = [], strays: string[] = [], queue = files.slice();
  const seconds = Number(values.limit);
  await Promise.all(Array.from({ length: Math.min(Number(values.jobs), files.length) }, async () => {
    let child: ChildProcess | null = null;
    for (let file = queue.shift(); file !== undefined; file = queue.shift()) {
      child ??= fork(process.argv[1]!, ['--worker'], { env: { ...process.env, DATAFUSION_SLT: dir }, stdio: ['ignore', 'inherit', 'inherit', 'ipc'], execArgv: process.execArgv });
      const at = performance.now(), run: ChildProcess = child;
      const answer = await new Promise<{ outcomes?: Outcome[]; error?: string }>((done) => {
        const timer = setTimeout(() => finish({ error: `took more than ${seconds} s` }), seconds * 1000);
        const onMessage = (m: { file?: string; stray?: string; outcomes?: Outcome[]; error?: string }): void => { if (m.stray !== undefined) strays.push(`${file}: ${m.stray}`); else finish(m); };
        const onExit = (code: number | null, signal: string | null): void => finish({ error: `the process ended (${signal ?? code})` });
        const finish = (m: { outcomes?: Outcome[]; error?: string }): void => { clearTimeout(timer); run.off('message', onMessage); run.off('exit', onExit); done(m); };
        run.on('message', onMessage).on('exit', onExit);
        run.send(file);
      });
      if (answer.outcomes === undefined) { child.kill('SIGKILL'); child = null; }
      results.push({ file, outcomes: answer.outcomes ?? [], error: answer.error ?? null, ms: performance.now() - at });
    }
    child?.kill();
  }));
  report(results, strays);
}
function report(results: readonly FileResult[], strays: readonly string[]): void {
  const kinds: Kind[] = ['result', 'statement', 'explain', 'queryError', 'statementError'], outcomes = results.flatMap((r) => r.outcomes);
  const table = Object.fromEntries(kinds.map((k) => { const of = outcomes.filter((o) => o.kind === k), ok = of.filter((o) => o.reason === null).length; return [k, { records: of.length, passed: ok, failed: of.length - ok, crashed: of.filter((o) => o.crash).length, percent: of.length === 0 ? 100 : Math.floor((ok / of.length) * 10000) / 100 }]; }));
  console.table(table);
  const dead = results.filter((r) => r.error !== null), clean = results.filter((r) => r.error === null && r.outcomes.every((o) => o.reason === null)).length;
  console.log(`${results.length} files, ${clean} without failures, ${dead.length} not finished`);
  for (const d of dead) console.log(`  ${d.file}: ${d.error!.split('\n').slice(0, 3).join(' | ')}`);
  if (strays.length > 0) console.log(`${strays.length} errors that nothing waited for, first: ${strays[0]!.slice(0, 600)}`);
  const failures = outcomes.filter((o) => o.reason !== null), text = (o: Outcome): string => `== ${o.at} [${o.kind}${o.crash ? ', crash' : ''}]\n${o.sql.trim()}\n-> ${o.reason}`;
  if (values.out !== undefined) writeFileSync(values.out, failures.map(text).join('\n\n'));
  if (values.summary !== undefined) writeFileSync(values.summary, JSON.stringify({ table, files: results.map((r) => ({ file: r.file, ms: Math.round(r.ms), error: r.error, passed: r.outcomes.filter((o) => o.reason === null).length, failed: r.outcomes.filter((o) => o.reason !== null).map((o) => o.at) })) }, null, 1));
  if (!values.quiet) for (const o of failures.slice(0, Number(values.show))) console.log(`\n${text(o).slice(0, 3000)}`);
  process.exitCode = failures.length + dead.length === 0 ? 0 : 1;
}
