/* Runs one sqllogictest file, record by record. */
import { createHash } from 'node:crypto';
import { mkdirSync, rmSync } from 'node:fs';
import { basename, dirname, isAbsolute, resolve } from 'node:path';
import type { RecordBatch } from '../../src/arrow/batch.ts';
import { DataFusionError } from '../../src/util/errors.ts';
import type { Engine } from '../../src/session/engine.ts';
import { testContext } from './context.ts';
import { resultRows, typeLetters } from './format.ts';
import { type SltRecord, parseSlt } from './parse.ts';

export type Kind = 'result' | 'explain' | 'statement' | 'queryError' | 'statementError';
/** `reason` is null if the record passed. */
export interface Outcome { readonly at: string; readonly kind: Kind; readonly sql: string; readonly reason: string | null; readonly crash: boolean }

const IGNORE = '<slt:ignore>';
function matches(actual: readonly string[], expected: readonly string[]): boolean {
  if (!expected.some((l) => l.includes(IGNORE))) return actual.length === expected.length && actual.every((l, i) => l === expected[i]);
  const text = actual.join('\n');
  let at = 0;
  for (const [i, part] of expected.join('\n').split(IGNORE).entries()) {
    if (part === '') continue;
    const k = text.indexOf(part, at);
    if (k < 0 || (i === 0 && k !== 0)) return false;
    at = k + part.length;
  }
  return true;
}
function errorMatches(r: SltRecord, message: string): boolean {
  if (r.errorText !== null) return r.errorText === message.trim();
  if (!r.error) return true;
  const inline = /^\(\?(\w+)\)/.exec(r.error), source = r.error.slice(inline?.[0].length ?? 0), flags = (inline?.[1] ?? '').replace('x', '');
  try { return new RegExp(source, `${flags}u`).test(message); } catch { return new RegExp(source, flags).test(message); }
}
const first = (a: readonly string[], b: readonly string[]): string => { const i = a.findIndex((l, k) => l !== b[k]), n = i < 0 ? a.length : i; return `line ${n + 1}\n  ours:   ${a[n] ?? '(end)'}\n  theirs: ${b[n] ?? '(end)'}`; };

async function runRecord(engine: Engine, r: SltRecord, spark: boolean, root: string, signal: AbortSignal): Promise<{ readonly reason: string | null; readonly crash: boolean }> {
  const expectsError = r.error !== null, fail = (reason: string, crash = false) => ({ reason, crash });
  let rows: string[][], types: string;
  try {
    const plan = await engine.physical(await engine.sql(r.sql)), batches: RecordBatch[] = [];
    for await (const b of engine.stream(plan, { signal })) batches.push(b);
    types = typeLetters(plan.schema);
    rows = resultRows(batches, plan.schema, spark, root);
  } catch (e) {
    if (signal.aborted) return fail('took too long', true);
    const ours = e instanceof DataFusionError, message = ours ? `DataFusion error: ${e.message}` : (e as Error)?.stack ?? String(e);
    if (!expectsError) return fail(message.slice(0, 4000), !ours);
    return ours && errorMatches(r, message) ? { reason: null, crash: false } : fail(`expected error: ${r.errorText ?? r.error}\nour error:      ${message.slice(0, 4000)}`, !ours);
  }
  if (expectsError) return fail(`expected error: ${r.errorText ?? r.error}\nbut it succeeded`);
  if (r.kind === 'statement') return { reason: null, crash: false };
  if (types !== r.types) return fail(`column types: ours ${types}, theirs ${r.types}`);
  if (r.sort === 'rowsort') rows.sort((a, b) => { for (let i = 0; i < a.length; i++) { const x = Buffer.compare(Buffer.from(a[i]!), Buffer.from(b[i] ?? '')); if (x !== 0) return x; } return a.length - b.length; });
  else if (r.sort === 'valuesort') rows = rows.flat().sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b))).map((v) => [v]);
  const expected = r.results.map((l) => l.trimEnd()), actual = /^\d+ values hashing to /.test(expected[0] ?? '') ? [hashed(rows)] : r.valuewise ? rows.flat() : rows.map((x) => x.join(' ').trimEnd());
  if (matches(actual, expected)) return { reason: null, crash: false };
  const some = (l: readonly string[]): string => l.slice(0, 60).join('\n') + (l.length > 60 ? `\n… ${l.length - 60} more` : '');
  return fail(`first difference: ${first(actual, expected)}\n-- ours:\n${some(actual)}\n-- theirs:\n${some(expected)}`);
}
/** Stands for a long result in the files. */
function hashed(rows: readonly (readonly string[])[]): string {
  const values = rows.flat();
  return `${values.length} values hashing to ${createHash('md5').update(values.map((v) => `${v}\n`).join('')).digest('hex')}`;
}
const kindOf = (r: SltRecord): Kind => (r.error !== null ? (r.kind === 'query' ? 'queryError' : 'statementError') : r.kind === 'statement' ? 'statement' : /^\s*(--.*\n\s*)*explain/i.test(r.sql) ? 'explain' : 'result');

/** `base` is DataFusion's `datafusion/sqllogictest` folder, which must be the working directory; `file` is relative to its `test_files`, or the whole path of another file. */
export async function runFile(base: string, file: string, options: { readonly limitMs?: number; readonly lines?: ReadonlySet<number> } = {}): Promise<Outcome[]> {
  const records = parseSlt(resolve(base, 'test_files', file)), spark = file.startsWith('spark/'), root = dirname(dirname(resolve(base))).replace(/^\//, '');
  let configs: [string, string][][] = [[]];
  for (const r of records) if (r.kind === 'control' && r.words[0] === 'configMatrix') {
    const [key, values] = r.words[1]!.split('=') as [string, string];
    configs = configs.flatMap((c) => [...new Set(values.split(',').map((v) => v.trim()))].map((v): [string, string][] => [...c, [key.trim(), v]]));
  }
  const worst = new Map<SltRecord, Outcome>();
  for (const config of configs) {
    if (!isAbsolute(file)) {
      const scratch = resolve(base, 'test_files/scratch', basename(file, '.slt'));
      rmSync(scratch, { recursive: true, force: true });
      mkdirSync(scratch, { recursive: true });
    }
    const context = await testContext(file);
    try {
      const engines = new Map<string, Engine>([['default', context.engine]]);
      for (const [k, v] of config) await context.engine.sql(`SET ${k} = '${v.replaceAll("'", "''")}'`);
      for (const r of records) {
        if (r.kind !== 'statement' && r.kind !== 'query') continue;
        let engine = engines.get(r.connection);
        if (engine === undefined) engines.set(r.connection, (engine = (await testContext(file)).engine));
        const { reason, crash } = await runRecord(engine, r, spark, root, AbortSignal.timeout(options.limitMs ?? 20_000));
        const at = `${r.file.replace(/^.*?\/(test_files|data\/sqlite)\//, '')}:${r.line}`, had = worst.get(r);
        if (had === undefined || (had.reason === null && reason !== null)) worst.set(r, { at, kind: kindOf(r), sql: r.sql, crash, reason: reason !== null && config.length > 0 ? `[${config.map((c) => c.join('=')).join(', ')}]\n${reason}` : reason });
      }
    } finally { context.close(); }
  }
  return [...worst.values()];
}
