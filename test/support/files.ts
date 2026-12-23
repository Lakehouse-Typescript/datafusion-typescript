/* Files and sessions for tests of tables that read and write files. */
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after } from 'node:test';
import { TestSession } from './engine.ts';

/** A directory that is removed when the test file is done. */
export function scratch(): string {
  const d = mkdtempSync(join(tmpdir(), 'datafusion-'));
  after(() => { rmSync(d, { recursive: true, force: true }); });
  return d;
}
/** Files below a directory, sorted, with random names replaced. */
export const filesIn = (d: string): string[] => (readdirSync(d, { recursive: true, withFileTypes: true })).filter((f) => f.isFile()).map((f) => join(f.parentPath, f.name).slice(d.length + 1).replace(/[A-Za-z0-9]{16}(?=[_.])/, '*')).sort();
/** A session after running some statements. */
export async function sessionWith(statements: readonly string[], settings: Readonly<Record<string, string | number | boolean>> = {}): Promise<TestSession> {
  const s = new TestSession(settings);
  for (const q of statements) await s.batches(q);
  return s;
}
/** Rows as text, one line each. */
export const lines = async (s: TestSession, sql: string): Promise<string[]> => (await s.rows(sql)).map((r) => r.map((v) => (v === null ? 'null' : String(v))).join(' '));
/** The message a statement fails with, without its prefix. */
export async function failure(s: TestSession, sql: string): Promise<string> { try { await s.batches(sql); } catch (e) { return (e as Error).message; } return 'no error'; }
/** The plan that EXPLAIN ANALYZE shows after running a query. */
export const analyzed = async (s: TestSession, sql: string): Promise<string> => (await s.rows(`EXPLAIN ANALYZE ${sql}`)).map((r) => r[1]).join('\n');
/** One metric of the scan in an analyzed plan. */
export const metric = (plan: string, name: string): string | null => new RegExp(`\\b${name}=([^,\\]]*)`).exec(plan.slice(plan.indexOf('DataSourceExec')))?.[1] ?? null;
