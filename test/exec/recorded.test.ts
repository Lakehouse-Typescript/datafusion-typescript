/*
 * Runs the statements in test/fixtures/sql and compares the results with those recorded there, which are the real engine's.
 *
 * Blocks are separated by empty lines. A block is a statement, or `FILE path` and the text of a file. After `----` come the
 * rows, sorted, or the error. `$DIR` is an empty directory that is made for each run. With RECORD=1 the files are rewritten.
 */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { DEFAULT_FORMAT, formatValue } from '../../src/arrow/display.ts';
import { TestSession } from '../support/engine.ts';
import { scratch } from '../support/files.ts';

const folder = new URL('../fixtures/sql/', import.meta.url), record = process.env['RECORD'] !== undefined;
const FORMAT = { ...DEFAULT_FORMAT, null: 'NULL' };
async function resultOf(s: TestSession, sql: string, dir: string): Promise<string> {
  try {
    const rows = (await s.batches(sql.replaceAll('$DIR', dir))).flatMap((b) => Array.from({ length: b.numRows }, (_, i) => b.columns.map((c) => formatValue(c.type, c.get(i), FORMAT).trimEnd().replaceAll('\n', '\n  ')).join(' | ')));
    return rows.sort().join('\n').replaceAll(dir, '$DIR').replaceAll(dir.slice(1), '$DIR');
  } catch (e) { return `error: ${(e as Error).message.replaceAll(dir, '$DIR')}`; }
}
for (const name of readdirSync(folder)) test(`recorded results: ${name}`, async () => {
  const at = new URL(name, folder), dir = scratch(), s = new TestSession(), out: string[] = [];
  for (const block of readFileSync(at, 'utf8').trimEnd().split('\n\n')) {
    const [statement, expected = ''] = block.split('\n----\n') as [string, string?], file = /^FILE (.+)\n([^]*)$/.exec(statement);
    if (file !== null) { const path = `${dir}/${file[1]}`; mkdirSync(dirname(path), { recursive: true }); writeFileSync(path, `${file[2]}\n`); out.push(block); continue; }
    const got = await resultOf(s, statement, dir);
    if (!record) assert.equal(got, expected, statement);
    out.push(got === '' ? statement : `${statement}\n----\n${got}`);
  }
  if (record) writeFileSync(at, `${out.join('\n\n')}\n`);
});
