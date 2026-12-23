import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, test } from 'node:test';
import { promisify } from 'node:util';

const run = promisify(execFile), root = join(import.meta.dirname, '..', '..'), dir = mkdtempSync(join(tmpdir(), 'readme-'));
after(() => rmSync(dir, { recursive: true, force: true }));
const ENTRY: Readonly<Record<string, string>> = { '': 'index.ts', '/arrow': 'arrow/index.ts', '/files': 'files.ts', '/engine': 'engine.ts' };
const examples = [...readFileSync(join(root, 'README.md'), 'utf8').matchAll(/```ts\n([\s\S]*?)```/g)].map((m, i) => {
  const file = join(dir, `example${i + 1}.ts`), code = m[1]!.replace(/from 'datafusion-typescript(\/\w+)?'/g, (_, at: string | undefined) => `from '${join(root, 'src', ENTRY[at ?? '']!)}'`);
  writeFileSync(file, code);
  return { file, code };
});
/** What the comments in the examples say is printed, in this order. */
const PRINTED: readonly RegExp[] = [
  /city: 'Paris', total: 20\.5, orders: 1[\s\S]*so_far[\s\S]*20\.5[\s\S]*27\.75/, /^3\n$/, /ADA +\| high +\| 1[\s\S]*CY +\| low +\| 2/, /^1000405\n100000\n$/, /^\{ p: 6, first: 'AL' \}\n$/,
  /^SCHEMA\nSchema error: No field named nme\. Did you mean 'name'\?\nValid fields are name\.\n$/,
  /^100\n$/,
];

test('the examples in the README have the right types', async () => {
  symlinkSync(join(root, 'node_modules'), join(dir, 'node_modules'));
  writeFileSync(join(dir, 'package.json'), '{"type":"module"}');
  writeFileSync(join(dir, 'tsconfig.json'), JSON.stringify({ extends: join(root, 'tsconfig.json'), compilerOptions: { rootDir: '/', noEmit: true, rewriteRelativeImportExtensions: false, types: ['node'] }, include: ['*.ts'] }));
  const { stdout } = await run(join(root, 'node_modules', '.bin', 'tsc'), ['-p', dir, '--pretty', 'false']).catch((e: { stdout: string }) => e);
  assert.equal(stdout, '');
});
examples.forEach(({ file }, i) => test(`example ${i + 1} in the README runs`, async () => {
  const cwd = join(dir, `run${i + 1}`);
  mkdirSync(cwd);
  const { stdout } = await run(process.execPath, [file], { cwd });
  assert.match(stdout, PRINTED[i]!);
}));
test('every example has an expected output', () => assert.equal(examples.length, PRINTED.length));
