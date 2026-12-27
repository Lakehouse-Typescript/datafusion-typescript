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
interface Example { readonly file: string; readonly code: string }
/** The TypeScript in a document, each piece as a file that uses the sources. */
function examplesOf(document: string, folder: string): Example[] {
  mkdirSync(join(dir, folder));
  return [...readFileSync(join(root, document), 'utf8').matchAll(/```ts\n([\s\S]*?)```/g)].map((m, i) => {
    const file = join(dir, folder, `example${i + 1}.ts`), code = m[1]!.replace(/from 'datafusion-typescript(\/\w+)?'/g, (_, at: string | undefined) => `from '${join(root, 'src', ENTRY[at ?? '']!)}'`);
    writeFileSync(file, code);
    return { file, code };
  });
}
async function compiles(folder: string): Promise<void> {
  const at = join(dir, folder);
  symlinkSync(join(root, 'node_modules'), join(at, 'node_modules'));
  writeFileSync(join(at, 'package.json'), '{"type":"module"}');
  writeFileSync(join(at, 'tsconfig.json'), JSON.stringify({ extends: join(root, 'tsconfig.json'), compilerOptions: { rootDir: '/', noEmit: true, rewriteRelativeImportExtensions: false, noPropertyAccessFromIndexSignature: true, types: ['node'] }, include: ['*.ts'] }));
  const { stdout } = await run(join(root, 'node_modules', '.bin', 'tsc'), ['-p', at, '--pretty', 'false']).catch((e: { stdout: string }) => e);
  assert.equal(stdout, '');
}
const examples = examplesOf('README.md', 'readme');
/** What the comments in the examples say is printed, in this order. */
const PRINTED: readonly RegExp[] = [
  /city: 'Paris', total: 20\.5, orders: 1[\s\S]*so_far[\s\S]*20\.5[\s\S]*27\.75/, /^\{ names: 3 \}\n$/, /ADA +\| high +\| 1[\s\S]*CY +\| low +\| 2/, /^1000405\n100000\n$/,
  /^\{ amount: \[ '1\.01', '2\.68' \] \}\n$/, /^\{ p: 6, first: 'AL' \}\n$/,
  /^SCHEMA\nSchema error: No field named nme\. Did you mean 'name'\?\nValid fields are name\.\n$/,
  /^100\n$/,
];

test('the examples in the README have the right types', () => compiles('readme'));
examples.forEach(({ file }, i) => test(`example ${i + 1} in the README runs`, async () => {
  const cwd = join(dir, `run${i + 1}`);
  mkdirSync(cwd);
  const { stdout } = await run(process.execPath, [file], { cwd });
  assert.match(stdout, PRINTED[i]!);
}));
test('every example has an expected output', () => assert.equal(examples.length, PRINTED.length));

const guide = examplesOf('docs/GUIDE.md', 'guide');
test('the examples in the guide have the right types', () => compiles('guide'));
/** In the guide, a comment after console.log is what it prints. Long values are printed on several lines. */
guide.forEach(({ file, code }, i) => test(`example ${i + 1} in the guide prints what it says`, async () => {
  const cwd = join(dir, `guide-run${i + 1}`), want = [...code.matchAll(/console\.log\(.*\); \/\/ (.*)$/gm)].map((m) => m[1]!), flat = (x: string): string => x.replace(/\s+/g, ' ').trim();
  mkdirSync(cwd);
  const { stdout } = await run(process.execPath, [file], { cwd });
  assert.equal(want.length, code.match(/console\.log\(/g)?.length ?? 0, 'every console.log has a comment');
  assert.equal(flat(stdout), flat(want.join(' ')));
}));
