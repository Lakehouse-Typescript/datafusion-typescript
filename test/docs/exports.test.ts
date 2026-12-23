import assert from 'node:assert/strict';
import { existsSync, readFileSync, readdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { test } from 'node:test';
import { reference } from '../../scripts/reference.ts';
import { DataFrame, Expr, SessionContext } from '../../src/index.ts';

const src = join(import.meta.dirname, '..', '..', 'src');
const declaration = (name: string): RegExp => new RegExp(`^export (?:declare )?(?:abstract )?(?:async )?(?:const|function\\*?|class|interface|type|let) (${name})\\b`, 'gm');
/** What a module gives: names, with the text of the file that declares each and where. `wanted` maps names inside the module to those outside. */
function exportsOf(file: string, wanted: ReadonlyMap<string, string> | null = null): Map<string, { readonly text: string; readonly at: number }> {
  const text = readFileSync(file, 'utf8'), out = new Map<string, { text: string; at: number }>();
  for (const m of text.matchAll(declaration('\\w+'))) if (!out.has(m[1]!) && (wanted === null || wanted.has(m[1]!))) out.set(wanted?.get(m[1]!) ?? m[1]!, { text, at: m.index });
  for (const m of text.matchAll(/^export (?:type )?\{([^}]*)\} from '([^']+)'/gm)) {
    const names = m[1]!.split(',').map((x) => x.trim().replace(/^type /, '').split(' as ')).filter(([a]) => a !== '').map(([a, b = a]) => [a!, b!] as const).filter(([, b]) => wanted === null || wanted.has(b)).map(([a, b]) => [a, wanted?.get(b) ?? b] as const);
    if (names.length > 0) for (const [k, v] of exportsOf(join(dirname(file), m[2]!), new Map(names))) out.set(k, v);
  }
  return out;
}
for (const [entry, least] of [['index.ts', 80], ['arrow/index.ts', 50], ['files.ts', 60], ['engine.ts', 60], ['api/functions.ts', 200]] as const) test(`everything in src/${entry} says what it is`, () => {
  const all = [...exportsOf(join(src, entry))];
  assert.ok(all.length >= least, `found only ${all.length} exports`);
  assert.deepEqual(all.filter(([, { text, at }]) => !text.slice(0, at).trimEnd().endsWith('*/')).map(([name]) => name), []);
});

const root = join(src, '..'), documents = ['README.md', ...readdirSync(join(root, 'docs')).map((f) => join('docs', f))];
test('the API reference is up to date', () => assert.ok(readFileSync(join(root, 'docs', 'API.md'), 'utf8') === reference(), 'run: npm run reference'));
test('the API reference has every method of the main classes', () => {
  const text = readFileSync(join(root, 'docs', 'API.md'), 'utf8'), named = (prefix: string): Set<string> => new Set([...text.matchAll(new RegExp(`^- \\*\\*\`${prefix}\\.(\\w+)`, 'gm'))].map((m) => m[1]!));
  const methods = (c: { readonly prototype: object }): string[] => Object.getOwnPropertyNames(c.prototype).filter((n) => n !== 'constructor');
  // Methods that are private to TypeScript have no comment, or say so in the source.
  const hidden = (file: string): Set<string> => new Set([...readFileSync(join(src, 'api', file), 'utf8').matchAll(/^  (?:private|protected) (?:async |get |\*)*(\w+)/gm)].map((m) => m[1]!));
  for (const [prefix, c, file] of [['ctx', SessionContext, 'context.ts'], ['df', DataFrame, 'dataframe.ts'], ['e', Expr, 'expr.ts']] as const) assert.deepEqual(methods(c).filter((n) => !named(prefix).has(n) && !hidden(file).has(n)), [], file);
});
/** What a heading is called in a link. */
const anchor = (heading: string): string => heading.toLowerCase().replace(/[^\w\- ]/g, '').replaceAll(' ', '-');
for (const file of documents) test(`links in ${file} lead somewhere`, () => {
  const plain = (f: string): string => readFileSync(f, 'utf8').replace(/```[\s\S]*?```/g, '');
  for (const [, to] of plain(join(root, file)).matchAll(/\]\(([^)\s]+)\)/g)) {
    if (/^https?:/.test(to!)) continue;
    const [path = '', hash] = to!.split('#'), target = path === '' ? join(root, file) : join(root, dirname(file), path);
    assert.ok(existsSync(target), to);
    if (hash !== undefined) assert.ok([...plain(target).matchAll(/^#+ (.*)$/gm)].some((m) => anchor(m[1]!) === hash), to);
  }
});
