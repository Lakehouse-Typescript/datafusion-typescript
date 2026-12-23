import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { test } from 'node:test';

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
