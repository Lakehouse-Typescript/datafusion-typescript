/* Writes docs/API.md from the comments in src: `node scripts/reference.ts`. */
import { readFileSync, writeFileSync } from 'node:fs';
import { dirname, join, normalize } from 'node:path';
import { SETTINGS } from '../src/session/settings.ts';

const root = join(import.meta.dirname, '..');
/** Something that has a comment: its name, how it is called, and what the comment says. */
interface Item { readonly kind: string; readonly name: string; readonly call: string; readonly text: string; readonly section: string }

/** Past the text, comment or operator that begins at `at`, or `at` if there is none. */
function skipped(s: string, at: number): number {
  const c = s[at]!;
  if (c === '/' && s[at + 1] === '*') return s.indexOf('*/', at) + 2;
  if (c === '<' && s[at - 1] === ' ') return s[at + 1] === '<' ? at + 2 : at + 1;
  if (c !== "'" && c !== '"' && c !== '`') return at;
  let i = at + 1;
  while (i < s.length && s[i] !== c) i += s[i] === '\\' ? 2 : 1;
  return i + 1;
}
/** The end of what is in brackets that open at `at`. */
function closing(s: string, at: number): number {
  let depth = 0;
  for (let i = at; i < s.length; i++) {
    const after = skipped(s, i);
    if (after > i) { i = after - 1; continue; }
    if ('([{<'.includes(s[i]!)) depth++;
    else if (')]}'.includes(s[i]!) || (s[i] === '>' && s[i - 1] !== '=')) { if (--depth === 0) return i; }
  }
  throw new Error(`no end of ${s.slice(at, at + 80)}`);
}
/** Parts of a list, split at commas that are in no brackets. */
function parts(s: string): string[] {
  const out: string[] = [];
  let from = 0;
  for (let i = 0; i < s.length; i++) {
    const after = skipped(s, i);
    if (after > i) i = after - 1;
    else if ('([{<'.includes(s[i]!)) i = closing(s, i);
    else if (s[i] === ',') { out.push(s.slice(from, i)); from = i + 1; }
  }
  return [...out, s.slice(from)].map((p) => p.trim()).filter((p) => p !== '');
}
/** Names of the parameters of a declaration that begins after its name: `(value, options?)`. */
function parameters(rest: string): string {
  let at = 0;
  if (rest[at] === '<') at = closing(rest, at) + 1;
  if (rest[at] !== '(') return '';
  const names = parts(rest.slice(at + 1, closing(rest, at))).filter((p) => !p.startsWith('this:')).map((p) => {
    const m = /^(\.\.\.)?(\w+)(\?)?/.exec(p);
    return m === null ? 'options' : `${m[1] ?? ''}${m[2]!}${m[3] !== undefined || /^[^=]*[^=]=[^=>]/.test(p.slice(0, p.search(/[<({]/) === -1 ? undefined : p.length)) && / = /.test(p) ? '?' : ''}`;
  });
  return `(${names.join(', ')})`;
}
/** Links of the original's documentation lead nowhere here. */
const unlinked = (text: string): string => text.replace(/\[([^\]]+)\]\((?!https?:)[^)\s]*\)/g, '$1');
/** The text of a comment in one line, without examples in blocks of their own. */
const plain = (comment: string): string => unlinked(comment.replace(/^\/\*\*|\*\/$/g, '').split('\n').map((l) => l.replace(/^\s*\* ?/, '').trim()).join('\n').replace(/\n?(SQL:\n)?```[\s\S]*?```/g, '').replace(/\s+/g, ' ').trim());
const COMMENT = '\\/\\*\\*(?:[^*]|\\*(?!\\/))*\\*\\/';
const WORDS = '(?:(?:export|declare|abstract|override|async|static|readonly|const|function|class|interface|type|get) )*';
/** What a piece of code declares, with comments. `indent` says how deep: members of a class are at 2. */
function items(code: string, indent: string): Item[] {
  const out: Item[] = [], seen = new Set<string>();
  let section = '';
  const what = new RegExp(`^${indent}// ---- (.*) ----$|^${indent}(${COMMENT})\\n(?:${indent}// .*\\n)*${indent}(?!private|protected)(${WORDS})\\*?(\\w+)\\??(?=[(<:= {])`, 'gm');
  for (const m of code.matchAll(what)) {
    if (m[1] !== undefined) { section = m[1]; continue; }
    const words = m[3]!.trim().split(' '), name = m[4]!, kind = words.find((w) => ['class', 'interface', 'type', 'const', 'function'].includes(w)) ?? '';
    if (seen.has(name)) continue;
    seen.add(name);
    let call = '';
    if (!words.includes('get') && !['class', 'interface', 'type'].includes(kind)) {
      // Of several ways to call it, the one that shows most.
      for (const o of code.matchAll(new RegExp(`^${indent}${WORDS}\\*?${name}(?=[(<:= ])`, 'gm'))) {
        const rest = code.slice(o.index + o[0].length), arrow = /^(?::[^=]*)? = (?=[<(])/.exec(rest), found = parameters(arrow === null ? rest : rest.slice(arrow[0].length));
        if (call === '' || (parts(found.slice(1, -1)).length > parts(call.slice(1, -1)).length)) call = found;
      }
    }
    out.push({ kind, name, call, text: plain(m[2]!), section });
  }
  return out;
}
const source = (file: string): string => readFileSync(join(root, 'src', file), 'utf8');
/** The code between the braces of a class or an interface. */
function bodyOf(file: string, name: string): string {
  const code = source(file), m = new RegExp(`^export (?:abstract )?(?:class|interface) ${name}\\b.*\\{$`, 'm').exec(code);
  if (m === null) throw new Error(`no ${name} in ${file}`);
  const from = m.index + m[0].length;
  return code.slice(from, code.indexOf('\n}', from));
}
const line = ({ name, call, text }: Item, before = ''): string => `- **\`${before}${name}${call}\`** ${text}`;
function list(all: readonly Item[], before = ''): string {
  let out = '', section = '';
  for (const i of all) {
    if (i.section !== section) { section = i.section; out += `\n### ${section[0]!.toUpperCase()}${section.slice(1)}\n\n`; }
    out += `${line(i, before)}\n`;
  }
  return out;
}
const members = (file: string, name: string, before = ''): string => list(items(bodyOf(file, name), '  '), before);
/** Options, which are interfaces that extend each other. */
const options = (file: string, ...names: readonly string[]): string => names.map((n) => {
  const code = source(file), about = items(code, '').find((i) => i.name === n)?.text ?? '';
  return `\n**${n}**: ${about}\n\n${members(file, n)}`;
}).join('');
/** Everything that an entry point of the package exports, by the file it comes from. */
function exported(entry: string): Item[] {
  const out: Item[] = [];
  const add = (file: string, wanted: ReadonlySet<string> | null): void => {
    const code = source(file);
    for (const i of items(code, '')) if (wanted === null || wanted.has(i.name)) out.push({ ...i, section: '' });
    for (const m of code.matchAll(/^export (?:type )?\{([^}]*)\} from '([^']+)'/gm)) {
      const names = m[1]!.split(',').map((x) => x.trim().replace(/^type /, '').split(' as ').at(-1)!).filter((n) => n !== '' && (wanted === null || wanted.has(n)));
      if (names.length > 0) add(normalize(join(dirname(file), m[2]!)), new Set(names));
    }
  };
  add(entry, null);
  return out;
}
const entry = (file: string): string => {
  const all = exported(file).sort((a, b) => a.name.localeCompare(b.name)), types = all.filter((i) => i.kind === 'type' || i.kind === 'interface');
  return `${all.filter((i) => !types.includes(i)).map((i) => line(i)).join('\n')}\n\nTypes: ${types.map((i) => `\`${i.name}\``).join(', ')}.\n`;
};
const functions = items(source('api/functions.ts'), '').filter((i) => i.kind === 'const');
const NAMED = new Set(['and', 'or', 'when', 'col', 'lit', 'interval', 'exists', 'scalarSubquery', 'preceding', 'following']);

/** The whole document. */
export function reference(): string {
  return `# API reference

<!-- Written by scripts/reference.ts from the comments in src. Do not edit it by hand. -->

Everything here has types and the same comments in your editor. For how things fit together, read the [guide](GUIDE.md).

[SessionContext](#sessioncontext) · [DataFrame and Query](#dataframe-and-query) · [Expressions](#expressions) ·
[Functions](#functions) · [Your own functions and tables](#your-own-functions-and-tables) · [Options](#options) ·
[Settings](#settings) · [/arrow](#datafusion-typescriptarrow) · [/files](#datafusion-typescriptfiles) · [/engine](#datafusion-typescriptengine)

## SessionContext

\`new SessionContext(options)\` starts a session. The options:

${members('api/context.ts', 'SessionOptions')}
${members('api/context.ts', 'SessionContext', 'ctx.')}
## DataFrame and Query

A \`Query\` is a \`DataFrame\` whose table has to be looked up first. It has the methods that make other frames and those that run it.
Await it for the \`DataFrame\`.

${members('api/dataframe.ts', 'DataFrame', 'df.')}
## Expressions

What callbacks such as \`(o) => o.price.gt(5)\` get and return.

${items(source('api/expr.ts'), '').filter((i) => NAMED.has(i.name)).map((i) => line(i)).join('\n')}

${members('api/expr.ts', 'Expr', 'e.')}
## Functions

All are in \`f\`: \`import { f } from 'datafusion-typescript'\`. SQL has them under their names with underscores, \`f.dateTrunc\` is
\`date_trunc\`, and the comments in your editor say more about each. \`new SessionContext({ functions: 'spark' })\` adds those of Apache
Spark to SQL.

${list(functions, 'f.')}
## Your own functions and tables

${[...items(source('api/udf.ts'), ''), ...items(source('api/tables.ts'), '')].filter((i) => i.kind === 'function' || i.kind === 'const').map((i) => line(i)).join('\n')}
${options('api/udf.ts', 'FunctionInfo', 'UdfOptions', 'AsyncUdfOptions', 'ColumnUdfOptions', 'UdafOptions', 'UdwfOptions', 'WindowRowsOf')}${options('api/tables.ts', 'TableDefinition', 'TableScanRequest')}
## Options

${options('api/types.ts', 'RowOptions')}${options('api/files.ts', 'ReadOptions', 'TextReadOptions', 'CsvReadOptions', 'JsonReadOptions', 'WriteOptions', 'CsvWriteOptions', 'JsonWriteOptions', 'ParquetWriteOptions')}
## Settings

For \`settings\` of a session, \`ctx.set\`, and \`SET datafusion.…\` in SQL. Names, defaults and descriptions are those of DataFusion.

| Setting | Default | |
| --- | --- | --- |
${Object.entries(SETTINGS).map(([name, [, value, text]]) => `| \`${name}\` | ${value === null || value === '' ? '' : `\`${value}\``} | ${unlinked(text.replace(/\s+/g, ' ').replaceAll('|', '\\|'))} |`).join('\n')}

## datafusion-typescript/arrow

${entry('arrow/index.ts')}
## datafusion-typescript/files

${entry('files.ts')}
## datafusion-typescript/engine

For those who extend the engine. These follow the engine's own structure and may change between minor versions.

${entry('engine.ts')}`.replace(/\n{3,}/g, '\n\n');
}
if (process.argv[1] === import.meta.filename) writeFileSync(join(root, 'docs', 'API.md'), reference());
