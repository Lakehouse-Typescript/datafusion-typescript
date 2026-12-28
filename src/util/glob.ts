/* File name patterns, as Rust's `glob` crate reads them. */
import { DataFusionError } from './errors.ts';

const bad = (at: number, why: string): DataFusionError => new DataFusionError('EXTERNAL', `Pattern syntax error near position ${at}: ${why}`);
// A hex escape is a literal hyphen both inside and outside a Unicode character class.
const literal = (c: string): string => c === '-' ? '\\x2d' : c.replace(/[\\^$.*+?()[\]{}|/]/g, '\\$&');

/** What `[...]` starting at `i` matches, and where the pattern goes on. */
function charClass(p: readonly string[], i: number): readonly [string, number] {
  const not = p[i + 1] === '!', from = i + (not ? 2 : 1), to = p.indexOf(']', from + 1);
  if (to < 0) throw bad(i, 'invalid range pattern');
  const cs = p.slice(from, to);
  let set = '';
  for (let k = 0; k < cs.length; k++) {
    if (cs[k + 1] !== '-' || k + 2 >= cs.length) { set += literal(cs[k]!); continue; }
    const start = cs[k]!, end = cs[k + 2]!;
    if (start.codePointAt(0)! <= end.codePointAt(0)!) set += `${literal(start)}-${literal(end)}`;
    k += 2;
  }
  return [set === '' ? (not ? '.' : '(?!)') : `[${not ? '^' : ''}${set}]`, to + 1];
}
/** Compiles a pattern. `*` and `?` match slashes too; `**` stands for any number of directories. */
export function globRegExp(pattern: string): RegExp {
  const p = [...pattern];
  let out = '';
  for (let i = 0; i < p.length;) {
    const c = p[i]!;
    if (c === '?') { out += '.'; i++; } else if (c === '[') { const [set, next] = charClass(p, i); out += set; i = next; } else if (c !== '*') { out += literal(c); i++; } else {
      const start = i;
      while (p[i] === '*') i++;
      if (i - start > 2) throw bad(start + 2, 'wildcards are either regular `*` or recursive `**`');
      if (i - start === 1) { out += '.*'; continue; }
      if ((start > 0 && p[start - 1] !== '/') || (i < p.length && p[i] !== '/')) throw bad(start > 0 && p[start - 1] !== '/' ? start - 1 : i, 'recursive wildcards must form a single path component');
      out += i < p.length ? '(?:.*/)?' : '.*';
      i++;
    }
  }
  return new RegExp(`^${out}$`, 'su');
}
