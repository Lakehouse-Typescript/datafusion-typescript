/* Turns simple regular expressions into LIKE, `=` or IN. */
import type { Operator } from '../../arrow/coercion.ts';
import { Scalar } from '../../arrow/vector.ts';
import { BinaryExpr, type Expr, InListExpr, LikeExpr, LiteralExpr } from '../../logical/expr.ts';
import { planErr } from '../../util/errors.ts';
import { RegexError, type RegexShape, isCostlyRegex, regexShape } from '../../util/regex.ts';
import { NULL_BOOL, stringLiteral } from './utils.ts';

const MAX_ALTERNATIVES = 4;
export const isRegexOp = (op: Operator): boolean => op === '~' || op === '~*' || op === '!~' || op === '!~*';
/** Whether a constant pattern should not be compiled while planning. */
export const isCostlyPattern = (op: Operator, pattern: Expr): boolean => {
  const p = pattern.kind === 'literal' ? pattern.value.value : null;
  return typeof p === 'string' && isCostlyRegex(p, op.endsWith('*') ? 'i' : '');
};

/** A simpler form of `left op right`, or null. */
export function simplifyRegex(left: Expr, op: Operator, right: Expr): Expr | null {
  const pattern = stringLiteral(right);
  if (pattern === null || pattern.value === null) return null;
  const not = op.startsWith('!'), ignoreCase = op.endsWith('*'), text = (s: string): Expr => new LiteralExpr(new Scalar(pattern.type, s));
  if (pattern.value === '.*') return not ? left.isNull().and(NULL_BOOL) : left.isNotNull().or(NULL_BOOL);
  let shape: RegexShape | null;
  try { shape = regexShape(pattern.value as string); } catch (e) { if (e instanceof RegexError) throw planErr(`Regular expression did not compile: ${e.message}`); throw e; }
  if (shape === null) return null;
  const like = (p: string | null): Expr | null => (p === null ? null : new LikeExpr(left, text(p), not, null, ignoreCase));
  const lower = (s: RegexShape): Expr | null => {
    if (s === 'empty') return like('%');
    if (typeof s === 'string') return null;
    if ('text' in s) return like(isPlain(s.text) ? `%${s.text}%` : null);
    if (!('all' in s)) return null;
    const [first, middle, last] = s.all, inner = s.all.length === 2 ? { text: '' } : middle!;
    if (first === 'start' && s.all.at(-1) === 'end' && s.all.length <= 3) {
      if (typeof inner === 'object' && 'text' in inner) {
        if (!isPlain(inner.text)) return null;
        return ignoreCase ? like(inner.text) : new BinaryExpr(left, not ? '!=' : '=', text(inner.text));
      }
      if (last === 'end' && !ignoreCase && typeof inner === 'object' && 'group' in inner) {
        const words = groupWords(inner.group);
        return words === null ? null : new InListExpr(left, words.map(text), not);
      }
    }
    if (s.all.length === 2) {
      const [a, b] = s.all as [RegexShape, RegexShape];
      if (a === 'start' && typeof b === 'object' && 'text' in b) return like(isPlain(b.text) ? `${b.text}%` : null);
      if (b === 'end' && typeof a === 'object' && 'text' in a) return like(isPlain(a.text) ? `%${a.text}` : null);
    }
    return null;
  };
  if (typeof shape === 'string' || !('any' in shape)) return lower(shape);
  if (shape.any.length > MAX_ALTERNATIVES) return null;
  let all: Expr | null = null;
  for (const s of shape.any) {
    const e = lower(s);
    if (e === null) return null;
    all = all === null ? e : not ? all.and(e) : all.or(e);
  }
  return all;
}
const isPlain = (s: string): boolean => !/[%_]/.test(s);
/** The texts that a group such as `(a|bc)` can be. */
function groupWords(g: RegexShape | null): string[] | null {
  if (g === null || typeof g === 'string') return null;
  if ('text' in g) return [g.text];
  if (!('any' in g)) return null;
  const words = g.any.map((s) => (typeof s === 'object' && 'text' in s ? s.text : null));
  return words.includes(null) ? null : (words as string[]);
}
