// Ported from sqlparser-rs (Apache-2.0).
import { DataFusionError } from '../util/errors.ts';
import { type Dialect, GENERIC } from './dialect.ts';

export type TokenKind =
  | 'word' | 'number' | 'string' | 'dqString' | 'national' | 'escaped' | 'unicode' | 'hex' | 'bytes' | 'raw' | 'dollar' | 'placeholder' | 'op' | 'eof';
export interface Token {
  readonly kind: TokenKind;
  /** Text of the token without quotes; for operators the operator itself. */
  readonly value: string;
  /** Upper-case word when it is not quoted, else ''. */
  readonly kw: string;
  /** Opening quote of a delimited identifier. */
  readonly quote: string | null;
  readonly line: number;
  readonly col: number;
  readonly start: number;
  readonly end: number;
}

const tokenizerError = (m: string, line: number, col: number): DataFusionError =>
  new DataFusionError('SQL_PARSE', `TokenizerError("${m} at Line: ${line}, Column: ${col}")`);
const isDigit = (c: string | undefined): boolean => c !== undefined && c >= '0' && c <= '9';
const isScalar = (code: number): boolean => code <= 0x10ffff && (code < 0xd800 || code > 0xdfff);
const OPS3 = ['||/', '->>', '!~*', '!~~', '~~*', '<=>', '#>>'], OPS4 = ['!~~*'];
const OPS2 = ['->', '||', '|>', '=>', '==', '!=', '!~', '<=', '<>', '<<', '<@', '>=', '>>', '::', ':=', '&&', '^@', '~*', '~~', '#>', '#-', '@>', '@?', '@@', '?|', '?&', '|/', '!!'];

/** Splits SQL text into tokens. Whitespace and comments are dropped. */
export function tokenize(sql: string, dialect: Dialect = GENERIC): Token[] {
  const out: Token[] = [], n = sql.length, { flags, start: isStart, part: isPart, quotes } = dialect;
  let i = 0, line = 1, lineStart = 0;
  let counted = 0, column = 1;
  /** Column of a position on the current line, counted on from the last one asked for. */
  const colOf = (p: number): number => {
    if (counted < lineStart || p < counted) { counted = lineStart; column = 1; }
    for (; counted < p; counted++) if ((sql.charCodeAt(counted) & 0xfc00) !== 0xdc00) column++;
    return column;
  };
  const newlines = (from: number, to: number): void => { for (let k = from; k < to; k++) if (sql.charCodeAt(k) === 10) { line++; lineStart = k + 1; } };
  const charAt = (p: number): string => { const c = sql.codePointAt(p); return c === undefined ? '' : c > 0xffff ? String.fromCodePoint(c) : sql[p]!; };
  const words = (p: number): number => { while (p < n) { const c = charAt(p); if (!isPart.test(c)) break; p += c.length; } return p; };

  /** How many characters of a name `#` or `@` starts, 0 if it is an operator. */
  const sigil = (ch: string, next: string, third: string): number => {
    const geometric = flags.has('geometric');
    if (ch === '@' && next === '@' && !geometric) return third === '' || third === ' ' ? 0 : 2 + third.length;
    return next === '' || (ch === '#' ? ' ->' : ' >?\'"`').includes(next) || (geometric && (next === ch || next === '-')) ? 0 : 1 + next.length;
  };
  /** Reads a quoted string starting at the quote; gives its text and the position after it. */
  const quoted = (p: number, q: string, mode: 'plain' | 'backslash' | 'raw' | 'keepBackslash', what: string): [string, number] => {
    const l = line, c = colOf(p);
    let s = '', from = ++p;
    for (;;) {
      if (p >= n) throw tokenizerError(what, l, c);
      const ch = sql[p]!;
      if (ch === q) {
        if (sql[p + 1] === q && mode !== 'raw') { s += sql.slice(from, p + 1); p += 2; from = p; continue; }
        return [s + sql.slice(from, p), p + 1];
      }
      if (ch === '\\' && mode === 'backslash' && p + 1 < n) {
        s += sql.slice(from, p);
        const e = sql[p + 1]!, m = ({ '0': '\0', a: '\x07', b: '\b', f: '\f', n: '\n', r: '\r', t: '\t', Z: '\x1a' } as Record<string, string>)[e];
        s += m ?? (e === '%' || e === '_' ? '\\' + e : e);
        p += 2; from = p; continue;
      }
      p++;
    }
  };
  const escaped = (p: number): [string, number] => {
    const l = line, c = colOf(p - 1), bad = (): never => { throw tokenizerError('Unterminated encoded string literal', l, c); };
    const byte = (v: number): string => v > 0 && v < 128 ? String.fromCharCode(v) : bad();
    let s = '';
    for (p++; ;) {
      if (p >= n) bad();
      const ch = sql[p]!;
      if (ch === "'") { if (sql[p + 1] === "'") { s += "'"; p += 2; continue; } return [s, p + 1]; }
      if (ch !== '\\') { s += ch; p++; continue; }
      const e = sql[p + 1]; p += 2;
      const plain = ({ b: '\b', f: '\f', n: '\n', r: '\r', t: '\t' } as Record<string, string>)[e ?? ''];
      if (plain !== undefined) s += plain;
      else if (e === 'u' || e === 'U') {
        const k = e === 'u' ? 4 : 8, h = sql.slice(p, p + k), code = parseInt(h, 16);
        if (h.length !== k || /[^0-9a-fA-F]/.test(h) || code === 0 || !isScalar(code)) bad();
        s += String.fromCodePoint(code); p += k;
      } else if (e === 'x') {
        const h = /^[0-9a-fA-F]{1,2}/.exec(sql.slice(p, p + 2));
        if (h === null) s += 'x'; else { s += byte(parseInt(h[0], 16)); p += h[0].length; }
      } else if (e !== undefined && e >= '0' && e <= '7') {
        const h = /^[0-7]{1,3}/.exec(sql.slice(p - 1, p + 2))![0];
        s += byte(parseInt(h, 8) & 255); p += h.length - 1;
      } else if (e === '\0') bad();
      else s += e ?? '';
    }
  };
  const unicode = (p: number): [string, number] => {
    const fail = (why: string): never => { newlines(i, p); throw tokenizerError(why, line, colOf(p)); };
    let s = '';
    for (p++; p < n;) {
      const ch = sql[p++]!;
      if (ch === "'") {
        if (sql[p] !== "'") return [s, p];
        p++; s += "'"; continue;
      }
      if (ch !== '\\') { s += ch; continue; }
      if (sql[p] === '\\') { p++; s += '\\'; continue; }
      const long = sql[p] === '+';
      if (long) p++;
      let code = 0;
      for (let k = long ? 6 : 4; k > 0; k--) {
        if (p === n) fail('Unexpected EOF while parsing hex digit in escaped unicode string.');
        const digit = charAt(p); p += digit.length;
        const d = parseInt(digit, 16);
        if (Number.isNaN(d)) fail('Invalid hex digit in escaped unicode string: ' + digit);
        code = code * 16 + d;
      }
      if (!isScalar(code)) fail('Invalid unicode character: ' + code.toString(16));
      s += String.fromCodePoint(code);
    }
    return fail('Unterminated unicode encoded string literal');
  };

  while (i < n) {
    const c = sql.charCodeAt(i);
    if (c === 10) { i++; line++; lineStart = i; continue; }
    if (c === 32 || (c >= 9 && c <= 13) || c === 0xa0 || c === 0xfeff || (c > 127 && /\s/.test(sql[i]!))) { i++; continue; }
    const ch = charAt(i), next = sql[i + 1], start = i, l = line, col = colOf(i);
    const push = (kind: TokenKind, value: string, end: number, quote: string | null = null): void => {
      const kw = kind === 'word' && quote === null ? value.toUpperCase() : '';
      out.push({ kind, value, kw, quote, line: l, col, start, end });
      newlines(start, end); i = end;
    };
    if (ch === '-' && next === '-') { const e = sql.indexOf('\n', i); i = e < 0 ? n : e; continue; }
    if (ch === '/' && next === '*') {
      let p = i + 2, depth = 1;
      while (depth > 0) {
        if (p >= n) throw tokenizerError('Unexpected EOF while in a multi-line comment', l, col);
        if (sql[p] === '*' && sql[p + 1] === '/') { depth--; p += 2; } else if (sql[p] === '/' && sql[p + 1] === '*' && flags.has('nestedComments')) { depth++; p += 2; } else p++;
      }
      newlines(i, p); i = p; continue;
    }
    if (next === "'" || (next === '"' && !quotes.includes('"'))) {
      const lower = ch.toLowerCase();
      if (lower === 'x' && next === "'") { const [s, e] = quoted(i + 1, "'", 'plain', 'Unterminated string literal'); push('hex', s, e); continue; }
      if (lower === 'n' && next === "'") { const [s, e] = quoted(i + 1, "'", flags.has('backslashEscape') ? 'backslash' : 'plain', 'Unterminated string literal'); push('national', s, e); continue; }
      if (lower === 'e' && next === "'" && flags.has('escapeString')) { const [s, e] = escaped(i + 1); push('escaped', s, e); continue; }
      if (lower === 'b' && ['generic', 'postgresql', 'bigquery', 'mysql'].includes(dialect.name)) { const [s, e] = quoted(i + 1, next, 'plain', 'Unterminated string literal'); push('bytes', s, e); continue; }
      if (lower === 'r' && ['generic', 'bigquery', 'databricks', 'spark'].includes(dialect.name)) { const [s, e] = quoted(i + 1, next, 'raw', 'Unterminated string literal'); push('raw', s, e); continue; }
    }
    if ((ch === 'u' || ch === 'U') && next === '&' && sql[i + 2] === "'" && flags.has('unicodeString')) { const [s, e] = unicode(i + 2); push('unicode', s, e); continue; }
    if (ch === "'") { const [s, e] = quoted(i, "'", flags.has('backslashEscape') ? 'backslash' : 'plain', 'Unterminated string literal'); push('string', s, e); continue; }
    if (quotes.includes(ch)) {
      const q = ch === '[' ? ']' : ch;
      if (ch !== '[' || dialect.name === 'mssql') { const [s, e] = quoted(i, q, 'plain', `Expected close delimiter '${q}' before EOF.`); push('word', s, e, ch); continue; }
    }
    if (ch === '"') { const [s, e] = quoted(i, '"', flags.has('backslashEscape') ? 'backslash' : 'plain', 'Unterminated string literal'); push('dqString', s, e); continue; }
    if (isDigit(ch) || (ch === '.' && isDigit(next))) {
      let p = i;
      const digits = (): void => { while (isDigit(sql[p]) || (sql[p] === '_' && flags.has('numericUnderscore') && isDigit(sql[p + 1]))) p++; };
      digits();
      if (p === i + 1 && ch === '0' && sql[p] === 'x') { let e = p + 1; while (/[0-9a-fA-F]/.test(sql[e] ?? '')) e++; push('hex', sql.slice(p + 1, e), e); continue; }
      if (sql[p] === '.') p++;
      digits();
      let exp = false;
      if (sql[p] === 'e' || sql[p] === 'E') {
        const q = sql[p + 1] === '+' || sql[p + 1] === '-' ? p + 2 : p + 1;
        if (isDigit(sql[q])) { p = q; digits(); exp = true; }
      }
      if (flags.has('numericPrefix') && !exp) { const e = words(p); if (e > p) { push('word', sql.slice(i, e), e); continue; } }
      const text = sql.slice(i, p).replaceAll('_', '');
      push('number', sql[p] === 'L' ? text + 'L' : text, sql[p] === 'L' ? p + 1 : p);
      continue;
    }
    if (ch === '$') {
      if (next === '$') {
        const e = sql.indexOf('$$', i + 2);
        if (e < 0) throw tokenizerError('Unterminated dollar-quoted string', l, col);
        push('dollar', sql.slice(i + 2, e), e + 2); continue;
      }
      let p = i + 1; while (/[\p{Alphabetic}0-9_]/u.test(sql[p] ?? '')) p++;
      if (sql[p] === '$' && p > i + 1 && dialect.name !== 'sqlite') {
        const tag = sql.slice(i, p + 1), e = sql.indexOf(tag, p + 1);
        if (e < 0) throw tokenizerError('Unterminated dollar-quoted, expected $', l, col);
        push('dollar', sql.slice(p + 1, e), e + tag.length); continue;
      }
      push('placeholder', sql.slice(i, p), p); continue;
    }
    if (ch === '?' && (!flags.has('geometric') || (next !== '|' && next !== '&'))) { let p = i + 1; while (isDigit(sql[p])) p++; push('placeholder', sql.slice(i, p), p); continue; }
    if (isStart.test(ch)) {
      const own = ch === '#' || ch === '@' ? sigil(ch, next ?? '', charAt(i + 2)) : ch.length;
      if (own > 0) { const e = words(i + own); push('word', sql.slice(i, e), e); continue; }
    }
    if (ch === '#' && ['mysql', 'bigquery', 'snowflake', 'hive'].includes(dialect.name)) { const e = sql.indexOf('\n', i); i = e < 0 ? n : e; continue; }
    if (ch === '/' && next === '/' && dialect.name === 'snowflake') { const e = sql.indexOf('\n', i); i = e < 0 ? n : e; continue; }
    if (ch === '/' && next === '/' && flags.has('intDiv')) { push('op', '//', i + 2); continue; }
    const four = sql.slice(i, i + 4), three = four.slice(0, 3), two = four.slice(0, 2);
    if (OPS4.includes(four)) { push('op', four, i + 4); continue; }
    if (OPS3.includes(three)) { push('op', three, i + 3); continue; }
    if (OPS2.includes(two) && !(two === '|>' && !flags.has('pipe')) && !(two[0] === '?' && !flags.has('geometric'))) { push('op', two, i + 2); continue; }
    if ('()[]{},;.:+-*/%=<>!|&^~#@?\\'.includes(ch)) { push('op', ch, i + 1); continue; }
    throw tokenizerError(`Unexpected character '${ch}'`, l, col);
  }
  return out;
}

/** The token as sqlparser prints it in messages. */
export function tokenText(t: Token): string {
  switch (t.kind) {
    case 'eof': return 'EOF';
    case 'word': return t.quote === null ? t.value : `${t.quote}${t.value}${t.quote === '[' ? ']' : t.quote}`;
    case 'string': return `'${t.value}'`;
    case 'dqString': return `"${t.value}"`;
    case 'national': return `N'${t.value}'`;
    case 'escaped': return `E'${t.value}'`;
    case 'unicode': return `U&'${t.value}'`;
    case 'hex': return `X'${t.value}'`;
    case 'bytes': return `B'${t.value}'`;
    case 'raw': return `R'${t.value}'`;
    case 'dollar': return `$$${t.value}$$`;
    default: return t.value === '==' ? '==' : t.value === '!=' ? '<>' : t.value;
  }
}
