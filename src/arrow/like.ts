/* LIKE, regular expression operators and `||` on columns. */
import { DataType as D, isBinary, isString, typeToString } from './datatype.ts';
import { overDict } from './arith.ts';
import { Scalar, Vector, type Datum, type Raw, andValidity, toVector } from './vector.ts';
import { RegexError, compileRegex, regexIsMatch } from '../util/regex.ts';
import { arrowErr, execErr, internalErr } from '../util/errors.ts';

type Test = (s: string) => boolean;
const META = /[\\^$.*+?()[\]{}|/]/g;

/** A test for one LIKE pattern: `%` is any text, `_` one character, `\` makes the next character literal. */
export function likeMatcher(pattern: string, ignoreCase: boolean): Test {
  // Text between the `%` signs; null stands for `_`.
  const parts: (string | null)[][] = [[]];
  let text = '';
  const flush = (): void => { if (text !== '') { parts[parts.length - 1]!.push(text); text = ''; } };
  for (let i = 0; i < pattern.length; i++) {
    const c = pattern[i]!;
    if (c === '\\') { if (i + 1 < pattern.length) text += pattern[++i]!; else text += c; }
    else if (c === '%') { flush(); parts.push([]); }
    else if (c === '_') { flush(); parts[parts.length - 1]!.push(null); }
    else text += c;
  }
  flush();
  if (!ignoreCase && parts.every((p) => p.every((x) => x !== null))) return literalParts(parts.map((p) => p.join('')));
  const last = parts.length - 1;
  const src = parts.map((p) => p.map((x) => (x === null ? '.' : x.replace(META, '\\$&'))).join(''));
  const re = new RegExp(`${last > 0 && src[0] === '' ? '' : '^'}${src.join('.*').replace(/^(\.\*)+|(\.\*)+$/g, '')}${last > 0 && src[last] === '' ? '' : '$'}`, ignoreCase ? 'isu' : 'su');
  return (s) => re.test(s);
}
/** `a%b%c` without `_`: the ends are fixed, and everything between is found left to right. */
function literalParts(p: readonly string[]): Test {
  const first = p[0]!, last = p[p.length - 1]!;
  if (p.length === 1) return (s) => s === first;
  const mid = p.slice(1, -1).filter((x) => x !== '');
  if (mid.length === 0) {
    if (last === '') return first === '' ? () => true : (s) => s.startsWith(first);
    if (first === '') return (s) => s.endsWith(last);
    return (s) => s.length >= first.length + last.length && s.startsWith(first) && s.endsWith(last);
  }
  if (mid.length === 1 && first === '' && last === '') { const m = mid[0]!; return (s) => s.includes(m); }
  return (s) => {
    const end = s.length - last.length;
    if (end < first.length || !s.startsWith(first) || !s.endsWith(last)) return false;
    let at = first.length;
    for (const m of mid) { const i = s.indexOf(m, at); if (i < 0) return false; at = i + m.length; }
    return at <= end;
  };
}

/** Tests every text of a column. */
function testAll(v: Vector, f: Test, negated: boolean): Vector {
  if (v.codes !== null) return overDict(v, (d) => testAll(d, f, negated));
  const n = v.length, d = v.data as string[], valid = v.validity, out = new Uint8Array(n);
  if (valid === null) for (let i = 0; i < n; i++) out[i] = f(d[i]!) !== negated ? 1 : 0;
  else for (let i = 0; i < n; i++) if (valid[i] === 1) out[i] = f(d[i]!) !== negated ? 1 : 0;
  return new Vector(D.Boolean, n, out, valid);
}
/** Tests texts against patterns, compiling each distinct pattern once. */
function testPairs(l: Datum, r: Datum, n: number, negated: boolean, compile: (p: string) => Test): Datum {
  if (l instanceof Scalar && r instanceof Scalar) return Scalar.bool(l.value === null || r.value === null ? null : compile(r.value as string)(l.value as string) !== negated);
  if (r instanceof Scalar) return r.value === null ? Scalar.bool(null) : testAll(l as Vector, compile(r.value as string), negated);
  if (l instanceof Scalar && l.value === null) return Scalar.bool(null);
  const a = toVector(l, n).plain(), b = r.plain(), out = new Uint8Array(n), valid = andValidity(a.validity, b.validity), x = a.data as string[], y = b.data as string[];
  let last: string | null = null, f: Test = () => false;
  const seen = new Map<string, Test>();
  for (let i = 0; i < n; i++) {
    if (valid !== null && valid[i] === 0) continue;
    const p = y[i]!;
    if (p !== last) { last = p; const g = seen.get(p); if (g) f = g; else { f = compile(p); if (seen.size < 1000) seen.set(p, f); } }
    out[i] = f(x[i]!) !== negated ? 1 : 0;
  }
  return new Vector(D.Boolean, n, out, valid);
}
const textOf = (d: Datum): boolean => { const t = d.type; return isString(t) || (t.kind === 'Dictionary' && isString(t.value)) || t.kind === 'Null'; };
const nullBool = (l: Datum, r: Datum, n: number): Datum | null => (l.type.kind === 'Null' || r.type.kind === 'Null' ? (l instanceof Scalar && r instanceof Scalar ? Scalar.bool(null) : Vector.nulls(D.Boolean, n)) : null);

export function like(l: Datum, r: Datum, n: number, negated: boolean, ignoreCase: boolean): Datum {
  if (!textOf(l) || !textOf(r)) throw arrowErr(`Invalid argument error: Invalid string operation: ${typeToString(l.type)} ${negated ? 'N' : ''}${ignoreCase ? 'I' : ''}LIKE ${typeToString(r.type)}`);
  return nullBool(l, r, n) ?? testPairs(l, r, n, negated, (p) => likeMatcher(p, ignoreCase));
}
/** The operators `~`, `~*`, `!~` and `!~*`. */
export function regexMatch(l: Datum, r: Datum, n: number, negated: boolean, ignoreCase: boolean): Datum {
  if (!textOf(l) || !textOf(r)) throw internalErr(`Data type ${typeToString(l.type)} not supported for regex_match_dyn on string array`);
  return nullBool(l, r, n) ?? testPairs(l, r, n, negated, (p) => {
    let re: RegExp;
    try { re = compileRegex(p, ignoreCase ? 'i' : ''); } catch (e) { throw e instanceof RegexError ? execErr(`Regular expression did not compile: ${e.message}`) : e; }
    return (s) => regexIsMatch(re, s);
  });
}

/** `||` on texts or bytes. */
export function concatElements(l: Datum, r: Datum, n: number): Datum {
  const t = l.type.kind === 'FixedSizeBinary' && r.type.kind === 'FixedSizeBinary' ? D.FixedSizeBinary(l.type.size + r.type.size) : l.type.kind === 'Null' ? r.type : l.type;
  if (l instanceof Scalar && r instanceof Scalar) return new Scalar(t, l.value === null || r.value === null ? null : join(l.value, r.value));
  if ((l instanceof Scalar && l.value === null) || (r instanceof Scalar && r.value === null) || t.kind === 'Null') return Vector.nulls(t, n);
  if (isString(t)) {
    const out = new Array<string>(n);
    if (r instanceof Scalar) {
      const a = (l as Vector).plain(), x = a.data as string[], s = r.value as string, valid = a.validity;
      for (let i = 0; i < n; i++) out[i] = valid !== null && valid[i] === 0 ? '' : x[i]! + s;
      return new Vector(t, n, out, valid);
    }
    if (l instanceof Scalar) {
      const b = r.plain(), y = b.data as string[], s = l.value as string, valid = b.validity;
      for (let i = 0; i < n; i++) out[i] = valid !== null && valid[i] === 0 ? '' : s + y[i]!;
      return new Vector(t, n, out, valid);
    }
    const a = l.plain(), b = r.plain(), x = a.data as string[], y = b.data as string[], valid = andValidity(a.validity, b.validity);
    for (let i = 0; i < n; i++) out[i] = valid !== null && valid[i] === 0 ? '' : x[i]! + y[i]!;
    return new Vector(t, n, out, valid);
  }
  if (isBinary(t) || t.kind === 'FixedSizeBinary') {
    const a = toVector(l, n), b = toVector(r, n), out = new Array<Raw>(n);
    for (let i = 0; i < n; i++) { const x = a.get(i), y = b.get(i); out[i] = x === null || y === null ? null : join(x, y); }
    return Vector.from(t, out);
  }
  throw arrowErr(`Compute error: concat not supported for types ${typeToString(l.type)} and ${typeToString(r.type)}`);
}
function join(a: Raw, b: Raw): Raw {
  if (typeof a === 'string') return a + (b as string);
  const x = a as Uint8Array, y = b as Uint8Array, out = new Uint8Array(x.length + y.length);
  out.set(x); out.set(y, x.length);
  return out;
}
