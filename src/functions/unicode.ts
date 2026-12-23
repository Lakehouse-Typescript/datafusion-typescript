// Ported from Apache DataFusion (Apache-2.0).
import { DataType as D, type DataType, Field } from '../arrow/datatype.ts';
import type { Datum } from '../arrow/vector.ts';
import { execErr } from '../util/errors.ts';
import { MAX_STRING, STR, STR_DICT, STRING_SECTION, astral, charCount, charIndex, isLead, lengthType, mapBound, mapLeaf, plainText, textFunction, type Int } from './string.ts';
import { implicitly, native, sig, signature, type TypeSignature } from './signature.ts';
import type { ScalarFunction } from './types.ts';

const same = (types: readonly DataType[]): DataType => types[0]!;
const TEXT = [D.Utf8View, D.Utf8, D.LargeUtf8];
const exactEach = (...rest: ((t: DataType) => DataType)[]): TypeSignature => sig.oneOf(...TEXT.map((t) => sig.exact(t, ...rest.map((f) => f(t)))));
const int64 = (): DataType => D.Int64, utf8 = (): DataType => D.Utf8, alike = (t: DataType): DataType => t;

const ALNUM = /[\p{Alphabetic}\p{N}]/u;
/** Capitalizes the first letter of every run of letters and digits and lowers the rest. */
function initcap(s: string): string {
  const n = s.length, out = new Array<number>(n);
  if (n > 4096) return initcapUnicode(s);
  for (let i = 0, inWord = false; i < n; i++) {
    const c = s.charCodeAt(i), letter = (c | 32) >= 97 && (c | 32) <= 122;
    if (c > 127) return initcapUnicode(s);
    out[i] = !letter ? c : inWord ? c | 32 : c & ~32;
    inWord = letter || (c >= 48 && c <= 57);
  }
  return String.fromCharCode.apply(null, out);
}
function initcapUnicode(s: string): string {
  let out = '', inWord = false;
  for (const c of s) { out += inWord ? c.toLowerCase() : c.toUpperCase(); inWord = ALNUM.test(c); }
  return out;
}

function reverse(s: string): string {
  if (astral(s) || s.length > 4096) return [...s].reverse().join('');
  const n = s.length, a = new Array<number>(n);
  for (let i = 0; i < n; i++) a[n - 1 - i] = s.charCodeAt(i);
  return String.fromCharCode.apply(null, a);
}

/** Where the last `k` characters of `s` start. */
function fromEnd(s: string, k: number): number {
  let i = s.length;
  if (k >= i) return 0;
  if (k > 16 && !astral(s)) return i - k;
  for (; k > 0 && i > 0; k--) i -= i > 1 && isLead(s.charCodeAt(i - 2)) ? 2 : 1;
  return i;
}
const left = (count: Int): ((s: string) => string) => {
  const k = Number(count);
  return k >= 0 ? (s) => s.slice(0, charIndex(s, k)) : (s) => s.slice(0, fromEnd(s, -k));
};
const right = (count: Int): ((s: string) => string) => {
  const k = Number(count);
  return k > 0 ? (s) => s.slice(fromEnd(s, k)) : k === 0 ? () => '' : (s) => s.slice(charIndex(s, -k));
};

const PAD: TypeSignature = sig.oneOf(...TEXT.flatMap((t) => [sig.exact(t, D.Int64), ...TEXT.map((f) => sig.exact(t, D.Int64, f))]));
function pad(name: string, atStart: boolean, description: string): ScalarFunction {
  const prepare = (length: Int, fill: string = ' '): ((s: string) => string) => {
    const k = Math.max(0, Number(length)), most = k > 2147483647 ? 2147483647 : MAX_STRING;
    if (k > most) throw execErr(`${name} requested length ${length} too large, maximum allowed length is ${most}`);
    const wide = astral(fill), units = [...fill];
    return (s) => {
      if (!wide && !astral(s)) return s.length >= k ? s.slice(0, k) : atStart ? s.padStart(k, fill) : s.padEnd(k, fill);
      const missing = k - charCount(s);
      if (missing <= 0) return s.slice(0, charIndex(s, k));
      if (units.length === 0) return s;
      const p = fill.repeat(Math.floor(missing / units.length)) + units.slice(0, missing % units.length).join('');
      return atStart ? p + s : s + p;
    };
  };
  return textFunction(name, {
    types: PAD, returns: (t) => plainText(t[0]!), bind: prepare, check: 'constants',
    doc: { description, syntax: `${name}(str, n[, padding_str])`, example: `${name}('Dolly', 10, 'hello') = '${atStart ? 'helloDolly' : 'Dollyhello'}'` },
  });
}

/** `substr` with SQL positions: characters before position 1 count towards the length. */
const substr = (start: Int, count?: Int): ((s: string) => string) => {
  const from = Number(start) - 1, to = count === undefined ? Infinity : from + Number(count);
  if (count !== undefined && count < 0) return () => { throw execErr(`negative count not allowed: ${count}`); };
  if (start <= -9223372036854775808n) return () => { throw execErr(`start position overflow: ${start}`); };
  return (s) => s.slice(charIndex(s, from), charIndex(s, to));
};
const wideKey = (t: DataType): boolean => t.kind === 'Int32' || t.kind === 'UInt32' || t.kind === 'Int64' || t.kind === 'UInt64';

function substrIndex(delimiter: string, count: Int): (s: string) => string {
  const k = Number(count), w = delimiter.length;
  if (k === 0 || w === 0) return () => '';
  if (k > 0) return (s) => {
    let at = -w;
    for (let i = 0; i < k; i++) { at = s.indexOf(delimiter, at + w); if (at < 0) return s; }
    return s.slice(0, at);
  };
  return (s) => {
    let at = s.length;
    for (let i = 0; i > k; i--) { at = at < w ? -1 : s.lastIndexOf(delimiter, at - w); if (at < 0) return s; }
    return s.slice(at + w);
  };
}

/** Replaces characters of `from` by the one at the same position of `to`, or removes them. */
function translate(from: string, to: string): (s: string) => string {
  const map = new Map<string, string>(), by = [...to];
  let i = 0;
  for (const c of from) { if (!map.has(c)) map.set(c, by[i] ?? ''); i++; }
  if (map.size === 0) return (s) => s;
  if (astral(from)) return (s) => { let out = ''; for (const c of s) out += map.get(c) ?? c; return out; };
  // One slot per ASCII character lets most text skip the map.
  const ascii = Array.from({ length: 128 }, (_, c) => map.get(String.fromCharCode(c)));
  return (s) => {
    let out = '', start = 0;
    for (let j = 0; j < s.length; j++) {
      const c = s.charCodeAt(j), r = c < 128 ? ascii[c] : map.get(s[j]!);
      if (r === undefined) continue;
      if (start < j) out += s.slice(start, j);
      out += r;
      start = j + 1;
    }
    return start === 0 ? s : out + s.slice(start);
  };
}

export const unicodeFunctions: readonly ScalarFunction[] = [
  textFunction('character_length', {
    aliases: ['length', 'char_length'], types: sig.coercible(implicitly(native.String, ['Any'], native.String, true)),
    returns: (t) => mapLeaf(t[0]!, lengthType), bind: () => charCount,
    doc: { description: 'Gives the number of characters in a string.', syntax: 'character_length(str)', example: "character_length('Ångström') = 8" },
  }),
  textFunction('find_in_set', {
    types: exactEach(alike), returns: (t) => lengthType(t[0]!),
    bind(list: string) {
      const at = new Map<string, number>();
      list.split(',').forEach((x, i) => { if (!at.has(x)) at.set(x, i + 1); });
      return (s: string) => at.get(s) ?? 0;
    },
    doc: { description: 'Gives the position, from 1, of a string in a comma-separated list, or 0 when it is not there.', syntax: 'find_in_set(str, strlist)', example: "find_in_set('b', 'a,b,c,d') = 2" },
  }),
  textFunction('initcap', {
    types: sig.coercible(STR_DICT), returns: same, bind: () => initcap,
    doc: { description: 'Capitalizes the first character of each word and lowers the others. Anything that is not a letter or digit separates words.', syntax: 'initcap(str)', example: "initcap('apache datafusion') = 'Apache Datafusion'" },
  }),
  textFunction('left', {
    types: exactEach(int64), returns: same, bind: left,
    doc: { description: 'Gives the first `n` characters of a string. A negative `n` leaves out that many characters at the end.', syntax: 'left(str, n)', example: "left('datafusion', 4) = 'data'" },
  }),
  pad('lpad', true, 'Fills the left side of a string up to `n` characters with another string (a space by default). Longer strings are cut on the right.'),
  textFunction('reverse', {
    types: sig.coercible(implicitly(native.String, ['Any'], native.String, true)), returns: same, bind: () => reverse,
    doc: { description: 'Reverses the order of the characters of a string.', syntax: 'reverse(str)', example: "reverse('datafusion') = 'noisufatad'" },
  }),
  textFunction('right', {
    types: exactEach(int64), returns: same, bind: right,
    doc: { description: 'Gives the last `n` characters of a string. A negative `n` leaves out that many characters at the start.', syntax: 'right(str, n)', example: "right('datafusion', 6) = 'fusion'" },
  }),
  pad('rpad', false, 'Fills the right side of a string up to `n` characters with another string (a space by default). Longer strings are cut.'),
  textFunction('strpos', {
    aliases: ['instr', 'position'], types: sig.coercible(STR, STR), returns: (t) => lengthType(t[0]!),
    returnField: (a) => new Field('strpos', lengthType(a.types[0]!), a.fields.some((f) => f.nullable)),
    bind: (find: string) => (s: string) => { const i = s.indexOf(find); return i <= 0 || !astral(s) ? i + 1 : charCount(s.slice(0, i)) + 1; },
    doc: { description: 'Gives the position, from 1, where a substring first occurs in a string, or 0 when it does not.', syntax: 'strpos(str, substr)', example: "strpos('datafusion', 'fus') = 5" },
  }),
  {
    name: 'substr', aliases: ['substring'],
    signature: signature((() => {
      const n = implicitly(native.Int64, [native.Int32], native.Int64);
      return sig.oneOf(sig.coercible(STR_DICT, n), sig.coercible(STR_DICT, n, n));
    })(), 'immutable', ['str', 'start_pos', 'length']),
    // A dictionary with small keys might not have room for the new values.
    returnType: ({ types: [t] }) => (t!.kind === 'Dictionary' && !wideKey(t!.key) ? t!.value : t!),
    invoke(args, ctx): Datum { return mapBound(args, ctx, substr); },
    doc: { description: 'Gives `length` characters of a string from a position counted from 1, or all that follow. A start before 1 uses up some of the length.', syntax: 'substr(str, start_pos[, length])', example: "substr('datafusion', 5, 3) = 'fus'", section: STRING_SECTION },
  },
  textFunction('substr_index', {
    aliases: ['substring_index'], types: exactEach(alike, int64), returns: same, bind: substrIndex,
    doc: { description: 'Gives what comes before the `count`-th occurrence of a delimiter. A negative count works from the end and gives what comes after.', syntax: 'substr_index(str, delim, count)', example: "substr_index('www.apache.org', '.', 2) = 'www.apache'" },
  }),
  textFunction('translate', {
    types: exactEach(utf8, utf8), returns: same, bind: translate,
    doc: { description: 'Replaces each character found in `from` by the one at the same position in `to`, or removes it when `to` is shorter.', syntax: 'translate(str, from, to)', example: "translate('twice', 'wic', 'her') = 'there'" },
  }),
];
