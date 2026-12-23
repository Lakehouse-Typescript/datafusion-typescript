/* URL functions that behave as in Apache Spark. Ported from Apache DataFusion (Apache-2.0). */
import type { DataType } from '../../arrow/datatype.ts';
import type { Raw } from '../../arrow/vector.ts';
import { execErr } from '../../util/errors.ts';
import { parseUrl, percentDecode, type ParsedUrl } from '../../util/url.ts';
import { mapStrict } from '../kernels.ts';
import { sig, signature } from '../signature.ts';
import { mapValues } from '../string.ts';
import type { ScalarFunction } from '../types.ts';

const first = ({ types }: { readonly types: readonly DataType[] }): DataType => types[0]!;

/** Splits a text once. The second part is null without the separator. */
const cut = (s: string, at: string): [string, string | null] => { const i = s.indexOf(at); return i < 0 ? [s, null] : [s.slice(0, i), s.slice(i + 1)]; };
/** A text without a scheme is a path with query and fragment. */
function relative(value: string): ParsedUrl {
  const [before, fragment] = cut(value, '#'), [path, query] = cut(before, '?');
  return { scheme: '', authority: '', username: '', password: null, host: null, path, query, fragment };
}
/** Whether the text has nothing between host and query, where the parser puts a slash. */
function lacksPath(value: string): boolean {
  const at = value.indexOf('://');
  return at >= 0 && !/^[^/?#]*\//.test(value.slice(at + 3));
}
function queryValue(query: string | null, key: string): string | null {
  for (const pair of query?.split('&') ?? []) { const [name, value] = cut(pair, '='); if (name === key && value !== null) return value; }
  return null;
}
function parsePart(value: string, part: string, key?: string): string | null {
  let url = parseUrl(value);
  const isRelative = 'error' in url;
  if ('error' in url) {
    if (url.error !== 'RelativeUrlWithoutBase') throw execErr(url.error);
    if (value.includes('://')) throw execErr(`The url is invalid: ${value}. Use \`try_parse_url\` to tolerate invalid URL and return NULL instead. SQLSTATE: 22P02`);
    url = relative(value);
  }
  const path = !isRelative && url.path === '/' && lacksPath(value) ? '' : url.path;
  switch (part) {
    case 'PATH': return path;
    case 'QUERY': return key === undefined ? url.query : queryValue(url.query, key);
    case 'REF': return url.fragment;
    case 'FILE': return url.query === null ? path : `${path}?${url.query}`;
    case 'HOST': return url.host;
    case 'PROTOCOL': return isRelative ? null : url.scheme;
    case 'AUTHORITY': return isRelative ? null : url.authority;
    case 'USERINFO': return url.username === '' ? null : url.username + (url.password === null ? '' : `:${url.password}`);
    default: return null;
  }
}

/** What Rust says about bytes that are not UTF-8. */
function utf8Error(b: Uint8Array): string {
  for (let i = 0; i < b.length;) {
    const c = b[i]!, size = c < 0x80 ? 1 : c < 0xc2 ? 0 : c < 0xe0 ? 2 : c < 0xf0 ? 3 : c < 0xf5 ? 4 : 0;
    if (size === 0) return `invalid utf-8 sequence of 1 bytes from index ${i}`;
    for (let k = 1; k < size; k++) {
      const x = b[i + k], least = k > 1 ? 0x80 : c === 0xe0 ? 0xa0 : c === 0xf0 ? 0x90 : 0x80, most = k > 1 ? 0xbf : c === 0xed ? 0x9f : c === 0xf4 ? 0x8f : 0xbf;
      if (x === undefined) return `incomplete utf-8 byte sequence from index ${i}`;
      if (x < least || x > most) return `invalid utf-8 sequence of ${k} bytes from index ${i}`;
    }
    i += size;
  }
  return '';
}
function decode(s: string): string {
  if (!/[%+]/.test(s)) return s;
  const bad = /%(?![0-9A-Fa-f]{2})/.exec(s);
  if (bad !== null) {
    const at = Buffer.byteLength(s.slice(0, bad.index)), rest = Buffer.from(s.slice(bad.index));
    throw execErr(`Invalid percent-encoding: ${rest.length < 3 ? 'incomplete sequence' : `invalid hex sequence '%${rest.toString('latin1', 1, 3)}'`} at position ${at}`);
  }
  const plain = s.replaceAll('+', ' ');
  try { return decodeURIComponent(plain); } catch { throw execErr(`Invalid UTF-8 sequence: ${utf8Error(percentDecode(plain))}`); }
}
const ESCAPES: Readonly<Record<string, string>> = { '%20': '+', '!': '%21', "'": '%27', '(': '%28', ')': '%29', '~': '%7E' };
const encode = (s: string): string => (/[^\w*.-]/.test(s) ? encodeURIComponent(s).replace(/%20|[!'()~]/g, (c) => ESCAPES[c]!) : s);

/** Gives null where `f` fails. */
const attempt = <A extends readonly never[]>(f: (...args: A) => Raw) => (...args: A): Raw => { try { return f(...args); } catch { return null; } };
const PARSE = signature(sig.oneOf(sig.string(2), sig.string(3))), TEXT = signature(sig.string(1));
export const urlFunctions: readonly ScalarFunction[] = [
  { name: 'parse_url', signature: PARSE, returnType: first, invoke: (args, ctx) => mapStrict(args, ctx, parsePart) },
  { name: 'try_parse_url', signature: PARSE, returnType: first, invoke: (args, ctx) => mapStrict(args, ctx, attempt(parsePart as (...args: never[]) => Raw)) },
  { name: 'try_url_decode', signature: TEXT, returnType: first, invoke: (args, ctx) => mapStrict(args, ctx, attempt(decode as (...args: never[]) => Raw)) },
  { name: 'url_decode', signature: TEXT, returnType: first, invoke: ([s], ctx) => mapValues(s!, ctx.returnType, decode) },
  { name: 'url_encode', signature: TEXT, returnType: first, invoke: ([s], ctx) => mapValues(s!, ctx.returnType, encode) },
];
