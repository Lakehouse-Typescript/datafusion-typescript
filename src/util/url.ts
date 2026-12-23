/* A URL parser that follows the `url` crate, version 2.5, where it differs from the standard (and from Node's `URL`) in paths of `file:` and in errors. Ported from rust-url (Apache-2.0 or MIT). */
import { domainToASCII } from 'node:url';

export interface ParsedUrl {
  readonly scheme: string;
  /** User, password, host and port as they are written before the path. Empty without a host. */
  readonly authority: string;
  readonly username: string;
  readonly password: string | null;
  readonly host: string | null;
  readonly path: string;
  readonly query: string | null;
  readonly fragment: string | null;
}
/** What is wrong with a URL, named as in the crate. */
export interface UrlError { readonly error: 'EmptyHost' | 'IdnaError' | 'InvalidPort' | 'InvalidIpv4Address' | 'InvalidIpv6Address' | 'InvalidDomainCharacter' | 'RelativeUrlWithoutBase' }
const EMPTY: UrlError = { error: 'EmptyHost' }, BAD_NAME: UrlError = { error: 'IdnaError' }, BAD_IPV6: UrlError = { error: 'InvalidIpv6Address' };

const encodeChar = (c: string): string => Buffer.from(c).toString('hex').toUpperCase().replace(/../g, '%$&');
/** Percent-encodes the characters of a set. */
function encoder(set: RegExp): (s: string) => string {
  const all = new RegExp(set, 'gu');
  return (s) => (set.test(s) ? s.replace(all, encodeChar) : s);
}
const encodeControls = encoder(/[^ -~]/), encodeFragment = encoder(/[^!-~]|["<>`]/), encodePath = encoder(/[^!-~]|["<>`#?{}]/), encodeUser = encoder(/[^!-~]|["<>`#?{}/:;=@[\\\]^|]/);
const encodeQuery = encoder(/[^!-~]|["#<>]/), encodeSpecialQuery = encoder(/[^!-~]|["#<>']/);

const DEFAULT_PORTS: Readonly<Record<string, string>> = { http: '80', https: '443', ws: '80', wss: '443', ftp: '21' };
const DRIVE = /^[A-Za-z][:|]$/, STARTS_WITH_DRIVE = /^[/\\?#][A-Za-z][:|](?:$|[/\\?#])/, DOTS = /(?:^|[/\\])(?:\.|%2e){1,2}(?:$|[/\\])/i;

/** Resolves `.` and `..`, and encodes. `start` is the part of the path that is already there. A drive letter removes the host of a file. */
function parsePath(start: string, input: string, special: boolean, file: { dropsHost: boolean } | null): string {
  if (special && input.includes('\\')) input = input.replaceAll('\\', '/');
  if (file === null && !DOTS.test(input)) return start + encodePath(input);
  let out = start;
  const parts = input.split('/');
  parts.forEach((part, i) => {
    const slash = i < parts.length - 1, at = out.length, dots = part.replace(/%2e/gi, '.');
    if (dots === '..') {
      if (out.endsWith('/') && out.lastIndexOf('/', out.length - 2) >= 0 && out.length > 1 && !STARTS_WITH_DRIVE.test(out.slice(out.lastIndexOf('/', out.length - 2)))) out = out.slice(0, -1);
      const last = out.lastIndexOf('/') + 1;
      if (!(file !== null && /^[A-Za-z]:$/.test(out.slice(last)))) out = out.slice(0, last);
      if (slash && !out.endsWith('/')) out += '/';
    } else if (dots === '.') {
      if (!out.endsWith('/')) out += '/';
    } else {
      const drive = file !== null && at === 1 && DRIVE.test(part);
      if (drive) file.dropsHost = true;
      out += (drive ? `${part[0]!}:` : encodePath(part)) + (slash ? '/' : '');
    }
  });
  return file === null ? out : `/${out.replace(/^\/+/, '')}`;
}

function parseIpv6(host: string): string | UrlError {
  if (!host.endsWith(']')) return BAD_IPV6;
  try { return new URL(`http://${host}`).hostname; } catch { return BAD_IPV6; }
}
/** The value of a part of an IPv4 address: decimal, octal after `0`, hexadecimal after `0x`. NaN when it is none. */
function ipv4Number(s: string): number {
  if (/^0x[0-9a-f]*$/i.test(s)) return s.length === 2 ? 0 : Number(s);
  if (/^0[0-7]+$/.test(s)) return parseInt(s, 8);
  return /^(?:0|[1-9]\d*)$/.test(s) ? Number(s) : NaN;
}
/** An address when the last part of the domain is a number, or else the domain. */
function parseIpv4(domain: string): string | UrlError {
  const parts = domain.split('.');
  if (parts.length > 1 && parts.at(-1) === '') parts.pop();
  if (!/^\d+$/.test(parts.at(-1)!) && Number.isNaN(ipv4Number(parts.at(-1)!))) return domain;
  const numbers = parts.map(ipv4Number), last = numbers.pop()!;
  if (numbers.length > 3 || !(last < 256 ** (4 - numbers.length)) || !numbers.every((x) => x < 256)) return { error: 'InvalidIpv4Address' };
  const all = numbers.reduce((sum, x, i) => sum + x * 256 ** (3 - i), last);
  return [24, 16, 8, 0].map((shift) => (all >>> shift) & 255).join('.');
}
/** The host of a scheme like `http`. Domains are put in ASCII and lower case. */
function parseDomain(host: string): string | UrlError {
  if (host.startsWith('[')) return parseIpv6(host);
  const text = host.includes('%') ? percentDecode(host).toString('utf8') : host;
  if (/[\0- %#/:<>?@[\\\]^|\x7f]/.test(text)) return BAD_NAME;
  let domain = text.toLowerCase();
  if (/[^\0-\x7f]|xn--/.test(domain)) {
    // The label at the end keeps Node from reading the domain as an address.
    domain = domainToASCII(`${text}.a`);
    if (domain === '') return BAD_NAME;
    domain = domain.slice(0, -2);
  }
  return domain === '' ? EMPTY : parseIpv4(domain);
}
const parseOpaqueHost = (host: string): string | UrlError => (host.startsWith('[') ? parseIpv6(host) : /[\0\t\n\r #/:<>?@[\\\]^|]/.test(host) ? { error: 'InvalidDomainCharacter' } : encodeControls(host));

/** Bytes of a text in which `%41` stands for `A`. */
export function percentDecode(s: string): Buffer {
  const b = Buffer.from(s);
  let n = 0;
  for (let i = 0; i < b.length; i++) {
    const hex = b[i] === 37 && i + 2 < b.length ? b.toString('latin1', i + 1, i + 3) : '';
    if (/^[0-9A-Fa-f]{2}$/.test(hex)) { b[n++] = parseInt(hex, 16); i += 2; } else b[n++] = b[i]!;
  }
  return b.subarray(0, n);
}

type Front = Pick<ParsedUrl, 'authority' | 'username' | 'password' | 'host' | 'path'>;
const NO_HOST = { authority: '', username: '', password: null, host: null };

/** Everything between the scheme and the query of `file:`. */
function parseFile(input: string): Front | UrlError {
  const file = { dropsHost: false };
  if (!/^[/\\]{2}/.test(input)) return { ...NO_HOST, path: parsePath(/^[/\\]/.test(input) ? '' : '/', input, true, file) };
  const rest = input.slice(2), end = rest.search(/[/\\]/), first = end < 0 ? rest : rest.slice(0, end), written = DRIVE.test(first) ? '' : first;
  const host = written === '' ? '' : parseDomain(written);
  if (typeof host !== 'string') return host;
  const known = host !== '' && host !== 'localhost', path = parsePath('/', rest.slice(written.length + (known ? 1 : 0)), true, file);
  return known && !file.dropsHost ? { ...NO_HOST, authority: host, host, path } : { ...NO_HOST, path };
}
/** What follows `//`, up to the query. `more` tells whether there is a query or fragment. */
function parseAuthority(scheme: string, input: string, special: boolean, more: boolean): Front | UrlError {
  const end = input.search(special ? /[/\\]/ : /\//), all = end < 0 ? input : input.slice(0, end), rest = end < 0 ? '' : input.slice(end), at = all.lastIndexOf('@');
  if (at === 0 && all.length === 1 && (rest !== '' || more)) return EMPTY;
  const user = all.slice(0, Math.max(at, 0)), colon = user.indexOf(':'), username = encodeUser(colon < 0 ? user : user.slice(0, colon)), written = colon < 0 ? '' : user.slice(colon + 1);
  const password = written === '' ? null : encodeUser(written), login = username + (password === null ? '' : `:${password}`);
  // A colon inside of brackets belongs to the host.
  const place = all.slice(at + 1), [name] = /^(?:\[[^\]]*(?:\]|$)|[^:[])*/.exec(place)!, tail = place.slice(name.length);
  if (name === '' && (special || tail !== '' || login !== '')) return EMPTY;
  const host = special ? parseDomain(name) : parseOpaqueHost(name);
  if (typeof host !== 'string') return host;
  if (tail !== '' && (!/^:\d*(?:$|\\)/.test(tail) || Number.parseInt(tail.slice(1)) > 65535)) return { error: 'InvalidPort' };
  const port = /^:\d+/.test(tail) ? String(Number.parseInt(tail.slice(1))) : '', shown = port === '' || port === DEFAULT_PORTS[scheme] ? '' : `:${port}`, left = tail.replace(/^:\d*/, '') + rest;
  const path = special ? parsePath('/', left.slice(1), true, null) : left === '' ? '' : parsePath(left.startsWith('/') ? '' : '/', left, false, null);
  return { authority: (login === '' ? '' : `${login}@`) + host + shown, username, password, host: host === '' ? null : host, path };
}

/** Common URLs, which stay as they are written: schemes and names in lower case that end in letters, and only characters that need no encoding. */
const COMMON = /^(https?|ftp|wss?):\/\/((?:([\w.~-]+)(?::([\w.~-]+))?@)?((?:[a-z\d-]+\.)*[a-z][a-z-]*))(?::([1-9]\d{0,3}))?(\/[\w.~!$&'()*+,;=:@%/-]*)?(?:\?([\w.~!$&()*+,;=:@%/?-]*))?(?:#([\w.~!$&'()*+,;=:@%/?-]*))?$/;
/** Names in Punycode have to be checked, and dots in paths to be resolved. */
const UNCOMMON = /xn--|\/\.|%2e/i;

export function parseUrl(value: string): ParsedUrl | UrlError {
  const common = COMMON.exec(value);
  if (common !== null && !UNCOMMON.test(value)) {
    const [, scheme, front, username = '', password = null, host, port, path = '/', query = null, fragment = null] = common;
    return { scheme: scheme!, authority: port === undefined || port === DEFAULT_PORTS[scheme!] ? front! : `${front!}:${port}`, username, password, host: host!, path, query, fragment };
  }
  return parseAny(value);
}
/** The parser for all URLs. */
export function parseAny(value: string): ParsedUrl | UrlError {
  // Spaces and controls around the URL do not count, and neither do tabs and line breaks inside.
  const text = value.replace(/^[\0- ]+|[\0- ]+$|[\t\n\r]+/g, ''), colon = /^[A-Za-z][A-Za-z0-9+.-]*:/.exec(text);
  if (colon === null) return { error: 'RelativeUrlWithoutBase' };
  const scheme = colon[0].slice(0, -1).toLowerCase(), hash = text.indexOf('#'), beforeHash = hash < 0 ? text : text.slice(0, hash), mark = beforeHash.indexOf('?');
  const input = (mark < 0 ? beforeHash : beforeHash.slice(0, mark)).slice(colon[0].length), special = scheme === 'file' || Object.hasOwn(DEFAULT_PORTS, scheme), more = hash >= 0 || mark >= 0;
  const front = scheme === 'file' ? parseFile(input)
    : special ? parseAuthority(scheme, input.replace(/^[/\\]+/, ''), true, more)
    : input.startsWith('//') ? parseAuthority(scheme, input.slice(2), false, more)
    : { ...NO_HOST, path: input.startsWith('/') ? parsePath('/', input.slice(1), false, null) : encodeControls(input) };
  if ('error' in front) return front;
  return {
    scheme, ...front, query: mark < 0 ? null : (special ? encodeSpecialQuery : encodeQuery)(beforeHash.slice(mark + 1)), fragment: hash < 0 ? null : encodeFragment(text.slice(hash + 1)),
  };
}
