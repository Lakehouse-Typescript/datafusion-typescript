import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parseAny, parseUrl } from '../../src/util/url.ts';
import { check, fails, nullable, type Cell } from '../support/spark.ts';

/** The parts of a URL, for every string type in turn. */
const PARTS = ['HOST', 'PATH', 'QUERY', 'REF', 'PROTOCOL', 'FILE', 'AUTHORITY', 'USERINFO'];
const parts = async (url: string, want: readonly Cell[]): Promise<void> => check('parse_url(Utf8, Utf8)', 'Utf8', Object.fromEntries(PARTS.map((p, i) => [`${url} | ${p}`, want[i]!])));
const queries = async (want: Readonly<Record<string, Cell>>): Promise<void> => check('parse_url(Utf8, Utf8, Utf8)', 'Utf8', Object.fromEntries(Object.entries(want).map(([k, v]) => { const [url, key] = k.split(' > '); return [`${url} | QUERY | ${key}`, v]; })));

test('parts of a URL', async () => {
  await parts('https://example.com/a?x=1', ['example.com', '/a', 'x=1', null, 'https', '/a?x=1', 'example.com', null]);
  // The default port of a scheme is not part of the authority.
  await parts('ftp://user:pwd@ftp.example.com:21/files?x=1#frag', ['ftp.example.com', '/files', 'x=1', 'frag', 'ftp', '/files?x=1', 'user:pwd@ftp.example.com', 'user:pwd']);
  await parts('http://h:8080', ['h', '', null, null, 'http', '', 'h:8080', null]);
  await parts('https://ex.com/dir%20/pa%20th.HTML', ['ex.com', '/dir%20/pa%20th.HTML', null, null, 'https', '/dir%20/pa%20th.HTML', 'ex.com', null]);
  await parts('https://use%20r:pas%20s@example.com/dir%20/pa%20th.HTML?query=x%20y&q2=2#Ref%20two', ['example.com', '/dir%20/pa%20th.HTML', 'query=x%20y&q2=2', 'Ref%20two', 'https', '/dir%20/pa%20th.HTML?query=x%20y&q2=2', 'use%20r:pas%20s@example.com', 'use%20r:pas%20s']);
  await check('parse_url(Utf8, Utf8)', 'Utf8', { ' | PATH': '', 'https://example.com/ | PATH': '/', 'http://example.com?foo=bar | FILE': '?foo=bar', 'http://example.com#fragment | FILE': '', 'http://example.com/?foo=bar | FILE': '/?foo=bar', 'http://ex.com/? | FILE': '/?', 'http://ex.com? | FILE': '?', 'null | HOST': null, 'http://a | null': null, 'http://a | host': null, 'http://a | OTHER': null });
});

test('texts without a scheme', async () => {
  await parts('notaurl', [null, 'notaurl', null, null, null, 'notaurl', null, null]);
  await parts('notaurl?a=1&b=2#frag', [null, 'notaurl', 'a=1&b=2', 'frag', null, 'notaurl?a=1&b=2', null, null]);
  await queries({ 'notaurl?key=value > key': 'value', 'notaurl?key=value > missing': null, 'notaurl?a=1&b=2#frag > b': '2' });
});

test('one value of the query', async () => {
  await queries({
    'https://ex.com/p?a=1&b=2 > a': '1', 'https://ex.com/p?a=1&b=2 > c': null, 'https://e.com?query=x%20y&q2=2 > query': 'x%20y', 'http://ex.com?key= > key': '', 'http://ex.com?keyonly > keyonly': null,
    'http://ex.com?a=1&a=2 > a': '1', 'http://ex.com?a%20b=1 > a b': null, 'http://ex.com > a': null, 'null > a': null, 'http://ex.com?a=1 > null': null,
  });
  // The key only counts for the query.
  await check('parse_url(Utf8, Utf8, Utf8)', 'Utf8', { 'http://a.b?x=1 | HOST | x': 'a.b' });
});

test('types, counts and errors', async () => {
  await check('parse_url(Utf8View, Utf8View)', 'Utf8View', { 'http://a/b | PATH': '/b', 'null | PATH': null });
  await check('parse_url(LargeUtf8, LargeUtf8)', 'LargeUtf8', { 'http://a/b | PATH': '/b' });
  await fails('parse_url(Utf8, Utf8)', 'http://[::1 | HOST', 'InvalidIpv6Address');
  await fails('parse_url(Utf8, Utf8)', 'http://a:99999 | HOST', 'InvalidPort');
  await check('try_parse_url(Utf8, Utf8)', 'Utf8', { 'http://[::1 | HOST': null, 'http://a:99999 | HOST': null, 'http://a | HOST': 'a', 'null | HOST': null });
  await check('try_parse_url(Utf8, Utf8, Utf8)', 'Utf8', { 'http://a?k=v | QUERY | k': 'v', 'http://a b | QUERY | k': null });
});

test('url_encode, url_decode and try_url_decode', async () => {
  const pairs = { 'https://spark.apache.org': 'https%3A%2F%2Fspark.apache.org', 'inva lid://user:pass@host/file\\;param?query\\;p2': 'inva+lid%3A%2F%2Fuser%3Apass%40host%2Ffile%5C%3Bparam%3Fquery%5C%3Bp2', '你好': '%E4%BD%A0%E5%A5%BD', '~!@#$%^&*()_+': '%7E%21%40%23%24%25%5E%26*%28%29_%2B', '': '' };
  const back = Object.fromEntries([...Object.entries(pairs).map(([k, v]) => [v, k]), ['inva+lid://user:pass@host/file\\;param?query\\;p2', 'inva lid://user:pass@host/file\\;param?query\\;p2'], ['%7E%21%40%23%24%25%5E%26%2A%28%29%5F%2B', '~!@#$%^&*()_+'], ['null', null]]) as Record<string, Cell>;
  for (const t of ['Utf8', 'LargeUtf8', 'Utf8View']) {
    await check(`url_encode(${t})`, t, { ...pairs, null: null });
    await check(`url_decode(${t})`, t, back);
    await check(`try_url_decode(${t})`, t, { ...back, 'http%3A%2F%2spark.apache.org': null, '%': null, '%4': null, '%FF': null });
    for (const s of ['http%3A%2F%2spark.apache.org', '%', '%zz']) await fails(`url_decode(${t})`, s, 'Invalid percent-encoding');
  }
  await fails('url_decode(Utf8)', '%FF', 'Invalid UTF-8 sequence');
  for (const f of ['url_encode', 'url_decode', 'try_url_decode']) nullable(`${f}(Utf8)`, true, true);
});

test('the URL parser follows the standard', () => {
  const of = (s: string): string => { const u = parseUrl(s); return 'error' in u ? u.error : [u.scheme, u.authority, u.username, u.password, u.host, u.path, u.query, u.fragment].join(' '); };
  for (const [url, want] of [
    ['HTTP://EXAMPLE.com:80/A/../b/./c', 'http example.com   example.com /b/c  '], ['http://0x7f.1/', 'http 127.0.0.1   127.0.0.1 /  '], ['http://[2001:DB8:0:0::1]/', 'http [2001:db8::1]   [2001:db8::1] /  '],
    ['http://bücher.example/ü?ü#ü', 'http xn--bcher-kva.example   xn--bcher-kva.example /%C3%BC %C3%BC %C3%BC'], ['  http://a\t.b\n/x  ', 'http a.b   a.b /x  '], ['mailto:a@b.c', 'mailto     a@b.c  '], ['http:\\\\a\\b', 'http a   a /b  '], ['http://u:p@h:81', 'http u:p@h:81 u p h /  '],
    ['http://a:x/', 'InvalidPort'], ['http://', 'EmptyHost'], ['http://a b/', 'IdnaError'], ['x://a b/', 'InvalidDomainCharacter'], ['/path', 'RelativeUrlWithoutBase'], ['http://1.2.3.256', 'InvalidIpv4Address'], ['http://[1::2::3]', 'InvalidIpv6Address'],
  ] as const) assert.equal(of(url), want, url);
});

test('common URLs give the same in the short way', () => {
  const pick = <T>(from: readonly T[], i: number): T => from[i % from.length]!;
  const SCHEMES = ['http', 'https', 'ftp', 'ws', 'wss'], USERS = ['', 'u@', 'u:p@', 'u:@', 'a.b~c-d:x_y@'], HOSTS = ['a', 'localhost', 'www.example.com', 'a-b.c-d.e', '1.2.x', 'xn--a.b', '1.2', '0x1.a', 'a..b', 'a.b.', 'a_b.c', '1a.2b', '-a.b-'], PORTS = ['', ':80', ':443', ':21', ':8080', ':080', ':', ':70000'];
  const PATHS = ['', '/', '/a/b', '/a//b/', '/.a', '/a/../b', '/a.b/c..d', '/%2e/x', "/a'b(c)!*,;=:@&$+~", '/a%zz', '/[x]|^'], QUERIES = ['', '?', '?a=1&b=2', '?a?b/c%20', "?it's", '?[x]'], ENDS = ['', '#', '#f/?x', "#it's", '#a#b', '#a b'];
  let step = 0;
  for (const scheme of SCHEMES) for (const user of USERS) for (const host of HOSTS) for (const port of PORTS) for (const path of PATHS) {
    const url = `${scheme}://${user}${host}${port}${path}${pick(QUERIES, step)}${pick(ENDS, step++ >> 2)}`;
    assert.deepEqual(parseUrl(url), parseAny(url), url);
  }
});
