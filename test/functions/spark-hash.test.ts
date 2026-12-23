import assert from 'node:assert/strict';
import { test } from 'node:test';
import { xxhash64 } from '../../src/util/xxhash.ts';
import { check, column, fails, nullable, sparkSession, type Cell } from '../support/spark.ts';

const signed = (hash: bigint): string => String(BigInt.asIntN(64, hash));
const SEED = '42';

test('crc32, sha1 and sha2', async () => {
  for (const t of ['Utf8', 'LargeUtf8', 'Utf8View', 'Binary', 'LargeBinary', 'BinaryView']) {
    await check(`crc32(${t})`, 'Int64', { Spark: '1557323817', '': '0', é: '235179326', null: null });
    await check(`sha1(${t})`, 'Utf8', { Spark: '85f5955f4b27a9a4c2aab6ffe5d7189fc298b92c', '': 'da39a3ee5e6b4b0d3255bfef95601890afd80709', null: null });
  }
  const sha256 = '529bc3b07127ecb7e53a4dcf1991d9152c24537d919178022b2c42657f79a26b', sha224 = 'dbeab94971678d36af2195851c0f7485775a2a7c60073d62fc04549c';
  await check('sha2(Utf8, Int32)', 'Utf8', { 'Spark | 0': sha256, 'Spark | 256': sha256, 'Spark | 224': sha224, 'Spark | 1': null, 'Spark | -1': null, 'null | 256': null, 'Spark | null': null });
  await check('sha2(Binary, Int32)', 'Utf8', { 'Spark | 256': sha256, ' | 384': '38b060a751ac96384cd9327eb1b1e36a21fdb71114be07434c0cc7bf63f6e1da274edebfe76f65fbd51ad2f14898b95b' });
  assert.equal((await column(`SELECT sha2('abc', 512)`)).rows[0]!.slice(0, 32), 'ddaf35a193617abacc417349ae204131');
  for (const call of ['crc32(Binary)', 'sha1(Binary)']) nullable(call, false, true);
});

test('xxhash64 of one value', async () => {
  const ONE = signed(0xa309b38455455929n), ZERO = signed(0x3229fbc4681e48f3n), MINUS = signed(0x1bfdda8861c06e45n), LONG_ZERO = signed(0xb71b47ebda15746cn);
  // Small integers and booleans hash as 32 bits.
  for (const t of ['Int8', 'Int16', 'Int32']) await check(`xxhash64(${t})`, 'Int64', { 1: ONE, 0: ZERO, '-1': MINUS, null: SEED });
  await check('xxhash64(Date32)', 'Int64', { '1970-01-02': ONE, null: SEED });
  await check('xxhash64(Boolean)', 'Int64', { true: ONE, false: ZERO, null: SEED });
  await check('xxhash64(Int64)', 'Int64', { 1: signed(0x9ed50fd59358d232n), 0: LONG_ZERO, '-1': signed(0x358ae035bfb46fd2n), null: SEED });
  await check('xxhash64(Timestamp(µs))', 'Int64', { '1970-01-01': LONG_ZERO, null: SEED });
  await check('xxhash64(Float64)', 'Int64', { 0: LONG_ZERO, '-0.0': LONG_ZERO, null: SEED });
  await check('xxhash64(Float32)', 'Int64', { 0: ZERO, '-0.0': ZERO });
  for (const t of ['Utf8', 'LargeUtf8', 'Utf8View', 'Binary']) await check(`xxhash64(${t})`, 'Int64', { hello: signed(0xc3629e6318d53932n), '': signed(0x98b1582b0977e704n), abc: signed(0x13c1d910702770e6n), null: SEED });
  nullable('xxhash64(Int32, Int32)', false, false);
  await assert.rejects(sparkSession().rows('SELECT xxhash64()'), /xxhash64/);
});

test('xxhash64 of several and of nested values', async () => {
  const one = async (args: string): Promise<Cell> => (await column(`SELECT xxhash64(${args})`)).rows[0]!;
  const by = `arrow_cast('hello', 'Dictionary(Int32, Utf8)')`;
  // The hash of a value is the seed for the next, and NULL leaves it as it is.
  assert.notEqual(await one(`'a', 'b'`), await one(`'b', 'a'`));
  for (const [l, r] of [[`'a', 'b'`, `'a', NULL, 'b'`], [`make_array(1, 2)`, '1, 2'], [`make_array(1, NULL, 2)`, '1, 2'], [`struct('x', 1)`, `'x', 1`], [`make_array()`, 'NULL'], [`make_array('a', NULL), make_array('b')`, `'a', 'b'`], [by, `'hello'`], [`1, ${by}`, `1, 'hello'`]] as const) assert.equal(await one(l), await one(r), `${l} and ${r}`);
  assert.deepEqual(await column(`SELECT xxhash64(c, 1) = xxhash64(arrow_cast(c, 'Dictionary(Int8, Utf8)'), 1) FROM (VALUES ('hello'), (NULL), ('world'), ('hello')) t(c)`), { type: 'Boolean', rows: ['true', 'true', 'true', 'true'] });
});

/** xxHash64 with 64-bit integers, as its description has it. */
function plain64(b: Buffer, seed: bigint): bigint {
  const P = [0x9e3779b185ebca87n, 0xc2b2ae3d27d4eb4fn, 0x165667b19e3779f9n, 0x85ebca77c2b2ae63n, 0x27d4eb2f165667c5n] as const, u = (x: bigint): bigint => BigInt.asUintN(64, x), rot = (x: bigint, r: bigint): bigint => u(x << r) | (x >> (64n - r));
  const round = (a: bigint, x: bigint): bigint => u(rot(u(a + x * P[1]), 31n) * P[0]), n = b.length;
  let p = 0, h = u(seed + P[4]);
  if (n >= 32) {
    const v = [u(seed + P[0] + P[1]), u(seed + P[1]), seed, u(seed - P[0])];
    for (; p + 32 <= n; p += 32) v.forEach((x, k) => { v[k] = round(x, b.readBigUInt64LE(p + 8 * k)); });
    h = u([1n, 7n, 12n, 18n].reduce((sum, r, k) => sum + rot(v[k]!, r), 0n));
    for (const x of v) h = u((h ^ round(0n, x)) * P[0] + P[3]);
  }
  h = u(h + BigInt(n));
  for (; p + 8 <= n; p += 8) h = u(rot(h ^ round(0n, b.readBigUInt64LE(p)), 27n) * P[0] + P[3]);
  if (p + 4 <= n) { h = u(rot(h ^ u(BigInt(b.readUInt32LE(p)) * P[0]), 23n) * P[1] + P[2]); p += 4; }
  for (; p < n; p++) h = u(rot(h ^ u(BigInt(b[p]!) * P[4]), 11n) * P[0]);
  h = u((h ^ (h >> 33n)) * P[1]);
  h = u((h ^ (h >> 29n)) * P[2]);
  return h ^ (h >> 32n);
}
test('the digest in halves of 32 bits', () => {
  const hash = (b: Buffer, seed: bigint): bigint => { const state = BigUint64Array.of(seed); xxhash64(new Int32Array(state.buffer), 0, b, b.length); return state[0]!; };
  for (const [text, want] of [['', 0xef46db3751d8e999n], ['a', 0xd24ec4f1a98c6e5bn], ['abc', 0x44bc2cf5ad770999n], ['Nobody inspects the spammish repetition', 0xfbcea83c8a378bf1n]] as const) assert.equal(hash(Buffer.from(text), 0n), want, text);
  for (let n = 0; n < 200; n++) { const b = Buffer.from(Uint8Array.from({ length: n }, (_, i) => (i * 151 + n * 7) ^ (i >> 3))), seed = plain64(b, 1n); assert.equal(hash(b, seed), plain64(b, seed), `${n} bytes`); }
});
