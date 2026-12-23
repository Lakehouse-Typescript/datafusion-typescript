// Ported from Apache DataFusion (Apache-2.0).
import { hash } from 'node:crypto';
import { DataType as D } from '../arrow/datatype.ts';
import { Scalar, type Datum } from '../arrow/vector.ts';
import { execErr, notImpl, planErr } from '../util/errors.ts';
import { exactly, native, sig, signature } from './signature.ts';
import { STR, mapValues } from './string.ts';
import type { ScalarFunction } from './types.ts';

type Input = string | Uint8Array;
type Hash = (x: Input) => Uint8Array;

// ---- BLAKE3, from its specification. Only the plain hash with 32 bytes of output. ----

const IV = Uint32Array.of(0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19);
const CHUNK_START = 1, CHUNK_END = 2, PARENT = 4, ROOT = 8, CHUNK = 1024;
/** The message word that each of the 16 steps of the 7 rounds reads first and second. */
const SCHEDULE = (() => {
  const permute = [2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8], out: number[] = [];
  for (let r = 0, m = [...permute.keys()]; r < 7; r++, m = permute.map((i) => m[i]!)) out.push(...m);
  return Uint8Array.from(out);
})();
const state = new Uint32Array(16);
function mix(a: number, b: number, c: number, d: number, x: number, y: number): void {
  const v = state;
  let t = (v[a] = v[a]! + v[b]! + x);
  t = v[d]! ^ v[a]!; v[d] = (t >>> 16) | (t << 16);
  v[c] = v[c]! + v[d]!; t = v[b]! ^ v[c]!; v[b] = (t >>> 12) | (t << 20);
  v[a] = v[a]! + v[b]! + y; t = v[d]! ^ v[a]!; v[d] = (t >>> 8) | (t << 24);
  v[c] = v[c]! + v[d]!; t = v[b]! ^ v[c]!; v[b] = (t >>> 7) | (t << 25);
}
/** Mixes 16 words of `m` into the chaining value `cv`. */
function compress(cv: Uint32Array, m: Uint32Array, counter: number, length: number, flags: number): void {
  state.set(cv);
  state.set(IV.subarray(0, 4), 8);
  state[12] = counter; state[13] = counter / 4294967296; state[14] = length; state[15] = flags;
  for (let r = 0; r < 112; r += 16) {
    const w = (i: number): number => m[SCHEDULE[r + i]!]!;
    mix(0, 4, 8, 12, w(0), w(1)); mix(1, 5, 9, 13, w(2), w(3)); mix(2, 6, 10, 14, w(4), w(5)); mix(3, 7, 11, 15, w(6), w(7));
    mix(0, 5, 10, 15, w(8), w(9)); mix(1, 6, 11, 12, w(10), w(11)); mix(2, 7, 8, 13, w(12), w(13)); mix(3, 4, 9, 14, w(14), w(15));
  }
  for (let i = 0; i < 8; i++) cv[i] = state[i]! ^ state[i + 8]!;
}
export function blake3(data: Uint8Array): Uint8Array {
  const n = data.length, words = new Uint32Array(16), stack: Uint32Array[] = [], chunks = Math.max(1, Math.ceil(n / CHUNK));
  const chunk = (k: number): Uint32Array => {
    const cv = IV.slice(), from = k * CHUNK, end = Math.min(n, from + CHUNK);
    for (let at = from; ; at += 64) {
      const size = Math.min(64, end - at), last = at + 64 >= end;
      words.fill(0);
      for (let i = 0; i < size; i++) words[i >> 2]! |= data[at + i]! << (8 * (i & 3));
      compress(cv, words, k, size, (at === from ? CHUNK_START : 0) | (last ? CHUNK_END | (chunks === 1 ? ROOT : 0) : 0));
      if (last) return cv;
    }
  };
  const join = (left: Uint32Array, right: Uint32Array, flags: number): Uint32Array => {
    const cv = IV.slice();
    words.set(left);
    words.set(right, 8);
    compress(cv, words, 0, 64, PARENT | flags);
    return cv;
  };
  let cv = chunk(0);
  for (let k = 1; k < chunks; k++) {
    // Complete subtrees merge as soon as another chunk follows: one for every trailing zero bit of the count.
    for (let done = k; done % 2 === 0; done /= 2) cv = join(stack.pop()!, cv, 0);
    stack.push(cv);
    cv = chunk(k);
  }
  while (stack.length > 0) { const left = stack.pop()!; cv = join(left, cv, stack.length === 0 ? ROOT : 0); }
  const out = new Uint8Array(32);
  for (let i = 0; i < 32; i++) out[i] = cv[i >> 2]! >>> (8 * (i & 3));
  return out;
}

// ---- The functions ----

const nodeHash = (algorithm: string): Hash => (x) => { const b = hash(algorithm, x, 'buffer'); return new Uint8Array(b.buffer, b.byteOffset, b.length); };
const HASHES: Readonly<Record<string, Hash>> = {
  md5: nodeHash('md5'), sha224: nodeHash('sha224'), sha256: nodeHash('sha256'), sha384: nodeHash('sha384'), sha512: nodeHash('sha512'),
  blake2s: nodeHash('blake2s256'), blake2b: nodeHash('blake2b512'), blake3: (x) => blake3(typeof x === 'string' ? Buffer.from(x) : x),
};
function hashOf(d: Datum): Hash {
  if (!(d instanceof Scalar)) throw notImpl('Digest using dynamically decided method is not yet supported');
  const name = d.value;
  if (typeof name !== 'string') throw execErr(`Unsupported data type ${d.type.kind}(NULL) for function digest`);
  if (!Object.hasOwn(HASHES, name)) throw planErr(`There is no built-in digest algorithm named '${name}', currently supported algorithms are: ${Object.keys(HASHES).join(', ')}`);
  return HASHES[name]!;
}
const BINARY = exactly(native.Binary), HASH_SIGNATURE = signature(sig.oneOf(sig.coercible(STR), sig.coercible(BINARY)));
const SECTION = 'Hashing Functions';
const sha = (bits: number): ScalarFunction => ({
  name: `sha${bits}`, signature: HASH_SIGNATURE, returnType: () => D.Binary, invoke: ([x]) => mapValues(x!, D.Binary, HASHES[`sha${bits}`]!),
  doc: { description: `Gives the SHA-${bits} hash of a string or of binary data.`, syntax: `sha${bits}(expression)`, section: SECTION },
});

export const cryptoFunctions: readonly ScalarFunction[] = [
  {
    name: 'digest', signature: signature(sig.oneOf(sig.coercible(STR, STR), sig.coercible(BINARY, STR))), returnType: () => D.Binary,
    invoke: ([x, algorithm]) => mapValues(x!, D.Binary, hashOf(algorithm!)),
    doc: { description: 'Gives the hash of a string or of binary data. The algorithm is a constant: md5, sha224, sha256, sha384, sha512, blake2s, blake2b or blake3.', syntax: 'digest(expression, algorithm)', example: "digest('foo', 'sha256')", section: SECTION },
  },
  {
    name: 'md5', signature: HASH_SIGNATURE, returnType: () => D.Utf8View, invoke: ([x]) => mapValues(x!, D.Utf8View, (v: Input) => hash('md5', v, 'hex')),
    doc: { description: 'Gives the MD5 hash of a string or of binary data in hexadecimal.', syntax: 'md5(expression)', example: "md5('foo') = 'acbd18db4cc2f85cedef654fccc4a4d8'", section: SECTION },
  },
  ...[224, 256, 384, 512].map(sha),
];
