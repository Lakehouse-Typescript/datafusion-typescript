import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, Field, type DataType } from '../../src/arrow/datatype.ts';
import { Scalar, Vector, type Datum } from '../../src/arrow/vector.ts';
import { castVector } from '../../src/arrow/cast.ts';
import { blake3, cryptoFunctions } from '../../src/functions/crypto.ts';
import { diffCases, oracle, python, runOurs, session, type FnCase } from '../support/oracle.ts';

const { Utf8, Binary } = D;
const fn = (name: string) => cryptoFunctions.find((f) => f.name === name)!;
const hex = (b: unknown): string | null => (b === null ? null : Buffer.from(b as Uint8Array).toString('hex'));
/** Applies a function that gives Binary. */
function run(name: string, ...args: Datum[]): (string | null)[] {
  const types = args.map((a) => a.type), n = args[0] instanceof Vector ? args[0].length : 1;
  const out = fn(name).invoke(args, { n, returnType: Binary, returnField: new Field(name, Binary), argFields: types.map((t) => new Field('a', t)), session });
  return out instanceof Scalar ? [hex(out.value)] : [...out].map(hex);
}
const ABC: Readonly<Record<string, string>> = {
  md5: '900150983cd24fb0d6963f7d28e17f72', sha224: '23097d223405d8228642a477bda255b32aadbce4bda0b3f7e36c9da7',
  sha256: 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad', sha384: 'cb00753f45a35e8bb5a03d699ac65007272c32ab0eded1631a8b605a43ff5bed8086072ba1e7cc2358baeca134c825a7',
  sha512: 'ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f', blake2s: '508c5e8c327c14e2e1a72ba34eeb452f37458b209ed63a294d999b4c86675982',
  blake2b: 'ba80a53f981c4d0d6a2797b69f12f6e94c212f14685ac4b74b12bb6fdbffa2d17d87c5392aab792dc252d5de4533cc9518d38aa8dbf1925ab92386edd4009923', blake3: '6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85',
};
const cases: FnCase[] = [];
const md5 = (type: DataType, rows: (string | null)[]): unknown => { const c = { fn: fn('md5'), types: [type], rows: rows.map((r) => [r]) }; cases.push(c); return runOurs(c); };

test('digest and the sha functions', () => {
  const text = Vector.from(Utf8, ['abc', null]);
  for (const [name, want] of Object.entries(ABC)) {
    for (const t of [Utf8, D.LargeUtf8, D.Utf8View, Binary, D.LargeBinary, D.BinaryView]) assert.deepEqual(run('digest', castVector(text, t), new Scalar(Utf8, name)), [want, null], name);
    if (name.startsWith('sha')) assert.deepEqual(run(name, text), [want, null]);
  }
  assert.deepEqual(run('sha256', new Scalar(Binary, Uint8Array.of(0xff, 0))), ['ea5dbf9596d187e9500f23e9a680109475341cf4e81f7e043f7d97152c10772f']);
});
test('md5 gives hexadecimal text', () => {
  assert.deepEqual(md5(Utf8, ['foo', '', '日', null]), { type: 'Utf8View', rows: ['acbd18db4cc2f85cedef654fccc4a4d8', 'd41d8cd98f00b204e9800998ecf8427e', '3edddd85ac2c5e612fb71dbb89e7d1c5', null] });
  assert.deepEqual(md5(D.BinaryView, ['foo']), { type: 'Utf8View', rows: ['acbd18db4cc2f85cedef654fccc4a4d8'] });
});
test('blake3 over chunk borders', () => {
  const bytes = (n: number): Uint8Array => Uint8Array.from({ length: n }, (_, i) => i % 251);
  // From the test vectors of the BLAKE3 project.
  const want: [number, string][] = [
    [0, 'af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262'], [1, '2d3adedff11b61f14c886e35afa036736dcd87a74d27b5c1510225d0f592e213'], [1023, '10108970eeda3eb932baac1428c7a2163b0e924c9a9e25b35bba72b28f70bd11'],
    [1024, '42214739f095a406f3fc83deb889744ac00df831c10daa55189b5d121c855af7'], [1025, 'd00278ae47eb27b34faecf67b4fe263f82d5412916c1ffd97c8cb7fb814b8444'], [2048, 'e776b6028c7cd22a4d0ba182a8bf62205d2ef576467e838ed6f2529b85fba24a'],
    [3073, '7124b49501012f81cc7f11ca069ec9226cecb8a2c850cfe644e327d22d3e1cd3'], [8192, 'aae792484c8efe4f19e2ca7d371d8c467ffb10748d8a5a1ae579948f718a2a63'],
  ];
  for (const [n, h] of want) assert.equal(hex(blake3(bytes(n))), h, `${n} bytes`);
});
test('the algorithm must be a known constant', () => {
  const text = new Scalar(Utf8, 'a');
  assert.throws(() => run('digest', text, new Scalar(Utf8, 'md4')), { message: "Error during planning: There is no built-in digest algorithm named 'md4', currently supported algorithms are: md5, sha224, sha256, sha384, sha512, blake2s, blake2b, blake3" });
  assert.throws(() => run('digest', text, new Scalar(Utf8, 'toString')), /no built-in digest algorithm named 'toString'/);
  assert.throws(() => run('digest', text, Scalar.null(D.Utf8View)), { message: 'Execution error: Unsupported data type Utf8View(NULL) for function digest' });
  assert.throws(() => run('digest', text, Vector.from(Utf8, ['md5'])), { message: 'This feature is not implemented: Digest using dynamically decided method is not yet supported' });
});
test('agrees with DataFusion', { skip: python === '' }, () => {
  assert.deepEqual(diffCases(cases), []);
  for (const [name, want] of Object.entries(ABC)) assert.deepEqual(oracle([`SELECT encode(digest('abc', '${name}'), 'hex')`]), [{ cols: [[want]] }]);
});
