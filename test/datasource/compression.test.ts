import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { compress, compressedSink, compressionExtension, compressionOfPath, decompress, parseCompression, type Compression } from '../../src/datasource/compression.ts';
import { MemorySink } from '../../src/datasource/source.ts';
import { DataFusionError } from '../../src/util/errors.ts';
import { collect } from '../../src/util/bytequeue.ts';
import { lz4FrameCompress, lz4FrameDecompress } from '../../src/util/lz4frame.ts';
import { xxhash32 } from '../../src/util/xxhash.ts';
import { python } from '../support/oracle.ts';

const KINDS: Compression[] = ['uncompressed', 'gzip', 'bzip2', 'xz', 'zstd'];
/** Repeatable pseudo random numbers. */
function random(seed: number): () => number { return () => { seed = (Math.imul(seed, 1103515245) + 12345) >>> 0; return (seed >>> 8) / 2 ** 24; }; }
const r = random(1);
const noise = Uint8Array.from({ length: 70000 }, () => r() * 256);
const text = Buffer.from(Array.from({ length: 6000 }, (_, i) => `${i},name ${Math.floor(r() * 50)},${(r() * 1000).toFixed(3)}\n`).join(''));
const INPUTS: Record<string, Uint8Array> = {
  empty: new Uint8Array(0),
  one: Buffer.from('x'),
  text,
  noise,
  same: Buffer.alloc(300000, 97),
  pairs: Buffer.from('ab'.repeat(20000)),
  runs: Buffer.from('aaa' + 'b'.repeat(4) + 'c'.repeat(5) + 'd'.repeat(255) + 'e'.repeat(256) + 'f'.repeat(259) + 'g'.repeat(260)),
  mixed: Buffer.concat([noise, text, noise.subarray(0, 100), text.subarray(100, 50000)]),
};
const split = (b: Uint8Array, n: number): Uint8Array[] => { const out: Uint8Array[] = []; for (let i = 0; i < b.length; i += n) out.push(b.subarray(i, i + n)); return out; };

for (const kind of KINDS) test(`${kind} round trips`, async () => {
  for (const [name, input] of Object.entries(INPUTS)) {
    const packed = await collect(compress(split(input, 10007), kind));
    if (kind !== 'uncompressed' && name === 'text') assert.ok(packed.length < input.length * 0.6, name);
    for (const n of [777, 1 << 20]) assert.deepEqual(Buffer.from(await collect(decompress(split(packed, n), kind))), Buffer.from(input), name);
    // Concatenated streams are one stream.
    if (kind !== 'uncompressed') assert.deepEqual(Buffer.from(await collect(decompress([packed, packed], kind))), Buffer.concat([input, input]), name);
  }
});

for (const kind of KINDS.slice(1)) test(`${kind} rejects corrupt input`, async () => {
  const packed = await collect(compress([text.subarray(0, 5000)], kind));
  await assert.rejects(collect(decompress([packed.subarray(0, packed.length >> 1)], kind)), DataFusionError);
  await assert.rejects(collect(decompress([Buffer.from('not compressed at all')], kind)), DataFusionError);
  for (let i = 0; i < packed.length; i += 7) {
    const c = packed.slice();
    c[i]! ^= 1 << (i % 8);
    try { await collect(decompress([c], kind)); } catch (e) { assert.ok(e instanceof DataFusionError, String(e)); }
  }
});

test('LZ4 frames', () => {
  for (const [name, input] of Object.entries(INPUTS)) assert.deepEqual(Buffer.from(lz4FrameDecompress(lz4FrameCompress(input), input.length)), Buffer.from(input), name);
  const packed = lz4FrameCompress(text);
  assert.throws(() => lz4FrameDecompress(packed, text.length + 1), DataFusionError);
  assert.throws(() => lz4FrameDecompress(packed, text.length - 1), DataFusionError);
  assert.throws(() => lz4FrameDecompress(packed.subarray(0, 1000), text.length), DataFusionError);
  assert.throws(() => lz4FrameDecompress(packed, 2 ** 40), DataFusionError);
});

test('xxHash32', () => {
  assert.equal(xxhash32(new Uint8Array(0)), 0x02cc5d05);
  assert.equal(xxhash32(Buffer.from('abc')), 0x32d153ff);
  assert.equal(xxhash32(Buffer.from('Nobody inspects the spammish repetition')), 0xe2293b2f);
});

test('names', () => {
  for (const [name, kind] of [['GZ', 'gzip'], ['gzip', 'gzip'], ['bz2', 'bzip2'], ['BZIP2', 'bzip2'], ['xz', 'xz'], ['zst', 'zstd'], ['ZSTD', 'zstd'], ['', 'uncompressed'], ['uncompressed', 'uncompressed']] as const) assert.equal(parseCompression(name), kind);
  assert.throws(() => parseCompression('lzo'), /This feature is not implemented: Unknown FileCompressionType: lzo/);
  for (const k of KINDS) assert.equal(compressionOfPath('a/b.csv' + compressionExtension(k)), k);
});

test('sinks compress', async () => {
  for (const kind of KINDS) {
    const m = new MemorySink(), s = compressedSink(m, kind, kind === 'uncompressed' ? undefined : 5);
    for (const c of split(text, 9999)) await s.write(c);
    await s.close?.();
    assert.deepEqual(Buffer.from(await collect(decompress([m.bytes()], kind))), text);
  }
  assert.throws(() => compressedSink(new MemorySink(), 'gzip', 12), /compression level 12/);
});

test('Python agrees', { skip: python === '' }, async () => {
  const run = (code: string, input: Uint8Array): Buffer => execFileSync(python, ['-I', '-c', `import sys,bz2,lzma,gzip,pyarrow as pa\nd=sys.stdin.buffer.read()\n${code}`], { input, maxBuffer: 1 << 28 });
  const lib = { gzip: 'gzip', bzip2: 'bz2', xz: 'lzma' } as const;
  for (const [name, input] of Object.entries(INPUTS)) {
    for (const [kind, mod] of Object.entries(lib) as [Compression, string][]) {
      assert.deepEqual(run(`sys.stdout.buffer.write(${mod}.decompress(d))`, await collect(compress([input], kind))), Buffer.from(input), `${kind} ${name}`);
      assert.deepEqual(Buffer.from(await collect(decompress([run(`sys.stdout.buffer.write(${mod}.compress(d))`, input)], kind))), Buffer.from(input), `${kind} ${name}`);
    }
    for (const kind of ['lz4', 'zstd'] as const) {
      const packed = kind === 'lz4' ? lz4FrameCompress(input) : await collect(compress([input], 'zstd'));
      assert.deepEqual(run(`sys.stdout.buffer.write(pa.input_stream(pa.BufferReader(d),compression="${kind}").read())`, packed), Buffer.from(input), `${kind} ${name}`);
      const theirs = run(`b=pa.BufferOutputStream();o=pa.CompressedOutputStream(b,"${kind}");o.write(d);o.close();sys.stdout.buffer.write(b.getvalue().to_pybytes())`, input);
      assert.deepEqual(Buffer.from(kind === 'lz4' ? lz4FrameDecompress(theirs, input.length) : await collect(decompress([theirs], 'zstd'))), Buffer.from(input), `${kind} ${name}`);
    }
  }
});
