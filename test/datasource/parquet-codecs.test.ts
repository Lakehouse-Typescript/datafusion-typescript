/* The building blocks of the Parquet module: byte sources, Snappy, LZ4, Thrift and the hash of bloom filters. */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DataFusionError } from '../../src/util/errors.ts';
import { FileSink, FileSource, MemorySink, MemorySource } from '../../src/datasource/source.ts';
import { snappyCompress, snappyDecompress, snappyLength, snappyMaxLength } from '../../src/util/snappy.ts';
import { lz4Compress, lz4DecompressInto, lz4HadoopCompress, lz4HadoopDecompressInto, lz4MaxLength } from '../../src/util/lz4.ts';
import { ThriftReader, ThriftWriter, TType } from '../../src/util/thrift.ts';
import { BloomFilter, hash64 } from '../../src/datasource/parquet/bloom.ts';
import { random } from './parquet-util.ts';

const r = random(7), noise = Uint8Array.from({ length: 200000 }, () => r(256)), text = Buffer.from(Array.from({ length: 9000 }, (_, i) => `${i},name ${r(50)};`).join(''));
const INPUTS: Record<string, Uint8Array> = {
  empty: new Uint8Array(0), one: Buffer.from('x'), short: Buffer.from('abcabcabcabcabc'), same: Buffer.alloc(300000, 97), pairs: Buffer.from('ab'.repeat(50000)), text, noise,
  // Repeats that are farther away than two-byte offsets reach.
  far: Buffer.concat([noise.subarray(0, 70000), noise.subarray(0, 70000), text]), mixed: Buffer.concat([text, noise.subarray(0, 300), text.subarray(0, 40000), Buffer.alloc(100)]),
};
const isError = (e: unknown): boolean => { assert.ok(e instanceof DataFusionError, String(e)); return true; };

test('snappy and lz4 round trip', () => {
  for (const [name, input] of Object.entries(INPUTS)) {
    const s = snappyCompress(input), l = lz4Compress(input), h = lz4HadoopCompress(input), out = new Uint8Array(input.length);
    assert.ok(s.length <= snappyMaxLength(input.length) && l.length <= lz4MaxLength(input.length), name);
    assert.equal(snappyLength(s), input.length, name);
    assert.ok(Buffer.from(snappyDecompress(s)).equals(input), `snappy ${name}`);
    assert.equal(lz4DecompressInto(l, out), input.length, name);
    assert.ok(Buffer.from(out).equals(input), `lz4 ${name}`);
    out.fill(0);
    assert.ok(lz4HadoopDecompressInto(h, out), name);
    assert.ok(Buffer.from(out).equals(input), `lz4 hadoop ${name}`);
  }
  assert.ok(snappyCompress(INPUTS.same!).length < 20000 && lz4Compress(INPUTS.same!).length < 2000);
});

test('snappy and lz4 decode every kind of copy', () => {
  // Literal "abcd", then copies with one, two and four bytes of offset, the last overlapping itself.
  const s = Uint8Array.of(4 + 4 + 5 + 6, 3 << 2, 97, 98, 99, 100, 1, 4, (4 << 2) | 2, 8, 0, (5 << 2) | 3, 1, 0, 0, 0);
  assert.equal(Buffer.from(snappyDecompress(s)).toString(), 'abcdabcdabcdaaaaaaa');
  const out = new Uint8Array(17);
  assert.equal(lz4DecompressInto(Uint8Array.of((2 << 4) | 6, 97, 98, 2, 0, (5 << 4) | 0, 49, 50, 51, 52, 53), out), 17);
  assert.equal(Buffer.from(out).toString(), 'abababababab12345');
});

test('snappy and lz4 reject broken input', () => {
  const s = snappyCompress(text), l = lz4Compress(text), out = new Uint8Array(text.length);
  for (let i = 0; i < 3000; i++) {
    const src = i % 2 ? s : l, b = src.slice(0, r(4) === 0 ? r(src.length) : src.length);
    for (let k = r(4); k >= 0 && b.length > 0; k--) b[r(Math.min(b.length, i % 3 ? b.length : 50))] = r(256);
    try { if (i % 2) { if (snappyLength(b) <= 1 << 20) snappyDecompress(b); } else lz4DecompressInto(b, out); } catch (e) { isError(e); }
  }
  assert.throws(() => snappyDecompress(new Uint8Array(0)), isError);
  assert.throws(() => snappyDecompress(Uint8Array.of(255, 255, 255, 255, 15, 0)), isError);
  assert.throws(() => snappyDecompress(Uint8Array.of(4, 1, 9)), isError);
  assert.throws(() => lz4DecompressInto(Uint8Array.of(0x10, 97, 0, 0), out), isError);
});

test('thrift', () => {
  const w = new ThriftWriter();
  w.element(() => {
    w.i32(1, -5); w.i64(2, 2 ** 53 - 1); w.bool(3, true); w.bool(4, false); w.string(30, 'é'); w.i64List(31, [1, -1, 300]); w.i64List(32, Array.from({ length: 20 }, (_, i) => i));
    w.struct(33, () => { w.i8(1, -3); w.i16(2, -300); });
    w.i32(34, null); w.i32(35, 7);
  });
  const t = new ThriftReader(w.finish()), seen: unknown[] = [];
  for (let id = t.field(0); id >= 0; id = t.field(id)) {
    if (id === 1 || id === 2 || id === 35) seen.push([id, t.int()]);
    else if (id === 3 || id === 4) seen.push([id, t.type === TType.True]);
    else if (id === 31) { const n = t.list(); seen.push([id, Array.from({ length: n }, () => t.int())]); } else t.skip(t.type);
  }
  assert.deepEqual(seen, [[1, -5], [2, 2 ** 53 - 1], [3, true], [4, false], [31, [1, -1, 300]], [35, 7]]);
  assert.equal(t.pos, w.finish().length);
  // Nested without end, a list longer than the input, and an endless integer.
  for (const bytes of [new Uint8Array(100000).fill(0x1c), Uint8Array.of(0x19, 0xf5, 255, 255, 255, 127), new Uint8Array(30).fill(255)]) {
    assert.throws(() => { const x = new ThriftReader(bytes); for (let id = x.field(0); id >= 0; id = x.field(id)) x.skip(x.type); }, isError);
  }
});

test('xxh64', () => {
  const h = (s: string): string => hash64(Buffer.from(s)).toString(16);
  assert.deepEqual([h(''), h('a'), h('abc')], ['ef46db3751d8e999', 'd24ec4f1a98c6e5b', '44bc2cf5ad770999']);
});

test('sparse and dense Bloom filters have identical bits before and after folding', () => {
  for (const n of [0, 1, 32, 127, 300]) {
    const sparse = BloomFilter.sized(1048576, 0.05), dense = new BloomFilter(new Int32Array(sparse.byteLength / 4));
    const items = Array.from({ length: n }, (_, i) => Buffer.from(`v${i}`));
    for (const value of items) { sparse.insert(value); dense.insert(value); }
    for (const value of [...items, Buffer.from('absent')]) assert.equal(sparse.check(value), dense.check(value));
    sparse.fold(0.05);
    dense.fold(0.05);
    assert.deepEqual(sparse.serialize(), dense.serialize());
    for (const value of items) assert.ok(sparse.check(value));
  }
  const sparse = BloomFilter.sized(100000, 0.05), dense = new BloomFilter(new Int32Array(sparse.byteLength / 4));
  for (const value of [text, text, noise]) { sparse.insert(value); dense.insert(value); }
  assert.deepEqual(sparse.serialize(), dense.serialize());
});

test('sources and sinks', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'source-')), path = join(dir, 'a.bin');
  try {
    const sink = await FileSink.create(path), memory = new MemorySink();
    for (let i = 0; i < 3000; i++) { const c = noise.slice(i * 60, i * 60 + 60); await sink.write(c); memory.write(c); }
    await sink.write(new Uint8Array(0));
    await sink.close();
    const all = noise.subarray(0, 180000);
    assert.ok((await readFile(path)).equals(all) && Buffer.from(memory.bytes()).equals(all) && memory.size === 180000);
    const more = await FileSink.create(path, 'a');
    await more.write(Buffer.from('end'));
    await more.close();
    const file = await FileSource.open(path);
    assert.equal(file.size, 180003);
    assert.equal(Buffer.from(await file.read(180000, 3)).toString(), 'end');
    for (const s of [file, new MemorySource(memory.bytes())]) {
      assert.deepEqual([...(await s.read(5, 4))], [...noise.subarray(5, 9)]);
      assert.equal((await s.read(s.size, 0)).length, 0);
      for (const [at, n] of [[s.size, 1], [-1, 2], [0, s.size + 1], [NaN, 1]] as const) await assert.rejects(s.read(at, n), isError);
    }
    await file.close();
    await assert.rejects(FileSource.open(join(dir, 'missing')), isError);
    await assert.rejects(FileSource.open(dir), isError);
    await assert.rejects(FileSink.create(path, 'wx'), isError);
  } finally { await rm(dir, { recursive: true }); }
});
