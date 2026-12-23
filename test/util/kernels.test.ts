/* The WebAssembly loops against the JavaScript ones that replace them where WebAssembly is missing. */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import { promisify } from 'node:util';
import { SPARE, align, kernels } from '../../src/util/kernels.ts';
import { decompressSlowly, snappyCompress, snappyDecompressInto, snappyLength } from '../../src/util/snappy.ts';
import { decodeHybrid } from '../../src/datasource/parquet/decode.ts';
import { random } from '../datasource/parquet-util.ts';

const root = new URL('../../', import.meta.url), r = random(11), k = kernels!;
/** What a function gives, or that it fails. */
const outcome = <T>(f: () => T): T | 'fails' => { try { return f(); } catch { return 'fails'; } };

test('the compiled code belongs to its source', async () => {
  const { stdout } = await promisify(execFile)(process.execPath, ['scripts/wasm.ts', '--print'], { cwd: root, maxBuffer: 1 << 26 });
  assert.equal(stdout, await readFile(new URL('src/util/wasm-code.ts', root), 'utf8'), 'run `npm run wasm`');
});

test('snappy, also with broken input', () => {
  const words = ['the ', 'quick ', 'brown ', 'fox ', '\0\0\0\0\0\0', 'lazy dog, '];
  for (let round = 0; round < 1500; round++) {
    const input = round % 4 === 0 ? Uint8Array.from({ length: r(3000) }, () => r(256)) : Buffer.from(Array.from({ length: r(900) }, () => words[r(words.length)]).join(''));
    const s = Uint8Array.from(snappyCompress(input));
    if (round % 3 === 0) for (let i = 1 + r(3); i > 0; i--) s[r(s.length)] = r(256);
    const src = round % 7 === 0 ? s.subarray(0, r(s.length)) : s, size = outcome(() => snappyLength(src));
    if (size === 'fails' || size > 1 << 20) continue;
    const run = (f: typeof decompressSlowly) => outcome(() => { const out = new Uint8Array(size); f(src, out); return Buffer.from(out).toString('latin1'); });
    const fast = run(snappyDecompressInto);
    assert.equal(fast, run(decompressSlowly), `round ${round}`);
    if (src === s && round % 3 !== 0) assert.equal(fast, Buffer.from(input).toString('latin1'));
  }
});

/** Runs of equal values and packed groups of eight, as Parquet writes levels and dictionary codes. */
function hybrid(width: number, n: number): number[] {
  const out: number[] = [], most = 2 ** width;
  const count = (c: number): void => { while (c >= 128) { out.push((c & 127) | 128); c >>>= 7; } out.push(c); };
  for (let left = n; left > 0;) {
    if (r(2) === 0) {
      const run = 1 + r(40), v = r(most);
      count(run << 1);
      for (let b = 0; b < Math.ceil(width / 8); b++) out.push(Math.floor(v / 2 ** (8 * b)) % 256);
      left -= run;
    } else {
      const groups = 1 + r(6);
      count((groups << 1) | 1);
      for (let b = 0; b < groups * width; b++) out.push(r(256));
      left -= groups * 8;
    }
  }
  return out;
}
test('bit-packed runs of every width, also with broken input', () => {
  for (let width = 1; width <= 32; width++) for (let round = 0; round < 40; round++) {
    const n = 1 + r(700), src = Uint8Array.from(hybrid(width, n)), broken = round % 4 === 0;
    if (broken) src[r(src.length)] = r(256);
    const end = round % 5 === 0 ? r(src.length) : src.length, at = align(end + SPARE);
    const slow = outcome(() => { const out = new Int32Array(n); decodeHybrid(src, 0, end, width, out, n, 'code'); return Array.from(out); });
    assert.ok(k.room(at + n * 4 + SPARE));
    k.heap.u8.fill(0xaa, 0, at + n * 4 + SPARE);
    k.heap.u8.set(src.subarray(0, end));
    const top = k.run.hybrid(0, end, width, at, n), fast = top < 0 ? 'fails' : Array.from(k.heap.i32.subarray(at >> 2, (at >> 2) + n));
    assert.deepEqual(fast, slow, `width ${width}, round ${round}`);
    if (fast !== 'fails') assert.equal(top, fast.reduce((m, x) => Math.max(m, x >>> 0), 0));
  }
});

test('64-bit integers that doubles hold exactly', () => {
  const values = [0n, 1n, -1n, 2n ** 53n - 1n, 1n - 2n ** 53n, 2n ** 32n, -(2n ** 32n), 2n ** 31n, -(2n ** 31n), 123456789012345n];
  for (const extra of [[], [2n ** 53n], [-(2n ** 53n)], [2n ** 63n - 1n], [-(2n ** 63n)]]) for (let n = 0; n < 9; n++) {
    const all = BigInt64Array.from([...values.slice(0, n), ...extra, ...values.slice(n)]), out = align(all.length * 8 + SPARE);
    assert.ok(k.room(out + all.length * 8 + SPARE));
    k.heap.u8.set(new Uint8Array(all.buffer));
    const exact = all.every((x) => BigInt(Number(x)) === x && Number.isSafeInteger(Number(x)));
    assert.equal(Boolean(k.run.longs(0, out, all.length)), exact);
    if (exact) assert.deepEqual(Array.from(k.heap.f64.subarray(out >> 3, (out >> 3) + all.length)), Array.from(all, Number));
  }
});
