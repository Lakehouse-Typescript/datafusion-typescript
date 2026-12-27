import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, Field, SessionContext, defineTable, lit, notNull } from '../../src/index.ts';
import { Vector, vectorOf, vectorValues } from '../../src/arrow/index.ts';

test('each nested field and each side of a map has its own integer range', async () => {
  const ctx = new SessionContext(), hi = (1n << 64n) - 1n, lo = -(1n << 63n);
  const rows = [{ pair: { a: lo, b: hi }, items: [{ a: -2n, b: hi }], byId: new Map([[hi, lo]]) }];
  const df = ctx.fromRows(rows);
  assert.deepEqual(await df.toRows({ integers: 'bigint' }), rows);
  const back = await ctx.fromArrow(await df.toArrow());
  assert.deepEqual(await back.toRows({ integers: 'bigint' }), rows);
  for (const x of [[hi, -1], [-1, hi], [1n, -1, hi]]) {
    assert.deepEqual(await ctx.fromColumns({ x }).toColumns(), { x: x.map(String) });
  }
});

test('inferred literals keep all digits and explicit integer types check their range', async () => {
  const ctx = new SessionContext();
  for (const x of [-(1n << 63n) - 1n, 1n << 64n, 10n ** 76n - 1n]) {
    assert.deepEqual(await ctx.sql('SELECT $1 AS x', [x]).first(), { x: String(x) });
    assert.deepEqual(await ctx.fromRows([{ x }]).first(), { x: String(x) });
  }
  assert.throws(() => lit(10n ** 76n), /76 digits/);
  const plus = ctx.fromRows([{ n: 5 }]).select((r) => ({ n: r.n.add(1n << 64n) }));
  assert.deepEqual(await plus.first(), { n: '18446744073709551621' });
  assert.throws(() => vectorOf(D.Int64, [2 ** 53]), /Int64/);
  assert.throws(() => vectorOf(D.UInt64, [1n << 64n]), /UInt64/);
  assert.throws(() => vectorOf(D.Null, [1]), /Null/);
  const duration = D.Duration('Millisecond');
  for (const value of [-(1n << 63n), (1n << 63n) - 1n]) assert.equal(vectorOf(duration, [value]).get(0), value);
  for (const value of [-(1n << 63n) - 1n, 1n << 63n]) assert.throws(() => vectorOf(duration, [value]), /Duration/);
});

test('timestamps preserve distant dates and enforce the bounds of an explicit unit', async () => {
  const ctx = new SessionContext(), ns = D.Timestamp('Nanosecond'), us = D.Timestamp('Microsecond');
  for (const sign of [-1, 1]) {
    const inside = new Date(sign * 9223372036854), outside = new Date(sign * 9223372036855);
    assert.deepEqual(vectorValues(vectorOf(ns, [inside])), [inside]);
    assert.throws(() => vectorOf(ns, [outside]), /outside the range of Timestamp/);
    const far = new Date(sign * 8639999999999999);
    assert.equal(vectorOf(us, [far]).get(0), BigInt(far.getTime()) * 1000n);
    assert.deepEqual(vectorValues(vectorOf(us, [far])), [far]);
    assert.deepEqual(await ctx.sql('SELECT $1 AS x', [outside]).first(), { x: outside });
    assert.deepEqual(await ctx.fromRows([{ x: outside }]).filter((r) => r.x.eq(outside)).first(), { x: outside });
  }
});

test('a null parent only masks its own required children', () => {
  const child = new Field('id', D.Int32, false), struct = D.Struct([child]), pair = D.FixedSizeList(child, 2);
  assert.deepEqual(vectorValues(vectorOf(struct, [null, { id: 2 }])), [null, { id: 2 }]);
  assert.deepEqual(vectorValues(vectorOf(pair, [[1, 2], null])), [[1, 2], null]);
  assert.throws(() => vectorOf(struct, [null, {}]), /id.*must not have nulls/);
  assert.throws(() => vectorOf(pair, [null, [1, null]]), /must not have nulls/);
});

test('batches from custom tables must match the projected column types and nullability', async () => {
  const ctx = new SessionContext();
  for (const source of [ctx.fromRows([{ x: 'one' }]), ctx.fromRows([{ x: null }], { x: D.Int32 })]) {
    const table = defineTable({ schema: { x: notNull(D.Int32) }, scan: () => source.batches() });
    await assert.rejects(ctx.fromTable(table).toRows(), /should be Int32|non-nullable/);
  }
});

test('binary inputs and returned bytes are independent snapshots', async () => {
  const ctx = new SessionContext(), buffer = Buffer.from([0, 1, 2, 3]).subarray(1, 3), input = Uint8Array.of(3, 4);
  const nums = ctx.fromColumns({ n: buffer }), bytes = ctx.fromRows([{ x: buffer, y: input.buffer }]);
  const literal = bytes.select(() => ({ x: lit(buffer) }));
  buffer.fill(7); input.fill(8);
  assert.deepEqual(await nums.toColumns(), { n: [1, 2] });
  const want = { x: Uint8Array.of(1, 2), y: Uint8Array.of(3, 4) };
  const row = (await bytes.first())!;
  assert.deepEqual(row, want);
  row.x.fill(0); row.y.fill(0);
  assert.deepEqual(await bytes.first(), want);
  assert.deepEqual(await literal.first(), { x: want.x });
});

test('typed arrays and ordinary arrays follow the same integer schema', async () => {
  const ctx = new SessionContext(), schema = { x: D.Int64 };
  for (const x of [[1.5], Float32Array.of(1.5), Float64Array.of(2 ** 53)]) assert.throws(() => ctx.fromColumns({ x }, schema), /should hold Int64/);
  assert.deepEqual(await ctx.fromColumns({ x: Float64Array.of(2, -3) }, schema).toColumns(), { x: [2, -3] });
  for (const type of [D.Duration('Nanosecond'), D.Dictionary(D.Int32, D.Int64), D.RunEndEncoded(D.Int32, D.Int64)]) {
    assert.throws(() => ctx.fromColumns({ x: Float64Array.of(1.5) }, { x: type }), /should hold/);
    assert.deepEqual(await ctx.fromColumns({ x: Float32Array.of(2, -3) }, { x: type }).toColumns(), await ctx.fromColumns({ x: [2, -3] }, { x: type }).toColumns());
  }
  assert.throws(() => ctx.fromColumns({ x: Uint8Array.of(1) }, { x: D.Null }), /should hold Null/);
  assert.throws(() => ctx.fromColumns({} as { constructor: number[] }, { constructor: D.Int64 }), /is missing/);
});

test('dictionary conversions visit just the selected rows, including null masks', () => {
  const dict = Vector.from(D.Int64, [7, 1n << 60n]);
  const v = Vector.encoded(D.Dictionary(D.Int32, D.Int64), Int32Array.of(0, 1, 0, 1), dict, Uint8Array.of(1, 0, 1, 1));
  assert.deepEqual(vectorValues(v.slice(0, 3)), [7, null, 7]);
  assert.throws(() => vectorValues(v), /integers: 'bigint'/);
  assert.deepEqual(vectorValues(v, { integers: 'bigint' }), [7n, null, 7n, 1n << 60n]);
  const repeated = Vector.encoded(D.Date32, Int32Array.of(0, 0), Vector.from(D.Date32, [0]));
  const dates = vectorValues(repeated);
  assert.notEqual(dates[0], dates[1]);
});

test('typed floating point columns use the same decimal rounding as ordinary arrays', async () => {
  const ctx = new SessionContext(), amount = D.Decimal128(12, 2);
  const x = Float64Array.of(1.005, -1.005, 2.675);
  assert.deepEqual(await ctx.fromColumns({ x }, { x: amount }).toColumns(), { x: ['1.01', '-1.01', '2.68'] });
  for (const column of [x, Float32Array.of(100.003, 0.1)]) {
    for (const type of [D.Decimal128(35, 20), D.Dictionary(D.Int32, amount), D.RunEndEncoded(D.Int32, amount)]) {
      const expected = await ctx.fromColumns({ x: [...column] }, { x: type }).toColumns();
      assert.deepEqual(await ctx.fromColumns({ x: column }, { x: type }).toColumns(), expected);
    }
  }
});

test('a rejected Arrow schema closes its source and preserves the read error', async () => {
  const ctx = new SessionContext();
  for (const header of [Uint8Array.of(0, 0, 0, 0), Uint8Array.of(1, 0, 0, 0, 5)]) {
    let closed = 0;
    async function* input() {
      try { yield header; }
      finally { closed++; throw new Error('cleanup'); }
    }
    await assert.rejects(ctx.fromArrow(input()), /Arrow error/);
    assert.equal(closed, 1);
  }
});

test('toColumns converts each batch in order and keeps empty and special names', async () => {
  const ctx = new SessionContext({ settings: { 'execution.batch_size': 2 } });
  const q = ctx.sql('SELECT value AS "__proto__", value * 2 AS "constructor" FROM generate_series(1, 5) ORDER BY 1');
  assert.deepEqual(await q.toColumns({ integers: 'bigint' }), { ['__proto__']: [1n, 2n, 3n, 4n, 5n], constructor: [2n, 4n, 6n, 8n, 10n] });
  assert.deepEqual(await q.limit(0).toColumns(), { ['__proto__']: [], constructor: [] });
});
