/* Columns against plain arrays: picking, slicing and joining rows, with and without dictionaries. */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType as D, typeToString } from '../../src/arrow/datatype.ts';
import { Scalar, Vector, andInto, concat, countOnes, maskToIndices } from '../../src/arrow/vector.ts';
import { compare, spread } from '../../src/arrow/compare.ts';
import { FLAT, canon, random, randomType, randomVector } from '../datasource/parquet-util.ts';

const r = random(5);
/** The same values as codes that point into a dictionary, for types which are not encoded by themselves. */
function encoded(v: Vector): Vector {
  const codes = Int32Array.from({ length: v.length }, (_, i) => v.length - 1 - i), dict = v.take(codes);
  return Vector.encoded(v.type, codes, dict.withValidity(null), v.validity);
}
test('take, slice, concat and plain', () => {
  for (const t of [...FLAT, ...Array.from({ length: 60 }, () => randomType(r, 2))]) for (const nullable of [false, true]) for (const n of [0, 1, 7, 100]) {
    const v = randomVector(r, t, n, nullable), want = canon(v), name = `${typeToString(t)}, ${n} rows${nullable ? ', nullable' : ''}`;
    const forms = v.codes === null && v.type.kind !== 'Null' && n > 0 ? [v, encoded(v)] : [v];
    for (const [k, x] of forms.entries()) {
      const at = `${name}, form ${k}`;
      assert.deepEqual(canon(x), want, at);
      assert.deepEqual(canon(x.plain()), want, `${at}, plain`);
      assert.equal(x.plain(), x.plain(), `${at}: decoded once`);
      const idx = Int32Array.from({ length: n === 0 ? 0 : 50 }, () => r(n));
      assert.deepEqual(canon(x.take(idx)), Array.from(idx, (i) => want[i]), `${at}, take`);
      const some = Int32Array.from({ length: 50 }, () => (n === 0 ? -1 : r(n + 1) - 1));
      assert.deepEqual(canon(x.take(some, true)), Array.from(some, (i) => (i < 0 ? 'null' : want[i])), `${at}, take with gaps`);
      const start = r(n + 1), length = r(n - start + 1), part = x.slice(start, length);
      assert.deepEqual(canon(part), want.slice(start, start + length), `${at}, slice`);
      assert.equal(part.nullCount, part.validBytes()?.reduce((m, y) => m + 1 - y, 0) ?? 0, `${at}, nulls of a slice`);
      const all = [part, ...forms, x.slice(0, start)];
      assert.deepEqual(canon(concat(all, t)), all.flatMap(canon), `${at}, concat`);
    }
  }
});

test('concat keeps exact values across numeric and bigint slices', () => {
  for (const [type, value] of [[D.Int64, -(1n << 63n)], [D.UInt64, (1n << 64n) - 1n], [D.Decimal128(38, 0), 1n << 96n]] as const) {
    const small = Vector.from(type, [42, 0, null]).slice(1);
    const large = Vector.from(type, [0, value, value + (value < 0n ? 1n : -1n), null]).slice(1, 2);
    const parts = [small, large, small, large];
    assert.deepEqual(canon(concat(parts)), parts.flatMap(canon));
  }
});

test('dictionaries stay small however often rows are joined and cut', () => {
  const type = D.Dictionary(D.Int32, D.Utf8);
  const fresh = (n: number): Vector => { const { codes, dict, validity } = encoded(randomVector(r, D.Utf8, n, true)); return Vector.encoded(type, codes!, dict!, validity); };
  let columns = Array.from({ length: 12 }, () => fresh(3));
  const want = columns.flatMap(canon);
  for (let round = 0; round < 8; round++) {
    // Each batch is joined with rows of others, as sorting and windows do, so that all of them get dictionaries of their own.
    columns = columns.map((c, i) => concat([c, columns[(i + 1) % columns.length]!, fresh(1)]).slice(0, 3));
    assert.deepEqual(columns.flatMap(canon), want);
    assert.ok(columns.every((c) => c.dict!.length <= 7), `round ${round}: ${columns.map((c) => c.dict!.length)} values`);
  }
  const shared = fresh(100), other = fresh(5), parts = [shared.slice(0, 40), other, shared.slice(40, 60), other], all = concat(parts);
  assert.deepEqual(canon(all), parts.flatMap(canon));
  assert.equal(all.dict!.length, 105, 'each dictionary is there once');
  const few = concat([shared.slice(98, 2), other]);
  assert.ok(few.dict!.length <= 7, 'only the values in use are there');
  assert.deepEqual(canon(few), [...canon(shared).slice(98), ...canon(other)]);
  assert.deepEqual(canon(concat([Vector.nulls(type, 2), Vector.nulls(type, 1)])), ['null', 'null', 'null']);
});

test('masks that start anywhere', () => {
  for (let from = 0; from < 6; from++) for (const n of [0, 1, 3, 4, 5, 31, 32, 33, 1100, 5000]) for (const share of [2, 40, 1000]) {
    const bytes = (): Uint8Array => { const b = new Uint8Array(n + from + 3).fill(1); for (let i = 0; i < n; i++) b[from + i] = r(share) === 0 ? 1 : 0; return b.subarray(from, from + n); };
    const a = bytes(), b = share === 40 ? null : bytes(), at = `offset ${from}, ${n} rows, 1 in ${share}`;
    const rows = Array.from(a.keys()).filter((i) => a[i] === 1), both = rows.filter((i) => b === null || b[i] === 1);
    assert.equal(countOnes(a), rows.length, at);
    assert.deepEqual(Array.from(maskToIndices(new Vector(D.Boolean, n, a, b))), both, at);
    assert.equal(countOnes(a), rows.length, `${at}: the mask itself stays`);
    if (b === null) continue;
    const whole = a.buffer as ArrayBuffer, around = [new Uint8Array(whole)[from + n], from > 0 ? new Uint8Array(whole)[from - 1] : 1];
    andInto(a, b);
    assert.deepEqual(Array.from(a.keys()).filter((i) => a[i] === 1), both, at);
    assert.deepEqual([new Uint8Array(whole)[from + n], from > 0 ? new Uint8Array(whole)[from - 1] : 1], around, `${at}: bytes around it stay`);
  }
});

test('comparisons give the same with a dictionary', () => {
  for (const t of [D.Int64, D.Float64, D.Utf8, D.Decimal128(18, 2), D.Date32, D.Boolean]) {
    const v = randomVector(r, t, 200, true), e = encoded(v), one = Scalar.fromVector(v, v.validBytes()?.indexOf(1) ?? 0);
    for (const op of ['=', '!=', '<', '<=', '>', '>='] as const) {
      const want = canon(compare(op, v, one, 200) as Vector);
      assert.deepEqual(canon(compare(op, e, one, 200) as Vector), want, `${typeToString(t)} ${op}`);
      assert.deepEqual(canon(spread(e, compare(op, e.dict!, one, 200) as Vector)), want, `${typeToString(t)} ${op}, spread`);
    }
  }
});
