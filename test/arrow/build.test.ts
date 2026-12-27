import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType as D, Field, RecordBatch, Schema, Vector, batchRows, vectorOf, vectorValues } from '../../src/arrow/index.ts';
import { SessionContext } from '../../src/index.ts';

const schema = new Schema([new Field('at', D.Timestamp('Second'), true), new Field('b', D.Struct({ x: D.Int8 }), false)]);
test('columns from JavaScript values, and back', () => {
  const at = vectorOf(schema.fields[0]!.type, [new Date(5000), null]), b = vectorOf(schema.fields[1]!.type, [{ x: 1 }, { x: null }]);
  assert.deepEqual(vectorValues(at), [new Date(5000), null]);
  assert.deepEqual(batchRows(new RecordBatch(schema, [at, b]).checked()), [{ at: new Date(5000), b: { x: 1 } }, { at: null, b: { x: null } }]);
  assert.throws(() => vectorOf(D.Int8, [300]), /should hold Int8 but has the number 300/);
});
test('values of another kind are an error', () => {
  assert.throws(() => Vector.from(D.Int32, ['1'] as never), /a column of Int32 is made of numbers, got string 1/);
  assert.throws(() => Vector.from(D.Int64, [true] as never), /a column of Int64 is made of numbers/);
  assert.throws(() => Vector.from(D.Timestamp('Millisecond'), [new Date()] as never), /got a Date. Use vectorOf/);
  assert.throws(() => Vector.from(D.Utf8, [5]), /made of strings, got number 5/);
});
test('batches must fit their schema', () => {
  const ctx = new SessionContext(), one = Vector.from(D.Int32, [1]), s = new Schema([new Field('a', D.Int32, false), new Field('b', D.Int32, true)]);
  assert.equal(String(s), '{ a: non-null Int32, b: Int32 }');
  assert.throws(() => ctx.fromBatches([new RecordBatch(s, [one])]), /The schema has 2 columns, but the batch has 1/);
  assert.throws(() => ctx.fromBatches([new RecordBatch(s, [one, Vector.from(D.Int32, [1, 2])])]), /Column "b" has 2 values, but the batch has 1 rows/);
  assert.throws(() => ctx.fromBatches([new RecordBatch(s, [one, Vector.from(D.Utf8, ['x'])])]), /Column "b" should be Int32, but it is Utf8/);
  assert.throws(() => ctx.fromBatches([new RecordBatch(s, [Vector.from(D.Int32, [null]), one])]), /'a' is declared as non-nullable but contains null/);
  assert.throws(() => ctx.fromBatches([new RecordBatch(s, [one, one]), new RecordBatch(schema, [])]), /different schemas: \{ at: .*\} and \{ a: non-null Int32/);
});

test('Arrow column lookup keeps the projected vector and its nulls', () => {
  const schema = new Schema([new Field('x', D.Int32, false), new Field('y', D.Int32, true)]);
  const batch = new RecordBatch(schema, [Vector.from(D.Int32, [1, 2, 3]), Vector.from(D.Int32, [4, null, 6])]);
  const view = batch.slice(1).project([1, 0]);
  assert.equal(view.getChildAt(0), view.column('y'));
  assert.equal(view.getChildAt(0)?.get(0), null);
  assert.equal(view.getChildAt(1)?.get(1), 3);
  for (const index of [-1, 0.25, 2, NaN, Infinity]) assert.equal(view.getChildAt(index), null);
  assert.equal(view.project([]).getChildAt(0), null);
});

test('slice bounds are checked even for empty schemas', () => {
  const vector = Vector.from(D.Int32, [10, 20, 30]);
  const batch = new RecordBatch(new Schema([new Field('x', D.Int32, false)]), [vector]);
  const counts = new RecordBatch(new Schema([]), [], 3);
  for (const input of [batch, counts, vector]) {
    assert.strictEqual(input.slice(0), input);
    for (const [start, length] of [[-1, 2], [0.5, 1], [0, NaN], [1, 3], [0, -1], [4, 0], [0, Infinity]] as const) {
      assert.throws(() => input.slice(start, length), { code: 'ARROW' });
    }
  }
  assert.deepEqual(vectorValues(vector.slice(1)), [20, 30]);
  assert.equal(counts.slice(3).numRows, 0);
  assert.equal(batch.slice(1, 0).checked().numRows, 0);
  for (const count of [-1, 2.5, NaN, Infinity]) {
    assert.throws(() => new RecordBatch(counts.schema, [], count).checked(), { code: 'ARROW' });
  }
});
