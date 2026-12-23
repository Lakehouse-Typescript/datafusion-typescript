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
