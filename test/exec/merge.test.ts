import { test } from 'node:test';
import assert from 'node:assert/strict';
import type { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D } from '../../src/arrow/datatype.ts';
import type { Raw } from '../../src/arrow/vector.ts';
import { type MergeOptions, SortPreservingMergeExec, mergeSorted } from '../../src/exec/merge.ts';
import { batchOf, collect, context, feed, keysOf, schemaOf, text } from '../support/exec.ts';

const S = schemaOf({ k: D.Int64, from: D.Utf8 }), KEYS = keysOf(S, '0');
const part = (name: string, ...batches: readonly (readonly Raw[])[]): (() => RecordBatch[]) => () => batches.map((b) => batchOf(S, [b, b.map(() => name)]));
async function merged(parts: readonly (() => Iterable<RecordBatch>)[], o: MergeOptions = {}, settings = {}): Promise<RecordBatch[]> {
  const { ctx } = context(settings), { plan, log } = feed(S, parts), out = await collect(mergeSorted(parts.map((_, i) => plan.execute(i, ctx)), KEYS, S, ctx, o));
  assert.ok(log.closed.every(Boolean));
  return out;
}

test('ties are taken from the inputs in turn, or in the order of the inputs', async () => {
  const names = ['A', 'B', 'C', 'D'], turn = async (inputs: Raw[][][], fair: boolean): Promise<string> => (await merged(inputs.map((b, i) => part(names[i]!, ...b)), { fair })).flatMap((b) => [...b.columns[1]!]).join('');
  for (const [inputs, fair, inOrder] of [
    [[[[1, 1, 1]], [[1, 1, 1]]], 'ABABAB', 'AAABBB'],
    [[[[1, 1], [2, 2]], [[1, 1, 1, 1], [2, 2]]], 'ABABBBABAB', 'AABBBBAABB'],
    [[[[1, 1]], [[1, 1]], [[1, 1]], [[1, 1]]], 'ACABBCDD', 'AABBCCDD'],
  ] as [Raw[][][], string, string][]) assert.deepEqual([await turn(inputs, true), await turn(inputs, false)], [fair, inOrder]);
});
test('merges any number of inputs and stops at the limit', async () => {
  const parts = [part('A', [1, 4], [], [7, null]), part('B'), part('C', [2, 2, 9]), part('D', [null])], all = '1,A 2,C 2,C 4,A 7,A 9,C -,A -,D';
  for (const batchSize of [1, 3, 100]) {
    const out = await merged(parts, { batchSize });
    assert.equal(text(out), all);
    assert.ok(out.every((b, i) => b.numRows === Math.min(batchSize, 8 - i * batchSize)));
  }
  assert.equal(text(await merged(parts, { fetch: 4 })), all.split(' ').slice(0, 4).join(' '));
  assert.deepEqual(await merged(parts, { fetch: 0 }), []);
  assert.deepEqual(await merged([]), []);
  assert.deepEqual(await merged([part('A'), part('B', [])]), []);
});
test('several keys, descending and with nulls first', async () => {
  const keys = keysOf(S, '0 desc first', '1'), { ctx } = context(), row = (k: Raw, s: Raw): RecordBatch => batchOf(S, [[k], [s]]);
  const { plan } = feed(S, [() => [row(null, 'b'), row(5, 'x'), row(5, null)], () => [row(null, 'a'), row(5, 'c'), row(2, 'a')]]);
  assert.equal(text(await collect(new SortPreservingMergeExec(keys, plan).execute(0, ctx))), '-,a -,b 5,c 5,x 5,- 2,a');
});
test('merging endless inputs', async () => {
  const count = (step: number, name: string) => function* (): Iterable<RecordBatch> { for (let i = step; ; i += step) yield batchOf(S, [[i], [name]]); };
  const { plan, log } = feed(S, [count(2, 'A'), count(3, 'B')], { order: KEYS, infinite: true }), { ctx } = context({ 'execution.batch_size': 3 });
  const plans = [new SortPreservingMergeExec(KEYS, plan), new SortPreservingMergeExec(KEYS, plan, 5)];
  for await (const b of plans[0]!.execute(0, ctx)) { assert.equal(text([b]), '2,A 3,B 4,A'); break; }
  assert.deepEqual(log.closed, [true, true]);
  assert.equal(text(await collect(plans[1]!.execute(0, ctx))), '2,A 3,B 4,A 6,A 6,B');
  assert.ok(log.read.every((n) => n < 12));
});
test('an error of one input closes the others', async () => {
  const broken = function* (): Iterable<RecordBatch> { yield batchOf(S, [[1], ['A']]); throw new Error('broken'); };
  for (const parts of [[broken, part('B', [1], [2])], [part('B', [1], [2]), broken], [broken, broken]]) {
    const { plan, log } = feed(S, parts), { ctx } = context();
    await assert.rejects(collect(new SortPreservingMergeExec(KEYS, plan).execute(0, ctx)), /broken/);
    assert.deepEqual(log.closed, [true, true]);
  }
});
test('one partition passes through', async () => {
  const { plan } = feed(S, [part('A', [1, 2], [3])]), { ctx } = context();
  assert.equal(text(await collect(new SortPreservingMergeExec(KEYS, plan).execute(0, ctx))), '1,A 2,A 3,A');
  assert.equal(text(await collect(new SortPreservingMergeExec(KEYS, plan, 2).execute(0, ctx))), '1,A 2,A');
});
