import { after, test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D } from '../../src/arrow/datatype.ts';
import { BufferExec } from '../../src/exec/buffer.ts';
import { CrossJoinExec } from '../../src/exec/join-cross.ts';
import { HashJoinExec } from '../../src/exec/join-hash.ts';
import { SortMergeJoinExec } from '../../src/exec/join-merge.ts';
import { NestedLoopJoinExec } from '../../src/exec/join-nested.ts';
import { PiecewiseMergeJoinExec } from '../../src/exec/join-piecewise.ts';
import { SymmetricHashJoinExec } from '../../src/exec/join-symmetric.ts';
import type { JoinType } from '../../src/logical/plan.ts';
import { Column } from '../../src/physical/expr.ts';
import type { ExecutionPlan } from '../../src/physical/plan.ts';
import { TestSession } from '../support/engine.ts';
import { batchOf, collect, context, feed, keysOf, schemaOf, text } from '../support/exec.ts';

type Settings = Readonly<Record<string, string | number | boolean>>;
const TABLES = [
  "CREATE TABLE l(id INT, k BIGINT, v INT, s VARCHAR) AS VALUES (1,1,10,'a'), (2,2,20,'b'), (3,2,5,'b'), (4,NULL,7,'x'), (5,3,1,NULL), (6,5,30,'c'), (7,1,NULL,'a')",
  "CREATE TABLE r(id INT, k BIGINT, v INT, s VARCHAR) AS VALUES (1,2,15,'b'), (2,2,25,'c'), (3,3,0,'c'), (4,NULL,7,'x'), (5,4,2,'a'), (6,1,10,NULL)",
  'CREATE TABLE none AS SELECT * FROM r WHERE id < 0', 'CREATE TABLE nulls AS SELECT id, NULLIF(k, k) AS k, NULLIF(v, v) AS v, NULLIF(s, s) AS s FROM r',
];
async function tables(settings: Settings): Promise<TestSession> { const t = new TestSession(settings); for (const q of TABLES) await t.rows(q); return t; }
/** Rows of a result as text, in their order. */
const rowsOf = async (t: TestSession, sql: string): Promise<string[]> => text(await t.batches(sql)).split(' ').filter((r) => r !== '');
const sorted = async (t: TestSession, sql: string): Promise<string> => (await rowsOf(t, sql)).sort().join(' ');
const TYPES = ['INNER', 'LEFT', 'RIGHT', 'FULL', 'LEFT SEMI', 'RIGHT SEMI', 'LEFT ANTI', 'RIGHT ANTI', 'MARK'] as const;
function joining(type: string, on: string, right = 'r'): string {
  if (type === 'MARK') return `SELECT l.id, EXISTS (SELECT 1 FROM ${right} r WHERE ${on}) FROM l`;
  return `SELECT ${type.startsWith('LEFT ') ? 'l.id' : type.startsWith('RIGHT ') ? 'r.id' : 'l.id, r.id'} FROM l ${type} JOIN ${right} r ON ${on}`;
}
/** Ids of the rows that each type of join gives, as the real engine has them. */
const JOINS: Readonly<Record<string, readonly string[]>> = {
  'l.k = r.k': ['1,6 2,1 2,2 3,1 3,2 5,3 7,6', '1,6 2,1 2,2 3,1 3,2 4,- 5,3 6,- 7,6', '-,4 -,5 1,6 2,1 2,2 3,1 3,2 5,3 7,6', '-,4 -,5 1,6 2,1 2,2 3,1 3,2 4,- 5,3 6,- 7,6', '1 2 3 5 7', '1 2 3 6', '4 6', '4 5', '1,true 2,true 3,true 4,false 5,true 6,false 7,true'],
  'l.k = r.k AND l.v < r.v': ['2,2 3,1 3,2', '1,- 2,2 3,1 3,2 4,- 5,- 6,- 7,-', '-,3 -,4 -,5 -,6 2,2 3,1 3,2', '-,3 -,4 -,5 -,6 1,- 2,2 3,1 3,2 4,- 5,- 6,- 7,-', '2 3', '1 2', '1 4 5 6 7', '3 4 5 6', '1,false 2,true 3,true 4,false 5,false 6,false 7,false'],
  'l.k = r.k AND l.s = r.s': ['2,1 3,1', '1,- 2,1 3,1 4,- 5,- 6,- 7,-', '-,2 -,3 -,4 -,5 -,6 2,1 3,1', '-,2 -,3 -,4 -,5 -,6 1,- 2,1 3,1 4,- 5,- 6,- 7,-', '2 3', '1', '1 4 5 6 7', '2 3 4 5 6', '1,false 2,true 3,true 4,false 5,false 6,false 7,false'],
  'l.k IS NOT DISTINCT FROM r.k': ['1,6 2,1 2,2 3,1 3,2 4,4 5,3 7,6', '1,6 2,1 2,2 3,1 3,2 4,4 5,3 6,- 7,6', '-,5 1,6 2,1 2,2 3,1 3,2 4,4 5,3 7,6', '-,5 1,6 2,1 2,2 3,1 3,2 4,4 5,3 6,- 7,6', '1 2 3 4 5 7', '1 2 3 4 6', '6', '5', '1,true 2,true 3,true 4,true 5,true 6,false 7,true'],
  'l.s = r.s': ['1,5 2,1 3,1 4,4 6,2 6,3 7,5', '1,5 2,1 3,1 4,4 5,- 6,2 6,3 7,5', '-,6 1,5 2,1 3,1 4,4 6,2 6,3 7,5', '-,6 1,5 2,1 3,1 4,4 5,- 6,2 6,3 7,5', '1 2 3 4 6 7', '1 2 3 4 5', '5', '6', '1,true 2,true 3,true 4,true 5,false 6,true 7,true'],
  'l.v < r.v': ['1,1 1,2 2,2 3,1 3,2 3,4 3,6 4,1 4,2 4,6 5,1 5,2 5,4 5,5 5,6', '1,1 1,2 2,2 3,1 3,2 3,4 3,6 4,1 4,2 4,6 5,1 5,2 5,4 5,5 5,6 6,- 7,-', '-,3 1,1 1,2 2,2 3,1 3,2 3,4 3,6 4,1 4,2 4,6 5,1 5,2 5,4 5,5 5,6', '-,3 1,1 1,2 2,2 3,1 3,2 3,4 3,6 4,1 4,2 4,6 5,1 5,2 5,4 5,5 5,6 6,- 7,-', '1 2 3 4 5', '1 2 4 5 6', '6 7', '3', '1,true 2,true 3,true 4,true 5,true 6,false 7,false'],
  'l.v >= r.v': ['1,3 1,4 1,5 1,6 2,1 2,3 2,4 2,5 2,6 3,3 3,5 4,3 4,4 4,5 5,3 6,1 6,2 6,3 6,4 6,5 6,6', '1,3 1,4 1,5 1,6 2,1 2,3 2,4 2,5 2,6 3,3 3,5 4,3 4,4 4,5 5,3 6,1 6,2 6,3 6,4 6,5 6,6 7,-', '1,3 1,4 1,5 1,6 2,1 2,3 2,4 2,5 2,6 3,3 3,5 4,3 4,4 4,5 5,3 6,1 6,2 6,3 6,4 6,5 6,6', '1,3 1,4 1,5 1,6 2,1 2,3 2,4 2,5 2,6 3,3 3,5 4,3 4,4 4,5 5,3 6,1 6,2 6,3 6,4 6,5 6,6 7,-', '1 2 3 4 5 6', '1 2 3 4 5 6', '7', '', '1,true 2,true 3,true 4,true 5,true 6,true 7,false'],
  'l.v < r.v AND l.k > r.k': ['3,6 5,1 5,2 5,6', '1,- 2,- 3,6 4,- 5,1 5,2 5,6 6,- 7,-', '-,3 -,4 -,5 3,6 5,1 5,2 5,6', '-,3 -,4 -,5 1,- 2,- 3,6 4,- 5,1 5,2 5,6 6,- 7,-', '3 5', '1 2 6', '1 2 4 6 7', '3 4 5', '1,false 2,false 3,true 4,false 5,true 6,false 7,false'],
  'l.k + r.k = 5': ['1,5 2,3 3,3 5,1 5,2 7,5', '1,5 2,3 3,3 4,- 5,1 5,2 6,- 7,5', '-,4 -,6 1,5 2,3 3,3 5,1 5,2 7,5', '-,4 -,6 1,5 2,3 3,3 4,- 5,1 5,2 6,- 7,5', '1 2 3 5 7', '1 2 3 5', '4 6', '4 6', '1,true 2,true 3,true 4,false 5,true 6,false 7,true'],
  'l.k = r.k AND r.id > 100': ['', '1,- 2,- 3,- 4,- 5,- 6,- 7,-', '-,1 -,2 -,3 -,4 -,5 -,6', '-,1 -,2 -,3 -,4 -,5 -,6 1,- 2,- 3,- 4,- 5,- 6,- 7,-', '', '', '1 2 3 4 5 6 7', '1 2 3 4 5 6', '1,false 2,false 3,false 4,false 5,false 6,false 7,false'],
};
/** The same for an empty and for an all-null right table. */
const SPARSE: readonly (readonly [table: string, on: string, rows: readonly string[]])[] = [
  ['none', 'l.k = r.k', ['', '1,- 2,- 3,- 4,- 5,- 6,- 7,-', '', '1,- 2,- 3,- 4,- 5,- 6,- 7,-', '', '', '1 2 3 4 5 6 7', '', '1,false 2,false 3,false 4,false 5,false 6,false 7,false']],
  ['none', 'l.v < r.v', ['', '1,- 2,- 3,- 4,- 5,- 6,- 7,-', '', '1,- 2,- 3,- 4,- 5,- 6,- 7,-', '', '', '1 2 3 4 5 6 7', '', '1,false 2,false 3,false 4,false 5,false 6,false 7,false']],
  ['none', 'l.k = r.k AND l.v <> r.v', ['', '1,- 2,- 3,- 4,- 5,- 6,- 7,-', '', '1,- 2,- 3,- 4,- 5,- 6,- 7,-', '', '', '1 2 3 4 5 6 7', '', '1,false 2,false 3,false 4,false 5,false 6,false 7,false']],
  ['nulls', 'l.k = r.k', ['', '1,- 2,- 3,- 4,- 5,- 6,- 7,-', '-,1 -,2 -,3 -,4 -,5 -,6', '-,1 -,2 -,3 -,4 -,5 -,6 1,- 2,- 3,- 4,- 5,- 6,- 7,-', '', '', '1 2 3 4 5 6 7', '1 2 3 4 5 6', '1,false 2,false 3,false 4,false 5,false 6,false 7,false']],
  ['nulls', 'l.v < r.v', ['', '1,- 2,- 3,- 4,- 5,- 6,- 7,-', '-,1 -,2 -,3 -,4 -,5 -,6', '-,1 -,2 -,3 -,4 -,5 -,6 1,- 2,- 3,- 4,- 5,- 6,- 7,-', '', '', '1 2 3 4 5 6 7', '1 2 3 4 5 6', '1,false 2,false 3,false 4,false 5,false 6,false 7,false']],
  ['nulls', 'l.k = r.k AND l.v <> r.v', ['', '1,- 2,- 3,- 4,- 5,- 6,- 7,-', '-,1 -,2 -,3 -,4 -,5 -,6', '-,1 -,2 -,3 -,4 -,5 -,6 1,- 2,- 3,- 4,- 5,- 6,- 7,-', '', '', '1 2 3 4 5 6 7', '1 2 3 4 5 6', '1,false 2,false 3,false 4,false 5,false 6,false 7,false']],
];
const QUERIES: readonly (readonly [sql: string, rows: string])[] = [
  ['SELECT id FROM l WHERE k NOT IN (SELECT k FROM r)', ''],
  ['SELECT id FROM l WHERE k NOT IN (SELECT k FROM r WHERE k IS NOT NULL)', '6'],
  ['SELECT id FROM l WHERE k NOT IN (SELECT k FROM none)', '1 2 3 4 5 6 7'],
  ['SELECT id FROM l WHERE k NOT IN (SELECT k FROM nulls)', ''],
  ['SELECT id, k NOT IN (SELECT k FROM r) FROM l', '1,false 2,false 3,false 4,- 5,false 6,- 7,false'],
  ['SELECT id, k IN (SELECT k FROM r WHERE k IS NOT NULL) FROM l', '1,true 2,true 3,true 4,- 5,true 6,false 7,true'],
  ['SELECT id, k IN (SELECT k FROM none) FROM l', '1,false 2,false 3,false 4,false 5,false 6,false 7,false'],
  ['SELECT id FROM l WHERE k NOT IN (SELECT r.k FROM r WHERE r.s = l.s)', '1 5 6 7'],
  ['SELECT id, k NOT IN (SELECT r.k FROM r WHERE r.v < l.v) FROM l', '1,- 2,false 3,true 4,- 5,false 6,- 7,true'],
  ['SELECT id FROM l WHERE k NOT IN (SELECT k FROM r) OR id > 5', '6 7'],
  ['SELECT id FROM l WHERE (k, s) NOT IN (SELECT k, s FROM r WHERE k < 4)', '6'],
  ['SELECT id FROM l WHERE v > (SELECT max(v) FROM r WHERE r.k = l.k)', '5'],
  ['SELECT id, (SELECT count(*) FROM r WHERE r.k = l.k) FROM l', '1,1 2,2 3,2 4,0 5,1 6,0 7,1'],
  ['SELECT count(*) FROM l CROSS JOIN r', '42'],
  ['SELECT l.id, r.id FROM l CROSS JOIN (SELECT * FROM r WHERE id < 3) r', '1,1 1,2 2,1 2,2 3,1 3,2 4,1 4,2 5,1 5,2 6,1 6,2 7,1 7,2'],
  ['SELECT * FROM l CROSS JOIN none', ''],
  ['SELECT l.id, r.id FROM l, r WHERE l.id = 1 AND r.id = 2', '1,2'],
  ['SELECT a.id, b.id, c.id FROM l a JOIN r b ON a.k = b.k JOIN l c ON b.s = c.s', '2,1,2 2,1,3 2,2,6 3,1,2 3,1,3 3,2,6 5,3,6'],
  // The right-only row with r.id = 5 contributes its own key, 4.
  ['SELECT k, l.id, r.id FROM l FULL JOIN r USING (k)', '-,-,4 -,4,- 1,1,6 1,7,6 2,2,1 2,2,2 2,3,1 2,3,2 3,5,3 4,-,5 5,6,-'],
  ['SELECT count(*) FROM l NATURAL JOIN r', '0'],
];

const PARTITIONED = { 'execution.target_partitions': 3, 'optimizer.hash_join_single_partition_threshold': 0, 'optimizer.hash_join_single_partition_threshold_rows': 0 };
/** Settings, and the operators they lead to for conditions with and without an equality of keys. */
const WAYS: readonly (readonly [settings: Settings, keyed: string, other: string])[] = [
  [{ 'execution.target_partitions': 1 }, 'HashJoinExec: mode=CollectLeft', 'NestedLoopJoinExec'],
  [{ 'execution.target_partitions': 3, 'execution.batch_size': 1 }, 'HashJoinExec', 'NestedLoopJoinExec'],
  [{ ...PARTITIONED, 'execution.batch_size': 2 }, 'HashJoinExec: mode=Partitioned', 'NestedLoopJoinExec'],
  [{ 'execution.target_partitions': 3, 'optimizer.prefer_hash_join': false }, 'SortMergeJoinExec', 'NestedLoopJoinExec'],
  [{ 'execution.target_partitions': 3, 'optimizer.prefer_hash_join': false, 'execution.batch_size': 1 }, 'SortMergeJoinExec', 'NestedLoopJoinExec'],
  [{ 'execution.target_partitions': 3, 'optimizer.enable_piecewise_merge_join': true, 'execution.batch_size': 2 }, 'HashJoinExec', 'PiecewiseMergeJoin'],
  [{ 'execution.target_partitions': 3, 'optimizer.prefer_hash_join': false, 'runtime.memory_limit': '1G' }, 'SortMergeJoinExec', 'NestedLoopJoinExec'],
];
test('every operator gives the rows of every type of join', async () => {
  for (const [settings, keyed, other] of WAYS) {
    const t = await tables(settings), note = JSON.stringify(settings);
    for (const [on, want] of Object.entries(JOINS)) for (const [i, type] of TYPES.entries()) {
      const q = joining(type, on), plan = await t.explain(q), equal = /^l\.[ks] (= |IS NOT)/.test(on);
      // Conditions that cannot be true together with others may leave no join at all.
      if (equal) assert.ok(plan.includes(keyed), `${note} ${q}\n${plan}`); else if (/^l\.v \S+ r\.v$/.test(on)) assert.ok(plan.includes(other), `${note} ${q}\n${plan}`);
      assert.equal(await sorted(t, q), want[i], `${note} ${q}`);
    }
    for (const [table, on, want] of SPARSE) for (const [i, type] of TYPES.entries()) assert.equal(await sorted(t, joining(type, on, table)), want[i], `${note} ${table} ${type} ${on}`);
  }
});
test('NOT IN, subqueries, cross joins and several joins at once', async () => {
  for (const [settings] of WAYS) { const t = await tables(settings); for (const [q, want] of QUERIES) assert.equal(await sorted(t, q), want, `${JSON.stringify(settings)} ${q}`); }
});
test('each join and WHERE comparison keeps its own rule for matching nulls', async () => {
  const cases = [
    ['SELECT a.id, b.id, c.id FROM m a JOIN m b ON a.k IS NOT DISTINCT FROM b.k JOIN m c ON b.v = c.v', '1,1,1 1,4,4 3,3,3 4,1,1 4,4,4'],
    ['SELECT a.id, b.id, c.id FROM m a JOIN m b ON a.k = b.k JOIN m c ON b.v IS NOT DISTINCT FROM c.v', '2,2,2 3,3,3'],
    ['SELECT a.id, b.id FROM m a JOIN m b ON a.k IS NOT DISTINCT FROM b.k WHERE a.v = b.v', '1,1 3,3 4,4'],
    ['SELECT a.id, b.id FROM m a JOIN m b ON a.k IS NOT DISTINCT FROM b.k WHERE a.k = b.k', '2,2 3,3'],
    ['SELECT a.id, b.id FROM m a JOIN m b ON a.k IS NOT DISTINCT FROM b.k WHERE a.v = b.v OR a.k = b.k', '1,1 2,2 3,3 4,4'],
    ['SELECT a.id, b.id FROM m a JOIN m b ON a.k IS NOT DISTINCT FROM b.k WHERE a.v IS NOT DISTINCT FROM b.v', '1,1 2,2 3,3 4,4'],
  ] as const;
  for (const [settings] of WAYS) {
    const t = new TestSession(settings);
    await t.rows('CREATE TABLE m(id INT, k INT, v INT) AS VALUES (1,NULL,1), (2,2,NULL), (3,3,3), (4,NULL,4)');
    for (const [q, want] of cases) assert.equal(await sorted(t, q), want, `${JSON.stringify(settings)} ${q}`);
  }
});
/** In one partition the order of the rows is known, too. */
const ORDERED: readonly (readonly [type: string, on: string, rows: string])[] = [
  ['INNER', 'l.k = r.k', '2,1 3,1 2,2 3,2 5,3 1,6 7,6'],
  ['LEFT', 'l.k = r.k', '2,1 3,1 2,2 3,2 5,3 1,6 7,6 4,- 6,-'],
  ['RIGHT', 'l.k = r.k', '2,1 3,1 2,2 3,2 5,3 1,6 7,6 -,4 -,5'],
  ['FULL', 'l.k = r.k', '2,1 3,1 2,2 3,2 5,3 1,6 7,6 -,4 -,5 4,- 6,-'],
  ['LEFT SEMI', 'l.k = r.k', '1 2 3 5 7'],
  ['RIGHT SEMI', 'l.k = r.k', '1 2 3 6'],
  ['LEFT ANTI', 'l.k = r.k', '4 6'],
  ['RIGHT ANTI', 'l.k = r.k', '4 5'],
  ['MARK', 'l.k = r.k', '1,true 2,true 3,true 4,false 5,true 6,false 7,true'],
  ['INNER', 'l.v < r.v', '1,1 1,2 2,2 3,1 3,2 3,4 3,6 4,1 4,2 4,6 5,1 5,2 5,4 5,5 5,6'],
  ['LEFT', 'l.v < r.v', '1,1 1,2 2,2 3,1 3,2 3,4 3,6 4,1 4,2 4,6 5,1 5,2 5,4 5,5 5,6 6,- 7,-'],
  ['RIGHT', 'l.v < r.v', '1,1 1,2 2,2 3,1 3,2 3,4 3,6 4,1 4,2 4,6 5,1 5,2 5,4 5,5 5,6 -,3'],
  ['FULL', 'l.v < r.v', '1,1 1,2 2,2 3,1 3,2 3,4 3,6 4,1 4,2 4,6 5,1 5,2 5,4 5,5 5,6 -,3 6,- 7,-'],
  ['LEFT SEMI', 'l.v < r.v', '1 2 3 4 5'],
  ['RIGHT SEMI', 'l.v < r.v', '1 2 4 5 6'],
  ['LEFT ANTI', 'l.v < r.v', '6 7'],
  ['RIGHT ANTI', 'l.v < r.v', '3'],
  ['MARK', 'l.v < r.v', '1,true 2,true 3,true 4,true 5,true 6,false 7,false'],
];
const PIECEWISE: readonly (readonly [type: string, on: string, rows: string])[] = [
  ['INNER', 'l.v < r.v', '2,2 1,2 4,2 3,2 5,2 1,1 4,1 3,1 5,1 4,6 3,6 5,6 3,4 5,4 5,5'],
  ['LEFT', 'l.v < r.v', '2,2 1,2 4,2 3,2 5,2 1,1 4,1 3,1 5,1 4,6 3,6 5,6 3,4 5,4 5,5 6,- 7,-'],
  ['RIGHT', 'l.v < r.v', '-,3 2,2 1,2 4,2 3,2 5,2 1,1 4,1 3,1 5,1 4,6 3,6 5,6 3,4 5,4 5,5'],
  ['FULL', 'l.v < r.v', '-,3 2,2 1,2 4,2 3,2 5,2 1,1 4,1 3,1 5,1 4,6 3,6 5,6 3,4 5,4 5,5 6,- 7,-'],
  ['LEFT SEMI', 'l.v < r.v', '2 1 4 3 5'],
  ['RIGHT SEMI', 'l.v < r.v', '1 2 4 5 6'],
  ['LEFT ANTI', 'l.v < r.v', '6 7'],
  ['RIGHT ANTI', 'l.v < r.v', '3'],
  ['MARK', 'l.v < r.v', '6,false 2,true 1,true 4,true 3,true 5,true 7,false'],
  ['INNER', 'l.v >= r.v', '5,3 3,3 4,3 1,3 2,3 6,3 3,5 4,5 1,5 2,5 6,5 4,4 1,4 2,4 6,4 1,6 2,6 6,6 2,1 6,1 6,2'],
  ['LEFT', 'l.v >= r.v', '5,3 3,3 4,3 1,3 2,3 6,3 3,5 4,5 1,5 2,5 6,5 4,4 1,4 2,4 6,4 1,6 2,6 6,6 2,1 6,1 6,2 7,-'],
  ['RIGHT', 'l.v >= r.v', '5,3 3,3 4,3 1,3 2,3 6,3 3,5 4,5 1,5 2,5 6,5 4,4 1,4 2,4 6,4 1,6 2,6 6,6 2,1 6,1 6,2'],
  ['FULL', 'l.v >= r.v', '5,3 3,3 4,3 1,3 2,3 6,3 3,5 4,5 1,5 2,5 6,5 4,4 1,4 2,4 6,4 1,6 2,6 6,6 2,1 6,1 6,2 7,-'],
  ['LEFT SEMI', 'l.v >= r.v', '5 3 4 1 2 6'],
  ['RIGHT SEMI', 'l.v >= r.v', '1 2 3 4 5 6'],
  ['LEFT ANTI', 'l.v >= r.v', '7'],
  ['RIGHT ANTI', 'l.v >= r.v', ''],
  ['MARK', 'l.v >= r.v', '7,false 5,true 3,true 4,true 1,true 2,true 6,true'],
];
test('the order of rows in one partition', async () => {
  for (const size of [8192, 3, 1]) for (const [cases, more] of [[ORDERED, {}], [PIECEWISE, { 'optimizer.enable_piecewise_merge_join': true }]] as const) {
    if (size !== 8192 && cases === PIECEWISE) continue; // rows with equal keys may be sorted differently
    const t = await tables({ 'execution.target_partitions': 1, 'execution.batch_size': size, 'optimizer.join_reordering': false, ...more });
    for (const [type, on, want] of cases) if (size === 8192) assert.equal((await rowsOf(t, joining(type, on))).join(' '), want, `${type} ${on}`); else assert.equal(await sorted(t, joining(type, on)), want.split(' ').filter((r) => r !== '').sort().join(' '), `${type} ${on} ${size}`);
  }
});
const AS_OF: readonly (readonly [sql: string, rows: string])[] = [
  ['SELECT l.id, r.id FROM l ASOF JOIN r MATCH_CONDITION (l.v >= r.v)', '1,6 2,1 3,5 4,4 5,3 6,2 7,-'],
  ['SELECT l.id, r.id FROM l ASOF JOIN r MATCH_CONDITION (l.v >= r.v) ON l.k = r.k', '1,6 2,1 3,- 4,- 5,3 6,- 7,-'],
  ['SELECT l.id, r.id FROM l ASOF JOIN r MATCH_CONDITION (l.v < r.v) ON l.k = r.k', '1,- 2,2 3,1 4,- 5,- 6,- 7,-'],
  ['SELECT l.id, r.id FROM l ASOF JOIN r MATCH_CONDITION (l.v <= r.v)', '1,6 2,2 3,4 4,4 5,5 6,- 7,-'],
  ['SELECT l.id, r.id FROM l ASOF JOIN none r MATCH_CONDITION (l.v > r.v)', '1,- 2,- 3,- 4,- 5,- 6,- 7,-'],
  ['SELECT l.id, r.id FROM l ASOF JOIN nulls r MATCH_CONDITION (l.v > r.v)', '1,- 2,- 3,- 4,- 5,- 6,- 7,-'],
];
test('as-of joins take the nearest row', async () => {
  for (const [settings] of WAYS) { const t = await tables(settings); for (const [q, want] of AS_OF) assert.equal(await sorted(t, q), want, q); }
});

const folder = mkdtempSync(join(tmpdir(), 'join-test-'));
after(() => { rmSync(folder, { recursive: true }); });
const S = schemaOf({ k: D.Int64, v: D.Int64 }), key = new Column('k', 0), value = new Column('v', 1);
/** Every operator over two inputs that are sorted by both columns. */
const OPERATORS: Readonly<Record<string, (l: ExecutionPlan, r: ExecutionPlan, type: JoinType) => ExecutionPlan>> = {
  'hash, collecting': (l, r, type) => new HashJoinExec(l, r, [[key, key]], { type, mode: 'CollectLeft' }),
  'hash, partitioned': (l, r, type) => new HashJoinExec(l, r, [[key, key]], { type, mode: 'Partitioned' }),
  merge: (l, r, type) => new SortMergeJoinExec(l, r, [[key, key]], { type }),
  'nested loops': (l, r, type) => new NestedLoopJoinExec(l, r, null, type),
  piecewise: (l, r, type) => new PiecewiseMergeJoinExec(l, r, [value, value], '>=', type, 1),
  symmetric: (l, r, type) => new SymmetricHashJoinExec(l, r, [[key, key]], { type }),
  cross: (l, r) => new CrossJoinExec(l, r),
  buffered: (l, r, type) => new HashJoinExec(l, new BufferExec(r, 1 << 20), [[key, key]], { type, mode: 'CollectLeft' }),
};
/** Batches of 10 rows with increasing keys, and then an error if it `fails`. */
function* counting(batches: number, fails = false): Iterable<RecordBatch> {
  for (let b = 0; b < batches; b++) { const ids = Array.from({ length: 10 }, (_, i) => b * 10 + i); yield batchOf(S, [ids, ids]); }
  if (fails) throw new Error('broken');
}
const LIMITED = { 'execution.batch_size': 10, 'execution.target_partitions': 1, 'runtime.memory_limit': '1G', 'runtime.temp_directory': folder };
const order = keysOf(S, '0');
test('inputs are closed and memory is given back however a join ends', async () => {
  for (const [name, make] of Object.entries(OPERATORS)) for (const type of ['Inner', 'Left'] as const) {
    const start = (l: Iterable<RecordBatch>, r: Iterable<RecordBatch>, signal: AbortSignal | null = null) => {
      const left = feed(S, [() => l], { order }), right = feed(S, [() => r], { order }), c = context(LIMITED, signal);
      return { ...c, rows: make(left.plan, right.plan, type).execute(0, c.ctx), done: () => { c.ctx.end(); assert.deepEqual([left.log.closed, right.log.closed, c.left()], [[true], [true], { memory: 0, files: 0, bytes: 0 }], `${name} ${type}`); } };
    };
    const whole = start(counting(20), counting(30));
    assert.ok((await collect(whole.rows)).reduce((n, b) => n + b.numRows, 0) >= 200, name);
    whole.done();
    const early = start(counting(20), counting(30));
    for await (const b of early.rows) { assert.ok(b.numRows > 0); break; }
    early.done();
    const unread = start(counting(20), counting(30));
    await unread.rows.return();
    unread.done();
    for (const [l, r] of [[counting(3, true), counting(30)], [counting(20), counting(3, true)]] as const) { const failed = start(l, r); await assert.rejects(collect(failed.rows), /broken/, name); failed.done(); }
    const stop = new AbortController(), cancelled = start(counting(20), counting(30), stop.signal);
    await cancelled.rows.next();
    stop.abort(new Error('stopped'));
    await assert.rejects(collect(cancelled.rows), /stopped/, name);
    cancelled.done();
  }
});

const BIG = [
  "CREATE TABLE a AS SELECT value AS id, value / 50 AS k, (value * 37) % 1000 AS v, lpad(value::varchar, 60, 'x') AS s FROM generate_series(1, 700) ORDER BY 2",
  "CREATE TABLE b AS SELECT value AS id, value / 60 AS k, (value * 53) % 1000 AS v, lpad(value::varchar, 60, 'y') AS s FROM generate_series(1, 900) ORDER BY 2",
];
const COLUMNS = (type: string): string => (type === 'MARK' ? '' : type.startsWith('LEFT ') ? 'l.id, l.s' : type.startsWith('RIGHT ') ? 'r.id, r.s' : 'l.id, r.id, l.s, r.s');
const large = (type: string, on: string): string => (type === 'MARK' ? `SELECT l.id, EXISTS (SELECT 1 FROM b r WHERE ${on}) FROM a l` : `SELECT ${COLUMNS(type)} FROM a l ${type} JOIN b r ON ${on}`);
/** A session with these tables whose memory is limited from then on. */
async function limited(settings: Settings, limit: string | null = null): Promise<{ t: TestSession; clean: () => Promise<void> }> {
  const t = new TestSession({ 'execution.batch_size': 50, 'runtime.temp_directory': folder, ...settings });
  for (const q of BIG) await t.rows(q);
  if (limit !== null) await t.rows(`SET datafusion.runtime.memory_limit = '${limit}'`);
  // Partitions that ran at the same time end a moment after a reader that stops early.
  const left = (): unknown[] => [t.state.memory.reserved, t.state.disk.files, t.state.disk.bytes, readdirSync(folder)];
  return { t, clean: async () => { for (let i = 0; i < 200 && left().join() !== '0,0,0,'; i++) await new Promise((done) => setTimeout(done, 5)); assert.deepEqual(left(), [0, 0, 0, []]); } };
}
/** How many files the first operator of this name wrote. */
const files = async (t: TestSession, name: string, sql: string): Promise<number> => Number(new RegExp(`${name}: .*?spill_count=(\\d+)`).exec((await t.rows(`EXPLAIN ANALYZE ${sql}`)).map((r) => String(r[1])).join('\n'))?.[1] ?? -1);
test('nested loop and merge joins give the same rows with little memory', async () => {
  const merge = { 'execution.target_partitions': 2, 'optimizer.prefer_hash_join': false, 'optimizer.enable_round_robin_repartition': false };
  for (const [name, on, settings, limit, spilled] of [
    ['NestedLoopJoinExec', 'l.v < r.v - 900', { 'execution.target_partitions': 1 }, '30K', [2, 2, 2, 2, 0, 0, 0, 0, 0]],
    ['NestedLoopJoinExec', 'l.v < r.v - 900', { 'execution.target_partitions': 1 }, '60K', [0, 0, 0, 0, 0, 0, 0, 0, 0]],
    ['NestedLoopJoinExec', 'l.v < r.v - 900', { 'execution.target_partitions': 3 }, '20K', null],
    ['SortMergeJoinExec', 'l.k = r.k', merge, '300K', null], ['SortMergeJoinExec', 'l.k = r.k AND l.v < r.v - 500', merge, '300K', null],
  ] as const) {
    const plain = await limited(settings), { t, clean } = await limited({ ...settings, 'execution.sort_spill_reservation_bytes': 10000 }, limit);
    for (const [i, type] of TYPES.entries()) {
      const q = large(type, on), note = `${q} ${limit}`;
      assert.equal(await sorted(t, q), await sorted(plain.t, q), note);
      await clean();
      for await (const _ of t.engine.stream(await t.plan(q))) break;
      await clean();
      if (spilled !== null) assert.equal(await files(t, name, q), spilled[i], note);
    }
  }
});
test('a merge join writes the rows with one key to disk', async () => {
  // Inputs that need no sort, so that only the join keeps rows.
  const views = ['CREATE VIEW few AS SELECT value AS k, value * 100 AS x FROM generate_series(1, 3)', "CREATE VIEW many AS SELECT 2 AS k, value AS v, lpad(value::varchar, 200, 'z') AS s FROM generate_series(1, 1000)"];
  const session = async (settings: Settings): Promise<TestSession> => { const t = new TestSession({ 'execution.target_partitions': 2, 'execution.batch_size': 100, 'optimizer.prefer_hash_join': false, 'optimizer.enable_round_robin_repartition': false, 'runtime.temp_directory': folder, ...settings }); for (const q of views) await t.rows(q); return t; };
  const plain = await session({}), tight = await session({ 'runtime.memory_limit': '10K' });
  const roomy = await session({ 'runtime.memory_limit': '1M' });
  for (const on of ['l.k = r.k', 'l.k = r.k AND l.x < r.v']) for (const type of ['INNER', 'LEFT', 'RIGHT', 'FULL', 'LEFT SEMI', 'LEFT ANTI', 'RIGHT SEMI', 'RIGHT ANTI']) {
    const c = type.startsWith('LEFT ') ? 'l.k' : type.startsWith('RIGHT ') ? 'r.v' : 'l.k, r.v, length(r.s)', q = `SELECT ${c} FROM few l ${type} JOIN many r ON ${on}`;
    assert.equal(await sorted(tight, q), await sorted(plain, q), q);
    const count = await files(tight, 'SortMergeJoinExec', q);
    if (type.startsWith('RIGHT ') && on.includes('<')) {
      // Both partitions share 10K. A queued exchange batch can leave the one
      // matching key on disk until the other partition takes that batch.
      assert.ok(count === 0 || count === 1, `${q}: unexpected spill count ${count}`);
      assert.equal(await files(roomy, 'SortMergeJoinExec', q), 0, q);
      assert.deepEqual([roomy.state.memory.reserved, roomy.state.disk.files], [0, 0], q);
    } else {
      assert.equal(count, /^(INNER|LEFT|FULL)$/.test(type) ? 10 : type.startsWith('LEFT ') && on.includes('<') ? 1 : 0, q);
    }
    assert.deepEqual([tight.state.memory.reserved, tight.state.disk.files, readdirSync(folder)], [0, 0, []], q);
  }
});
test('joins that keep one input in memory need room for it', async () => {
  for (const [sql, consumer, settings] of [
    ['SELECT count(*) FROM a l JOIN b r ON l.id = r.id', 'HashJoinInput', {}], ['SELECT count(*) FROM a l JOIN b r ON l.s = r.s', 'HashJoinInput', { ...PARTITIONED, 'execution.target_partitions': 1 }],
    ['SELECT l.s, r.id FROM a l CROSS JOIN b r', 'CrossJoinExec', {}], ['SELECT l.id, l.s, r.id FROM a l JOIN b r ON l.v < r.v', 'PiecewiseMergeJoinInput', { 'optimizer.enable_piecewise_merge_join': true, 'execution.sort_spill_reservation_bytes': 0 }],
    [large('LEFT', 'l.v < r.v - 900'), 'NestedLoopJoinLoad', { 'execution.enable_nlj_coordinated_fallback': false, 'execution.target_partitions': 3 }],
  ] as const) {
    const { t, clean } = await limited({ 'execution.target_partitions': 1, ...settings }, '8K');
    await assert.rejects(t.rows(sql), (e: Error) => { assert.ok(e.message.startsWith(`Resources exhausted: Additional allocation failed for ${consumer}`), `${sql}\n${e.message}`); return true; }, sql);
    await clean();
  }
});
test('recursive queries and symmetric joins count what they keep', async () => {
  const many = 'WITH RECURSIVE t AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM t WHERE n < 2000)', distinct = 'WITH RECURSIVE t AS (SELECT 1 AS n UNION SELECT (n * 7) % 3001 FROM t)';
  const wide = 'WITH RECURSIVE t AS (SELECT value AS n FROM generate_series(1, 5000) UNION ALL SELECT n + 1 FROM t WHERE n > 4990 AND n < 5005)', total = ' SELECT count(*), sum(n) FROM t';
  for (const [limit, sql, want] of [
    ['20K', many, '2000,2001000'], ['20K', distinct, /^Resources exhausted: Additional allocation failed for RecursiveQueryHashTable with/], ['20K', wide, /^Resources exhausted: Additional allocation failed for RecursiveQuery with/],
    ['1M', many, '2000,2001000'], ['1M', distinct, '1000,1500500'], ['1M', wide, '5095,12977530'],
  ] as const) {
    const t = new TestSession({ 'execution.target_partitions': 1, 'runtime.memory_limit': limit }), rows = t.rows(sql + total);
    if (typeof want === 'string') assert.equal((await rows).map((r) => r.map(String).join()).join(' '), want); else await assert.rejects(rows, (e: Error) => want.test(e.message), sql);
    assert.equal(t.state.memory.reserved, 0);
  }
  for (const [limit, enough] of [['4K', false], ['1M', true]] as const) {
    const left = feed(S, [() => counting(20)], { order }), right = feed(S, [() => counting(20)], { order }), { ctx, left: remains } = context({ ...LIMITED, 'runtime.memory_limit': limit });
    const rows = collect(OPERATORS['symmetric']!(left.plan, right.plan, 'Inner').execute(0, ctx));
    if (enough) assert.equal((await rows).reduce((n, b) => n + b.numRows, 0), 200); else await assert.rejects(rows, /Resources exhausted: Additional allocation failed for SymmetricHashJoinStream\[0\]/);
    ctx.end();
    assert.deepEqual([left.log.closed, right.log.closed, remains().memory], [[true], [true], 0]);
  }
});

test('sort merge outer filters evaluate unmatched rows until the buffered input ends', async () => {
  const t = new TestSession({ 'execution.target_partitions': 4, 'execution.batch_size': 7, 'optimizer.prefer_hash_join': false, 'optimizer.filter_null_join_keys': true });
  const sql = (key: number) => `SELECT x FROM (VALUES (${key},'bad'),(2,'2')) AS a(x,s)
    LEFT JOIN (VALUES (2)) AS b(y) ON a.x=b.y AND CAST(a.s AS INT) > b.y`;
  await assert.rejects(t.rows(sql(1)), /cast/i);
  assert.deepEqual(await t.rows(sql(3)), [[2], [3]]);
});
