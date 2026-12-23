/* Tables split by ranges of their keys, which SQL cannot declare (sqllogictest/src/test_context/range_partitioning.rs). */
import { mkdirSync, rmSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D, Field, Schema } from '../../src/arrow/datatype.ts';
import { type Raw, Scalar, Vector } from '../../src/arrow/vector.ts';
import { ListingTable } from '../../src/catalog/listing.ts';
import type { TableProvider } from '../../src/catalog/provider.ts';
import { StreamingTable } from '../../src/catalog/streaming.ts';
import { TableUrl } from '../../src/catalog/url.ts';
import { formatFor } from '../../src/datasource/format.ts';
import { writeParquet } from '../../src/datasource/parquet/index.ts';
import { FileSink } from '../../src/datasource/source.ts';
import { ColumnExpr, SortKey } from '../../src/logical/expr.ts';
import { Column, PhysicalSortKey } from '../../src/physical/expr.ts';
import { RangePartitioning } from '../../src/physical/partitioning.ts';
import type { SessionState } from '../../src/session/state.ts';

type Add = (name: string, t: TableProvider) => void;
type Rows = readonly (readonly Raw[])[];
const batch = (s: Schema, rows: Rows): RecordBatch => new RecordBatch(s, s.fields.map((f, i) => Vector.from(f.type, rows.map((r) => r[i]!))), rows.length);
/** Ranges over the named columns, in ascending order with nulls first. */
function ranges(s: Schema, keys: readonly string[], splits: Rows, count?: number): RangePartitioning {
  const at = keys.map((k) => s.fields.findIndex((f) => f.name === k));
  return RangePartitioning.of(at.map((i, k) => new PhysicalSortKey(new Column(keys[k]!, i), false, true)), splits.map((p) => p.map((v, k) => new Scalar(s.fields[at[k]!]!.type, v))), count);
}
/** Writes one Parquet file per partition and makes a table of them. */
async function files(state: SessionState, add: Add, name: string, schema: Schema, parts: readonly Rows[], partitioning: RangePartitioning, order: readonly string[] | null = null): Promise<void> {
  const dir = resolve('test_files/scratch_range_partitioning', name);
  rmSync(dir, { recursive: true, force: true });
  mkdirSync(dir, { recursive: true });
  for (const [i, rows] of parts.entries()) {
    const to = await FileSink.create(join(dir, `part-${i}.parquet`), 'w');
    await writeParquet(to, schema, [batch(schema, rows)]);
    await to.close();
  }
  const sortOrder = order === null ? [] : [order.map((k) => new SortKey(new ColumnExpr(null, k), true, true))];
  add(name, new ListingTable({ urls: [TableUrl.parse(`${dir}/`)], schema, format: formatFor('parquet', {}, state)!, partitioning, sortOrder }));
}

const four: readonly Rows[] = [[[1, 1, 10], [5, 2, 50]], [[10, 1, 100], [15, 2, 150]], [[20, 1, 200], [25, 2, 250]], [[30, 1, 300], [35, 2, 350]]];
const shifted: readonly Rows[] = [[[1, 1, 10], [5, 2, 50], [10, 1, 100]], [[15, 2, 150]], four[2]!, four[3]!];
export async function rangeTables(state: SessionState, add: Add): Promise<void> {
  const s = new Schema(['range_key', 'non_range_key', 'value'].map((n) => new Field(n, D.Int32, false))), by = (...splits: number[]): RangePartitioning => ranges(s, ['range_key'], splits.map((x) => [x]));
  const stream = (name: string, parts: readonly Rows[], splits: readonly number[], infinite: boolean): void => {
    const open = (rows: Rows) => ({ schema: s, open: async function* (): AsyncGenerator<RecordBatch, void, undefined> { yield batch(s, rows); } });
    add(name, new StreamingTable(s, parts.map(open), { infinite, partitioning: RangePartitioning.of([new PhysicalSortKey(new Column('range_key', 0), false, true)], splits.map((x) => [new Scalar(D.Int32, x)]), parts.length) }));
  };
  await files(state, add, 'range_partitioned', s, four, by(10, 20, 30));
  stream('unbounded_range_like', four, [10, 20, 30], true);
  stream('unbounded_range_like_shifted', shifted, [15, 20, 30], true);
  await files(state, add, 'range_partitioned_shifted', s, shifted, by(15, 20, 30));
  await files(state, add, 'range_partitioned_narrow', s, [four[0]!, four[1]!, [...four[2]!, ...four[3]!]], by(10, 20));
  await files(state, add, 'range_partitioned_sparse', s, [[[5, 2, 50], [8, 3, 80]], [[10, 1, 100]], [[20, 1, 200]], [[30, 1, 300], [40, 4, 400]]], by(10, 20, 30));
  await files(state, add, 'range_partitioned_composite', s,
    [[[1, 1, 10], [10, 0, 90]], [[10, 1, 100], [10, 1, 101], [20, 0, 190]], [[20, 1, 200], [30, 0, 290]], [[30, 1, 300], [35, 2, 350]]], ranges(s, ['range_key', 'non_range_key'], [[10, 1], [20, 1], [30, 1]]));
  stream('sampled_range_partitioned', [[[1, 1, 10], [10, 1, 100]], [[20, 1, 200], [30, 1, 300]], [[40, 1, 400], [50, 1, 500]]], [10, 20, 30, 40, 50], false);
}

/** Nanoseconds of a time after 2024-01-01 00:00 UTC. */
const at = (minutes: number, seconds: number): bigint => 1_704_067_200_000_000_000n + BigInt(minutes * 60 + seconds) * 1_000_000_000n;
export async function timeBinTables(state: SessionState, add: Add): Promise<void> {
  const time = D.Timestamp('Nanosecond'), s = new Schema([...['key', 'col1', 'col2', 'col3', 'col4'].map((n) => new Field(n, D.Utf8, false)), new Field('timestamp', time, false), new Field('value', D.Int64, false)]);
  const row = (key: string, col4: string, t: bigint, value: number): readonly Raw[] => [key, 'x', 'y', 'z', col4, t, value];
  await files(state, add, 'range_sorted_time_bin', s, [
    [row('k1', 'a', at(0, 10), 1), row('k1', 'a', at(0, 40), 2), row('k1', 'b', at(1, 10), 99), row('k2', 'a', at(30, 0), 3), row('k2', 'a', at(30, 30), 4)],
    [row('k1', 'a', at(60, 10), 10), row('k1', 'a', at(60, 40), 20), row('k2', 'a', at(90, 0), 30), row('k2', 'a', at(105, 0), 5)],
  ], ranges(s, ['timestamp'], [[at(60, 0)]]), ['key', 'timestamp']);
  const day = new Schema([new Field('timestamp', time, false), new Field('value', D.Int64, false)]);
  await files(state, add, 'range_sorted_day_bin', day, [[[at(23 * 60, 0), 1], [at(23 * 60 + 30, 0), 2]], [[at(24 * 60, 0), 10], [at(24 * 60 + 30, 0), 20]]], ranges(day, ['timestamp'], [[at(24 * 60, 0)]]), ['timestamp']);
}
