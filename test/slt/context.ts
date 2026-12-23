/* Sessions as DataFusion's own test runner sets them up (sqllogictest/src/test_context.rs), with the tables and functions that some files expect. */
import { copyFileSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { DataType as D, Field, type Metadata, Schema, type StructType } from '../../src/arrow/datatype.ts';
import { type Raw, Scalar, Vector, toVector } from '../../src/arrow/vector.ts';
import { MemoryCatalog, MemorySchema } from '../../src/catalog/catalog.ts';
import { MemTable } from '../../src/catalog/memory.ts';
import type { TableProvider } from '../../src/catalog/provider.ts';
import { ParquetWriter } from '../../src/datasource/parquet/index.ts';
import { FileSink } from '../../src/datasource/source.ts';
import { HashJoinExec } from '../../src/exec/join-hash.ts';
import { sig, signature } from '../../src/functions/signature.ts';
import type { ScalarFunction } from '../../src/functions/types.ts';
import { canonicalExtensionTypes } from '../../src/logical/extension-types.ts';
import { roughly } from '../../src/physical/statistics.ts';
import { Config } from '../../src/session/config.ts';
import { Engine } from '../../src/session/engine.ts';
import { SessionState } from '../../src/session/state.ts';
import { notImpl } from '../../src/util/errors.ts';
import { rangeTables, timeBinTables } from './context-ranges.ts';
import { sortTables } from './context-sort.ts';

export interface TestContext { readonly engine: Engine; close(): void }

const column = (name: string, type: D, values: readonly Raw[], nullable = true, metadata?: Metadata): [Field, Vector] => [new Field(name, type, nullable, metadata), Vector.from(type, values)];
function table(columns: readonly [Field, Vector][], metadata?: Metadata): MemTable {
  const schema = new Schema(columns.map(([f]) => f), metadata);
  return new MemTable(schema, [[new RecordBatch(schema, columns.map(([, v]) => v), columns[0]![1].length)]]);
}
const meta = (text: string): Metadata => ({ metadata_key: text });

function manyTypes(state: SessionState): void {
  const schema = new MemorySchema(), catalog = new MemoryCatalog();
  catalog.registerSchema('my_schema', schema);
  state.catalogs.set('my_catalog', catalog);
  const foo = Buffer.from('foo');
  schema.register('table_with_many_types', table([
    column('int32_col', D.Int32, [1], false), column('float64_col', D.Float64, [1]), column('utf8_col', D.Utf8, ['foo']), column('large_utf8_col', D.LargeUtf8, ['bar'], false),
    column('binary_col', D.Binary, [foo], false), column('large_binary_col', D.LargeBinary, [foo], false), column('timestamp_nanos', D.Timestamp('Nanosecond'), [123], false),
  ]));
}
function metadataTables(add: (name: string, t: TableProvider) => void): void {
  const at = 1599572549190855123n;
  add('table_with_metadata', table([
    column('id', D.Int32, [1, null, 3], true, meta('the id field')), column('name', D.Utf8, [null, 'bar', 'baz'], true, meta('the name field')), column('l_name', D.Utf8, [null, 'l_bar', 'l_baz'], true, meta('the l_name field')),
    column('ts', D.Timestamp('Nanosecond'), [at, at, at], false, meta('ts non-nullable field')), column('nonnull_name', D.Utf8, ['no_foo', 'no_bar', 'no_baz'], false, meta('the nonnull_name field')),
  ], meta('the entire schema')));
  add('larger_table', table([column('a', D.Int32, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10], false)], meta('left')));
  add('smaller_table', table([column('b', D.Int32, [1], false)], meta('right')));
}
function unionTable(): MemTable {
  const type = D.Union([[3, new Field('int', D.Int32, false)], [1, new Field('string', D.Utf8, false)]], 'Sparse');
  return table([[new Field('union_column', type, false), Vector.union(type, Int8Array.of(3, 1, 3, 3, 1, 3), null, [Vector.from(D.Int32, [1, 2, 3, 1, 5, 3]), Vector.from(D.Utf8, ['foo', 'bar', 'baz', 'qux', 'bar', 'quux'])])]]);
}
function approxDistinctUnionTable(): MemTable {
  const type = D.Union([[0, new Field('i', D.Int32)], [1, new Field('s', D.Utf8)]], 'Dense');
  const u = Vector.union(type, Int8Array.of(0, 0, 1, 1, 0, 0, 1, 0), Int32Array.of(0, 1, 0, 1, 2, 3, 2, 4), [Vector.from(D.Int32, [1, 1, null, null, 5]), Vector.from(D.Utf8, ['x', 'y', null])]);
  return table([column('g', D.Int32, [1, 1, 1, 2, 2, 3, 3, 4], false), [new Field('u', type, false), u]]);
}
function dictionaryStructTables(add: (name: string, t: TableProvider) => void): void {
  const type = D.Struct([new Field('name', D.Utf8, false), new Field('id', D.Int32, false)]), dict = D.Dictionary(D.UInt32, type);
  const people = (names: string[], ids: number[]): Vector => Vector.struct(type, [Vector.from(D.Utf8, names), Vector.from(D.Int32, ids)], names.length);
  add('dict_struct_table', table([
    [new Field('dict_struct', dict, false), Vector.encoded(dict, Int32Array.of(0, 1, 2, 0, 1), people(['Alice', 'Bob', 'Carol'], [1, 2, 3]))],
    [new Field('plain_struct', type, false), people(['Alice', 'Bob', 'Carol', 'Alice', 'Bob'], [1, 2, 3, 1, 2])],
  ]));
  const loose: StructType = D.Struct([new Field('name', D.Utf8, false), new Field('id', D.Int32)]), some = D.Dictionary(D.UInt32, loose);
  const values = Vector.struct(loose, [Vector.from(D.Utf8, ['X', 'Y', 'hidden']), Vector.from(D.Int32, [10, null, 30])], 3, Uint8Array.of(1, 1, 0));
  add('dict_struct_nullable', table([[new Field('ds', some), Vector.encoded(some, Int32Array.of(0, 0, 1, 2, 2), values, Uint8Array.of(1, 0, 1, 1, 1))]]));
}
/** `counted_*` return their argument and count its rows; `evaluations` gives the count and starts again. */
function countingFunctions(): ScalarFunction[] {
  let seen = 0;
  const counted = (name: string, volatility: 'volatile' | 'immutable'): ScalarFunction => ({ name, signature: signature(sig.any(1), volatility), returnType: ({ types }) => types[0]!, invoke: (args, { n }) => { seen += n; return args[0]!; } });
  return [counted('counted_volatile', 'volatile'), counted('counted_immutable', 'immutable'), { name: 'evaluations', signature: signature(sig.nullary, 'volatile'), returnType: () => D.Int64, invoke: () => { const n = seen; seen = 0; return Scalar.int64(n); } }];
}
const example: ScalarFunction = {
  name: 'example', signature: signature(sig.exact(D.Float64, D.Float64)), returnType: () => D.Float64,
  invoke(args, { n }) { const [a, b] = args.map((x) => toVector(x, n)) as [Vector, Vector]; return Vector.from(D.Float64, Array.from({ length: n }, (_, i) => (a.isNull(i) || b.isNull(i) ? null : (a.get(i) as number) + (b.get(i) as number)))); },
};

/** A file whose second row group has no smallest and largest value. */
async function missingBounds(engine: Engine, dir: string): Promise<void> {
  const path = join(dir, 'missing_bounds.parquet'), s = new Schema([new Field('a', D.Utf8, false)]), to = await FileSink.create(path, 'w'), long = 'z'.repeat(8192);
  const w = new ParquetWriter(to, s, { statisticsEnabled: 'chunk' });
  await w.write(new RecordBatch(s, [Vector.from(D.Utf8, ['a', 'b'])], 2));
  await w.flush();
  // Our writer shortens long values instead of leaving them out, so statistics go off for the second group.
  Object.assign(w, { o: { ...w['o'], statisticsEnabled: 'none' } });
  await w.write(new RecordBatch(s, [Vector.from(D.Utf8, [long, long])], 2));
  await w.close();
  await to.close();
  await engine.sql(`CREATE EXTERNAL TABLE missing_bounds STORED AS PARQUET LOCATION '${path}'`);
}

export async function testContext(file: string): Promise<TestContext> {
  const config = new Config();
  config.set('datafusion.execution.target_partitions', '4');
  config.set('datafusion.execution.parquet.created_by', 'datafusion');
  const spark = file.startsWith('spark/');
  if (spark) config.set('datafusion.sql_parser.dialect', 'Spark');
  const state = new SessionState(config);
  // Runs every query that can on worker threads, however small it is.
  const threads = Number(process.env['DATAFUSION_TEST_THREADS'] ?? 1);
  if (threads > 1) state.parallel = { ...state.parallel, threads, smallest: 0, memory: Number(process.env['DATAFUSION_TEST_THREAD_MEMORY'] ?? state.parallel.memory) };
  const engine = new Engine(state), main = state.catalogs.get('datafusion')!, folders: string[] = [];
  const add = (name: string, t: TableProvider): void => { main.schema('public')!.register!(name, t); };
  const folder = (): string => { const d = mkdtempSync(join(tmpdir(), 'datafusion-slt-')); folders.push(d); return d; };
  if (spark) state.useSparkFunctions();
  for (const f of countingFunctions()) state.functions.scalar.add(f);
  switch (file) {
    case 'statistics_registry.slt':
      // Estimates every combination of rows for a join.
      state.statistics.push((plan, partition, of) => {
        if (!(plan instanceof HashJoinExec)) return null;
        const l = of(plan.left, partition).rows, r = of(plan.right, partition).rows;
        return l === null || r === null ? null : { ...plan.statistics(partition, of), rows: roughly(l.value * r.value) };
      });
      break;
    case 'cte.slt': {
      const orders = table([column('order_id', D.Int32, [1, 2], false)]);
      // Any other lookup means that the name of a CTE was taken for a table.
      main.registerSchema!('strict_schema', { tableNames: () => ['orders'], table: (name) => { if (name !== 'orders') throw new Error(`unexpected table lookup: ${name}`); return orders; } });
      break;
    }
    case 'information_schema_table_types.slt': add('temp', { schema: new Schema([]), type: 'temporary', scan: () => { throw new Error('not meant to be read'); } }); break;
    case 'dynamic_file.slt': state.urlTables = true; break;
    case 'information_schema_columns.slt': manyTypes(state); break;
    case 'map.slt': {
      const type = D.Map(D.Int64, D.Int64);
      add('table_with_map', new MemTable(new Schema([new Field('int_field', D.Int64), new Field('map_field', type)]), [[]]));
      break;
    }
    case 'joins.slt': {
      const d = folder();
      writeFileSync(join(d, 'partition-0.csv'), Array.from({ length: 11 }, (_, i) => `0,${i},${i % 2 === 0}\n`).join(''));
      state.functions.scalar.add(example);
      await engine.sql(`CREATE EXTERNAL TABLE test_partition_table (c1 INT UNSIGNED NOT NULL, c2 BIGINT UNSIGNED NOT NULL, c3 BOOLEAN NOT NULL) STORED AS CSV LOCATION '${d}/' OPTIONS ('format.has_header' 'true')`);
      manyTypes(state);
      break;
    }
    case 'sort_pushdown.slt': sortTables(state, add); break;
    case 'range_partitioning.slt': await rangeTables(state, add); break;
    case 'range_sorted_time_bin_agg.slt': await timeBinTables(state, add); break;
    case 'sql_extension_types.slt': for (const t of canonicalExtensionTypes) state.extensionTypes.set(t.name, t); break;
    case 'avro.slt': {
      const d = folder();
      for (const i of [1, 2]) copyFileSync('../../testing/data/avro/alltypes_plain.avro', join(d, `alltypes_plain${i}.avro`));
      await engine.sql(`CREATE EXTERNAL TABLE alltypes_plain_multi_files STORED AS AVRO LOCATION '${d}/'`);
      break;
    }
    case 'parquet_missing_bounds.slt': await missingBounds(engine, folder()); break;
    case 'metadata.slt': case 'arrow_field.slt': metadataTables(add); break;
    case 'union_function.slt': add('union_table', unionTable()); break;
    case 'aggregate.slt': add('approx_distinct_union_test', approxDistinctUnionTable()); break;
    case 'dictionary_struct.slt': dictionaryStructTables(add); break;
    case 'async_udf.slt': {
      const abs = state.functions.scalar.get('abs')!;
      state.functions.scalar.add({ ...abs, name: 'async_abs', aliases: [], invoke: () => { throw notImpl('async_abs can only be called from async contexts'); }, invokeAsync: async (args, ctx) => abs.invoke(args, ctx) });
      break;
    }
  }
  return { engine, close: () => { for (const d of folders) rmSync(d, { recursive: true, force: true }); } };
}
