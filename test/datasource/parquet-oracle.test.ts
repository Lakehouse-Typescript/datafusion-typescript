/* Exchanges files with pyarrow and the real DataFusion. Runs when DATAFUSION_PYTHON points at an interpreter that has both. */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { RecordBatch } from '../../src/arrow/batch.ts';
import { Schema, typeToString } from '../../src/arrow/datatype.ts';
import { parseWriteOptions } from '../../src/datasource/parquet/index.ts';
import { python } from '../support/oracle.ts';
import { canonBatches, fieldStrings, openBytes, random, randomBatches, readAll, writeBytes } from './parquet-util.ts';

/**
 * Reads each file with both, returns the rows as `canon` writes them, and writes the table again with both.
 * `types` has what DataFusion sees in them, or why
 * pyarrow could not write one.
 */
const PY = `
import sys, json, struct, datafusion, pyarrow as pa, pyarrow.types as T, pyarrow.parquet as pq
def fl(v): return 'nan' if v != v else struct.pack('>d', v).hex()
def canon(a):
    t = a.type; n = len(a); ok = a.is_valid().to_pylist()
    pick = lambda f: [f(i) if ok[i] else 'null' for i in range(n)]
    if T.is_null(t): return ['null'] * n
    if T.is_boolean(t): v = a.to_pylist(); return pick(lambda i: str(v[i]).lower())
    if T.is_floating(t): v = a.to_pylist(); return pick(lambda i: fl(float(v[i])))
    if T.is_decimal(t):
        w = t.bit_width // 8; o = a.offset; b = memoryview(a.buffers()[1]) if n else b''
        return pick(lambda i: str(int.from_bytes(b[(o + i) * w:(o + i + 1) * w], 'little', signed=True)))
    if T.is_string(t) or T.is_large_string(t) or T.is_string_view(t): v = a.to_pylist(); return pick(lambda i: json.dumps(v[i], ensure_ascii=False))
    if T.is_binary(t) or T.is_large_binary(t) or T.is_binary_view(t) or T.is_fixed_size_binary(t): v = a.to_pylist(); return pick(lambda i: 'x' + v[i].hex())
    if T.is_map(t):
        k = canon(a.keys); v = canon(a.items); o = a.offsets.to_pylist()
        return pick(lambda i: '[' + ','.join('{' + k[j] + ',' + v[j] + '}' for j in range(o[i], o[i + 1])) + ']')
    if T.is_struct(t): c = [canon(a.field(i)) for i in range(t.num_fields)]; return pick(lambda i: '{' + ','.join(x[i] for x in c) + '}')
    if T.is_fixed_size_list(t): v = canon(a.values); s = t.list_size; o = a.offset; return pick(lambda i: '[' + ','.join(v[(o + i) * s:(o + i + 1) * s]) + ']')
    if T.is_list(t) or T.is_large_list(t): v = canon(a.values); o = a.offsets.to_pylist(); return pick(lambda i: '[' + ','.join(v[o[i]:o[i + 1]]) + ']')
    if T.is_integer(t): v = a.to_pylist(); return pick(lambda i: str(v[i]))
    return canon(a.view(pa.int32() if T.is_date32(t) or T.is_time32(t) else pa.int64()))
cfg = datafusion.SessionConfig().with_target_partitions(1).set('datafusion.execution.parquet.schema_force_view_types', 'false').set('datafusion.execution.parquet.skip_metadata', 'false').set('datafusion.execution.collect_statistics', 'false')
def typeof(ctx, f):
    ctx.register_parquet('t', f)
    names = [x.name for x in ctx.table('t').schema()]
    b = ctx.sql('SELECT ' + ', '.join(f'arrow_typeof({n})' for n in names) + ' FROM t LIMIT 1').collect()
    return [c[0].as_py() for c in b[0].columns]
out = []
for f in json.load(sys.stdin):
    r = {'types': {}}
    def go(name, read, write):
        try:
            bs = read(); r[name] = [sum((canon(b.column(i)) for b in bs), []) for i in range(len(bs[0].schema))]
        except BaseException as e: r[name] = str(e)[:500]; return
        try: write(); r['types'][name] = typeof(datafusion.SessionContext(cfg), f + '.' + name + '.parquet')
        except pa.ArrowNotImplementedError as e: r['types'][name] = str(e)
    t = None
    def pa_read():
        global t
        t = pq.read_table(f); return t.combine_chunks().to_batches()
    df = datafusion.SessionContext(cfg).read_parquet(f)
    go('pyarrow', pa_read, lambda: pq.write_table(t, f + '.pyarrow.parquet', compression='zstd', data_page_version='2.0', row_group_size=100, data_page_size=200, write_batch_size=16))
    go('datafusion', df.collect, lambda: df.write_parquet(f + '.datafusion.parquet', compression='snappy'))
    out.append(r)
json.dump(out, sys.stdout)
`;
const VARIANTS = ['', 'writer_version=2.0;compression=snappy;data_page_row_count_limit=40;write_batch_size=9;max_row_group_size=110', 'compression=lz4_raw;dictionary_enabled=false;bloom_filter_on_write=true;bloom_filter_ndv=100', 'compression=gzip(6);data_pagesize_limit=250;write_batch_size=20'];

test('files are the same for pyarrow and DataFusion', { skip: python === '' }, async () => {
  const dir = await mkdtemp(join(tmpdir(), 'parquet-'));
  try {
    const cases: { path: string; schema: Schema; rows: string[][] }[] = [];
    for (let seed = 0; cases.length < 60; seed++) {
      const r = random(5000 + seed), made = randomBatches(r, [1 + r(200), r(100)], 5, r(4));
      // pyarrow has no such intervals, reads Date64 as Int64 and cannot read fixed-size lists inside null values. DataFusion cannot read every dictionary.
      const keep = made.schema.fields.flatMap((f, i) => (/Interval|Date64|FixedSizeList|Dictionary/.test(typeToString(f.type)) ? [] : [i]));
      if (keep.length === 0) continue;
      const schema = new Schema(keep.map((i) => made.schema.fields[i]!)), batches = made.batches.map((b) => new RecordBatch(schema, keep.map((i) => b.columns[i]!), b.numRows));
      const path = join(dir, `${seed}.parquet`), options = parseWriteOptions(VARIANTS[seed % VARIANTS.length]!.split(';').filter(Boolean).map((x) => x.split('=') as [string, string]));
      await writeFile(path, await writeBytes(schema, batches, options));
      cases.push({ path, schema, rows: canonBatches(batches, keep.length) });
    }
    const p = spawnSync(python, ['-I', '-c', PY], { input: JSON.stringify(cases.map((c) => c.path)), encoding: 'utf8', maxBuffer: 1 << 30 });
    assert.equal(p.status, 0, p.stderr);
    const results = JSON.parse(p.stdout) as { pyarrow: string[][] | string; datafusion: string[][] | string; types: Record<string, string[] | string> }[];
    let unwritten = 0;
    for (const [i, { path, schema, rows }] of cases.entries()) for (const engine of ['pyarrow', 'datafusion'] as const) {
      const label = `${engine} ${path}: ${fieldStrings(schema).join('; ')}`;
      assert.deepEqual(results[i]![engine], rows, `read by ${label}`);
      const types = results[i]!.types[engine]!;
      // It has no support for pieces of view types.
      if (types === 'Slicing not implemented for StringView' || types === 'Slicing not implemented for BinaryView') { assert.equal(engine, 'pyarrow'); unwritten++; continue; }
      const f = await openBytes(await readFile(`${path}.${engine}.parquet`));
      // pyarrow does not keep every type, but the types of its file must be the ones DataFusion sees.
      assert.deepEqual(f.schema.fields.map((x) => typeToString(x.type)), types, `types written by ${label}`);
      if (engine === 'datafusion') assert.deepEqual(fieldStrings(f.schema), fieldStrings(schema), `written by ${label}`);
      assert.deepEqual(canonBatches(await readAll(f), schema.fields.length), rows, `written by ${label}`);
    }
    assert.ok(unwritten < cases.length / 2, `${unwritten} files not written by pyarrow`);
  } finally { await rm(dir, { recursive: true }); }
});
