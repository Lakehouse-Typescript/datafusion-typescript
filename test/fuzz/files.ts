/* Writes the random tables to files in many ways, and makes queries that push work into the scans. */
import { existsSync, readdirSync, rmSync } from 'node:fs';
import { DataType, typeToString, valueType } from '../../src/arrow/datatype.ts';
import { formatValue } from '../../src/arrow/display.ts';
import type { Answer, Oracle, Settings } from './oracle.ts';
import { Rng } from './rng.ts';
import type { Ours } from './run.ts';
import type { Column, Table } from './tables.ts';

/** A table in files: its name, how it is made, and what is in it. The rows are also in a table in memory called `mem_NAME`. */
export interface FileTable { readonly table: Table; readonly create: string; readonly how: string }
export const inMemory = (tables: readonly Table[]): Table[] => tables.map((t) => ({ ...t, name: `mem_${t.name}` }));

const CODECS = ['uncompressed', 'snappy', 'gzip(6)', 'brotli(4)', 'lz4_raw', 'zstd(3)', 'lz4'], TEXT_CODECS = ['uncompressed', 'gzip', 'bzip2', 'xz', 'zstd'];
const kindsOf = (t: DataType): string => typeToString(t);
/** Columns whose values a format can hold. */
const FITS: Readonly<Record<string, (c: Column) => boolean>> = {
  parquet: (c) => !/Interval|Duration|RunEnd|Null/.test(kindsOf(c.type)),
  arrow: (c) => !/RunEnd/.test(kindsOf(c.type)),
  csv: (c) => !/List|Struct|Map|Binary|Interval|Duration|RunEnd|Null|Dictionary|Float16|Timestamp\(\w+, /.test(kindsOf(c.type)),
  json: (c) => !/Binary|Interval|Duration|RunEnd|Null|Dictionary|Map|Decimal|Float16|FixedSizeList|Timestamp\(\w+, /.test(kindsOf(c.type)) && c.kind !== 'xfloat' && c.name !== 'xf',
};
const SQL_NAMES: Readonly<Record<string, string>> = { Int8: 'TINYINT', Int16: 'SMALLINT', Int32: 'INT', Int64: 'BIGINT', UInt8: 'TINYINT UNSIGNED', UInt16: 'SMALLINT UNSIGNED', UInt32: 'INT UNSIGNED', UInt64: 'BIGINT UNSIGNED', Float32: 'REAL', Float64: 'DOUBLE', Boolean: 'BOOLEAN', Utf8: 'VARCHAR', Utf8View: 'VARCHAR', LargeUtf8: 'VARCHAR', Date32: 'DATE' };
/** The SQL type for a column in `CREATE EXTERNAL TABLE`, or null if there is none that is the same. */
function sqlType(t: DataType): string | null {
  if (t.kind === 'Timestamp' && t.tz === null) return `TIMESTAMP(${{ Second: 0, Millisecond: 3, Microsecond: 6, Nanosecond: 9 }[t.unit]})`;
  if (t.kind === 'Decimal128' || t.kind === 'Decimal256') return `DECIMAL(${t.precision}, ${t.scale})`;
  if (t.kind === 'Time64' && t.unit === 'Nanosecond') return 'TIME';
  return SQL_NAMES[t.kind] ?? null;
}
const optionList = (o: Readonly<Record<string, unknown>>): string => (Object.keys(o).length === 0 ? '' : ` OPTIONS (${Object.entries(o).map(([k, v]) => `'${k}' '${String(v).replaceAll("'", "''")}'`).join(', ')})`);

/** A condition for columns of partitions, which must not be null. */
const known = (parts: readonly string[]): string => parts.map((p) => `"${p}" IS NOT NULL`).join(' AND ');
/** Writes every table to a directory in a random format, by a random engine. */
export async function makeFiles(seed: number, tables: readonly Table[], dir: string, real: Oracle, ours: Ours): Promise<FileTable[]> {
  const r = new Rng(seed * 104729 + 7), out: FileTable[] = [];
  for (const t of tables) {
    const format = t.name === 'nested' ? r.pick(['parquet', 'parquet', 'arrow', 'json']) : r.pick(['parquet', 'parquet', 'parquet', 'csv', 'arrow', 'json']), from = r.pick(['ours', 'theirs', 'arrow']);
    let by = from;
    // It cannot write all types in pieces.
    const arrow = async (file: string, kind: 'parquet' | 'arrow' | 'stream', options: object): Promise<void> => { try { await real.write(`mem_${t.name}`, columns.map((c) => c.name), `${at}/${file}`, kind, options); } catch { rmSync(at, { recursive: true, force: true }); by = 'theirs'; } };
    const typed = (c: Column): boolean => format === 'parquet' || format === 'arrow' || sqlType(c.type) !== null, columns = t.columns.filter((c) => FITS[format]!(c) && typed(c)), at = `${dir}/${t.name}`, names = columns.map((c) => `"${c.name}"`).join(', ');
    const parts = format === 'parquet' && by !== 'arrow' && r.chance(0.5) ? columns.filter((c) => ['b', 'dl', 's', 'i8', 'dt', 'd', 'g', 'u8', 'i64'].includes(c.name)).slice(0, r.range(1, 2)).map((c) => c.name) : [], o: Record<string, unknown> = {}, table: Table = { ...t, columns };
    const readers: Record<string, unknown> = {};
    if (format === 'parquet') {
      const file = { row_group_size: r.pick([3, 7, 20, 1000]), dictionary: r.chance(0.6), statistics: r.pick(['none', 'chunk', 'page']), version: r.pick(['1.0', '2.0']) };
      Object.assign(o, { compression: r.pick(CODECS.slice(0, 6)), max_row_group_size: file.row_group_size, dictionary_enabled: file.dictionary, statistics_enabled: file.statistics, writer_version: file.version, data_page_row_count_limit: r.pick([2, 5, 20000]), write_batch_size: r.pick([1, 2, 1024]), bloom_filter_on_write: r.chance(0.4) });
      if (r.chance(0.3)) readers['format.pushdown_filters'] = true;
      if (r.chance(0.2)) readers['format.schema_force_view_types'] = false;
      // Bytes that are not UTF-8 cannot be told apart in strings here.
      if (r.chance(0.2) && !columns.some((c) => c.kind === 'bin')) readers['format.binary_as_string'] = true;
      if (by === 'arrow') {
        const old = r.chance(0.2), f16 = columns.some((c) => c.name === 'f16');
        await arrow('a.parquet', 'parquet', { row_group_size: file.row_group_size, use_dictionary: file.dictionary, compression: r.pick(['none', 'snappy', 'gzip', 'brotli', 'lz4', 'zstd']), version: old ? '1.0' : r.pick(['2.4', '2.6']), data_page_version: r.pick(['1.0', '2.0']), write_statistics: r.chance(0.8), data_page_size: r.pick([20, 200, 100000]), write_batch_size: r.pick([1, 3, 1024]), write_page_index: r.chance(0.5), store_schema: old || f16 || r.chance(0.7), store_decimal_as_integer: r.chance(0.3), use_byte_stream_split: !file.dictionary && r.chance(0.3) ? columns.filter((c) => /^f(32|64)$/.test(c.name)).map((c) => c.name) : false });
      }
    } else if (format === 'arrow') {
      if (by === 'arrow') await arrow('a.arrow', r.chance(0.5) ? 'arrow' : 'stream', { compression: r.pick([null, 'lz4', 'zstd']), rows: r.pick([3, 1000]) });
    } else {
      const c = r.pick(TEXT_CODECS); if (c !== 'uncompressed') { o['format.compression'] = c; readers['format.compression'] = c; }
      if (format === 'csv') {
        const header = r.chance(0.6), shape: Record<string, unknown> = { 'format.delimiter': r.pick([',', ';', '|', '\t']), 'format.has_header': header, 'format.null_value': r.pick(['NULL', '\\N', 'n/a']), 'format.quote': r.pick(['"', "'"]), 'format.newlines_in_values': true };
        if (r.chance(0.3)) { shape['format.escape'] = '\\'; o['format.double_quote'] = false; }
        const { 'format.null_value': none, 'format.newlines_in_values': _, ...writing } = shape;
        Object.assign(o, writing, { 'format.null_value': none }); Object.assign(readers, shape); delete readers['format.null_value']; readers['format.null_regex'] = `^${String(none).replace('\\', '\\\\')}$`;
      }
    }
    const statement = `COPY (SELECT ${names} FROM mem_${t.name}${parts.length === 0 ? '' : ` WHERE ${known(parts)}`}) TO '${at}/' STORED AS ${format.toUpperCase()}${parts.length === 0 ? '' : ` PARTITIONED BY (${parts.join(', ')})`}${optionList(o)}`, writer = format === 'parquet' || format === 'arrow' ? by : by === 'arrow' ? 'theirs' : by;
    if (writer !== 'arrow') {
      const a = writer === 'ours' ? await ours.query(statement) : await real.query(statement, {});
      if ('error' in a) throw new Error(`${writer}: ${statement}\n${a.error}`);
    }
    const listed = format === 'csv' || format === 'json' ? ` (${columns.map((c) => `"${c.name}" ${sqlType(c.type)}${c.name === 'id' ? ' NOT NULL' : ''}`).join(', ')})` : '';
    // The schema comes from the files. The columns of the partitions are last then, and texts.
    const own = parts.length === 0 ? columns : [...columns.filter((c) => !parts.includes(c.name))];
    const written = existsSync(at) && readdirSync(at).length > 0;
    if (!written || (t.rows === 0 && (format === 'csv' || writer !== 'arrow'))) { out.push({ table: { ...t, columns: t.columns }, create: `CREATE VIEW ${t.name} AS SELECT * FROM mem_${t.name}`, how: 'a view' }); continue; }
    out.push({ table: { ...table, columns: own }, create: `CREATE EXTERNAL TABLE ${t.name}${listed} STORED AS ${format.toUpperCase()}${parts.length === 0 ? '' : ` PARTITIONED BY (${parts.join(', ')})`} LOCATION '${at}/'${optionList(readers)}`, how: writer === 'arrow' ? `${format} of pyarrow` : `${writer}: ${statement}` });
  }
  return out;
}

/** Settings for scans. */
export const SCANS: readonly Settings[] = [
  {}, { 'optimizer.repartition_file_min_size': 0, 'execution.collect_statistics': false },
  { 'optimizer.repartition_file_min_size': 0, 'execution.parquet.pushdown_filters': true, 'execution.parquet.reorder_filters': true, 'execution.split_file_groups_by_statistics': true, 'execution.batch_size': 5 },
  { 'execution.parquet.pruning': false, 'execution.parquet.enable_page_index': false, 'execution.parquet.bloom_filter_on_read': false, 'execution.parquet.schema_force_view_types': false, 'execution.parquet.pushdown_filters': true },
];
const quote = (s: string): string => `'${s.replaceAll("'", "''")}'`;
const COMPARE = ['=', '=', '<>', '<', '<=', '>', '>='];
/** Queries that leave filters, projections, limits and sort orders to the scan. */
export class Scans {
  private readonly r: Rng;
  constructor(seed: number) { this.r = new Rng(seed * 31 + 5); }
  /** A constant for a column, mostly one of its values. */
  private constant(t: Table, c: Column): string {
    const { r } = this, i = t.schema.fields.findIndex((f) => f.name === c.name), batches = t.partitions.flat().filter((b) => b.numRows > 0);
    if (batches.length === 0) return 'NULL';
    const b = r.pick(batches), v = b.columns[i]!.get(r.int(b.numRows));
    if (v === null) return r.chance(0.1) ? 'NULL' : c.kind === 'int' ? '3' : `arrow_cast(NULL, ${quote(typeToString(c.type))})`;
    const text = quote(formatValue(c.type, v)), type = valueType(c.type);
    if (c.kind === 'str') return text;
    if (c.kind === 'int') return r.chance(0.7) ? String(v) : `${String(v)} + 1`;
    if (c.kind === 'bin') return `X'${Buffer.from(v as Uint8Array).toString('hex')}'`;
    return `arrow_cast(${text}, ${quote(typeToString(type))})`;
  }
  private predicate(t: Table, depth = 1): string {
    const { r } = this;
    if (depth > 0 && r.chance(0.35)) return `(${this.predicate(t, depth - 1)} ${r.pick(['AND', 'OR'])} ${this.predicate(t, depth - 1)})`;
    if (depth > 0 && r.chance(0.08)) return `NOT (${this.predicate(t, depth - 1)})`;
    const c = r.pick(t.columns), n = `"${c.name}"`, k = (): string => this.constant(t, c);
    if (r.chance(0.12)) return `${n} IS ${r.pick(['', 'NOT '])}NULL`;
    if (c.kind === 'struct:point') return r.pick([`${n}['a'] ${r.pick(COMPARE)} ${r.range(-3, 5)}`, `${n}['b'] = 'a'`, `${n}['c'][1] > 0`, `${n}['a'] IS NULL`]);
    if (c.kind === 'list:int') return r.pick([`array_has(${n}, ${r.range(-3, 5)})`, `${n}[1] ${r.pick(COMPARE)} ${r.range(-3, 5)}`, `cardinality(${n}) > 1`, `array_has_any(${n}, [1, 2])`]);
    if (c.kind === 'list:str') return r.pick([`array_has(${n}, 'a')`, `${n}[1] = 'b'`, `cardinality(${n}) > 1`, `array_has_all(${n}, ['a', 'b'])`]);
    if (/^(list|map|struct)/.test(c.kind)) return `${n} IS NOT NULL`;
    if (c.kind === 'bool') return r.pick([n, `NOT ${n}`, `${n} = true`, `${n} IS TRUE`, `${n} IS NOT FALSE`]);
    if (c.kind === 'str' && r.chance(0.3)) return r.pick([`${n} LIKE 'a%'`, `${n} NOT LIKE 'a%'`, `${n} LIKE '%b%'`, `starts_with(${n}, 'f')`, `length(${n}) > 3`, `upper(${n}) = 'ABC'`, `${n} ILIKE 'A%'`]);
    if (c.kind === 'int' && r.chance(0.2)) return r.pick([`${n} % 2 = 0`, `CAST(${n} AS BIGINT) ${r.pick(COMPARE)} 3`, `CAST(${n} AS DOUBLE) < 2.5`, `CAST(${n} AS VARCHAR) = '3'`, `abs(CAST(${n} AS DECIMAL(20,0))) < 10`]);
    if (/^(ts|tz|date)$/.test(c.kind) && r.chance(0.2)) return r.pick([`date_trunc('month', ${n}) = date_trunc('month', ${k()})`, `date_part('year', ${n}) > 2000`, `CAST(${n} AS DATE) >= DATE '2024-01-01'`]);
    switch (r.int(6)) {
      case 0: return `${n} ${r.pick(['', 'NOT '])}IN (${Array.from({ length: r.pick([1, 2, 5]) }, k).join(', ')})`;
      case 1: return `${n} ${r.pick(['', 'NOT '])}BETWEEN ${k()} AND ${k()}`;
      case 2: return `${n} IS ${r.pick(['', 'NOT '])}DISTINCT FROM ${k()}`;
      default: return r.chance(0.15) ? `${k()} ${r.pick(COMPARE)} ${n}` : `${n} ${r.pick(COMPARE)} ${k()}`;
    }
  }
  /** `ordered` says whether the order of the rows is certain. */
  make(t: Table): { readonly sql: string; readonly ordered: boolean } {
    const { r } = this, where = r.chance(0.85) ? ` WHERE ${this.predicate(t)}` : '', sortable = t.columns.filter((c) => !/^(map|struct|list)/.test(c.kind)), some = (n: number): Column[] => Array.from({ length: n }, () => r.pick(t.columns));
    if (r.chance(0.2)) {
      const c = r.pick(sortable), by = r.pick(sortable);
      return { sql: r.chance(0.5) ? `SELECT count(*), count("${c.name}")${c.kind === 'bool' ? '' : `, min("${c.name}"), max("${c.name}")`} FROM ${t.name}${where}` : `SELECT "${by.name}", count(*), min("id") FROM ${t.name}${where} GROUP BY "${by.name}"`, ordered: false };
    }
    const cols = r.chance(0.15) ? '*' : [...new Set(some(r.range(1, 4)).map((c) => `"${c.name}"`))].map((c) => (c === '"st"' && r.chance(0.5) ? `"st"['${r.pick(['a', 'b', 'c'])}']` : c)).join(', ');
    if (r.chance(0.5)) return { sql: `SELECT ${cols} FROM ${t.name}${where}`, ordered: false };
    const keys = [...(r.chance(0.75) ? [r.pick(sortable)] : []), ...(r.chance(0.3) ? [r.pick(sortable)] : [])].map((c) => `"${c.name}"`);
    const order = [...keys, '"id"'].map((k) => `${k}${r.pick(['', '', ' DESC'])}${r.pick(['', '', ' NULLS FIRST', ' NULLS LAST'])}`).join(', '), limit = r.chance(0.6) ? ` LIMIT ${r.pick([1, 2, 5, 10, 30])}` : '';
    return { sql: `SELECT ${cols} FROM ${t.name}${where} ORDER BY ${order}${limit}${r.chance(0.2) ? ` OFFSET ${r.pick([1, 3])}` : ''}`, ordered: true };
  }
}

/** `COPY` statements whose files should be the same from both engines. `DIR` stands for a directory. */
export function copies(seed: number, tables: readonly Table[]): { readonly sql: string; readonly text: boolean }[] {
  const r = new Rng(seed * 613 + 11);
  return tables.flatMap((t) => ['parquet', 'parquet', r.pick(['csv', 'json', 'arrow'])].map((format) => {
    const fits = t.columns.filter((c) => FITS[format]!(c) || (format === 'csv' && /Float16|Timestamp|Binary|Interval|Duration|Dictionary/.test(kindsOf(c.type)))), columns = r.shuffle(fits).slice(0, r.pick([2, 5, 40])), names = [...columns.filter((c) => c.name !== 'id').map((c) => `"${c.name}"`), '"id"'].join(', '), o: Record<string, unknown> = {};
    const parts = r.chance(0.3) ? columns.filter((c) => /^(b|dl|s|i8|dt|d|g|u8|i64|dec|f64)$/.test(c.name)).slice(0, r.range(1, 2)).map((c) => c.name) : [];
    if (format === 'parquet') {
      Object.assign(o, { compression: r.pick(CODECS.slice(0, 6)), max_row_group_size: r.pick([3, 7, 50, 1048576]), dictionary_enabled: r.chance(0.6), statistics_enabled: r.pick(['none', 'chunk', 'page', 'page']), writer_version: r.pick(['1.0', '2.0']), data_page_row_count_limit: r.pick([2, 5, 20000]), write_batch_size: r.pick([1, 2, 1024]), bloom_filter_on_write: r.chance(0.3) });
      if (r.chance(0.2)) o['skip_arrow_metadata'] = true;
      // pyarrow breaks off when the bounds of a FixedSizeBinary are cut.
      if (r.chance(0.3) && !columns.some((c) => c.type.kind === 'FixedSizeBinary')) o['statistics_truncate_length'] = r.pick([1, 3]);
      if (r.chance(0.3)) o['column_index_truncate_length'] = r.pick([1, 3]);
      if (r.chance(0.2)) o['dictionary_page_size_limit'] = r.pick([1, 20]);
      if (r.chance(0.2)) o['data_pagesize_limit'] = r.pick([1, 30]);
      if (r.chance(0.2)) { o['dictionary_enabled'] = false; o['encoding'] = 'plain'; }
      const c = r.pick(columns);
      if (r.chance(0.2) && !/^(list|struct|map)/.test(c.kind)) o[`compression::${c.name}`] = 'snappy';
      if (r.chance(0.2)) o['metadata::note'] = 'a b';
    } else if (format === 'csv') {
      Object.assign(o, { 'format.delimiter': r.pick([',', ';', '|', '\t']), 'format.has_header': r.chance(0.6), 'format.quote': r.pick(['"', "'"]) });
      if (r.chance(0.5)) o['format.null_value'] = r.pick(['NULL', '\\N', 'n/a']);
      if (r.chance(0.3)) { o['format.escape'] = '\\'; o['format.double_quote'] = false; }
      if (r.chance(0.2)) o['format.date_format'] = '%d/%m/%Y';
      if (r.chance(0.2)) o['format.timestamp_format'] = '%Y %b %d %H:%M:%S%.3f';
      if (r.chance(0.2)) o['format.time_format'] = '%H-%M';
      if (r.chance(0.2)) o['format.quote_style'] = r.pick(['Always', 'NonNumeric', 'Never', 'Necessary']);
      if (r.chance(0.2)) o['format.ignore_leading_whitespace'] = true;
      if (r.chance(0.2)) o['format.ignore_trailing_whitespace'] = true;
    }
    const kept = parts.length > 0 && r.chance(0.3) ? { 'execution.keep_partition_by_columns': true } : {};
    return { sql: `COPY (SELECT ${names} FROM ${t.name}${parts.length > 0 && r.chance(0.9) ? ` WHERE ${known(parts)}` : ''} ORDER BY "id") TO 'DIR/${parts.length > 0 ? '' : `a.${format}`}' STORED AS ${format.toUpperCase()}${parts.length > 0 ? ` PARTITIONED BY (${parts.join(', ')})` : ''}${optionList({ ...o, ...kept })}`, text: format === 'csv' || format === 'json' };
  }));
}

/** A table of files that are sorted by some of its columns, and told to be so. */
export interface SortedTable extends FileTable { readonly keys: readonly string[] }
const DIRECTIONS = ['', '', ' DESC', ' ASC NULLS FIRST', ' DESC NULLS LAST'];
/** Tables whose files are each sorted (in CSV without texts, where an empty one is read as null and out of order): with rows of the same range or one after the other, and in folders that stand for a value. */
export async function makeSorted(seed: number, tables: readonly Table[], dir: string, write: (sql: string) => Promise<Answer>): Promise<SortedTable[]> {
  const r = new Rng(seed * 7907 + 3), out: SortedTable[] = [];
  for (const t of tables.filter((x) => x.rows > 5)) for (const n of [1, 2]) {
    const format = r.pick(['parquet', 'parquet', 'csv']), columns = t.columns.filter((c) => FITS[format]!(c) && (format === 'parquet' || (sqlType(c.type) !== null && c.kind !== 'str'))), plain = columns.filter((c) => !/^(list|struct|map|bin)/.test(c.kind)), name = `${t.name}_${n}`, at = `${dir}/${name}`;
    const nested = columns.some((c) => c.kind === 'struct:point') && r.chance(0.5), exprs = [...(nested ? ['"st"[\'a\']'] : []), ...r.shuffle(plain.filter((c) => c.name !== 'id')).slice(0, r.range(1, 2)).map((c) => `"${c.name}"`), ...(r.chance(0.4) ? ['"id"'] : [])], keys = exprs.map((e) => `${e}${r.pick(DIRECTIONS)}`);
    const files = r.range(1, 5), apart = r.chance(0.4), folders = r.chance(0.35), size = Math.ceil(t.rows / files), list = columns.map((c) => `"${c.name}"`).join(', ');
    for (let i = 0; i < files; i++) {
      const rows = apart ? `SELECT * FROM (SELECT ${list}, row_number() OVER (ORDER BY ${keys.join(', ')}, "id") AS at FROM mem_${t.name}) WHERE at > ${i * size} AND at <= ${(i + 1) * size}` : `SELECT * FROM mem_${t.name} WHERE "id" % ${files} = ${i}`;
      const a = await write(`COPY (SELECT ${list} FROM (${rows}) ORDER BY ${keys.join(', ')}) TO '${at}/${folders ? `p=${i % 3}/` : ''}f${i}.${format}' STORED AS ${format.toUpperCase()}${format === 'parquet' ? ` OPTIONS ('max_row_group_size' '${r.pick([5, 20, 1000])}')` : ''}`);
      if ('error' in a) throw new Error(a.error);
    }
    const listed = format === 'csv' || r.chance(0.3) ? columns.map((c) => sqlType(c.type)) : [null], typed = listed.every((x) => x !== null) && !columns.some((c) => /^(Utf8|LargeUtf8)$/.test(c.type.kind) && format === 'parquet');
    const p: Column[] = folders ? [{ name: 'p', kind: 'int', type: DataType.Int32 }] : [];
    out.push({ table: { ...t, name, columns: [...columns, ...p] }, keys: exprs, how: `sorted by ${keys.join(', ')}`, create: `CREATE EXTERNAL TABLE ${name}${typed ? ` (${columns.map((c, i) => `"${c.name}" ${listed[i]!}`).join(', ')}${folders ? ', p INT' : ''})` : ''} STORED AS ${format.toUpperCase()}${folders ? ' PARTITIONED BY (p)' : ''} WITH ORDER (${keys.join(', ')}) LOCATION '${at}/'${format === 'csv' ? " OPTIONS ('format.has_header' 'true')" : ''}` });
  }
  return out;
}

/** Settings that decide what is done with the order of files. */
export const ORDERS: readonly Settings[] = [
  { 'optimizer.repartition_file_min_size': 0 },
  { 'optimizer.prefer_existing_sort': true, 'execution.split_file_groups_by_statistics': true, 'optimizer.repartition_file_min_size': 0 },
  { 'optimizer.preserve_file_partitions': 1, 'optimizer.prefer_hash_join': false, 'optimizer.subset_repartition_threshold': 1 },
  { 'optimizer.enable_sort_pushdown': false, 'optimizer.prefer_hash_join': false, 'optimizer.repartition_file_scans': false },
];
/** Queries that can make use of the order of a table. */
export class Orders {
  private readonly r: Rng;
  constructor(seed: number) { this.r = new Rng(seed * 37 + 1); }
  private key(t: SortedTable): string { const { r } = this; return r.chance(0.75) ? r.pick(t.keys) : r.pick(t.table.columns.filter((c) => /^(int|str|bool|date|dec)$/.test(c.kind)).map((c) => `"${c.name}"`)); }
  private some(t: SortedTable, n: number): string[] { return [...new Set(this.r.chance(0.5) ? t.keys.slice(0, n) : Array.from({ length: n }, () => this.key(t)))]; }
  private order(ks: readonly string[]): string { return ks.map((k) => `${k}${this.r.pick(DIRECTIONS)}`).join(', '); }
  make(t: SortedTable, all: readonly SortedTable[]): { readonly sql: string; readonly ordered: boolean } {
    const { r } = this, name = t.table.name, ks = this.some(t, r.range(1, 3)), by = this.order(ks), filter = r.chance(0.35) ? ` WHERE ${r.pick([`${ks[0]!} IS NOT NULL`, `"id" > ${r.int(20)}`, `"id" % 3 <> 1`, `${ks[0]!} = (SELECT min(${ks[0]!}) FROM ${name})`])}` : '', limit = r.chance(0.4) ? ` LIMIT ${r.pick([1, 3, 10, 50])}` : '';
    switch (r.int(8)) {
      case 0: return { sql: `SELECT ${ks.join(', ')}, "id" FROM ${name}${filter} ORDER BY ${by}, "id"${limit}`, ordered: true };
      case 1: return { sql: `SELECT ${ks.join(', ')} FROM ${name}${filter} ORDER BY ${by}${limit}`, ordered: true };
      case 2: return { sql: `SELECT ${ks.join(', ')}, count(*), min("id"), ${r.pick(['sum("id")', 'first_value("id" ORDER BY "id")', 'array_agg("id" ORDER BY "id")', `last_value("id" ORDER BY ${this.key(t)}, "id")`])} FROM ${name}${filter} GROUP BY ${ks.join(', ')}${r.chance(0.5) ? ` ORDER BY ${by}${limit}` : ''}`, ordered: false };
      case 3: return { sql: `SELECT DISTINCT ${ks.join(', ')} FROM ${name}${filter}${r.chance(0.5) ? ` ORDER BY ${by}${limit}` : ''}`, ordered: false };
      case 4: case 5: { const w = r.chance(0.6) ? `PARTITION BY ${ks[0]!} ORDER BY ${this.order([...ks.slice(1), '"id"'])}` : `ORDER BY ${by}, "id"`; return { sql: `SELECT "id", ${r.pick(['row_number()', 'sum("id")', 'rank()', 'lag("id")', 'count(*)', 'last_value("id")', 'max("id")'])} OVER (${w}) AS w FROM ${name}${filter}${r.chance(0.3) ? ` ORDER BY ${by}, "id"${limit}` : ''}`, ordered: false }; }
      case 6: { const u = r.pick(all), k = r.pick(t.table.columns.filter((c) => u.table.columns.some((d) => d.name === c.name) && !/^(list|struct|map)/.test(c.kind))).name; return { sql: `SELECT a."id", b."id", a."${k}" FROM ${name} a ${r.pick(['JOIN', 'LEFT JOIN', 'RIGHT JOIN', 'FULL JOIN'])} ${u.table.name} b ON a."${k}" = b."${k}"${r.chance(0.5) ? ` AND a."id" = b."id"` : ''}${r.chance(0.4) ? ` ORDER BY a."${k}", a."id", b."id"` : ''}`, ordered: false }; }
      default: { const cols = ks.map((k, i) => `${k} AS k${i}`).join(', '), o = ks.map((_, i) => `k${i}${r.pick(DIRECTIONS)}`).join(', '); return { sql: `SELECT * FROM (SELECT ${cols}, "id" FROM ${name} UNION ALL SELECT ${cols}, "id" + 1000 FROM ${name}${filter}) ORDER BY ${o}, "id"${limit}`, ordered: true }; }
    }
  }
}
