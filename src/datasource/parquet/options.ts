/* Settings of the Parquet writer, with the names, defaults and error messages of DataFusion's `datafusion.execution.parquet.*`. */
import { configErr } from '../../util/errors.ts';
import type { Compression } from './codec.ts';
import type { FileEncryption } from './crypto.ts';
import type { Codec, Encoding, KeyValue, SortingColumn } from './format.ts';

export type StatisticsLevel = 'none' | 'chunk' | 'page';
/** Settings that can differ per column. */
export interface ColumnWriteOptions {
  readonly compression?: Compression;
  readonly dictionaryEnabled?: boolean;
  readonly statisticsEnabled?: StatisticsLevel;
  /** Encoding of values that are not dictionary-encoded. By default depends on the type and the writer version. */
  readonly encoding?: Encoding | null;
  readonly bloomFilterEnabled?: boolean;
  readonly bloomFilterFpp?: number;
  readonly bloomFilterNdv?: number;
}
/** How a Parquet file is written. */
export interface ParquetWriteOptions extends ColumnWriteOptions {
  /** Most rows in a row group. */
  readonly maxRowGroupSize?: number;
  readonly maxRowGroupBytes?: number | null;
  readonly dataPageSizeLimit?: number;
  readonly dataPageRowCountLimit?: number;
  readonly dictionaryPageSizeLimit?: number;
  readonly writeBatchSize?: number;
  readonly writerVersion?: '1.0' | '2.0';
  readonly createdBy?: string;
  readonly columnIndexTruncateLength?: number | null;
  readonly statisticsTruncateLength?: number | null;
  /** Leaves the Arrow schema out of the file, so readers fall back to the types Parquet knows. */
  readonly skipArrowMetadata?: boolean;
  readonly keyValueMetadata?: readonly KeyValue[];
  readonly sortingColumns?: readonly SortingColumn[] | null;
  /** Counts the different values of each column in a row group. */
  readonly distinctValues?: boolean;
  /** Encrypts the file or some of its columns. */
  readonly encryption?: FileEncryption | null;
  /** Overrides by column path, e.g. `a` or `list_col.list.item`. */
  readonly columns?: Readonly<Record<string, ColumnWriteOptions>>;
}
export type ResolvedOptions = { readonly [K in keyof ParquetWriteOptions]-?: Exclude<ParquetWriteOptions[K], undefined> };

export const WRITE_DEFAULTS: ResolvedOptions = {
  compression: { codec: 'ZSTD', level: 3 }, dictionaryEnabled: true, statisticsEnabled: 'page', encoding: null, bloomFilterEnabled: false, bloomFilterFpp: 0.05, bloomFilterNdv: 1048576,
  maxRowGroupSize: 1048576, maxRowGroupBytes: null, dataPageSizeLimit: 1048576, dataPageRowCountLimit: 20000, dictionaryPageSizeLimit: 1048576, writeBatchSize: 1024, writerVersion: '1.0',
  createdBy: 'datafusion version 56.0.0', columnIndexTruncateLength: 64, statisticsTruncateLength: 64, skipArrowMetadata: false, keyValueMetadata: [], sortingColumns: null, distinctValues: false, encryption: null, columns: {},
};
export function resolveOptions(o: ParquetWriteOptions): ResolvedOptions {
  const set = Object.fromEntries(Object.entries(o).filter(([, v]) => v !== undefined)) as Partial<ResolvedOptions>, r = { ...WRITE_DEFAULTS, ...set };
  for (const [k, v] of [['max_row_group_size', r.maxRowGroupSize], ['write_batch_size', r.writeBatchSize]] as const) if (!(v > 0)) throw configErr(`${k} must be greater than 0`);
  if (r.maxRowGroupBytes !== null && !(r.maxRowGroupBytes > 0)) throw configErr('max_row_group_bytes must be greater than 0');
  if (r.columnIndexTruncateLength === 0 || r.statisticsTruncateLength === 0) throw configErr('Cannot have a 0 truncate length. If you wish to disable min/max value truncation, set it to `None`.');
  return r;
}
export function columnOptions(o: ResolvedOptions, path: string): Required<ColumnWriteOptions> {
  const c = o.columns[path];
  // Setting any property of a column's bloom filter turns it on.
  const bloom = c?.bloomFilterEnabled ?? (c?.bloomFilterFpp !== undefined || c?.bloomFilterNdv !== undefined ? true : o.bloomFilterEnabled);
  const r: Required<ColumnWriteOptions> = {
    compression: c?.compression ?? o.compression, dictionaryEnabled: c?.dictionaryEnabled ?? o.dictionaryEnabled, statisticsEnabled: c?.statisticsEnabled ?? o.statisticsEnabled,
    encoding: c?.encoding ?? o.encoding, bloomFilterEnabled: bloom, bloomFilterFpp: c?.bloomFilterFpp ?? o.bloomFilterFpp, bloomFilterNdv: c?.bloomFilterNdv ?? o.bloomFilterNdv,
  };
  if (r.encoding === 'RLE_DICTIONARY' || r.encoding === 'PLAIN_DICTIONARY') throw configErr('Dictionary encoding can not be used as fallback encoding');
  if (!(r.bloomFilterFpp > 0 && r.bloomFilterFpp < 1)) throw configErr(`fpp must be between 0.0 and 1.0 exclusive, got ${r.bloomFilterFpp}`);
  return r;
}

// ---- settings as text ----

const LEVELS: Record<string, readonly [Codec, number, number]> = { gzip: ['GZIP', 0, 9], brotli: ['BROTLI', 0, 11], zstd: ['ZSTD', 0, 22] };
const PLAIN_CODECS: Record<string, Codec> = { uncompressed: 'UNCOMPRESSED', snappy: 'SNAPPY', lz4: 'LZ4', lz4_raw: 'LZ4_RAW' };
/** Reads a compression setting such as `zstd(3)` or `snappy`. */
export function parseCompression(setting: string): Compression {
  const s = setting.toLowerCase().replaceAll("'", '').replaceAll('"', ''), m = /^([^(]*)(?:\((.*?)\)?)?$/.exec(s), codec = m?.[1] ?? s, text = m?.[2];
  let level: number | null = null;
  if (text !== undefined) {
    if (!/^\+?\d+$/.test(text) || Number(text) > 4294967295) throw configErr(`Could not parse compression string. Got codec: ${codec} and unknown level from ${setting}`);
    level = Number(text);
  }
  const plain = PLAIN_CODECS[codec];
  if (plain !== undefined) {
    if (level !== null) throw configErr(`Compression ${codec} does not support specifying a level`);
    return { codec: plain, level: 0 };
  }
  const leveled = LEVELS[codec];
  if (leveled === undefined) throw configErr(`Unknown or unsupported parquet compression: ${setting}. Valid values are: uncompressed, snappy, gzip(level), brotli(level), lz4, zstd(level), and lz4_raw.`);
  if (level === null) throw configErr(`${codec} compression requires specifying a level such as ${codec}(4)`);
  const [name, min, max] = leveled;
  if (level < min || level > max) throw configErr(`Invalid compression level ${level} for ${codec}. Expected a level between ${min} and ${max}`);
  return { codec: name, level };
}
const ENCODINGS = ['plain', 'plain_dictionary', 'rle', 'bit_packed', 'delta_binary_packed', 'delta_length_byte_array', 'delta_byte_array', 'rle_dictionary', 'byte_stream_split', 'alp'];
export function parseEncoding(s: string): Encoding {
  if (!ENCODINGS.includes(s.toLowerCase())) throw configErr(`Unknown or unsupported parquet encoding: ${s}. Valid values are: plain, plain_dictionary, rle, bit_packed, delta_binary_packed, delta_length_byte_array, delta_byte_array, rle_dictionary, byte_stream_split, and alp.`);
  return s.toUpperCase() as Encoding;
}
const isLevel = (s: string): s is StatisticsLevel => s === 'none' || s === 'chunk' || s === 'page';

const parseBool = (s: string): boolean => { const v = s.toLowerCase(); if (v !== 'true' && v !== 'false') throw configErr(`Error parsing '${s}' as bool`); return v === 'true'; };
function parseSize(s: string): number { if (!/^\+?\d+$/.test(s)) throw configErr(`Error parsing '${s}' as usize`); return Number(s); }
function parseFloat64(s: string): number { const v = Number(s); if (s.trim() === '' || Number.isNaN(v)) throw configErr(`Error parsing '${s}' as f64`); return v; }

type Mutable<T> = { -readonly [K in keyof T]: T[K] };
const COLUMN_SETTINGS: Record<string, (o: Mutable<ColumnWriteOptions>, v: string) => void> = {
  bloom_filter_enabled: (o, v) => { o.bloomFilterEnabled = parseBool(v); },
  encoding: (o, v) => { o.encoding = parseEncoding(v); },
  dictionary_enabled: (o, v) => { o.dictionaryEnabled = parseBool(v); },
  compression: (o, v) => { o.compression = parseCompression(v); },
  statistics_enabled: (o, v) => { const s = v.toLowerCase(); if (!isLevel(s)) throw configErr(`Unknown or unsupported parquet statistics setting ${v} valid options are none, page, and chunk`); o.statisticsEnabled = s; },
  bloom_filter_fpp: (o, v) => { o.bloomFilterFpp = parseFloat64(v); },
  bloom_filter_ndv: (o, v) => { o.bloomFilterNdv = parseSize(v); },
};
const FILE_SETTINGS: Record<string, (o: Mutable<ParquetWriteOptions>, v: string) => void> = {
  encoding: COLUMN_SETTINGS['encoding']!, dictionary_enabled: COLUMN_SETTINGS['dictionary_enabled']!, compression: COLUMN_SETTINGS['compression']!, bloom_filter_fpp: COLUMN_SETTINGS['bloom_filter_fpp']!, bloom_filter_ndv: COLUMN_SETTINGS['bloom_filter_ndv']!,
  bloom_filter_on_write: COLUMN_SETTINGS['bloom_filter_enabled']!,
  statistics_enabled: (o, v) => { const s = v.toLowerCase(); if (!isLevel(s)) throw configErr(`Invalid parquet statistics setting: ${v}. Expected one of: none, chunk, page`); o.statisticsEnabled = s; },
  data_pagesize_limit: (o, v) => { o.dataPageSizeLimit = parseSize(v); },
  write_batch_size: (o, v) => { o.writeBatchSize = parseSize(v); },
  writer_version: (o, v) => { if (v !== '1.0' && v !== '2.0') throw configErr(`Invalid parquet writer version: ${v}. Expected one of: 1.0, 2.0`); o.writerVersion = v; },
  skip_arrow_metadata: (o, v) => { o.skipArrowMetadata = parseBool(v); },
  dictionary_page_size_limit: (o, v) => { o.dictionaryPageSizeLimit = parseSize(v); },
  max_row_group_size: (o, v) => { o.maxRowGroupSize = parseSize(v); },
  max_row_group_bytes: (o, v) => {
    if (!/^\+?\d+$/.test(v)) throw configErr(`Invalid max_row_group_bytes: '${v}'. Expected a positive integer.`);
    if (Number(v) === 0) throw configErr('max_row_group_bytes must be greater than 0');
    o.maxRowGroupBytes = Number(v);
  },
  write_row_group_number_distinct_values: (o, v) => { o.distinctValues = parseBool(v); },
  created_by: (o, v) => { o.createdBy = v; },
  column_index_truncate_length: (o, v) => { o.columnIndexTruncateLength = parseSize(v); },
  statistics_truncate_length: (o, v) => { o.statisticsTruncateLength = parseSize(v); },
  data_page_row_count_limit: (o, v) => { o.dataPageRowCountLimit = parseSize(v); },
};
/** Settings of DataFusion that say how to read, or how many threads write. They are accepted and have no effect here. */
const IGNORED = new Set(['enable_page_index', 'pruning', 'skip_metadata', 'metadata_size_hint', 'pushdown_filters', 'reorder_filters', 'force_filter_selections', 'schema_force_view_types', 'binary_as_string',
  'coerce_int96', 'coerce_int96_tz', 'bloom_filter_on_read', 'max_predicate_cache_size', 'max_in_list_size', 'enable_rle_to_dictionary', 'row_group_range_assignment', 'allow_single_file_parallelism',
  'maximum_parallel_row_group_writers', 'maximum_buffered_record_batches_per_stream', 'content_defined_chunking']);

/** Reads settings by DataFusion's names: `compression`, `compression::column` or `metadata::key`. Starts from `base`. */
export function parseWriteOptions(settings: Iterable<readonly [string, string]>, base: ParquetWriteOptions = {}): ParquetWriteOptions {
  const o: Mutable<ParquetWriteOptions> = { ...base }, metadata = new Map<string, string | null>(base.keyValueMetadata), columns: Record<string, Mutable<ColumnWriteOptions>> = { ...base.columns };
  for (const [key, value] of settings) {
    if (key.startsWith('metadata::')) {
      const parts = key.split('::');
      if (parts.length > 2) throw configErr(`Invalid metadata key provided, found too many '::' in "${key}"`);
      if (parts[1] === '') throw configErr('Invalid metadata key provided, missing key in metadata::<key>');
      metadata.set(parts[1]!, value);
    } else if (key.includes('::')) {
      const at = key.indexOf('::'), name = key.slice(0, at), column = key.slice(at + 2), set = COLUMN_SETTINGS[name];
      if (set === undefined) throw configErr(`Config value "${name}" not found on ParquetColumnOptions`);
      set((columns[column] = { ...columns[column] }), value);
    } else {
      const set = FILE_SETTINGS[key];
      if (set !== undefined) set(o, value);
      else if (!IGNORED.has(key.split('.')[0]!)) throw configErr(`Config value "${key}" not found on ParquetOptions`);
    }
  }
  o.columns = columns;
  o.keyValueMetadata = [...metadata];
  return o;
}
