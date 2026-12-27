/* Table functions that show what is in Parquet files: parquet_metadata, parquet_file_metadata and parquet_page_index. */
import type { TableProvider } from '../catalog/provider.ts';
import { DataType, type DataType as DT } from '../arrow/datatype.ts';
import { type SchemaLike, defineTable, udtf } from '../index.ts';
import { type ColumnChunkMeta, type FileMeta, type LeafColumn, readColumnIndex, readOffsetIndex } from '../datasource/parquet/format.ts';
import { readMetadata } from '../datasource/parquet/reader.ts';
import { FileSource } from '../datasource/source.ts';
import { planErr } from '../util/errors.ts';
import { rustFloat } from '../util/num.ts';

const utf8 = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

/** A smallest or largest value as text. */
function valueText(leaf: LeafColumn, b: Uint8Array | null | undefined): string | null {
  if (b === null || b === undefined) return null;
  const view = new DataView(b.buffer, b.byteOffset, b.byteLength);
  try {
    switch (leaf.physical) {
      case 'BOOLEAN': return String(b[0] === 1);
      case 'INT32': return String(view.getInt32(0, true));
      case 'INT64': return String(view.getBigInt64(0, true));
      case 'FLOAT': return rustFloat(view.getFloat32(0, true), true);
      case 'DOUBLE': return rustFloat(view.getFloat64(0, true));
      case 'INT96': return `[${[0, 4, 8].map((i) => view.getUint32(i, true)).join(', ')}]`;
      default:
    }
    if (leaf.node.converted === 'UTF8') return utf8.decode(b);
  } catch { /* printed as bytes */ }
  return `[${b.join(', ')}]`;
}
const CODECS: Readonly<Record<string, string>> = { GZIP: 'GZIP(GzipLevel(6))', BROTLI: 'BROTLI(BrotliLevel(1))', ZSTD: 'ZSTD(ZstdLevel(1))' };

interface Opened { readonly name: string; readonly source: FileSource; readonly meta: FileMeta; readonly length: number }
type Cells = readonly (string | number | null | ReadonlyMap<string, string | null>)[];
/** A table function whose argument is the path of a file. */
function about(name: string, schema: Record<string, DT>, rows: (f: Opened) => AsyncIterable<Cells> | Iterable<Cells>): ReturnType<typeof udtf> {
  const names = Object.keys(schema);
  return udtf(name, ([path]): TableProvider => {
    if (typeof path !== 'string') throw planErr(`${name} requires string argument as its input`);
    return defineTable({
      schema: schema as SchemaLike,
      async *scan() {
        const source = await FileSource.open(path);
        try {
          const { meta, length } = await readMetadata(source);
          for await (const r of rows({ name: path, source, meta, length })) yield Object.fromEntries(names.map((n, i) => [n, r[i]]));
        } finally { await source.close(); }
      },
    });
  });
}
const text = DataType.Utf8, int = DataType.Int64;
function* chunks(m: FileMeta): Generator<{ readonly group: number; readonly column: number; readonly leaf: LeafColumn; readonly c: ColumnChunkMeta }> {
  for (const [group, g] of m.rowGroups.entries()) for (const [column, c] of g.columns.entries()) yield { group, column, leaf: m.leaves[column]!, c };
}
// The offsets of the chunk's metadata and of index pages are null: the format no longer uses them.
export const parquetFunctions = [
  about('parquet_metadata', {
    filename: text, row_group_id: int, row_group_num_rows: int, row_group_num_columns: int, row_group_bytes: int, column_id: int, file_offset: int, num_values: int, path_in_schema: text, type: text, stats_min: text, stats_max: text, stats_null_count: int, stats_distinct_count: int,
    stats_min_value: text, stats_max_value: text, compression: text, encodings: text, index_page_offset: int, dictionary_page_offset: int, data_page_offset: int, total_compressed_size: int, total_uncompressed_size: int,
  }, function* ({ name, meta }) {
    for (const { group, column, leaf, c } of chunks(meta)) {
      const g = meta.rowGroups[group]!, s = c.statistics, lo = valueText(leaf, s?.min), hi = valueText(leaf, s?.max);
      yield [name, group, g.numRows, g.columns.length, g.totalByteSize, column, null, c.numValues, leaf.path.map((p) => `"${p}"`).join('.'), leaf.physical, lo, hi, s?.nullCount ?? null, s?.distinctCount ?? null, lo, hi, CODECS[c.codec] ?? c.codec, `[${c.encodings.join(', ')}]`,
        null, c.dictionaryPageOffset, c.dataPageOffset, c.compressedSize, c.uncompressedSize];
    }
  }),
  about('parquet_file_metadata', { filename: text, created_by: text, version: int, num_rows: int, num_row_groups: int, key_value_metadata: DataType.Map(text, text), footer_length: int }, function* ({ name, meta, length }) {
    yield [name, meta.createdBy, meta.version, meta.numRows, meta.rowGroups.length, new Map(meta.keyValue), length + 8];
  }),
  about('parquet_page_index', { filename: text, row_group_id: int, column_id: int, page_ordinal: int, first_row_index: int, offset: int, compressed_page_size: int, min_value: text, max_value: text, null_count: int }, async function* ({ name, source, meta }) {
    for (const { group, column, leaf, c } of chunks(meta)) {
      if (c.offsetIndexOffset === null || c.offsetIndexLength === null) continue;
      const pages = readOffsetIndex(await source.read(c.offsetIndexOffset, c.offsetIndexLength)).pages;
      const index = c.columnIndexOffset === null || c.columnIndexLength === null ? null : readColumnIndex(await source.read(c.columnIndexOffset, c.columnIndexLength));
      for (const [i, p] of pages.entries()) {
        const known = index !== null && !index.nullPages[i];
        yield [name, group, column, i, p.firstRow, p.offset, p.compressedSize, known ? valueText(leaf, index.min[i]) : null, known ? valueText(leaf, index.max[i]) : null, index?.nullCounts?.[i] ?? null];
      }
    }
  }),
];
