/* Options for reading and writing files. */
import { DFSchema, TableRef } from '../logical/schema.ts';
import type { CreateExternalTable } from '../logical/plan.ts';
import { type Expr, type SortExpr, sortKeyOf } from './expr.ts';
import { type SchemaLike, toSchema } from './types.ts';

/** How files are compressed as a whole. */
export type FileCompression = 'uncompressed' | 'gzip' | 'zstd' | 'bzip2' | 'xz';
/** More options, by their name in `COPY ... OPTIONS` or `CREATE EXTERNAL TABLE ... OPTIONS`, such as `{ 'format.max_row_group_size': 100000 }`. */
export type MoreOptions = Readonly<Record<string, string | number | boolean>>;

/** What all formats have in common when files are read. */
export interface ReadOptions {
  /** Columns of the files. Without it, they are found in the files. */
  readonly schema?: SchemaLike;
  /** Columns whose values are in the paths, as in `year=2024/part-0.parquet`. They hold text unless `schema` has another type for them. */
  readonly partitionedBy?: readonly string[];
  /** Order in which the rows of every file are. It saves sorting them again; it is not checked. */
  readonly sortedBy?: readonly (Expr | SortExpr)[];
  readonly options?: MoreOptions;
}
/** What CSV and JSON have in common when files are read. */
export interface TextReadOptions extends ReadOptions {
  readonly compression?: FileCompression;
  /** Rows to look at to find the columns. The default is 1000. */
  readonly inferRows?: number;
}
/** How CSV files are read. */
export interface CsvReadOptions extends TextReadOptions {
  /** The first line has the names of the columns. The default is true. */
  readonly header?: boolean;
  /** Character between values. The default is a comma. */
  readonly delimiter?: string;
  readonly quote?: string;
  readonly escape?: string;
  /** Lines that start with this character are left out. */
  readonly comment?: string;
  /** Texts that match this regular expression are null. */
  readonly nullRegex?: string;
  /** Quoted values may contain line breaks. Files are then not read in parallel. */
  readonly newlinesInValues?: boolean;
  /** Rows may have fewer values than there are columns. The missing ones are null. */
  readonly truncatedRows?: boolean;
}
/** How JSON files are read. */
export interface JsonReadOptions extends TextReadOptions {
  /** `lines` for one object in each line (the default), `array` for one array of objects. */
  readonly layout?: 'lines' | 'array';
}

/** What all formats have in common when files are written. */
export interface WriteOptions {
  /** Columns to divide the files by. Each value gets a folder such as `year=2024`, and the files leave the column out. */
  readonly partitionBy?: readonly string[];
  /** Write one file, or a folder with one file or more. Without it, a path with an ending such as `.csv` is one file. */
  readonly singleFile?: boolean;
  readonly options?: MoreOptions;
}
/** How CSV files are written. */
export interface CsvWriteOptions extends WriteOptions {
  readonly compression?: FileCompression;
  readonly header?: boolean;
  readonly delimiter?: string;
  readonly quote?: string;
  /** Text for null. The default is empty. */
  readonly nullValue?: string;
}
/** How JSON files are written: one object in each line. */
export interface JsonWriteOptions extends WriteOptions { readonly compression?: FileCompression }
/** How Parquet files are written. */
export interface ParquetWriteOptions extends WriteOptions {
  /** The default is `zstd(3)`. */
  readonly compression?: 'uncompressed' | 'snappy' | 'zstd' | `zstd(${number})` | 'gzip' | `gzip(${number})` | 'brotli' | `brotli(${number})` | 'lz4' | 'lz4_raw';
  /** Most rows in a row group. The default is 1048576. */
  readonly rowGroupRows?: number;
}
/** How files in Arrow's IPC format are written. */
export interface ArrowWriteOptions extends WriteOptions { readonly compression?: 'uncompressed' | 'lz4_frame' | 'zstd' }

const NAMES: Record<string, string> = {
  header: 'has_header', inferRows: 'schema_infer_max_rec', nullRegex: 'null_regex', newlinesInValues: 'newlines_in_values', truncatedRows: 'truncated_rows', nullValue: 'null_value', rowGroupRows: 'max_row_group_size',
  compression: 'compression', delimiter: 'delimiter', quote: 'quote', escape: 'escape', comment: 'comment',
};
/** Options under the names that SQL has for them. */
export function formatSettings(o: ReadOptions & WriteOptions): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(o)) if (v !== undefined && Object.hasOwn(NAMES, k)) out[`format.${NAMES[k]!}`] = String(v);
  const { layout } = o as JsonReadOptions;
  if (layout !== undefined) out['format.newline_delimited'] = String(layout === 'lines');
  if (o.singleFile !== undefined) out['execution.single_file_output'] = String(o.singleFile);
  for (const [k, v] of Object.entries(o.options ?? {})) out[k.includes('.') ? k : `format.${k}`] = String(v);
  return out;
}
/** The statement that makes a table of files. */
export function externalTable(name: TableRef, paths: string | readonly string[], fileType: string, o: ReadOptions): CreateExternalTable {
  const locations = typeof paths === 'string' ? [paths] : paths, schema = o.schema === undefined ? DFSchema.empty() : DFSchema.fromSchema(toSchema(o.schema)), partitionColumns = o.partitionedBy ?? [];
  return {
    name, schema, locations, fileType, partitionColumns, ifNotExists: false, orReplace: false, temporary: false, definition: null, orders: o.sortedBy === undefined ? [] : [o.sortedBy.map(sortKeyOf)], unbounded: false,
    options: formatSettings(o), constraints: [], defaults: {},
  };
}
