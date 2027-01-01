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
  /**
   * Supply a schema or let the reader infer one. Parquet, JSON, Arrow and Avro match columns by name and fill unmatched
   * schema columns with nulls. CSV uses column positions, so include every column in file order.
   */
  readonly schema?: SchemaLike | undefined;
  /** Columns whose values are in the paths, as in `year=2024/part-0.parquet`. They hold text unless `schema` has another type for them. */
  readonly partitionedBy?: readonly string[] | undefined;
  /** Declare the order of each file to skip sorting. Verify that order before setting this option, since the planner trusts it. */
  readonly sortedBy?: readonly (Expr | SortExpr)[] | undefined;
  readonly options?: MoreOptions | undefined;
}
/** What CSV and JSON have in common when files are read. */
export interface TextReadOptions extends ReadOptions {
  /** The default is what the names of the files say: `gzip` for `orders.csv.gz`, for example. */
  readonly compression?: FileCompression | undefined;
  /** Rows to look at to find the columns. The default is 1000. */
  readonly inferRows?: number | undefined;
}
/** How CSV files are read. */
export interface CsvReadOptions extends TextReadOptions {
  /** The first line has the names of the columns. The default is true. */
  readonly header?: boolean | undefined;
  /** Character between values. The default is a comma. */
  readonly delimiter?: string | undefined;
  readonly quote?: string | undefined;
  readonly escape?: string | undefined;
  /** Lines that start with this character are left out. */
  readonly comment?: string | undefined;
  /** Texts that match this regular expression are null. */
  readonly nullRegex?: string | undefined;
  /** Allows line breaks in quoted values. The reader processes each file as a single stream in this mode. */
  readonly newlinesInValues?: boolean | undefined;
  /** Accepts short rows and fills the remaining columns with nulls. */
  readonly truncatedRows?: boolean | undefined;
}
/** How JSON files are read. */
export interface JsonReadOptions extends TextReadOptions {
  /** `lines` for one object in each line (the default), `array` for one array of objects.
   * Array files support indentation and a UTF-8 byte order mark. A session reads each array in order
   * and can read separate files in parallel. Consume the full result to check the entire file.
   * With `datafusion-typescript/files`, pass `{ newlineDelimited: false, strictArray: true }` to
   * both `inferJsonSchema` and `readJson` for the same checks. */
  readonly layout?: 'lines' | 'array' | undefined;
  /** Set `true` to infer plain integers as `Int64` or, for wider columns, `Decimal256(39, 0)` up to the signed 128-bit limits.
   * This includes fields in lists and structs. For example, `await ctx.readJson('orders.json', { wideIntegers: true }).toRows()`
   * returns `18446744073709551615` as the exact decimal string `'18446744073709551615'`. Columns with fractions or exponent
   * notation use `Float64`. The default follows DataFusion’s `Int64` and `Float64` inference. Choose `inferRows` large enough to
   * include a wide value or supply a `DataType.Decimal256(39, 0)` field. The reader reports overflow when a later integer exceeds
   * the sampled type. With `datafusion-typescript/files`, pass `{ wideIntegers: true }` to both `inferJsonSchema` and `readJson`. */
  readonly wideIntegers?: boolean | undefined;
}

/** What all formats have in common when files are written. `C` are the names of the columns. */
export interface WriteOptions<C extends string = string> {
  /** Columns to divide the files by. Each value gets a folder such as `year=2024`, and the files leave the column out. */
  readonly partitionBy?: readonly C[] | undefined;
  /** Choose a single file or a folder of files. By default, a path with an extension such as `.csv` selects a single file. */
  readonly singleFile?: boolean | undefined;
  readonly options?: MoreOptions | undefined;
}
/** How CSV files are written. */
export interface CsvWriteOptions<C extends string = string> extends WriteOptions<C> {
  /** The default is what the name of the file says: `gzip` for `orders.csv.gz`, for example. */
  readonly compression?: FileCompression | undefined;
  readonly header?: boolean | undefined;
  readonly delimiter?: string | undefined;
  readonly quote?: string | undefined;
  /** Text for null. The default is empty. */
  readonly nullValue?: string | undefined;
}
/** How JSON files are written: one object in each line. */
export interface JsonWriteOptions<C extends string = string> extends WriteOptions<C> {
  /** Reject NaN and infinities, including nested values. The default emits JSON null. */
  readonly rejectNonFinite?: boolean | undefined;
  /** The default is what the name of the file says: `gzip` for `orders.json.gz`, for example. */
  readonly compression?: FileCompression | undefined;
}
/** How Parquet files are written. */
export interface ParquetWriteOptions<C extends string = string> extends WriteOptions<C> {
  /** The default is `zstd(3)`. */
  readonly compression?: 'uncompressed' | 'snappy' | 'zstd' | `zstd(${number})` | 'gzip' | `gzip(${number})` | 'brotli' | `brotli(${number})` | 'lz4' | 'lz4_raw' | undefined;
  /** Most rows in a row group. The default is 1048576. */
  readonly rowGroupRows?: number | undefined;
}
/** How files in Arrow's IPC format are written. */
export interface ArrowWriteOptions<C extends string = string> extends WriteOptions<C> { readonly compression?: 'uncompressed' | 'lz4_frame' | 'zstd' | undefined }

const NAMES: Record<string, string> = {
  rejectNonFinite: 'reject_non_finite',
  header: 'has_header', wideIntegers: 'wide_integers', inferRows: 'schema_infer_max_rec', nullRegex: 'null_regex', newlinesInValues: 'newlines_in_values', truncatedRows: 'truncated_rows', nullValue: 'null_value', rowGroupRows: 'max_row_group_size',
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
