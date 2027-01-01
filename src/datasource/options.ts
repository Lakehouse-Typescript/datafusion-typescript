// Ported from the table options in Apache DataFusion's common/config.rs (Apache-2.0).
/* Options of file formats, as given in SQL: `OPTIONS (format.has_header 'true')`. */
import { external, int } from '../session/config.ts';
import { configErr, notImpl } from '../util/errors.ts';
import type { Compression } from './compression.ts';
import type { CsvQuoteStyle } from './csv.ts';
import type { IpcCompression } from './ipc.ts';

/** Options of all formats together. Null means that none was given. */
export interface TextOptions {
  hasHeader: boolean | null; delimiter: string; quote: string; terminator: string | null; escape: string | null; doubleQuote: boolean | null; quoteStyle: CsvQuoteStyle;
  ignoreLeadingWhitespace: boolean | null; ignoreTrailingWhitespace: boolean | null; newlinesInValues: boolean | null; compression: Compression; compressionLevel: number | null; schemaInferMaxRec: number | null;
  dateFormat: string | null; datetimeFormat: string | null; timestampFormat: string | null; timestampTzFormat: string | null; timeFormat: string | null; nullValue: string | null; nullRegex: string | null;
  comment: string | null; truncatedRows: boolean | null; checkHeader: boolean; newlineDelimited: boolean; wideIntegers: boolean; rejectNonFinite: boolean; ipcCompression: IpcCompression; alignment: number;
}
export const DEFAULT_OPTIONS: Readonly<TextOptions> = {
  hasHeader: null, delimiter: ',', quote: '"', terminator: null, escape: null, doubleQuote: null, quoteStyle: 'Necessary', ignoreLeadingWhitespace: null, ignoreTrailingWhitespace: null, newlinesInValues: null,
  compression: 'uncompressed', compressionLevel: null, schemaInferMaxRec: null, dateFormat: null, datetimeFormat: null, timestampFormat: null, timestampTzFormat: null, timeFormat: null, nullValue: null, nullRegex: null,
  comment: null, truncatedRows: null, checkHeader: false, newlineDelimited: true, wideIntegers: false, rejectNonFinite: false, ipcCompression: 'lz4_frame', alignment: 64,
};
type Parse<T> = (value: string, rest: string) => T;
type Setter = (o: TextOptions, value: string, rest: string) => void;
const into = <K extends keyof TextOptions>(k: K, parse: Parse<TextOptions[K]>): Setter => (o, v, rest) => { o[k] = parse(v, rest); };

function bool(s: string): boolean { const v = s.toLowerCase(); if (v !== 'true' && v !== 'false') throw external('provided string was not `true` or `false`', v, 'bool'); return v === 'true'; }
const size = (s: string): number => Number(int(s, 'usize'));
const text = (s: string): string => s;
/** One ASCII character, given as itself or by its number. */
function char(s: string, rest: string): string {
  if (s === '') throw configErr(`Input string for ${rest} key is empty`);
  if (/^\+?\d+$/.test(s) && Number(s) <= 255) return String.fromCharCode(Number(s));
  if (Buffer.byteLength(s) > 1) throw configErr(`Error parsing ${s} as u8. Non-ASCII string provided`);
  return s;
}
function fileCompression(s: string): Compression {
  switch (s.toUpperCase()) {
    case 'GZIP': case 'GZ': return 'gzip';
    case 'BZIP2': case 'BZ2': return 'bzip2';
    case 'XZ': return 'xz';
    case 'ZST': case 'ZSTD': return 'zstd';
    case '': case 'UNCOMPRESSED': return 'uncompressed';
    default: throw notImpl(`Unsupported file compression type ${s.toUpperCase()}`);
  }
}
function quoteStyle(s: string): CsvQuoteStyle {
  switch (s.toLowerCase()) {
    case 'always': return 'Always';
    case 'necessary': return 'Necessary';
    case 'non_numeric': case 'nonnumeric': return 'NonNumeric';
    case 'never': return 'Never';
    default: throw notImpl(`Unsupported CSV quote style ${s}`);
  }
}
function ipcCompression(s: string): IpcCompression {
  const c = s.replaceAll("'", '').toLowerCase();
  if (c === '') return 'uncompressed';
  if (c !== 'uncompressed' && c !== 'lz4_frame' && c !== 'zstd') throw configErr(`Invalid Arrow IPC compression type: ${c}. Expected one of: uncompressed, lz4_frame, zstd`);
  return c;
}
const COMPRESSED: Record<string, Setter> = { compression: into('compression', fileCompression), compression_level: into('compressionLevel', (s) => Number(int(s, 'u32'))) };
const JSON_OPTIONS: Record<string, Setter> = { ...COMPRESSED, schema_infer_max_rec: into('schemaInferMaxRec', size), newline_delimited: into('newlineDelimited', bool), wide_integers: into('wideIntegers', bool), reject_non_finite: into('rejectNonFinite', bool) };
const CSV_OPTIONS: Record<string, Setter> = {
  ...COMPRESSED, schema_infer_max_rec: into('schemaInferMaxRec', size), has_header: into('hasHeader', bool), delimiter: into('delimiter', char), quote: into('quote', char), terminator: into('terminator', char),
  escape: into('escape', char), double_quote: into('doubleQuote', bool), quote_style: into('quoteStyle', quoteStyle), ignore_leading_whitespace: into('ignoreLeadingWhitespace', bool), ignore_trailing_whitespace: into('ignoreTrailingWhitespace', bool),
  newlines_in_values: into('newlinesInValues', bool), date_format: into('dateFormat', text), datetime_format: into('datetimeFormat', text), timestamp_format: into('timestampFormat', text), timestamp_tz_format: into('timestampTzFormat', text),
  time_format: into('timeFormat', text), null_value: into('nullValue', text), null_regex: into('nullRegex', text), comment: into('comment', char), truncated_rows: into('truncatedRows', bool),
  // Not an option of the original.
  check_header: into('checkHeader', bool),
};
const ARROW_OPTIONS: Record<string, Setter> = { compression: into('ipcCompression', ipcCompression), compression_level: into('compressionLevel', (s) => Number(int(s, 'i32'))), alignment: into('alignment', size) };
const FORMATS = { csv: [CSV_OPTIONS, 'CsvOptions'], json: [JSON_OPTIONS, 'JsonOptions'], arrow: [ARROW_OPTIONS, 'ArrowOptions'] } as const;

/** Options under the names without `format.`; those with other prefixes are errors, except for settings of the execution. */
export function* formatOptions(options: Readonly<Record<string, string>>): Generator<readonly [string, string]> {
  for (const [k, v] of Object.entries(options)) {
    const dot = k.indexOf('.'), prefix = k.slice(0, dot);
    if (dot < 0) throw configErr(`could not find config namespace for key "${k}"`);
    if (prefix === 'format') yield [k.slice(dot + 1), v];
    else if (prefix !== 'execution') throw configErr(`Could not find config namespace "${prefix}"`);
  }
}
export function textOptions(format: keyof typeof FORMATS, options: Readonly<Record<string, string>>): TextOptions {
  const [known, name] = FORMATS[format], out = { ...DEFAULT_OPTIONS };
  for (const [k, v] of formatOptions(options)) {
    const dot = k.indexOf('.'), key = dot < 0 ? k : k.slice(0, dot);
    if (!Object.hasOwn(known, key)) throw configErr(`Config value "${key}" not found on ${name}`);
    known[key]!(out, v, dot < 0 ? '' : k.slice(dot + 1));
  }
  return out;
}
