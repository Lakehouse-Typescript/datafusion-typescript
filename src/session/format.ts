/* How the settings `datafusion.format.*` say that results are printed. */
import { formatBatches, type RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import type { FormatOptions } from '../arrow/display.ts';
import type { Config } from './config.ts';

export const formatOptions = (c: Config): FormatOptions => ({
  null: c.get('format.null') ?? '', safe: c.bool('format.safe'), dateFormat: c.get('format.date_format'), datetimeFormat: c.get('format.datetime_format'),
  timestampFormat: c.get('format.timestamp_format'), timestampTzFormat: c.get('format.timestamp_tz_format'), timeFormat: c.get('format.time_format'),
  durationFormat: c.get('format.duration_format')?.toLowerCase() === 'iso8601' ? 'iso8601' : 'pretty',
});
/** Batches as a table of text. */
export const formatTable = (batches: readonly RecordBatch[], schema: Schema, c: Config): string => formatBatches(batches, schema, formatOptions(c), c.bool('format.types_info'));
