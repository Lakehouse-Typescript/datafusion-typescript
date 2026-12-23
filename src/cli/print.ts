/* Prints results in the formats of the command line. */
import type { RecordBatch } from '../arrow/batch.ts';
import type { Schema } from '../arrow/datatype.ts';
import { textWidth } from '../arrow/display.ts';
import { CsvWriter } from '../datasource/csv.ts';
import { JsonWriter } from '../datasource/json.ts';
import type { Config } from '../session/config.ts';
import { formatTable } from '../session/format.ts';
import type { OutputFormat } from './args.ts';

type Write = (text: string | Uint8Array) => Promise<void>;
/** Writes batches one after the other. */
export interface Printer { add(b: RecordBatch): Promise<void>; end(): Promise<void> }

/** The first rows as a table, with dots below where rows are left out. */
export function someRows(batches: readonly RecordBatch[], schema: Schema, limit: number, config: Config): string {
  const shown: RecordBatch[] = [];
  let left = limit;
  for (const b of batches) { if (left === 0) break; shown.push(b.numRows > left ? b.slice(0, left) : b); left -= Math.min(left, b.numRows); }
  const lines = formatTable(shown, schema, config).split('\n'), last = lines.at(-1)!;
  return [...lines.slice(0, limit + 3), ...Array.from({ length: 3 }, () => `| .${' '.repeat(Math.max(0, textWidth(last) - 4))}|`), last].join('\n');
}
/** Prints rows as they come. A table needs all rows to know how wide its columns are. */
export function printer(format: OutputFormat, schema: Schema, config: Config, maxRows: number | null, write: Write): Printer {
  if (format === 'table' || format === 'automatic') {
    const kept: RecordBatch[] = [];
    let rows = 0;
    return {
      async add(b) { if (maxRows === null || rows <= maxRows) kept.push(b); rows += b.numRows; },
      async end() {
        if (rows === 0 ? schema.fields.length === 0 : maxRows === 0) return;
        await write(`${maxRows !== null && rows > maxRows ? someRows(kept, schema, maxRows, config) : formatTable(kept, schema, config)}\n`);
      },
    };
  }
  if (format === 'csv' || format === 'tsv') {
    const w = new CsvWriter(schema, { delimiter: format === 'csv' ? ',' : '\t' });
    return { add: (b) => (b.numRows === 0 ? Promise.resolve() : write(w.encode(b))), end: () => Promise.resolve() };
  }
  const w = new JsonWriter(schema, { newlineDelimited: format === 'nd-json' });
  let some = false;
  return {
    async add(b) { if (b.numRows === 0) return; some = true; await write(w.encode(b)); },
    async end() { if (some && format === 'json') { await write(w.finish()); await write('\n'); } },
  };
}
