import { arrowErr } from '../util/errors.ts';
import { Schema, type Field, typeEquals, typeToString } from './datatype.ts';
import { Vector, checkSlice, concat } from './vector.ts';
import { prettyTable, DEFAULT_FORMAT, type FormatOptions } from './display.ts';

/** A slice of a table: equal-length columns plus their schema. */
export class RecordBatch {
  readonly schema: Schema;
  readonly columns: readonly Vector[];
  readonly numRows: number;
  constructor(schema: Schema, columns: readonly Vector[], numRows = columns[0]?.length ?? 0) {
    this.schema = schema;
    this.columns = columns;
    this.numRows = numRows;
  }
  /** Fails if the columns do not fit the schema, which the constructor does not look at. Gives the batch itself. */
  checked(): this {
    const { schema: { fields }, columns, numRows } = this, bad = (why: string): Error => arrowErr(`Invalid argument error: ${why}`);
    if (!Number.isSafeInteger(numRows) || numRows < 0) throw bad(`Expected a nonnegative row count, got ${numRows}`);
    if (columns.length !== fields.length) throw bad(`The schema has ${fields.length} columns, but the batch has ${columns.length}`);
    fields.forEach((f, i) => {
      const c = columns[i]!;
      if (c.length !== numRows) throw bad(`Column ${JSON.stringify(f.name)} has ${c.length} values, but the batch has ${numRows} rows`);
      if (!typeEquals(c.type, f.type)) throw bad(`Column ${JSON.stringify(f.name)} should be ${typeToString(f.type)}, but it is ${typeToString(c.type)}`);
      if (!f.nullable && c.nullCount > 0) throw bad(`Column '${f.name}' is declared as non-nullable but contains null values`);
    });
    return this;
  }
  static empty(schema: Schema): RecordBatch { return new RecordBatch(schema, schema.fields.map((f: Field) => Vector.empty(f.type)), 0); }
  get numColumns(): number { return this.columns.length; }
  /** Arrow-style positional lookup, retaining the original vector and its validity bitmap. */
  getChildAt(index: number): Vector | null {
    return Number.isInteger(index) && index >= 0 && index < this.columns.length ? this.columns[index]! : null;
  }
  column(name: string): Vector | undefined { const i = this.schema.indexOf(name); return i < 0 ? undefined : this.columns[i]; }
  slice(start: number, length = this.numRows - start): RecordBatch {
    checkSlice(this.numRows, start, length);
    return start === 0 && length === this.numRows ? this : new RecordBatch(this.schema, this.columns.map((c) => c.slice(start, length)), length);
  }
  take(idx: Int32Array, nullable = false): RecordBatch { return new RecordBatch(this.schema, this.columns.map((c) => c.take(idx, nullable)), idx.length); }
  project(cols: readonly number[]): RecordBatch { return new RecordBatch(this.schema.project(cols), cols.map((i) => this.columns[i]!), this.numRows); }
  withSchema(schema: Schema): RecordBatch { return new RecordBatch(schema, this.columns, this.numRows); }
  byteSize(): number { let n = 0; for (const c of this.columns) n += c.byteSize(); return n; }
  toString(): string { return formatBatches([this], this.schema); }
}

/** Puts batches of the same schema after each other. */
export function concatBatches(schema: Schema, batches: readonly RecordBatch[]): RecordBatch {
  if (batches.length === 1) return batches[0]!;
  if (batches.length === 0) return RecordBatch.empty(schema);
  let n = 0;
  for (const b of batches) n += b.numRows;
  return new RecordBatch(schema, schema.fields.map((f, i) => concat(batches.map((b) => b.columns[i]!), f.type)), n);
}

/** Prints batches as an ASCII table, the way DataFusion's `show()` does. */
export function formatBatches(batches: readonly RecordBatch[], schema: Schema, opts: FormatOptions = DEFAULT_FORMAT, types = false): string {
  const b = concatBatches(schema, batches);
  if (schema.fields.length === 0) return b.numRows > 0 ? '++\n++\n++' : '++\n++';
  return prettyTable(schema.names(), b.columns, opts, types);
}
