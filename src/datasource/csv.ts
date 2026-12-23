/* CSV reading, schema inference and writing. Ported from Apache Arrow (Apache-2.0). */
import { isAscii, isUtf8 } from 'node:buffer';
import { DataType as D, Field, Schema, debugStr, isNested, isString, typeToString, valueType, type DataType } from '../arrow/datatype.ts';
import { Vector, type Raw } from '../arrow/vector.ts';
import { RecordBatch } from '../arrow/batch.ts';
import { DEFAULT_FORMAT, formatter, type FormatOptions } from '../arrow/display.ts';
import { fitsInt } from '../arrow/cast.ts';
import { parseInteger } from '../util/num.ts';
import { DataFusionError, arrowErr, execErr, planErr } from '../util/errors.ts';
import { joinBytes, type Chunks } from '../util/bytequeue.ts';
import { StringColumn, asBuffer, cellParser, debugType, type Cells } from './textparse.ts';

/** How a CSV file is laid out. Every character option is one ASCII character. */
export interface CsvOptions {
  /** The first record holds column names. True by default. */
  hasHeader?: boolean;
  delimiter?: string;
  quote?: string;
  /** Escapes quotes inside quoted values, in addition to doubling them. */
  escape?: string | null;
  /** Ends a record. By default `\n`, `\r` and `\r\n` all do. */
  terminator?: string | null;
  /** Records that start with this are skipped. */
  comment?: string | null;
  /** Values that match are null. By default empty values are. */
  nullRegex?: string | null;
  /** Fills records that are too short with nulls instead of failing. */
  truncatedRows?: boolean;
  /** Fails if the header has the names of the schema in another order. Columns are matched by position, so that would mix them up. */
  checkHeader?: boolean;
}
/** What to read of a CSV file. */
export interface CsvReadOptions extends CsvOptions {
  /** Columns to read, as positions in the schema. */
  projection?: readonly number[];
  batchSize?: number;
}
/** How to find the columns of a CSV file. */
export interface CsvInferOptions extends CsvOptions {
  /** Size of the pieces the input is looked at in, which can matter for the result as in DataFusion: 8192 for files, 4096 when decompressed. */
  chunkSize?: number;
}

interface Dialect { delimiter: number; quote: number; escape: number; terminator: number; comment: number }
function byteOf(s: string | null | undefined, name: string, fallback: number): number {
  if (s === null || s === undefined) return fallback;
  if (s.length !== 1 || s.charCodeAt(0) > 127) throw execErr(`CSV option ${name} must be a single ASCII character, got ${debugStr(s)}`);
  return s.charCodeAt(0);
}
const dialectOf = (o: CsvOptions): Dialect => ({
  delimiter: byteOf(o.delimiter, 'delimiter', 44), quote: byteOf(o.quote, 'quote', 34), escape: byteOf(o.escape, 'escape', -1),
  terminator: byteOf(o.terminator, 'terminator', -1), comment: byteOf(o.comment, 'comment', -1),
});
type IsNull = ((s: string) => boolean) | null;
function nullTest(pattern: string | null | undefined): IsNull {
  if (pattern === null || pattern === undefined) return null;
  const m = /^\(\?([ims]+)\)/.exec(pattern);
  try {
    const r = new RegExp(m === null ? pattern : pattern.slice(m[0].length), 'u' + (m === null ? '' : [...new Set(m[1])].join('')));
    return (s) => r.test(s);
  } catch (e) { throw execErr(`Unable to parse CSV null regex '${pattern}': ${(e as Error).message}`); }
}

const LF = 10, CR = 13;
const csvErr = (m: string): DataFusionError => arrowErr(`Csv error: ${m}`);

/**
 * Finds the records of a buffer. `P` gets the start and end of every wanted field; text with escapes is written out behind
 * the input, so that the input itself stays as it was.
 */
class Scanner {
  buf = new Uint8Array(1 << 16);
  /** Next record to scan, and the end of the input so far. */
  pos = 0;
  end = 0;
  final = false;
  rows = 0;
  /** Number of the next record, counting from 1. */
  line = 1;
  P = new Int32Array(0);
  /** Where each record starts. */
  starts = new Int32Array(0);
  stride: number;
  readonly d: Dialect;
  private readonly columns: number;
  private readonly want: Int32Array;
  private readonly truncated: boolean;
  /** 1 for bytes that end an unquoted field. */
  private readonly ends = new Uint8Array(256);
  /** The highest of these bytes. */
  private readonly top: number;
  private readonly escaped: number[] = [];
  /** Input that must be there before scanning an unfinished record again. */
  private retry = 0;
  private first = true;
  constructor(d: Dialect, columns: number, projection: readonly number[], truncated: boolean) {
    this.d = d;
    this.columns = columns;
    this.truncated = truncated;
    // Position among the wanted fields, or -1.
    this.want = new Int32Array(columns).fill(-1);
    this.stride = 0;
    for (const c of projection) if (this.want[c] === -1) this.want[c] = this.stride++;
    this.ends[d.delimiter] = 1;
    for (const t of d.terminator === -1 ? [CR, LF] : [d.terminator]) this.ends[t] = 1;
    this.top = this.ends.lastIndexOf(1);
  }
  slot(column: number): number { return this.want[column]!; }

  append(chunk: Uint8Array): void {
    const room = this.end + chunk.length;
    if (room >= this.buf.length) {
      const x = new Uint8Array(Math.max(room + 1, this.buf.length * 2));
      x.set(this.buf.subarray(0, this.end));
      this.buf = x;
    }
    this.buf.set(chunk, this.end);
    this.end = room;
  }
  /** Forgets the scanned records. */
  clear(): void {
    if (this.pos > 0) { this.buf.copyWithin(0, this.pos, this.end); this.end -= this.pos; this.retry = Math.max(0, this.retry - this.pos); this.pos = 0; }
    this.rows = 0;
    this.escaped.length = 0;
  }
  /** Scans until there are `max` records. False when it needs more input for that. */
  scan(max: number): boolean {
    if (this.first && (this.final || this.end - this.pos >= 3)) {
      this.first = false;
      if (this.buf[this.pos] === 0xef && this.buf[this.pos + 1] === 0xbb && this.buf[this.pos + 2] === 0xbf && this.end - this.pos >= 3) this.pos += 3;
    }
    if (this.first || (this.end < this.retry && !this.final)) return this.final;
    if (this.columns === 0 && this.end > this.pos) throw this.wrongCount(1, max);
    const { d: { delimiter, quote, escape, terminator, comment }, buf, ends, want, end, final, columns, stride, escaped, top } = this;
    // A guard behind the input saves a check per byte.
    buf[end] = terminator === -1 ? LF : terminator;
    while (this.rows < max) {
      if (this.rows >= this.starts.length) this.grow(max);
      const { P } = this;
      let p = this.pos;
      // Terminators before a record are blank lines (or the second half of \r\n).
      for (;;) {
        if (p >= end) { this.pos = end; return final; }
        const c = buf[p]!;
        if (ends[c] === 1 && c !== delimiter) p++;
        else if (c === comment) {
          const nl = buf.indexOf(LF, p);
          if (nl < 0 || nl >= end) {
            if (!final) { this.pos = p; return false; }
            // csv_core takes a comment without a newline at the end of the file for a record with one empty field.
            p = end;
            break;
          }
          p = nl + 1;
        } else break;
      }
      this.pos = p;
      const base = this.rows * stride * 2, mark = escaped.length;
      let n = 0;
      for (;;) {
        let s = p, e = p;
        if (p < end && buf[p] === quote) {
          s = ++p;
          let plain = true;
          for (;;) {
            let c = 0;
            while (p < end && (c = buf[p]!) !== quote && c !== escape) p++;
            if (p >= end) { if (!final) return this.wait(mark); e = p; break; }
            if (p + 1 >= end && !final) return this.wait(mark);
            if (c !== quote) { plain = false; p = Math.min(p + 2, end); continue; }
            e = p++;
            if (p >= end || ends[buf[p]!] === 1) break;
            plain = false;
            if (buf[p] === quote) { p++; continue; }
            while (p < end && ends[buf[p]!] === 0) p++;
            e = p;
            break;
          }
          if (!plain) { e = p; const k = n < columns ? want[n]! : -1; if (k >= 0) escaped.push(base + k * 2); }
        } else {
          let c = 0;
          while ((c = buf[p]!) > top || ends[c] === 0) p++;
          e = p;
        }
        if (n < columns) { const k = want[n]!; if (k >= 0) { P[base + k * 2] = s; P[base + k * 2 + 1] = e; } }
        n++;
        if (p >= end) { if (!final) return this.wait(mark); break; }
        if (buf[p++] !== delimiter || delimiter === terminator) break;
      }
      if (n !== columns) {
        if (n > columns || !this.truncated) throw this.wrongCount(n, max);
        for (; n < columns; n++) { const k = want[n]!; if (k >= 0) P[base + k * 2] = P[base + k * 2 + 1] = 0; }
      }
      this.starts[this.rows++] = this.pos;
      this.line++;
      this.pos = p;
      this.retry = 0;
    }
    return true;
  }
  /** Wait for twice the input before trying a long record again, which keeps the total work linear. */
  private wait(mark: number): false { this.escaped.length = mark; this.retry = this.pos + (this.end - this.pos) * 2; return false; }
  private grow(max: number): void {
    const n = Math.min(max, Math.max(1024, this.starts.length * 4)), P = new Int32Array(n * this.stride * 2), starts = new Int32Array(n);
    P.set(this.P);
    starts.set(this.starts);
    this.P = P;
    this.starts = starts;
  }
  private wrongCount(n: number, max: number): DataFusionError {
    // Arrow stops at the field that does not fit in what is left of the batch.
    const room = (max - this.rows) * this.columns;
    return csvErr(`incorrect number of fields for line ${this.line}, expected ${this.columns} got ${n > room ? `more than ${room}` : n}`);
  }
  /** Writes values with escapes out in full, and checks that the text is UTF-8. Returns whether it is all ASCII. */
  settle(): boolean {
    const { escaped, P } = this, from = this.rows > 0 ? this.starts[0]! : 0, to = this.pos;
    if (escaped.length > 0) {
      let size = 0;
      for (const i of escaped) size += P[i + 1]! - P[i]!;
      if (this.end + size > this.buf.length) { const x = new Uint8Array((this.end + size) * 2); x.set(this.buf.subarray(0, this.end)); this.buf = x; }
      let o = this.end;
      for (const i of escaped) { const s = o; o = unescape(this.buf, P[i]!, P[i + 1]!, this.buf, o, this.d); P[i] = s; P[i + 1] = o; }
    }
    const all = this.buf.subarray(from, to);
    if (isAscii(all)) return true;
    if (!isUtf8(all)) {
      for (let r = 0; r < this.rows; r++) for (const [i, f] of this.fields(r).entries()) if (!isUtf8(f)) throw csvErr(`Encountered invalid UTF-8 data for line ${this.line - this.rows + r} and field ${i + 1}`);
    }
    return false;
  }
  /** All fields of a scanned record. */
  fields(row: number): Uint8Array[] {
    const f = nextRecord(this.buf, this.starts[row]!, this.end, this.d)!.fields;
    while (f.length < this.columns) f.push(new Uint8Array(0));
    return f;
  }
}

/** Decodes the inside of a quoted field, from after its opening quote. */
function unescape(b: Uint8Array, s: number, e: number, out: Uint8Array, o: number, { quote, escape }: Dialect): number {
  let quoted = true;
  for (let p = s; p < e; p++) {
    const c = b[p]!;
    if (!quoted) { out[o++] = c; continue; }
    if (c === quote) { if (p + 1 < e && b[p + 1] === quote) { out[o++] = quote; p++; } else quoted = false; }
    else if (c === escape) { if (p + 1 < e) out[o++] = b[++p]!; }
    else out[o++] = c;
  }
  return o;
}
/** Reads the record at or after `p` one byte at a time. Null at the end. */
function nextRecord(b: Uint8Array, p: number, end: number, d: Dialect): { fields: Uint8Array[]; next: number } | null {
  const isEnd = (c: number): boolean => (d.terminator === -1 ? c === CR || c === LF : c === d.terminator);
  for (;;) {
    if (p >= end) return null;
    if (isEnd(b[p]!)) p++;
    else if (b[p] === d.comment) { while (p < end && b[p] !== LF) p++; if (p++ >= end) return { fields: [new Uint8Array(0)], next: end }; } else break;
  }
  const fields: Uint8Array[] = [];
  for (;;) {
    if (p < end && b[p] === d.quote) {
      const s = ++p;
      let quoted = true;
      while (p < end) {
        const c = b[p]!;
        if (quoted) { if (c === d.quote) { if (p + 1 < end && b[p + 1] === d.quote) p++; else quoted = false; } else if (c === d.escape) p++; }
        else if (c === d.delimiter || isEnd(c)) break;
        p++;
      }
      p = Math.min(p, end);
      const out = new Uint8Array(p - s);
      fields.push(out.subarray(0, unescape(b, s, p, out, 0, d)));
    } else {
      const s = p;
      while (p < end && b[p] !== d.delimiter && !isEnd(b[p]!)) p++;
      fields.push(b.subarray(s, p));
    }
    if (p >= end) return { fields, next: end };
    if (b[p++] !== d.delimiter) return { fields, next: p };
  }
}

const utf8 = (b: Uint8Array, s = 0, e = b.length): string => asBuffer(b).toString('utf8', s, e);

/** The records of one batch, as seen by the column parsers. */
interface Rows { b: Uint8Array; P: Int32Array; stride: number; n: number; ascii: boolean; scan: Scanner; line: number }
type Column = (r: Rows) => Vector;

function badValue(r: Rows, text: string, type: string, column: number, row: number): DataFusionError {
  return arrowErr(`Parser error: Error while parsing value '${text}' as type '${type}' for column ${column} at line ${r.line + row}. Row data: '[${r.scan.fields(row).map((f) => utf8(f)).join(',')}]'`);
}

/** Validity of a column, and null when every value is there. */
function validityOf(r: Rows, slot: number, isNull: IsNull): Uint8Array | null {
  const { P, n } = r, step = r.stride * 2;
  let valid: Uint8Array | null = null;
  if (isNull === null) {
    for (let i = 0, at = slot * 2; i < n; i++, at += step) if (P[at] === P[at + 1]) { valid ??= new Uint8Array(n).fill(1); valid[i] = 0; }
    return valid;
  }
  const seen = new Map<string, boolean>();
  for (let i = 0, at = slot * 2; i < n; i++, at += step) {
    const s = utf8(r.b, P[at]!, P[at + 1]!);
    let x = seen.get(s);
    if (x === undefined) { x = isNull(s); if (seen.size < 1000) seen.set(s, x); }
    if (x) { valid ??= new Uint8Array(n).fill(1); valid[i] = 0; }
  }
  return valid;
}

const cells = (r: Rows, slot: number, isNull: IsNull): Cells => ({ b: r.b, P: r.P, base: slot * 2, step: r.stride * 2, n: r.n, valid: validityOf(r, slot, isNull), ascii: r.ascii });

/** Builds the parser for one column. A type CSV does not support fails when the first batch is read, as in arrow. */
function columnReader(type: DataType, column: number, slot: number, isNull: IsNull): Column {
  if (type.kind === 'Null') return (r) => Vector.nulls(type, r.n);
  if (type.kind === 'Utf8' || type.kind === 'Utf8View' || (type.kind === 'Dictionary' && type.value.kind === 'Utf8')) {
    const col = new StringColumn(type, type.kind === 'Dictionary');
    return (r) => col.read(cells(r, slot, isNull));
  }
  const parse = type.kind === 'Duration' || type.kind === 'Interval' ? null : cellParser(type);
  if (parse === null) return () => { throw arrowErr(`Parser error: Unsupported data type ${debugType(type)}`); };
  const name = type.kind === 'Time32' || type.kind === 'Time64' ? typeToString(type) : type.kind;
  return (r) => parse(cells(r, slot, isNull), (text, i, why) => (type.kind === 'Timestamp' ? arrowErr(`Parser error: Error parsing column ${column} at line ${r.line + i}: Parser error: ${why}`) : badValue(r, text, name, column, i)));
}

// Small pieces keep the copy into the scanner's buffer within the CPU cache.
const PIECE = 1 << 16;

/** Reads the records of a CSV file into batches of `batchSize` rows (8192 by default). */
export async function* readCsv(chunks: Chunks, schema: Schema, options: CsvReadOptions = {}): AsyncGenerator<RecordBatch> {
  const batchSize = Math.max(1, options.batchSize ?? 8192), projection = options.projection ?? schema.fields.map((_, i) => i), isNull = nullTest(options.nullRegex);
  const scan = new Scanner(dialectOf(options), schema.fields.length, projection, options.truncatedRows ?? false);
  const out = options.projection === undefined ? schema : schema.project([...projection]);
  const columns = projection.map((c) => columnReader(schema.fields[c]!.type, c, scan.slot(c), isNull));
  let skip = options.hasHeader !== false, line = skip ? 1 : 0;
  const batch = (): RecordBatch => {
    const ascii = scan.settle(), rows: Rows = { b: scan.buf, P: scan.P, stride: scan.stride, n: scan.rows, ascii, scan, line };
    const vectors = columns.map((f) => f(rows));
    for (const [i, v] of vectors.entries()) if (!out.fields[i]!.nullable && v.nullCount > 0) throw arrowErr(`Invalid argument error: Column '${out.fields[i]!.name}' is declared as non-nullable but contains null values`);
    line += scan.rows;
    const b = new RecordBatch(out, vectors, scan.rows);
    scan.clear();
    return b;
  };
  const checkHeader = (): void => {
    if (scan.rows === 0) return;
    const names = schema.names(), ascii = scan.settle(), rows: Rows = { b: scan.buf, P: scan.P, stride: scan.stride, n: scan.rows, ascii, scan, line: 0 };
    for (const c of projection) {
      const found = columnReader(D.Utf8, c, scan.slot(c), isNull)(rows).get(0), at = names.indexOf(String(found));
      if (at >= 0 && at !== c && names.indexOf(names[c]!) === c) throw planErr(`Column ${c + 1} of the file is called ${JSON.stringify(found)}, but the schema has ${JSON.stringify(names[c])} there. The columns of a schema must be in the order of the file`);
    }
  };
  function* ready(): Generator<RecordBatch> {
    for (;;) {
      if (skip) { if (!scan.scan(1)) return; skip = false; if (options.checkHeader === true) checkHeader(); scan.clear(); }
      if (!scan.scan(batchSize)) return;
      if (scan.rows === 0) return;
      yield batch();
    }
  }
  for await (const chunk of chunks) for (let at = 0; at < chunk.length; at += PIECE) { scan.append(chunk.subarray(at, at + PIECE)); yield* ready(); }
  scan.final = true;
  yield* ready();
}

const INFER: readonly RegExp[] = [
  /^(true|false)$/i, /^[+-]?\d+$/, /^[+-]?((\d*\.\d+|\d+\.\d*)([eE][-+]?\d+)?|\d+([eE][-+]?\d+))$/, /^\d{4}-\d\d-\d\d$/,
  /^\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:[^\d.].*)?$/, /^\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d\.\d{1,3}(?:[^\d].*)?$/,
  /^\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d\.\d{1,6}(?:[^\d].*)?$/, /^\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d\.\d{1,9}(?:[^\d].*)?$/,
];
const TEXT = 1 << 8;
/** A bit for the narrowest type a value has. */
function typeBit(s: string): number {
  if (s.startsWith('"')) return TEXT;
  const m = INFER.findIndex((r) => r.test(s));
  if (m === 1 && s.length >= 19) { const v = parseInteger(s); return v === null || !fitsInt(D.Int64, v) ? TEXT : 2; }
  if (m >= 0) return 1 << m;
  return s === 'NaN' || s === 'nan' || s === 'inf' || s === '-inf' ? 4 : TEXT;
}
function typeOfBits(bits: number): DataType {
  switch (bits) {
    case 0: return D.Null;
    case 1: return D.Boolean;
    case 2: return D.Int64;
    case 4: case 6: return D.Float64;
    default:
      if ((bits & ~0xf8) !== 0) return D.Utf8;
      return bits & 128 ? D.Timestamp('Nanosecond', null) : bits & 64 ? D.Timestamp('Microsecond', null) : bits & 32 ? D.Timestamp('Millisecond', null) : bits & 16 ? D.Timestamp('Second', null) : D.Date32;
  }
}

/** Pieces of exactly `size` bytes, however the input is cut. Only the last is shorter. */
async function* evenPieces(chunks: Chunks, size: number): AsyncGenerator<Uint8Array> {
  let part: Uint8Array[] = [], have = 0;
  for await (const chunk of chunks) for (let at = 0; at < chunk.length;) {
    const c = chunk.subarray(at, at + size - have);
    at += c.length;
    part.push(c);
    have += c.length;
    if (have === size) { yield joinBytes(part); part = []; have = 0; }
  }
  if (have > 0) yield joinBytes(part);
}
/** Cuts the input after newlines that are not inside quotes, as DataFusion does before it infers a schema. */
async function* delimitedPieces(chunks: Chunks, size: number): AsyncGenerator<Uint8Array> {
  let rest: Uint8Array[] = [], quoted = false, escaped = false;
  for await (const c of evenPieces(chunks, size)) {
    let first = -1, last = -1;
    for (let i = 0; i < c.length; i++) {
      const x = c[i]!;
      if (escaped) escaped = false;
      else if (x === 92) escaped = true;
      else if (x === 34) quoted = !quoted;
      else if (x === LF && !quoted) { if (first < 0) first = i + 1; last = i + 1; }
    }
    if (last < 0) { rest.push(c); continue; }
    if (rest.length > 0) { rest.push(c.subarray(0, first)); yield joinBytes(rest); if (last > first) yield c.subarray(first, last); }
    else yield c.subarray(0, last);
    rest = last < c.length ? [c.subarray(last)] : [];
  }
  if (rest.length === 0) return;
  if (quoted || escaped) {
    const e = new DataFusionError('EXTERNAL', `Generic LineDelimiter error: encountered ${quoted ? 'unterminated string' : 'trailing escape character'}`);
    e.message = `Object Store error: ${e.detail}`;
    throw e;
  }
  yield joinBytes(rest);
}

/** Infers one piece: names, a set of type bits per column and the number of records read. */
function inferPiece(b: Uint8Array, d: Dialect, header: boolean, flexible: boolean, isNull: IsNull, max: number): { names: string[]; types: DataType[]; rows: number } {
  let p = b[0] === 0xef && b[1] === 0xbb && b[2] === 0xbf ? 3 : 0, width = -1, line = 1, counted = 0;
  const text = isUtf8(b);
  const next = (): string[] | null => {
    const from = p, r = nextRecord(b, p, b.length, d);
    if (r === null) return null;
    p = r.next;
    const at = (): number => { for (; counted < from; counted++) if (b[counted] === LF) line++; return line; };
    if (width < 0) width = r.fields.length;
    else if (width !== r.fields.length && !flexible) throw csvErr(`Encountered unequal lengths between records on CSV file. Expected ${width} records, found ${r.fields.length} records at line ${at()}`);
    if (!text) for (const [i, f] of r.fields.entries()) if (!isUtf8(f)) {
      let k = 0;
      while (isUtf8(f.subarray(0, k + 1)) || [2, 3, 4].some((n) => k + n <= f.length && isUtf8(f.subarray(0, k + n)))) k++;
      throw csvErr(`Encountered UTF-8 error while reading CSV file: invalid utf-8: invalid UTF-8 in field ${i} near byte index ${k} at line ${at()}`);
    }
    return r.fields.map((f) => utf8(f));
  };
  const first = next() ?? [], names = header ? first : first.map((_, i) => `column_${i + 1}`), bits = new Int32Array(names.length);
  let rows = 0;
  for (let r = !header ? (first.length > 0 ? first : null) : max > 0 ? next() : null; r !== null && rows < max; r = rows < max ? next() : null) {
    rows++;
    for (let i = 0; i < Math.min(r.length, bits.length); i++) { const s = r[i]!; if (isNull === null ? s !== '' : !isNull(s)) bits[i]! |= typeBit(s); }
  }
  return { names, types: Array.from(bits, typeOfBits), rows };
}

/** Infers the names and types of the columns from up to `maxRows` records (1000 by default). With 0 every column is text. */
export async function inferCsvSchema(chunks: Chunks, options: CsvInferOptions = {}, maxRows = 1000): Promise<{ schema: Schema; rows: number }> {
  // The terminator option does not take part in inference.
  const d = { ...dialectOf(options), terminator: -1 }, isNull = nullTest(options.nullRegex), flexible = options.truncatedRows ?? false;
  let left = maxRows, record = 0;
  const names: string[] = [], seen: Map<string, DataType>[] = [];
  for await (const piece of delimitedPieces(chunks, options.chunkSize ?? 8192)) {
    record++;
    const r = inferPiece(piece, d, record === 1 && options.hasHeader !== false, flexible, isNull, left);
    left -= r.rows;
    // Nothing but blank lines and comments.
    if (record > 1 && r.types.length === 0) continue;
    if (record > 1 && r.types.length !== names.length && !flexible) throw execErr(`Encountered unequal lengths between records on CSV file whilst inferring schema. Expected ${names.length} fields, found ${r.types.length} fields at record ${record}`);
    for (const [i, t] of r.types.entries()) {
      const known = i < names.length;
      if (!known) { names.push(r.names[i]!); seen.push(new Map()); }
      if (t.kind !== 'Null' && (known || r.rows > 0)) seen[i]!.set(typeToString(t), t);
    }
    if (left === 0) break;
  }
  const fields = names.map((name, i) => {
    const types = [...seen[i]!.values()];
    const type = types.length === 0 ? (maxRows === 0 ? D.Utf8 : D.Null) : types.length === 1 ? types[0]! : types.length === 2 && types.every((t) => t.kind === 'Int64' || t.kind === 'Float64') ? D.Float64 : D.Utf8;
    return new Field(name, type);
  });
  return { schema: new Schema(fields), rows: maxRows - left };
}

/** Which values get quotes: only those that need them, all, all but numbers, or none. */
export type CsvQuoteStyle = 'Necessary' | 'Always' | 'NonNumeric' | 'Never';
/** How a CSV file is written. */
export interface CsvWriteOptions {
  hasHeader?: boolean;
  delimiter?: string;
  quote?: string;
  /** Used when `doubleQuote` is off. A backslash by default. */
  escape?: string | null;
  /** Writes a quote inside a value as two quotes. On by default. */
  doubleQuote?: boolean;
  quoteStyle?: CsvQuoteStyle;
  ignoreLeadingWhitespace?: boolean;
  ignoreTrailingWhitespace?: boolean;
  dateFormat?: string | null;
  datetimeFormat?: string | null;
  timestampFormat?: string | null;
  timestampTzFormat?: string | null;
  timeFormat?: string | null;
  nullValue?: string | null;
}

/** Turns batches into the text of a CSV file. */
export class CsvWriter {
  private readonly schema: Schema;
  private readonly format: FormatOptions;
  private readonly delimiter: string;
  private readonly quote: string;
  private readonly inner: string;
  private readonly escape: string;
  /** Characters that only occur within quotes. */
  private readonly special: string;
  private readonly style: CsvQuoteStyle;
  private readonly needs: RegExp;
  private readonly trim: ((s: string) => string) | null;
  private header: boolean;
  constructor(schema: Schema, options: CsvWriteOptions = {}) {
    this.schema = schema;
    this.format = {
      ...DEFAULT_FORMAT, null: options.nullValue ?? '', durationFormat: 'iso8601', dateFormat: options.dateFormat ?? null, datetimeFormat: options.datetimeFormat ?? null,
      timestampFormat: options.timestampFormat ?? null, timestampTzFormat: options.timestampTzFormat ?? null, timeFormat: options.timeFormat ?? null,
    };
    const ch = (s: string | null | undefined, name: string, d: number): string => String.fromCharCode(byteOf(s, name, d));
    this.delimiter = ch(options.delimiter, 'delimiter', 44);
    this.quote = ch(options.quote, 'quote', 34);
    this.escape = ch(options.escape, 'escape', 92);
    this.inner = (options.doubleQuote ?? true) ? this.quote + this.quote : this.escape + this.quote;
    this.style = options.quoteStyle ?? 'Necessary';
    const set = (s: string): string => s.replace(/[\\\]^-]/g, '\\$&');
    // An escape character that is in use would change what comes after it.
    this.special = this.delimiter + this.quote + (options.doubleQuote ?? true ? '' : this.escape);
    this.needs = new RegExp(`[${set(this.special)}\r\n]`);
    const lead = options.ignoreLeadingWhitespace ?? false, tail = options.ignoreTrailingWhitespace ?? false;
    // Rust trims Unicode White_Space, which has U+0085 but not U+FEFF.
    this.trim = !lead && !tail ? null : (s) => { if (lead) s = s.replace(/^[\p{White_Space}]+/u, ''); return tail ? s.replace(/[\p{White_Space}]+$/u, '') : s; };
    this.header = options.hasHeader ?? true;
  }
  /** One value as it appears in the file. */
  private cell(s: string): string {
    const { style, quote } = this;
    if (style === 'Never') return s;
    if (style === 'Necessary' ? !this.needs.test(s) : style === 'NonNumeric' && isNumber(s)) return s;
    return quote + (s.includes(quote) ? s.replaceAll(quote, this.inner) : s) + quote;
  }
  private record(cells: string[]): string {
    // A lone empty value would read back as a blank line.
    if (cells.length === 1 && cells[0] === '') return `${this.quote}${this.quote}\n`;
    return cells.join(this.delimiter) + '\n';
  }
  /** The header line the first time, unless there is none. */
  private head(): string { if (!this.header) return ''; this.header = false; return this.record(this.schema.names().map((n) => this.cell(n))); }
  encode(batch: RecordBatch): Uint8Array {
    const head = this.head(), n = batch.numRows, { format, trim } = this;
    const columns = batch.columns.map((c, k) => {
      const type = c.type;
      if (isNested(valueType(type))) throw csvErr(`Nested type ${typeToString(type)} is not supported in CSV`);
      const f = formatter(type, format), text = trim !== null && isString(type), nul = this.cell(text ? trim!(format.null) : format.null);
      const safe = this.style === 'Necessary' && this.bare(type), value = (v: Raw): string => (v === null ? nul : safe ? f(v) : this.cell(text ? trim!(f(v)) : f(v)));
      const out = new Array<string>(n);
      let i = 0;
      try {
        if (c.dict !== null && c.dict.length <= n) {
          const cells: string[] = [];
          for (; i < n; i++) out[i] = c.isValid(i) ? (cells[c.codes![i]!] ??= value(c.get(i))) : nul;
        } else for (; i < n; i++) out[i] = value(c.get(i));
      } catch (e) { throw csvErr(`Error processing row ${i + 1}, col ${k + 1}: ${(e as Error).message.replace(/^Arrow error: /, '')}`); }
      return out;
    });
    const { delimiter } = this, first = columns[0] ?? [], width = columns.length;
    let lines = head;
    if (width < 2) for (let i = 0; i < n; i++) lines += this.record(columns.map((c) => c[i]!));
    else for (let i = 0; i < n; i++) { let line = first[i]!; for (let k = 1; k < width; k++) line += delimiter + columns[k]![i]!; lines += line + '\n'; }
    return Buffer.from(lines);
  }
  /** Whether values of a type never need quotes. */
  private bare(t: DataType): boolean {
    const { special, format: f } = this;
    switch (valueType(t).kind) {
      case 'Utf8': case 'LargeUtf8': case 'Utf8View': case 'Interval': case 'Duration': return false;
      default: return !/[\w.:+-]/.test(special) && f.dateFormat === null && f.datetimeFormat === null && f.timestampFormat === null && f.timestampTzFormat === null && f.timeFormat === null;
    }
  }
  /** The header, when nothing was written before. */
  finish(): Uint8Array { return Buffer.from(this.head()); }
}
/** What the `csv` crate leaves without quotes: anything Rust parses as a number. */
const isNumber = (s: string): boolean => /^[+-]?((\d+\.?\d*|\.\d+)([eE][+-]?\d+)?|inf|infinity|nan)$/i.test(s);
