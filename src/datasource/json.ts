/* JSON reading, schema inference and writing. Ported from Apache Arrow (Apache-2.0). */
import { isAscii, isUtf8 } from 'node:buffer';
import { DataType as D, Field, NO_META, Schema, debugStr, isList, isTemporal, mapKeyField, mapValueField, typeToString, type DataType, type StructType } from '../arrow/datatype.ts';
import { NO_DATA, Vector, elementField, take, type Raw } from '../arrow/vector.ts';
import { RecordBatch } from '../arrow/batch.ts';
import { DEFAULT_FORMAT, formatter, toHex, type FormatOptions } from '../arrow/display.ts';
import { eqRaw } from '../arrow/compare.ts';
import { fitsInt } from '../arrow/cast.ts';
import { norm, parseFloatStrict, parseInteger, rustFloatDebug } from '../util/num.ts';
import { DataFusionError, arrowErr } from '../util/errors.ts';
import { ByteQueue, type Chunks } from '../util/bytequeue.ts';
import { StringColumn, asBuffer, cellParser, debugType, readFloats, readInts, textAt, type Cells } from './textparse.ts';

/** How a JSON file is laid out. */
export interface JsonOptions {
  /** One object per line, the default. Otherwise the file is one array of objects. */
  newlineDelimited?: boolean;
}
/** Shared by schema inference and record decoding. */
export interface JsonInputOptions extends JsonOptions {
  /** Check the array and the syntax of all fields, including across chunks. Session reads enable this for array files. */
  strictArray?: boolean;
  /** Preserve integer-only fields through the signed 128-bit range. Use the same setting for inference and decoding. */
  wideIntegers?: boolean;
}
/** What to read of a JSON file. */
export interface JsonReadOptions extends JsonInputOptions {
  /** Columns to read, as positions in the schema. */
  projection?: readonly number[];
  batchSize?: number;
}

const JSON_ERROR = 'Json error: ';
const jsonErr = (m: string): DataFusionError => arrowErr(JSON_ERROR + m);
const WIDE_INTEGER = D.Decimal256(39, 0);
const SIGN_BIT = 1n << 127n;
/** Limit the work of converting arbitrarily long tokens and check the asymmetric signed bounds. */
function checkedInteger(text: string): bigint {
  const value = text.length > 40 ? null : BigInt(text);
  if (value === null || value < -SIGN_BIT || value >= SIGN_BIT) throw jsonErr('Integer outside the signed 128-bit range');
  return value;
}
const isSpace = (c: number): boolean => c === 32 || c === 10 || c === 13 || c === 9;

/** Apache DataFusion's permissive framing for the low-level reader. */
async function* arrayLines(chunks: Chunks): AsyncGenerator<Uint8Array> {
  let state = 0, depth = 0, quoted = false, escaped = false;
  for await (const chunk of chunks) {
    const out = new Uint8Array(chunk.length);
    let o = 0;
    for (let i = 0; i < chunk.length && state < 2; i++) {
      const c = chunk[i]!;
      if (state === 0) { if (c === 91) state = 1; continue; }
      if (quoted) { if (escaped) escaped = false; else if (c === 92) escaped = true; else if (c === 34) quoted = false; out[o++] = c; continue; }
      if (c === 34) quoted = true;
      else if (c === 123 || c === 91) depth++;
      else if (c === 93 && depth === 0) { state = 2; break; }
      else if (c === 125 || c === 93) depth--;
      else if (depth === 0) { if (c === 44) { out[o++] = 10; continue; } if (isSpace(c) || c === 12) continue; }
      out[o++] = c;
    }
    if (o > 0) yield out.subarray(0, o);
    if (state === 2) return;
  }
}

/** Keep one object per line for inference, even when the source uses indentation.
 * Only the enclosing array is removed. Numbers and escapes stay in their original bytes. */
async function* arrayObjects(chunks: Chunks): AsyncGenerator<Uint8Array> {
  let state: 'start' | 'first' | 'next' | 'separator' | 'end' = 'start';
  let quoted = false, escaped = false, offset = 0, bom = 0;
  const closing: number[] = [];
  const fail = (reason: string): never => { throw jsonErr(`Invalid JSON array at byte ${offset}: ${reason}`); };
  for await (const chunk of chunks) {
    // The comma between objects pays for the preceding newline, except at a chunk boundary.
    const out = new Uint8Array(chunk.length + 1);
    let n = 0, complete = 0;
    try {
      for (let i = 0; i < chunk.length; i++) {
        const c = chunk[i]!;
        offset++;
        if (quoted) {
          if (c < 32) fail('unescaped control character in string');
          if (escaped) escaped = false;
          else if (c === 92) escaped = true;
          else if (c === 34) quoted = false;
        } else if (closing.length) {
          if (c === 34) quoted = true;
          else if (c === 123 || c === 91) closing.push(c === 123 ? 125 : 93);
          else if (c === 125 || c === 93) {
            if (c !== closing.pop()) fail('mismatched closing delimiter');
          } else if (c === 10 || c === 13) {
            out[n++] = 32;
            continue;
          }
        } else {
          if (offset === 1 && c === 0xef) { bom = 1; continue; }
          if (bom) {
            if (c !== (bom === 1 ? 0xbb : 0xbf)) fail('invalid UTF-8 byte order mark');
            bom = bom === 1 ? 2 : 0;
            continue;
          }
          if (isSpace(c)) continue;
          if (state === 'start') {
            if (c !== 91) fail('expected "["');
            state = 'first';
            continue;
          }
          if (state === 'end') fail('trailing data');
          if (c === 93 && state !== 'next') { state = 'end'; continue; }
          if (state === 'separator') {
            if (c !== 44) fail('expected "," or "]"');
            state = 'next';
            continue;
          }
          if (c !== 123) fail('expected an object');
          closing.push(125);
          state = 'separator';
        }
        out[n++] = c;
        if (!closing.length) { out[n++] = 10; complete = n; }
      }
    } catch (error) {
      // A caller sampling earlier records sees the same prefix regardless of chunk size.
      if (complete) yield out.subarray(0, complete);
      throw error;
    }
    if (n) yield out.subarray(0, n);
  }
  if (state !== 'end') fail('unexpected end of input');
}

function recordChunks(chunks: Chunks, options: JsonInputOptions): Chunks {
  if (options.newlineDelimited !== false) return chunks;
  return options.strictArray ? arrayObjects(chunks) : arrayLines(chunks);
}

// --------------------------------------------------------------------------------------------------------------- reading

const NULL = 0, TRUE = 1, FALSE = 2, STRING = 3, NUMBER = 4, OBJECT = 5, OBJECT_END = 6, LIST = 7, LIST_END = 8;
const LITERAL: Record<number, [Uint8Array, string, number]> = { 110: [Buffer.from('null'), 'null', NULL], 116: [Buffer.from('true'), 'true', TRUE], 102: [Buffer.from('false'), 'false', FALSE] };

/** The values of a batch of records in the order of the text. */
interface Tape {
  wideIntegers: boolean;
  b: Uint8Array;
  ascii: boolean;
  kind: Uint8Array;
  /** Where the text of a string or number starts and ends in `b`. For the start of a container, `e` is the element that ends it. */
  s: Int32Array;
  e: Int32Array;
}

/** Splits records into the elements of a tape. */
class Scanner {
  kind = new Uint8Array(1024);
  s = new Int32Array(1024);
  e = new Int32Array(1024);
  /** Element 0 is a null that stands for missing fields. */
  private n = 1;
  /** First element of each record. */
  readonly rows: Int32Array;
  count = 0;
  /** End of the last complete record. */
  pos = 0;
  /** What was being read when the text ended. */
  private state = '';
  /** Decoded text of the strings with escapes. They are kept as `-1 - offset` until the end of the batch. */
  private side: Uint8Array = new Uint8Array(1024);
  private sideEnd = 0;
  private stack = new Int32Array(64);
  private readonly strict: boolean;
  private readonly wideIntegers: boolean;
  constructor(batchSize: number, strict: boolean, wideIntegers: boolean) { this.rows = new Int32Array(batchSize); this.strict = strict; this.wideIntegers = wideIntegers; }

  /** Reads records until the batch is full or the text ends. Gives the number of bytes it wants to see, or 0 when it has enough. */
  scan(b: Uint8Array, final: boolean): number {
    const end = b.length;
    let p = this.pos;
    while (this.count < this.rows.length) {
      while (p < end && isSpace(b[p]!)) p++;
      this.pos = p;
      if (p >= end) return final ? 0 : p + 1;
      const mark = this.n, side = this.sideEnd, next = this.record(b, p, end);
      if (next < 0) {
        if (final) throw jsonErr(`Truncated record whilst reading ${this.state}`);
        this.n = mark;
        this.sideEnd = side;
        // Records are read again from their start, so ask for much more when they are long.
        return end + Math.max(1, end - p);
      }
      this.rows[this.count++] = mark;
      p = next;
    }
    this.pos = p;
    return 0;
  }
  private grow(): void {
    const n = this.kind.length * 2, k = new Uint8Array(n), s = new Int32Array(n), e = new Int32Array(n);
    k.set(this.kind); s.set(this.s); e.set(this.e);
    this.kind = k; this.s = s; this.e = e;
  }
  /** Reads one value. Gives the position after it, or -1 when the text ends before. */
  private record(b: Uint8Array, p: number, end: number): number {
    let { kind, s, e, n, stack } = this, depth = 0, c = 0, inObject = false, limit = kind.length - 3;
    const stop = (state: string): number => { this.state = state; return -1; };
    value: for (;;) {
      while (p < end && ((c = b[p]!) === 32 || c === 10 || c === 13 || c === 9)) p++;
      if (p >= end) return stop('value');
      if (n >= limit) { this.n = n; this.grow(); ({ kind, s, e } = this); limit = kind.length - 3; }
      c = b[p]!;
      if (c === 34) {
        const from = ++p;
        while (p < end && (c = b[p]!) !== 34 && c !== 92) p++;
        if (p >= end) return stop('string');
        kind[n] = STRING;
        s[n] = from;
        e[n] = p;
        if (c === 92) { s[n] = -1 - this.sideEnd; p = this.unescape(b, from, p, end); if (p < 0) return -1; e[n] = -1 - this.sideEnd; }
        n++;
        p++;
      } else if (c === 45 || (c >= 48 && c <= 57)) {
        const from = p++;
        while (p < end && (((c = b[p]!) >= 48 && c <= 57) || c === 46 || c === 45 || c === 101 || c === 69 || c === 43)) p++;
        if (p >= end) return stop('number');
        if (this.strict) {
          const token = textAt(b, from, p);
          if (!/^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/.test(token) || !Number.isFinite(Number(token)))
            throw jsonErr('Invalid JSON array: invalid number');
        }
        // The sample may end before this token. Decimal256(39, 0) also admits values outside Int128.
        if (this.wideIntegers && p - from >= 39) {
          const token = textAt(b, from, p);
          if (/^-?\d+$/.test(token)) checkedInteger(token);
        }
        kind[n] = NUMBER;
        s[n] = from;
        e[n++] = p;
      } else if (c === 123 || c === 91) {
        inObject = c === 123;
        kind[n] = inObject ? OBJECT : LIST;
        if (depth === stack.length) { const x = new Int32Array(depth * 2); x.set(stack); this.stack = stack = x; }
        stack[depth++] = n++;
        p++;
      } else {
        const lit = LITERAL[c];
        if (lit === undefined) throw unexpected(c, 'parsing value');
        for (const x of lit[0]) { if (p >= end) return stop(lit[1]); if (b[p] !== x) throw unexpected(b[p]!, 'parsing literal'); p++; }
        kind[n++] = lit[2];
      }
      // Arrow accepts optional commas. Checked arrays require one between consecutive entries.
      for (;;) {
        if (depth === 0) { this.n = n; return p; }
        if (this.strict) {
          while (p < end && isSpace(b[p]!)) p++;
          if (p < end && n > stack[depth - 1]! + 1 && b[p] !== (inObject ? 125 : 93)) {
            if (b[p++] !== 44) throw jsonErr('Invalid JSON array: expected a comma');
            while (p < end && isSpace(b[p]!)) p++;
            if (b[p] === (inObject ? 125 : 93)) throw jsonErr('Invalid JSON array: trailing comma');
          }
        } else {
          while (p < end && ((c = b[p]!) === 44 || c === 32 || c === 10 || c === 13 || c === 9)) p++;
        }
        if (p >= end) return stop(inObject ? 'object' : 'list');
        c = b[p]!;
        if (c !== (inObject ? 125 : 93)) break;
        p++;
        const start = stack[--depth]!;
        e[start] = n;
        if (n >= limit) { this.n = n; this.grow(); ({ kind, s, e } = this); limit = kind.length - 3; }
        kind[n++] = inObject ? OBJECT_END : LIST_END;
        inObject = depth > 0 && kind[stack[depth - 1]!] === OBJECT;
      }
      if (!inObject) continue value;
      if (c !== 34) throw unexpected(c, 'parsing object');
      if (n >= limit) { this.n = n; this.grow(); ({ kind, s, e } = this); limit = kind.length - 3; }
      const from = ++p;
      while (p < end && (c = b[p]!) !== 34 && c !== 92) p++;
      if (p >= end) return stop('string');
      kind[n] = STRING;
      s[n] = from;
      e[n] = p;
      if (c === 92) { s[n] = -1 - this.sideEnd; p = this.unescape(b, from, p, end); if (p < 0) return -1; e[n] = -1 - this.sideEnd; }
      n++;
      p++;
      while (p < end && isSpace(b[p]!)) p++;
      if (p >= end) return stop('colon');
      if (b[p] !== 58) throw unexpected(b[p]!, 'parsing colon');
      p++;
    }
  }
  /** Decodes a string whose first escape is at `p`. Gives the position of the closing quote, or -1. */
  private unescape(b: Uint8Array, from: number, p: number, end: number): number {
    let { side, sideEnd: o } = this;
    const fit = (n: number): void => { if (o + n > side.length) { const x = new Uint8Array((o + n) * 2); x.set(side.subarray(0, o)); this.side = side = x; } };
    const stop = (state: string): number => { this.state = state; return -1; };
    const hex = (): number => {
      let v = 0;
      for (let k = 0; k < 4; k++, p++) {
        if (p >= end) return -1;
        const c = b[p]!, d = c >= 48 && c <= 57 ? c - 48 : (c | 32) >= 97 && (c | 32) <= 102 ? (c | 32) - 87 : -1;
        if (d < 0) throw unexpected(c, 'unicode escape');
        v = v * 16 + d;
      }
      return v;
    };
    for (;;) {
      fit(p - from);
      side.set(b.subarray(from, p), o);
      o += p - from;
      if (b[p] === 34) { this.sideEnd = o; return p; }
      if (++p >= end) return stop('escape');
      const c = b[p++]!, x = ESCAPES[c];
      fit(4);
      if (x !== undefined) side[o++] = x;
      else if (c !== 117) throw unexpected(c, 'parsing escape sequence');
      else {
        let v = hex();
        if (v < 0) return stop('unicode literal');
        if (v >= 0xd800 && v < 0xe000) {
          if (p >= end) return stop('unicode literal');
          if (b[p] !== 92) throw unexpected(b[p]!, 'parsing surrogate pair escape');
          if (++p >= end) return stop('unicode literal');
          if (b[p] !== 117) throw unexpected(b[p]!, 'parsing surrogate pair unicode');
          p++;
          const low = hex(), show = (y: number): string => `0x${y.toString(16).toUpperCase().padStart(2, '0')}`;
          if (low < 0) return stop('unicode literal');
          if (v >= 0xdc00 || low < 0xdc00 || low >= 0xe000) throw jsonErr(`Invalid UTF-16 surrogate pair. High: ${show(v)}, Low: ${show(low)}`);
          v = (v - 0xd800) * 1024 + low - 0xdc00 + 0x10000;
        }
        if (v < 0x80) side[o++] = v;
        else if (v < 0x800) { side[o++] = 0xc0 | (v >> 6); side[o++] = 0x80 | (v & 63); }
        else if (v < 0x10000) { side[o++] = 0xe0 | (v >> 12); side[o++] = 0x80 | ((v >> 6) & 63); side[o++] = 0x80 | (v & 63); }
        else { side[o++] = 0xf0 | (v >> 18); side[o++] = 0x80 | ((v >> 12) & 63); side[o++] = 0x80 | ((v >> 6) & 63); side[o++] = 0x80 | (v & 63); }
      }
      from = p;
      while (p < end && b[p] !== 34 && b[p] !== 92) p++;
      if (p >= end) return stop('string');
    }
  }
  /** The records so far, whose text starts at the start of `b`. */
  tape(b: Uint8Array): Tape {
    const { kind, s, e, n } = this, size = this.pos;
    let text = b.subarray(0, size);
    if (this.sideEnd > 0) {
      text = new Uint8Array(size + this.sideEnd);
      text.set(b.subarray(0, size));
      text.set(this.side.subarray(0, this.sideEnd), size);
      for (let i = 1; i < n; i++) if (kind[i] === STRING && s[i]! < 0) { s[i] = size - 1 - s[i]!; e[i] = size - 1 - e[i]!; }
    }
    const ascii = isAscii(text);
    if (!ascii && !isUtf8(text)) {
      const parts: Uint8Array[] = [];
      for (let i = 1; i < n; i++) if (kind[i] === STRING) parts.push(text.subarray(s[i], e[i]));
      throw jsonErr(isUtf8(Buffer.concat(parts)) ? 'Encountered truncated UTF-8 sequence' : 'Encountered non-UTF-8 data');
    }
    return { b: text, ascii, kind, s, e, wideIntegers: this.wideIntegers };
  }
  clear(): void { this.n = 1; this.count = 0; this.pos = 0; this.sideEnd = 0; }
}
const ESCAPES: Record<number, number> = { 34: 34, 92: 92, 47: 47, 98: 8, 102: 12, 110: 10, 114: 13, 116: 9 };
const unexpected = (c: number, whilst: string): DataFusionError => jsonErr(`Encountered unexpected '${String.fromCharCode(c)}' whilst ${whilst}`);

/** The element after a value. */
const after = (t: Tape, i: number): number => { const k = t.kind[i]!; return k === OBJECT || k === LIST ? t.e[i]! + 1 : i + 1; };
function mismatch(t: Tape, i: number, expected: string): DataFusionError {
  // Entries of objects are printed without commas between them, as arrow does.
  const to = t.kind[i]! >= OBJECT ? t.e[i]! : i, open: { object: boolean; count: number }[] = [];
  let out = '';
  for (let k = i; k <= to; k++) {
    const kind = t.kind[k]!, end = kind === OBJECT_END || kind === LIST_END, top = open.at(-1);
    if (end) { open.pop(); out += kind === OBJECT_END ? '}' : ']'; continue; }
    if (top !== undefined) { if (top.count > 0) out += top.object ? (top.count & 1 ? ': ' : '') : ', '; top.count++; }
    if (kind === OBJECT || kind === LIST) { open.push({ object: kind === OBJECT, count: 0 }); out += kind === OBJECT ? '{' : '['; } else {
      const text = kind === STRING || kind === NUMBER ? textAt(t.b, t.s[k]!, t.e[k]!) : '';
      out += kind === STRING ? `"${text}"` : kind === NUMBER ? text : kind === TRUE ? 'true' : kind === FALSE ? 'false' : 'null';
    }
  }
  return jsonErr(`expected ${expected} got ${out}`);
}

/** Makes a column of the elements at `pos`. */
type Decoder = (t: Tape, pos: Int32Array) => Vector;
const STRINGS = 1 << STRING, NUMBERS = 1 << NUMBER;

/** Validity, with a check that everything else is of a kind in the set `allowed`. `before` can report an error in the first `i` slots. */
function validity(t: Tape, pos: Int32Array, allowed: number, expected: string, nullable = true, before?: (i: number) => void): { valid: Uint8Array | null; seen: number } {
  const { kind } = t, n = pos.length;
  let valid: Uint8Array | null = null, seen = 0;
  for (let i = 0; i < n; i++) {
    const k = kind[pos[i]!]!;
    if (k === NULL && nullable) { valid ??= new Uint8Array(n).fill(1); valid[i] = 0; } else if ((allowed & (1 << k)) === 0) { before?.(i); throw mismatch(t, pos[i]!, expected); }
    seen |= 1 << k;
  }
  return { valid, seen };
}
function cellsAt(t: Tape, pos: Int32Array, valid: Uint8Array | null): Cells {
  const n = pos.length, P = new Int32Array(n * 2), { s, e } = t;
  for (let i = 0; i < n; i++) { const p = pos[i]!; P[i * 2] = s[p]!; P[i * 2 + 1] = e[p]!; }
  return { b: t.b, P, base: 0, step: 2, n, valid, ascii: t.ascii };
}
/** What Rust's cast from a double to an integer type gives, null when the number is out of range. */
function truncated(type: DataType, v: number): number | bigint | null {
  if (!Number.isFinite(v)) return null;
  const x = norm(BigInt(Math.trunc(v)));
  return fitsInt(type, x) ? x : null;
}

function primitive(type: DataType): Decoder {
  const parse = cellParser(type)!, name = typeToString(type), float = type.kind.startsWith('Float'), decimal = type.kind.startsWith('Decimal');
  const ints = type.kind === 'Date32' || type.kind === 'Time32' ? D.Int32 : /^U?Int/.test(type.kind) ? type : D.Int64;
  /** A number token as a count of the type's units. */
  const number = (text: string, wideIntegers: boolean): number | bigint => {
    const x = parseInteger(text);
    if (x !== null && fitsInt(ints, x)) return x;
    // Going through Float64 can round a negative overflow back to the minimum Int64.
    if (wideIntegers && x !== null) throw jsonErr(`failed to parse ${text} as ${name}`);
    const v = parseFloatStrict(text), y = v === null ? null : truncated(ints, v);
    if (y !== null) return y;
    throw jsonErr(`failed to parse ${text} as ${name}`);
  };
  const read: Decoder = (t, pos) => {
    const { valid, seen } = validity(t, pos, STRINGS | NUMBERS, decimal ? 'decimal' : 'primitive', true, (i) => { read(t, pos.subarray(0, i)); }), c = cellsAt(t, pos, valid), quoted = (i: number): boolean => t.kind[pos[i]!] === STRING;
    const bad = (text: string, i: number, why: string): DataFusionError => {
      if (why.endsWith('would overflow 64-bit signed nanoseconds')) return arrowErr(`Parser error: ${why}`);
      return jsonErr(`failed to parse ${quoted(i) ? `"${text}"` : text} as ${name}${why === '' ? '' : `: Parser error: ${why}`}`);
    };
    if (float) return readFloats(type, c, (text, i) => { const v = parseFloatStrict(text); if (v === null) throw bad(text, i, ''); return v; });
    if (decimal) return parse(c, bad);
    const numeric = (text: string): number | bigint => number(text, t.wideIntegers);
    if ((seen & STRINGS) === 0) return readInts(ints, c, numeric).withType(type);
    return parse(c, bad, (seen & NUMBERS) === 0 ? undefined : (i) => (quoted(i) ? null : numeric));
  };
  return read;
}
const boolean: Decoder = (t, pos) => {
  const { valid } = validity(t, pos, (1 << TRUE) | (1 << FALSE), 'boolean'), out = new Uint8Array(pos.length);
  for (let i = 0; i < out.length; i++) if (t.kind[pos[i]!] === TRUE) out[i] = 1;
  return new Vector(D.Boolean, out.length, out, valid);
};
function strings(type: DataType): Decoder {
  const column = new StringColumn(type);
  return (t, pos) => column.read(cellsAt(t, pos, validity(t, pos, STRINGS, 'string').valid));
}
function binary(type: DataType): Decoder {
  return (t, pos) => {
    const { valid } = validity(t, pos, STRINGS, 'binary data encoded as string'), digit = (c: number): number => (c >= 48 && c <= 57 ? c - 48 : (c | 32) >= 97 && (c | 32) <= 102 ? (c | 32) - 87 : -1);
    const out = Array.from(pos, (p, i) => {
      if (valid !== null && valid[i] === 0) return new Uint8Array(0);
      const s = t.s[p]!, n = t.e[p]! - s, x = new Uint8Array((n + 1) >> 1);
      for (let k = 0; k < n; k++) {
        const d = digit(t.b[s + k]!);
        if (d < 0) throw jsonErr(`invalid hex encoding in binary data: invalid digit 0x${t.b[s + k]!.toString(16).padStart(2, '0')} at position ${k}`);
        x[k >> 1] = x[k >> 1]! * 16 + d;
      }
      if (type.kind === 'FixedSizeBinary' && x.length !== type.size) throw arrowErr('Invalid argument error: Byte slice does not have the same length as FixedSizeBinaryBuilder value lengths');
      return x;
    });
    return new Vector(type, pos.length, out, valid);
  };
}

/** A list of positions that grows. */
class Positions {
  private buf = new Int32Array(1024);
  length = 0;
  push(p: number): void {
    if (this.length === this.buf.length) { const x = new Int32Array(this.length * 2); x.set(this.buf); this.buf = x; }
    this.buf[this.length++] = p;
  }
  get(): Int32Array { return this.buf.subarray(0, this.length); }
}

function list(type: DataType, nullable: boolean): Decoder {
  const item = elementField(type), child = decoder(item.type, item.nullable), size = type.kind === 'FixedSizeList' ? type.size : -1;
  return (t, pos) => {
    const valid = validity(t, pos, 1 << LIST, '[', nullable).valid, n = pos.length, offsets = new Int32Array(n + 1), at = new Positions();
    for (let i = 0; i < n; i++) {
      const p = pos[i]!;
      if (valid === null || valid[i] === 1) for (let k = p + 1, end = t.e[p]!; k < end; k = after(t, k)) at.push(k);
      else for (let k = 0; k < size; k++) at.push(0);
      offsets[i + 1] = at.length;
      const count = at.length - offsets[i]!;
      if (size >= 0 && count !== size) throw jsonErr(`Incorrect number of elements for FixedSizeList, expected ${size} but got ${count}`);
    }
    const values = child(t, at.get());
    if (!item.nullable && values.nullCount > 0) throw arrowErr(`Invalid argument error: Non-nullable field of ${size < 0 ? `${type.kind}Array` : 'FixedSizeListArray'} ${debugStr(item.name)} ${size < 0 ? 'cannot contain nulls' : 'contains unmasked nulls'}`);
    return Vector.list(type, offsets, values, valid);
  };
}
function map(type: Extract<DataType, { kind: 'Map' }>, nullable: boolean): Decoder {
  if (type.sorted) throw arrowErr('Not yet implemented: Decoding MapArray with sorted fields');
  const key = mapKeyField(type), value = mapValueField(type), keys = decoder(key.type, key.nullable), values = decoder(value.type, value.nullable);
  return (t, pos) => {
    const valid = validity(t, pos, 1 << OBJECT, '{', nullable).valid, n = pos.length, offsets = new Int32Array(n + 1), kp = new Positions(), vp = new Positions();
    for (let i = 0; i < n; i++) {
      const p = pos[i]!;
      if (valid === null || valid[i] === 1) for (let k = p + 1, end = t.e[p]!; k < end; k = after(t, k + 1)) { kp.push(k); vp.push(k + 1); }
      offsets[i + 1] = kp.length;
    }
    const k = keys(t, kp.get()), v = values(t, vp.get());
    for (const [f, x] of [[key, k], [value, v]] as const) if (!f.nullable && x.nullCount > 0) throw arrowErr(`Invalid argument error: Found unmasked nulls for non-nullable StructArray field ${debugStr(f.name)}`);
    return Vector.list(type, offsets, Vector.struct(type.entries.type as StructType, [k, v], kp.length), valid);
  };
}
function runs(type: Extract<DataType, { kind: 'RunEndEncoded' }>, nullable: boolean): Decoder {
  const values = type.values.nullable && nullable, child = decoder(type.values.type, values);
  return (t, pos) => {
    if (pos.length === 0) return Vector.empty(type);
    const flat = child(t, pos), codes = new Int32Array(pos.length), starts = [0];
    if (!values && flat.nullCount > 0) throw jsonErr('Encountered nulls in non-nullable values of RunEndEncoded');
    for (let i = 1; i < codes.length; i++) { if (!eqRaw(flat.get(i - 1), flat.get(i))) starts.push(i); codes[i] = starts.length - 1; }
    if (type.runEnds.type.kind === 'Int16') for (const x of [...starts.slice(1), codes.length]) if (x > 32767) throw jsonErr(`Run end value ${x} exceeds Int16 range`);
    return Vector.encoded(type, codes, take(flat, Int32Array.from(starts)));
  };
}
const showField = (f: Field): string => `Field { ${debugStr(f.name)}: ${f.nullable ? 'nullable ' : ''}${typeToString(f.type)}${f.metadata === NO_META || Object.keys(f.metadata).length === 0 ? '' : `, metadata: {${Object.entries(f.metadata).map(([k, v]) => `${debugStr(k)}: ${debugStr(v)}`).join(', ')}}`} }`;

function struct(type: StructType, nullable: boolean): Decoder {
  const { fields } = type, children = fields.map((f) => decoder(f.type, f.nullable || nullable)), index = new Map<string, number>();
  for (const [i, f] of fields.entries()) if (!index.has(f.name)) index.set(f.name, i);
  // Objects mostly have the same keys in the same order: remember the key and the field of every place.
  const lastKey: Uint8Array[] = [], lastField: number[] = [];
  return (t, pos) => {
    const valid = validity(t, pos, 1 << OBJECT, '{', nullable).valid, n = pos.length, at = new Int32Array(n * fields.length), { b, kind, s, e } = t;
    for (let row = 0; row < n; row++) {
      const p = pos[row]!;
      if (kind[p] !== OBJECT) continue;
      for (let k = p + 1, end = e[p]!, place = 0; k < end; place++) {
        const from = s[k]!, len = e[k]! - from, known = lastKey[place];
        let j = 0;
        if (known !== undefined && known.length === len) while (j < len && known[j] === b[from + j]) j++;
        let f = -1;
        if (known !== undefined && known.length === len && j === len) f = lastField[place]!;
        else {
          f = index.get(textAt(b, from, from + len)) ?? -1;
          if (place < 4096) { lastKey[place] = b.slice(from, from + len); lastField[place] = f; }
        }
        if (f >= 0) at[f * n + row] = k + 1;
        const v = kind[++k]!;
        k = v === OBJECT || v === LIST ? e[k]! + 1 : k + 1;
      }
    }
    const columns = children.map((d, i) => {
      try { return d(t, at.subarray(i * n, (i + 1) * n)); } catch (x) {
        if (!(x instanceof DataFusionError) || x.code !== 'ARROW' || !x.detail.startsWith(JSON_ERROR)) throw x;
        throw jsonErr(`whilst decoding field '${fields[i]!.name}': ${x.detail.slice(JSON_ERROR.length)}`);
      }
    });
    for (const [i, f] of fields.entries()) {
      if (f.nullable || f.type.kind === 'Null' || f.type.kind === 'RunEndEncoded' || columns[i]!.nullCount === 0) continue;
      const c = columns[i]!;
      for (let k = 0; k < n; k++) if (!c.isValid(k) && (valid === null || valid[k] === 1)) throw jsonErr(`Encountered unmasked nulls in non-nullable StructArray child: ${showField(f)}`);
    }
    return Vector.struct(type, columns, n, valid);
  };
}
function decoder(type: DataType, nullable: boolean): Decoder {
  switch (type.kind) {
    case 'Null': return (t, pos) => { validity(t, pos, 0, 'null'); return new Vector(type, pos.length, NO_DATA); };
    case 'Boolean': return boolean;
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': return strings(type);
    case 'Binary': case 'LargeBinary': case 'BinaryView': case 'FixedSizeBinary': return binary(type);
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': case 'FixedSizeList': return list(type, nullable);
    case 'Struct': return struct(type, nullable);
    case 'Map': return map(type, nullable);
    case 'RunEndEncoded': return runs(type, nullable);
    default: if (cellParser(type) !== null) return primitive(type); throw arrowErr(`Not yet implemented: Support for ${typeToString(type)} in JSON reader`);
  }
}

/** Reads the objects of a JSON file into batches of `batchSize` rows (8192 by default). */
export async function* readJson(chunks: Chunks, schema: Schema, options: JsonReadOptions = {}): AsyncGenerator<RecordBatch> {
  const out = options.projection === undefined ? schema : schema.project([...options.projection]), decode = struct({ kind: 'Struct', fields: out.fields }, false);
  const strict = options.newlineDelimited === false && options.strictArray === true;
  const scan = new Scanner(Math.max(1, options.batchSize ?? 8192), strict, options.wideIntegers === true), q = new ByteQueue(recordChunks(chunks, options));
  try {
    for (;;) {
      for (;;) {
        const want = scan.scan(q.buf.subarray(q.pos, q.end), q.done);
        if (want === 0) break;
        if (!strict) { await q.need(want); continue; }
        // A complete record can finish a batch before the scanner's size estimate is reached.
        while (q.length < want) {
          const previous = q.length;
          if (!await q.more() || q.buf.subarray(q.pos + previous, q.end).includes(10)) break;
        }
      }
      if (scan.count === 0) return;
      const rows = decode(scan.tape(q.buf.subarray(q.pos, q.end)), scan.rows.subarray(0, scan.count));
      yield new RecordBatch(out, rows.children, rows.length);
      q.pos += scan.pos;
      scan.clear();
    }
  } finally { await q.close(); }
}

// ------------------------------------------------------------------------------------------------------------- inference

/** Preserve the original digits for diagnostics and infer from the token before converting to floating point. */
class Num { readonly text: string; readonly type: DataType; constructor(text: string, type: DataType) { this.text = text; this.type = type; } }
type Value = null | boolean | string | Num | Value[] | Map<string, Value>;
/** Prints a value as Rust's `{:?}` prints serde_json's. */
function debugValue(v: Value): string {
  if (v === null) return 'Null';
  if (typeof v === 'boolean') return `Bool(${v})`;
  if (typeof v === 'string') return `String(${debugStr(v)})`;
  if (v instanceof Num) return `Number(${v.type.kind === 'Float64' ? rustFloatDebug(Number(v.text)) : v.text})`;
  if (Array.isArray(v)) return `Array [${v.map(debugValue).join(', ')}]`;
  return `Object {${[...v].map(([k, x]) => `${debugStr(k)}: ${debugValue(x)}`).join(', ')}}`;
}

/** A strict JSON parser with the messages of serde_json. */
class Parser {
  private readonly b: Uint8Array;
  private p = 0;
  private depth = 128;
  private readonly wideIntegers: boolean;
  constructor(b: Uint8Array, wideIntegers: boolean) { this.b = b; this.wideIntegers = wideIntegers; }
  private fail(m: string, column = this.p): never { throw jsonErr(`Not valid JSON: ${m} at line 1 column ${column}`); }
  /** Fails at the next byte. */
  private peekFail(m: string): never { return this.fail(m, Math.min(this.b.length, this.p + 1)); }
  private space(): number { while (this.p < this.b.length && isSpace(this.b[this.p]!)) this.p++; return this.p < this.b.length ? this.b[this.p]! : -1; }
  document(): Value { const v = this.value(); if (this.space() >= 0) this.peekFail('trailing characters'); return v; }
  private value(): Value {
    const c = this.space();
    switch (c) {
      case -1: return this.peekFail('EOF while parsing a value');
      case 110: return this.word('null', null);
      case 116: return this.word('true', true);
      case 102: return this.word('false', false);
      case 34: this.p++; return this.string();
      case 91: case 123: {
        if (--this.depth === 0) this.peekFail('recursion limit exceeded');
        this.p++;
        const v = c === 91 ? this.list() : this.object();
        this.depth++;
        return v;
      }
      default: return c === 45 || (c >= 48 && c <= 57) ? this.number() : this.peekFail('expected value');
    }
  }
  private word<T>(w: string, v: T): T {
    this.p++;
    for (let i = 1; i < w.length; i++) { if (this.p >= this.b.length) this.fail('EOF while parsing a value'); if (this.b[this.p++] !== w.charCodeAt(i)) this.fail('expected ident'); }
    return v;
  }
  private list(): Value[] {
    const out: Value[] = [];
    for (;;) {
      let c = this.space();
      if (c < 0) this.peekFail('EOF while parsing a list');
      if (c === 93) { this.p++; return out; }
      if (out.length > 0) {
        if (c !== 44) this.peekFail('expected `,` or `]`');
        this.p++;
        c = this.space();
        if (c === 93) this.peekFail('trailing comma');
        if (c < 0) this.peekFail('EOF while parsing a value');
      }
      out.push(this.value());
    }
  }
  private object(): Map<string, Value> {
    const out = new Map<string, Value>();
    for (let first = true; ; first = false) {
      let c = this.space();
      if (c < 0) this.peekFail('EOF while parsing an object');
      if (c === 125) { this.p++; return out; }
      if (!first) {
        if (c !== 44) this.peekFail('expected `,` or `}`');
        this.p++;
        c = this.space();
        if (c === 125) this.peekFail('trailing comma');
        if (c < 0) this.peekFail('EOF while parsing a value');
      }
      if (c !== 34) this.peekFail('key must be a string');
      this.p++;
      const key = this.string();
      c = this.space();
      if (c < 0) this.peekFail('EOF while parsing an object');
      if (c !== 58) this.peekFail('expected `:`');
      this.p++;
      out.set(key, this.value());
    }
  }
  private string(): string {
    const { b } = this, parts: string[] = [], end = 'EOF while parsing a string';
    for (let from = this.p; ; ) {
      while (this.p < b.length && b[this.p] !== 34 && b[this.p] !== 92 && b[this.p]! >= 32) this.p++;
      if (this.p >= b.length) this.fail(end);
      parts.push(textAt(b, from, this.p));
      const c = b[this.p++]!;
      if (c === 34) return parts.join('');
      if (c !== 92) this.fail('control character (\\u0000-\\u001F) found while parsing a string');
      if (this.p >= b.length) this.fail(end);
      const x = b[this.p++]!, plain = ESCAPES[x];
      if (plain !== undefined) parts.push(String.fromCharCode(plain));
      else if (x !== 117) this.fail('invalid escape');
      else {
        const v = this.hex();
        if (v >= 0xdc00 && v < 0xe000) this.fail('lone leading surrogate in hex escape');
        parts.push(String.fromCharCode(v));
        if (v >= 0xd800 && v < 0xdc00) {
          for (const want of [92, 117]) { if (this.p >= b.length) this.fail(end); if (b[this.p++] !== want) this.fail('unexpected end of hex escape'); }
          const low = this.hex();
          if (low < 0xdc00 || low >= 0xe000) this.fail('lone leading surrogate in hex escape');
          parts.push(String.fromCharCode(low));
        }
      }
      from = this.p;
    }
  }
  private hex(): number {
    if (this.p + 4 > this.b.length) { this.p = this.b.length; this.fail('EOF while parsing a string'); }
    const s = textAt(this.b, this.p, this.p + 4);
    this.p += 4;
    return /^[0-9a-f]{4}$/i.test(s) ? parseInt(s, 16) : this.fail('invalid escape');
  }
  private number(): Num {
    const { b } = this, from = this.p, at = (): number => b[this.p] ?? 0, digit = (c: number): boolean => c >= 48 && c <= 57, digits = (): void => { while (digit(at())) this.p++; };
    if (at() === 45) this.p++;
    if (this.p >= b.length) this.fail('EOF while parsing a value');
    const first = b[this.p++]!;
    if (!digit(first)) this.fail('invalid number');
    if (first === 48) { if (digit(at())) this.peekFail('invalid number'); } else digits();
    let float = false;
    if (at() === 46) {
      float = true;
      this.p++;
      const s = this.p;
      digits();
      if (this.p === s) this.peekFail(this.p < b.length ? 'invalid number' : 'EOF while parsing a value');
    }
    if ((at() | 32) === 101) {
      float = true;
      this.p++;
      if (at() === 43 || at() === 45) this.p++;
      if (this.p >= b.length) this.fail('EOF while parsing a value');
      if (!digit(b[this.p++]!)) this.fail('invalid number');
      digits();
    }
    const text = textAt(b, from, this.p);
    if (!float && this.wideIntegers) return new Num(text, fitsInt(D.Int64, checkedInteger(text)) ? D.Int64 : WIDE_INTEGER);
    if (!Number.isFinite(Number(text))) this.fail('number out of range');
    return new Num(text, !float && text !== '-0' && fitsInt(D.Int64, BigInt(text)) ? D.Int64 : D.Float64);
  }
}

/** What is known of a field: `any` until something other than null shows up, or the set of the scalar types seen. */
type Inferred = { is: 'any' } | { is: 'scalar'; types: Set<DataType> } | { is: 'array'; item: Inferred } | { is: 'object'; fields: Map<string, Inferred> };
const ANY: Inferred = { is: 'any' };
function debugInferred(t: Inferred): string {
  switch (t.is) {
    case 'any': return 'Any';
    case 'scalar': return `Scalar({${[...t.types].map((x) => x.kind).join(', ')}})`;
    case 'array': return `Array(${debugInferred(t.item)})`;
    case 'object': return `Object({${[...t.fields].map(([k, v]) => `${debugStr(k)}: ${debugInferred(v)}`).join(', ')}})`;
  }
}
function merge(a: Inferred, b: Inferred): Inferred {
  if (a.is === 'any') return b;
  if (b.is === 'any') return a;
  if (a.is === 'array' && b.is !== 'object') return { is: 'array', item: merge(a.item, b.is === 'array' ? b.item : b) };
  if (a.is === 'scalar' && b.is === 'scalar') return { is: 'scalar', types: new Set([...a.types, ...b.types]) };
  if (a.is === 'scalar' && b.is === 'array') return { is: 'array', item: merge(b.item, a) };
  if (a.is === 'object' && b.is === 'object') { const fields = new Map(a.fields); for (const [k, v] of b.fields) fields.set(k, merge(fields.get(k) ?? ANY, v)); return { is: 'object', fields }; }
  throw jsonErr(`Incompatible type found during schema inference: ${debugInferred(a)} v.s. ${debugInferred(b)}`);
}
const scalarType = (v: string | boolean | Num): DataType => (typeof v === 'string' ? D.Utf8 : typeof v === 'boolean' ? D.Boolean : v.type);
function inferElements(a: readonly Value[], wideIntegers: boolean): Inferred {
  const first = wideIntegers ? a.find(v => v !== null) : a[0];
  if (first === undefined) return ANY;
  if (Array.isArray(first)) {
    let item = ANY;
    for (const v of a) { if (wideIntegers && v === null) continue; if (!Array.isArray(v)) throw jsonErr(`Got non array element in nested array: ${debugValue(v)}`); item = merge(item, inferElements(v, wideIntegers)); }
    return { is: 'array', item };
  }
  if (first instanceof Map) {
    const fields = new Map<string, Inferred>();
    for (const v of a) { if (wideIntegers && v === null) continue; if (!(v instanceof Map)) throw jsonErr(`Expected struct value for struct array, got: ${debugValue(v)}`); inferObject(fields, v, wideIntegers); }
    return { is: 'object', fields };
  }
  const types = new Set<DataType>();
  for (const v of a) { if (v instanceof Map || Array.isArray(v)) throw jsonErr(`Expected scalar value for scalar array, got: ${debugValue(v)}`); if (v !== null) types.add(scalarType(v)); }
  return { is: 'scalar', types };
}
function inferObject(fields: Map<string, Inferred>, object: Map<string, Value>, wideIntegers: boolean): void {
  for (const [k, v] of object) {
    const before = fields.get(k) ?? ANY;
    if (v === null) fields.set(k, before);
    else if (Array.isArray(v)) {
      const item = inferElements(v, wideIntegers);
      if (before.is === 'object') throw jsonErr(`Expected array json type, found: ${debugInferred(before)}`);
      // A field that was a scalar becomes a list of what it was and the elements.
      fields.set(k, { is: 'array', item: before.is === 'array' ? merge(before.item, item) : before.is === 'scalar' ? merge(before, item) : item });
    } else if (v instanceof Map) {
      if (before.is !== 'any' && before.is !== 'object') throw jsonErr(`Expected object json type, found: ${debugInferred(before)}`);
      const inner = before.is === 'object' ? before.fields : new Map<string, Inferred>();
      fields.set(k, { is: 'object', fields: inner });
      inferObject(inner, v, wideIntegers);
    } else {
      if (before.is === 'object') throw jsonErr(`Expected scalar or scalar array JSON type, found: ${debugInferred(before)}`);
      fields.set(k, merge(before, { is: 'scalar', types: new Set([scalarType(v)]) }));
    }
  }
}
const jsonNumber = (t: DataType): boolean => t.kind === 'Int64' || t.kind === 'Float64' || (t.kind === 'Decimal256' && t.precision === 39 && t.scale === 0);
/** Use the same numeric promotion within a file and across independently sampled files. */
export function mergeJsonNumbers(a: DataType, b: DataType): DataType | undefined {
  if (!jsonNumber(a) || !jsonNumber(b)) return undefined;
  if (a.kind === 'Float64' || b.kind === 'Float64') return D.Float64;
  return a.kind === 'Int64' ? b : a;
}
function typeOf(t: Inferred): DataType {
  switch (t.is) {
    case 'any': return D.Null;
    case 'array': return D.List(typeOf(t.item));
    case 'object': return D.Struct(fieldsOf(t.fields));
    case 'scalar': {
      const [a = D.Utf8, ...rest] = t.types;
      if (rest.length === 0) return a;
      return rest.reduce<DataType>((type, next) => mergeJsonNumbers(type, next) ?? D.Utf8, a);
    }
  }
}
const fieldsOf = (m: Map<string, Inferred>): Field[] => [...m].map(([k, t]) => new Field(k, typeOf(t), true));

/** Lines of a text, with the last one even when nothing ends it. */
async function* lines(chunks: Chunks): AsyncGenerator<Uint8Array> {
  const q = new ByteQueue(chunks);
  try {
    for (let seen = 0; ; ) {
      const i = q.buf.subarray(q.pos + seen, q.end).indexOf(10);
      if (i >= 0) { yield q.take(seen + i + 1); seen = 0; continue; }
      seen = q.length;
      if (!(await q.more())) { if (seen > 0) yield q.take(seen); return; }
    }
  } finally { await q.close(); }
}

/** Finds the schema of a JSON file from its first `maxRows` objects, and says how many it looked at. */
export async function inferJsonSchema(chunks: Chunks, options: JsonInputOptions = {}, maxRows = 1000): Promise<{ schema: Schema; rows: number }> {
  const fields = new Map<string, Inferred>();
  let rows = 0;
  if (maxRows > 0) for await (const line of lines(recordChunks(chunks, options))) {
    if (!isUtf8(line)) throw jsonErr('Failed to read JSON record: stream did not contain valid UTF-8');
    const text = asBuffer(line).toString('utf8').replace(/^\p{White_Space}+|\p{White_Space}+$/gu, '');
    if (text === '') continue;
    const v = new Parser(Buffer.from(text), options.wideIntegers === true).document();
    if (!(v instanceof Map)) throw jsonErr(`Expected JSON record to be an object, found ${debugValue(v)}`);
    inferObject(fields, v, options.wideIntegers === true);
    if (++rows >= maxRows) break;
  }
  return { schema: new Schema(fieldsOf(fields)), rows };
}

// --------------------------------------------------------------------------------------------------------------- writing

/** How a JSON file is written. */
export interface JsonWriteOptions extends JsonOptions {
  /** Reject NaN and infinities, including nested values. The default emits JSON null. */
  rejectNonFinite?: boolean;
  /** Writes fields that are null, which are left out otherwise. */
  explicitNulls?: boolean;
  dateFormat?: string | null;
  datetimeFormat?: string | null;
  timestampFormat?: string | null;
  timestampTzFormat?: string | null;
  timeFormat?: string | null;
}

/** The double with the fewest digits that still names the single `v`; a decimal halfway to the next single counts only above `v`. */
function shortSingle(v: number): number {
  for (let p = 1; p < 9; p++) {
    const x = Number(v.toPrecision(p)), other = 2 * x - v;
    if (Math.fround(x) === v && (x === v || Math.abs(x) > Math.abs(v) || Math.fround(other) !== other)) return x;
  }
  return Number(v.toPrecision(9));
}

/** A double as the `lexical` crate writes it. */
function floatText(v: number, single: boolean): string {
  if (!Number.isFinite(v)) return 'null';
  if (v === 0) return Object.is(v, -0) ? '-0.0' : '0.0';
  if (single) v = shortSingle(v);
  const size = Math.abs(v);
  if (size >= 1e-5 && size < 1e10) return Number.isInteger(v) ? `${v}.0` : String(v);
  const [m, x] = v.toExponential().split('e') as [string, string];
  return `${m.includes('.') ? m : `${m}.0`}e${Number(x)}`;
}

type Text = string | null;
class ColumnWriter {
  private readonly nulls: boolean;
  private readonly format: FormatOptions;
  constructor(nulls: boolean, format: FormatOptions) { this.nulls = nulls; this.format = format; }

  /** The JSON of every value, null for nulls. */
  column(v: Vector): Text[] {
    const n = v.length, { type } = v;
    if (type.kind === 'Null') return new Array<Text>(n).fill(null);
    if (v.codes !== null) {
      if (v.dict!.length > n * 2 + 16) return this.column(v.plain().codes === null ? v.plain() : v.take(Int32Array.from({ length: n }, (_, i) => i)));
      const d = this.column(v.dict!), { codes, validity: ok } = v;
      return Array.from({ length: n }, (_, i) => (ok !== null && ok[i] === 0 ? null : d[codes[i]!]!));
    }
    if (type.kind === 'Struct') return this.objects(type.fields.map((f) => f.name), v.children.map((c) => this.column(c)), n, v.validity);
    if (type.kind === 'Map' || isList(type)) return this.lists(v);
    const f = this.value(type), out = new Array<Text>(n);
    for (let i = 0; i < n; i++) { const x = v.get(i); out[i] = x === null ? null : f(x); }
    return out;
  }
  objects(names: readonly string[], columns: readonly Text[][], n: number, ok: Uint8Array | null): Text[] {
    const keys = names.map((x) => `${JSON.stringify(x)}:`), more = keys.map((k) => `,${k}`), out = new Array<Text>(n), { nulls } = this;
    for (let i = 0; i < n; i++) {
      if (ok !== null && ok[i] === 0) { out[i] = null; continue; }
      let s = '{', first = true;
      for (let k = 0; k < keys.length; k++) {
        const x = columns[k]![i]!;
        if (x === null && !nulls) continue;
        s += (first ? keys : more)[k]! + (x ?? 'null');
        first = false;
      }
      out[i] = s + '}';
    }
    return out;
  }
  private lists(v: Vector): Text[] {
    const n = v.length, o = v.offsets!, from = o[0]!, child = v.children[0]!.slice(from, o[n]! - from).plain(), isMap = v.type.kind === 'Map', out = new Array<Text>(n);
    if (isMap && !child.children[0]!.type.kind.includes('Utf8')) throw jsonErr(`Only UTF8 keys supported by JSON MapArray Writer: got ${debugType(child.children[0]!.type)}`);
    if (isMap && child.children[0]!.nullCount > 0) throw arrowErr('Invalid argument error: Encountered nulls in MapArray keys');
    const items = this.column(isMap ? child.children[1]! : child), keys = isMap ? this.column(child.children[0]!) : null;
    for (let i = 0; i < n; i++) {
      if (v.validity !== null && v.validity[i] === 0) { out[i] = null; continue; }
      const parts: string[] = [];
      for (let k = o[i]! - from; k < o[i + 1]! - from; k++) {
        if (keys === null) parts.push(items[k] ?? 'null');
        else if (items[k] !== null || this.nulls) parts.push(`${keys[k]!}:${items[k] ?? 'null'}`);
      }
      out[i] = isMap ? `{${parts.join(',')}}` : `[${parts.join(',')}]`;
    }
    return out;
  }
  private value(type: DataType): (v: Raw) => string {
    switch (type.kind) {
      case 'Boolean': case 'Int8': case 'Int16': case 'Int32': case 'Int64': case 'UInt8': case 'UInt16': case 'UInt32': case 'UInt64': return String;
      case 'Float16': case 'Float32': return (v) => floatText(v as number, true);
      case 'Float64': return (v) => floatText(v as number, false);
      case 'Utf8': case 'LargeUtf8': case 'Utf8View': return JSON.stringify as (v: Raw) => string;
      case 'Binary': case 'LargeBinary': case 'BinaryView': case 'FixedSizeBinary': return (v) => `"${toHex(v as Uint8Array)}"`;
      case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': return formatter(type, this.format);
      default: {
        if (!isTemporal(type) && type.kind !== 'Interval') throw jsonErr(`Unsupported data type for JSON encoding: ${debugType(type)}`);
        const f = formatter(type, this.format);
        return (v) => { try { return `"${f(v)}"`; } catch (e) { return `"ERROR: ${(e as Error).message.replace(/^Arrow error: /, '')}"`; } };
      }
    }
  }
}

// Walk the values visible in each row. A dictionary can contain unused entries,
// and a null parent can hide arbitrary values in its children.
function checkFinite(value: Raw, column: string, row: number): void {
  if (typeof value === 'number' && !Number.isFinite(value)) {
    throw jsonErr(`Non-finite number ${value} in column ${JSON.stringify(column)}, batch row ${row + 1}`);
  }
  if (value instanceof Vector || Array.isArray(value)) {
    for (const child of value) checkFinite(child, column, row);
  }
}

/** Turns batches into the text of a JSON file. */
export class JsonWriter {
  private readonly schema: Schema;
  private readonly writer: ColumnWriter;
  private readonly array: boolean;
  private readonly rejectNonFinite: boolean;
  private started = false;
  constructor(schema: Schema, options: JsonWriteOptions = {}) {
    this.schema = schema;
    this.array = options.newlineDelimited === false;
    this.rejectNonFinite = options.rejectNonFinite ?? false;
    this.writer = new ColumnWriter(options.explicitNulls ?? false, {
      ...DEFAULT_FORMAT, durationFormat: 'iso8601', dateFormat: options.dateFormat ?? null, datetimeFormat: options.datetimeFormat ?? null,
      timestampFormat: options.timestampFormat ?? null, timestampTzFormat: options.timestampTzFormat ?? null, timeFormat: options.timeFormat ?? null,
    });
  }
  encode(batch: RecordBatch): Uint8Array {
    if (batch.numRows === 0) return new Uint8Array(0);
    if (this.rejectNonFinite) {
      for (const [index, column] of batch.columns.entries()) {
        const name = this.schema.fields[index]!.name;
        for (let row = 0; row < batch.numRows; row++) checkFinite(column.get(row), name, row);
      }
    }
    const rows = this.writer.objects(this.schema.names(), batch.columns.map((c) => this.writer.column(c)), batch.numRows, null), first = !this.started;
    this.started = true;
    return Buffer.from(this.array ? (first ? '[' : ',') + rows.join(',') : rows.join('\n') + '\n');
  }
  finish(): Uint8Array { return Buffer.from(!this.array ? '' : this.started ? ']' : '[]'); }
}
