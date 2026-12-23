/* Turning ranges of bytes into numbers, strings and timestamps without going through intermediate strings. */
import { Buffer, isAscii } from 'node:buffer';
import { DataType as D, debugStr, intWidth, typeToString, unitPerSecond, type DataType, type DecimalType, type Field, type TimestampType } from '../arrow/datatype.ts';
import { Vector, allocBig, allocNum, storageOf, type NumData } from '../arrow/vector.ts';
import { fitsInt } from '../arrow/cast.ts';
import { MAX_SAFE, f16round, norm, parseDecimal, parseFloatStrict, parseInteger, pow10n } from '../util/num.ts';
import { daysFromCivil, formatDate, formatOffset, formatTime, getZone, parseDate, parseTime, parseTimestamp } from '../util/time.ts';
import { arrowErr, type DataFusionError } from '../util/errors.ts';

/** A type as Rust's `{:?}` prints it, which some of arrow's messages use. */
export function debugType(t: DataType): string {
  const field = (f: Field): string => {
    const meta = Object.entries(f.metadata);
    return `Field { ${f.name === 'item' ? '' : `name: ${debugStr(f.name)}, `}data_type: ${debugType(f.type)}${f.nullable ? ', nullable: true' : ''}${meta.length === 0 ? '' : `, metadata: {${meta.map(([k, v]) => `${debugStr(k)}: ${debugStr(v)}`).join(', ')}}`} }`;
  };
  switch (t.kind) {
    case 'Timestamp': return `Timestamp(${t.unit}, ${t.tz === null ? 'None' : `Some(${debugStr(t.tz)})`})`;
    case 'Time32': case 'Time64': case 'Duration': case 'Interval': return `${t.kind}(${t.unit})`;
    case 'FixedSizeBinary': return `FixedSizeBinary(${t.size})`;
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': return `${t.kind}(${t.precision}, ${t.scale})`;
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': return `${t.kind}(${field(t.item)})`;
    case 'FixedSizeList': return `FixedSizeList(${field(t.item)}, ${t.size})`;
    case 'Struct': return `Struct([${t.fields.map(field).join(', ')}])`;
    case 'Map': return `Map(${field(t.entries)}, ${t.sorted})`;
    case 'Union': return `Union([${t.fields.map(([id, f]) => `(${id}, ${field(f)})`).join(', ')}], ${t.mode})`;
    case 'Dictionary': return `Dictionary(${debugType(t.key)}, ${debugType(t.value)})`;
    case 'RunEndEncoded': return `RunEndEncoded(${field(t.runEnds)}, ${field(t.values)})`;
    default: return t.kind;
  }
}

/** A view of `b` with Node's string methods. */
export const asBuffer = (b: Uint8Array): Buffer => Buffer.from(b.buffer, b.byteOffset, b.byteLength);

const P10 = Float64Array.from({ length: 23 }, (_, i) => Number('1e' + i));
const SPLIT = 134217729;

/** Reads a decimal number of up to 18 digits. NaN means that the text needs `parseFloatStrict`. */
export function fastFloat(b: Uint8Array, s: number, e: number): number {
  let p = s, c = b[p]!, neg = false;
  if (c === 45) { neg = true; c = b[++p]!; } else if (c === 43) c = b[++p]!;
  while (c === 48 && p + 1 < e) c = b[++p]!;
  // The first nine digits go to `hi`, the next nine to `a`; `k` counts digits after the point.
  let hi = 0, a = 0, n = 0, k = 0, d = 0, dot = -1;
  const from = p;
  for (; p < e; p++) {
    d = b[p]! - 48;
    if (d >= 0 && d <= 9) {
      if (n === 9) { hi = a; a = 0; } else if (n === 18) return NaN;
      a = (a * 10 + d) | 0;
      if (a !== 0 || n > 0) n++;
    } else if (d === -2 && dot < 0) dot = p;
    else break;
  }
  if (p === from || (dot === from && p === from + 1 && b[from - 1] !== 48)) return NaN;
  if (dot >= 0) k = p - dot - 1;
  if (p < e) {
    if ((b[p]! | 32) !== 101) return NaN;
    c = b[++p]!;
    const minus = c === 45;
    if (minus || c === 43) p++;
    if (p >= e || e - p > 3) return NaN;
    let x = 0;
    for (; p < e; p++) { d = b[p]! - 48; if (d < 0 || d > 9) return NaN; x = x * 10 + d; }
    k += minus ? x : -x;
  }
  let v = 0;
  if (n <= 15) {
    const m = n <= 9 ? a : hi * P10[n - 9]! + a;
    if (k === 0) v = m;
    else if (k > 0 && k <= 22) v = m / P10[k]!;
    else if (k < 0 && k >= -22) v = m * P10[-k]!;
    else if (m !== 0) return NaN;
  } else {
    if (k < 0 || k > 22) return NaN;
    // The product is exact as it has few significant bits, so h + l is too. Divide that sum with twice the usual precision (Dekker).
    const m = hi * P10[n - 9]!, h = m + a, l = a - (h - m);
    if (k === 0) v = h;
    else {
      const div = P10[k]!, q = h / div, g = q * div;
      let t = SPLIT * q;
      const ah = t - (t - q), al = q - ah;
      t = SPLIT * div;
      const bh = t - (t - div), bl = div - bh, err = ((ah * bh - g) + ah * bl + al * bh) + al * bl, q2 = ((h - g) - err + l) / div, tiny = q * 2 ** -100;
      v = q + (q2 + tiny);
      if (v !== q + (q2 - tiny)) return NaN;
    }
  }
  return neg ? -v : v;
}

const f64 = new Float64Array(1), u32 = new Uint32Array(f64.buffer);
/** Rounds the double nearest to a decimal text to single precision as if the text had been rounded once. */
function toSingle(v: number, text: () => string): number {
  f64[0] = v;
  // Only a double exactly halfway between two singles can round the wrong way.
  if ((u32[0]! & 0x1fffffff) !== 0x10000000 || !Number.isFinite(v) || Math.abs(v) < 2 ** -126) return Math.fround(v);
  const m = /^\s*[+-]?(\d*)\.?(\d*)(?:[eE]([+-]?\d+))?\s*$/.exec(text());
  if (m === null) return Math.fround(v);
  const exp = Number(m[3] ?? 0) - m[2]!.length;
  if (Math.abs(exp) > 400) return Math.fround(v);
  // Compare digits * 10^exp with |v| = n * 2^-q.
  let q = 0, n = Math.abs(v);
  while (!Number.isInteger(n)) { n *= 2; q++; }
  let a = BigInt(m[1]! + m[2]!) << BigInt(q), c = BigInt(n);
  if (exp >= 0) a *= 10n ** BigInt(exp); else c *= 10n ** BigInt(-exp);
  if (a === c) return Math.fround(v);
  // Move off the midpoint towards the true value.
  u32[0]! += a > c ? 1 : -1;
  return Math.fround(f64[0]!);
}

/** Values of one column as ranges of bytes: slot `i` spans `P[at]` to `P[at + 1]` for `at = base + i * step`. */
export interface Cells { b: Uint8Array; P: Int32Array; base: number; step: number; n: number; valid: Uint8Array | null; ascii: boolean }

/** Decodes many short ranges of bytes to strings. */
class StringDecoder {
  private scratch = Buffer.allocUnsafeSlow(4096);
  private readonly ends = new Int32Array(512);
  /** Reads ranges `P[at], P[at + 1]` for `at = base + i * step`, for the rows of `valid` when given. */
  decode(b: Uint8Array, P: Int32Array, base: number, step: number, n: number, valid: Uint8Array | null, ascii: boolean): string[] {
    const out = new Array<string>(n), { scratch, ends } = this, src = asBuffer(b);
    let i = 0;
    while (i < n) {
      // Copy a group of neighbours together and cut one string into pieces: one call into the runtime
      // instead of one per value. Groups stay small as every piece may keep the whole string alive.
      const from = i;
      let o = 0, g = 0, at = base + i * step;
      while (i < n && g < 512) {
        const s = P[at]!, len = valid !== null && valid[i] === 0 ? 0 : P[at + 1]! - s;
        if (o + len > 4096) break;
        if (len <= 40) for (let j = 0; j < len; j++) scratch[o + j] = b[s + j]!;
        else scratch.set(b.subarray(s, s + len), o);
        o += len;
        ends[g++] = o;
        i++;
        at += step;
      }
      if (g === 0) { out[i] = src.toString(ascii ? 'latin1' : 'utf8', P[at]!, P[at + 1]!); i++; continue; }
      let s = 0;
      if (ascii || isAscii(scratch.subarray(0, o))) {
        const all = scratch.toString('latin1', 0, o);
        for (let j = 0; j < g; j++) { const e = ends[j]!; out[from + j] = all.substring(s, e); s = e; }
      } else for (let j = 0; j < g; j++) { const e = ends[j]!; out[from + j] = scratch.toString('utf8', s, e); s = e; }
    }
    return out;
  }
}

const decoder = new StringDecoder();
/** Strings of the ranges `P[at], P[at + 1]` for `at = base + i * step`; '' for the slots that `valid` marks as null. */
export const decodeStrings = (b: Uint8Array, P: Int32Array, base: number, step: number, n: number, valid: Uint8Array | null, ascii: boolean): string[] => decoder.decode(b, P, base, step, n, valid, ascii);

const MAX_DICT = 8192;
/**
 * Reads the strings of one column, batch after batch. Columns with few distinct values come out dictionary-encoded
 * and share the dictionary between batches.
 */
export class StringColumn {
  private readonly type: DataType;
  private readonly always: boolean;
  private table = new Int32Array(1024);
  private hashes = new Int32Array(512);
  private starts = new Int32Array(513);
  private store = new Uint8Array(4096);
  private strings: string[] = [];
  private dict: Vector | null = null;
  /** Batches to go before trying a dictionary again. */
  private pause = 0;
  /** With `always`, every batch has a dictionary, as a type that is a dictionary needs. */
  constructor(type: DataType, always = false) { this.type = type; this.always = always; }

  read({ b, P, base, step, n, valid, ascii }: Cells): Vector {
    const { type, always } = this;
    if (always || this.pause === 0) {
      const codes = this.intern(b, P, base, step, n, valid, ascii);
      if (codes !== null) {
        if (this.strings.length === 0) return Vector.nulls(type, n);
        if (this.dict === null || this.dict.length !== this.strings.length) this.dict = new Vector(type.kind === 'Dictionary' ? type.value : type, this.strings.length, this.strings.slice());
        return Vector.encoded(type, codes, this.dict, valid);
      }
      this.pause = 16;
    }
    this.pause--;
    return new Vector(type, n, decoder.decode(b, P, base, step, n, valid, ascii), valid);
  }

  private clear(): void { this.strings = []; this.dict = null; this.table.fill(0); }
  /** Codes of the values, or null when there are too many distinct ones. */
  private intern(b: Uint8Array, P: Int32Array, base: number, step: number, n: number, valid: Uint8Array | null, ascii: boolean): Int32Array | null {
    if (this.strings.length > MAX_DICT) this.clear();
    const codes = new Int32Array(n), src = asBuffer(b), first = this.strings.length;
    let { table, hashes, starts, store, strings } = this, mask = table.length - 1;
    for (let i = 0, at = base; i < n; i++, at += step) {
      if (valid !== null && valid[i] === 0) continue;
      const s = P[at]!, e = P[at + 1]!, len = e - s;
      let h = len;
      if (len <= 32) for (let p = s; p < e; p++) h = Math.imul(h ^ b[p]!, 0x01000193);
      else { for (let p = s; p < s + 16; p++) h = Math.imul(h ^ b[p]!, 0x01000193); for (let p = e - 16; p < e; p++) h = Math.imul(h ^ b[p]!, 0x01000193); }
      h ^= h >>> 15;
      let slot = h & mask, code = 0;
      for (;;) {
        code = table[slot]! - 1;
        if (code < 0) break;
        if (hashes[code] === h) {
          const o = starts[code]!;
          if (starts[code + 1]! - o === len) {
            let j = 0;
            while (j < len && store[o + j] === b[s + j]) j++;
            if (j === len) break;
          }
        }
        slot = (slot + 1) & mask;
      }
      if (code < 0) {
        code = strings.length;
        if (!this.always && code >= MAX_DICT) return this.giveUp(first);
        if (code + 1 >= hashes.length) {
          this.hashes = grown(hashes, hashes.length * 2);
          hashes = this.hashes;
          this.starts = grown(starts, starts.length * 2);
          starts = this.starts;
        }
        const o = starts[code]!;
        if (o + len > store.length) { const x = new Uint8Array((o + len) * 2); x.set(store.subarray(0, o)); this.store = store = x; }
        for (let j = 0; j < len; j++) store[o + j] = b[s + j]!;
        starts[code + 1] = o + len;
        hashes[code] = h;
        strings.push(src.toString(ascii ? 'latin1' : 'utf8', s, e));
        table[slot] = code + 1;
        if (strings.length * 2 > table.length) {
          this.table = table = new Int32Array(table.length * 4);
          mask = table.length - 1;
          for (let c = 0; c < strings.length; c++) { let x = hashes[c]! & mask; while (table[x] !== 0) x = (x + 1) & mask; table[x] = c + 1; }
        }
        // More than half of the rows were new so far.
        if (!this.always && (i & 255) === 255 && (strings.length - first) * 2 > i) return this.giveUp(first);
      }
      codes[i] = code;
    }
    return codes;
  }
  private giveUp(first: number): null { if (this.strings.length > first) this.clear(); return null; }
}
function grown(a: Int32Array, n: number): Int32Array<ArrayBuffer> { const x = new Int32Array(n); x.set(a); return x; }

const two = (b: Uint8Array, p: number): number => { const h = b[p]! - 48, l = b[p + 1]! - 48; return h >= 0 && h <= 9 && l >= 0 && l <= 9 ? h * 10 + l : 255; };
const MONTH = [0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
/** Days before each month of the years 1900 to 2099. */
const MONTH_START = Int32Array.from({ length: 2400 }, (_, i) => daysFromCivil(1900 + Math.floor(i / 12), (i % 12) + 1, 1));
/** Days since the epoch of a `YYYY-MM-DD` at `s`, or NaN when it is not exactly that. */
function fastDate(b: Uint8Array, s: number): number {
  const y = two(b, s) * 100 + two(b, s + 2), m = two(b, s + 5), d = two(b, s + 8);
  if (b[s + 4] !== 45 || b[s + 7] !== 45 || y > 9999 || m < 1 || m > 12 || d < 1) return NaN;
  if (d > MONTH[m]! && !(m === 2 && d === 29 && y % 4 === 0 && (y % 100 !== 0 || y % 400 === 0))) return NaN;
  return (y >= 1900 && y < 2100 ? MONTH_START[(y - 1900) * 12 + m - 1]! : daysFromCivil(y, m, 1)) + d - 1;
}
/** Seconds within the day of an `HH:MM:SS` at `s`, or NaN. */
function fastTime(b: Uint8Array, s: number): number {
  const h = two(b, s), m = two(b, s + 3), x = two(b, s + 6);
  return b[s + 2] !== 58 || b[s + 5] !== 58 || h > 23 || m > 59 || x > 59 ? NaN : h * 3600 + m * 60 + x;
}
/** Nanoseconds that go with the last result of `fastTimestamp`. */
let fastNanos = 0;
/** Seconds since the epoch of `YYYY-MM-DD[T ]HH:MM:SS[.f][Z]`, with the fraction left in `fastNanos`. NaN when the text has another form. `utc` tells whether text without an offset is UTC. */
function fastTimestamp(b: Uint8Array, s: number, e: number, utc: boolean): number {
  const n = e - s;
  if (n < 19) return NaN;
  const sep = b[s + 10]!, days = fastDate(b, s), sec = fastTime(b, s + 11);
  if ((sep !== 84 && sep !== 32 && sep !== 116) || days !== days || sec !== sec) return NaN;
  let nanos = 0, p = s + 19;
  if (p < e && b[p] === 46) {
    let k = 1e8;
    const from = ++p;
    for (; p < e; p++) { const d = b[p]! - 48; if (d < 0 || d > 9) break; if (k >= 1) { nanos += d * k; k /= 10; } }
    if (p === from) return NaN;
    nanos = Math.trunc(nanos);
  }
  if (p === e ? !utc : !(p === e - 1 && (b[p]! | 32) === 122)) return NaN;
  fastNanos = nanos;
  return days * 86400 + sec;
}

/** Collects 64-bit integers given in parts, without BigInt arithmetic. */
class NanoBuilder {
  readonly big: BigInt64Array;
  private readonly halves: Int32Array;
  private wide = false;
  constructor(n: number) { this.big = new BigInt64Array(n); this.halves = new Int32Array(this.big.buffer); }
  /** Stores `sec * 1e9 + nanos`; `sec` must be within the range of nanosecond timestamps. */
  set(i: number, sec: number, nanos: number): void {
    if (sec > 9007198 || sec < -9007198) this.wide = true;
    const h = Math.floor(sec / 65536), x = h * 1e9, low = (sec - h * 65536) * 1e9 + nanos;
    const xh = Math.floor(x / 65536), t = (x - xh * 65536) * 65536 + low, carry = Math.floor(t / 4294967296);
    this.halves[i * 2] = t - carry * 4294967296;
    this.halves[i * 2 + 1] = xh + carry;
  }
  setBig(i: number, v: bigint): void { this.big[i] = v; this.wide = true; }
  finish(type: DataType, valid: Uint8Array | null): Vector {
    const { big } = this, n = big.length;
    if (this.wide) for (let i = 0; i < n; i++) { const v = big[i]!; if (v > BigInt(MAX_SAFE) || v < -BigInt(MAX_SAFE)) return new Vector(type, n, big, valid); }
    return new Vector(type, n, Float64Array.from(big, Number), valid);
  }
}

export const textAt = (b: Uint8Array, s: number, e: number): string => asBuffer(b).toString('utf8', s, e);

/** Gives the value of a text that the fast path cannot read, or throws. */
type Slow<T = number | bigint> = (text: string, i: number) => T;

export function readInts(type: DataType, { b, P, base, step, n, valid }: Cells, slow: Slow): Vector {
  const bits = intWidth(type), unsigned = type.kind.startsWith('U'), out = allocNum(storageOf(type), n);
  const hi = bits === 64 ? MAX_SAFE : unsigned ? 2 ** bits - 1 : 2 ** (bits - 1) - 1, lo = unsigned ? 0 : bits === 64 ? -MAX_SAFE : -(2 ** (bits - 1));
  let big: BigInt64Array | null = null;
  for (let i = 0, at = base; i < n; i++, at += step) {
    if (valid !== null && valid[i] === 0) continue;
    const s = P[at]!, e = P[at + 1]!;
    let p = s, c = b[p]!, neg = false, v = 0;
    if (c === 45) { neg = true; p++; } else if (c === 43) p++;
    const len = e - p;
    let ok = len > 0 && len <= 15;
    if (ok) {
      const m = len <= 9 ? e : p + 9;
      let a = 0;
      for (; p < m; p++) { c = b[p]! - 48; if (c < 0 || c > 9) { ok = false; break; } a = (a * 10 + c) | 0; }
      v = a;
      for (; ok && p < e; p++) { c = b[p]! - 48; if (c < 0 || c > 9) ok = false; v = v * 10 + c; }
      if (neg) v = 0 - v;
      if (ok && v <= hi && v >= lo) { out[i] = v; if (big !== null) big[i] = BigInt(v); continue; }
    }
    const x = slow(textAt(b, s, e), i);
    if (typeof x === 'number') { out[i] = x; if (big !== null) big[i] = BigInt(x); continue; }
    big ??= widen(type, out, i);
    big[i] = x;
  }
  return new Vector(type, n, big ?? out, valid);
}
/** Goes over to BigInts from slot `i` on. */
function widen(type: DataType, out: NumData, i: number): BigInt64Array {
  const big = allocBig(type, out.length) as BigInt64Array;
  for (let j = 0; j < i; j++) big[j] = BigInt(out[j]!);
  return big;
}

export function readFloats(type: DataType, { b, P, base, step, n, valid }: Cells, slow: Slow<number>): Vector {
  const single = type.kind !== 'Float64', half = type.kind === 'Float16', out = allocNum(storageOf(type), n);
  for (let i = 0, at = base; i < n; i++, at += step) {
    if (valid !== null && valid[i] === 0) continue;
    const s = P[at]!, e = P[at + 1]!;
    let v = fastFloat(b, s, e);
    if (v !== v) v = slow(textAt(b, s, e), i);
    if (single) { v = toSingle(v, () => textAt(b, s, e)); if (half) v = f16round(v); }
    out[i] = v;
  }
  return new Vector(type, n, out, valid);
}

/** Reads values one by one, with a shortcut that gives NaN when it does not apply. */
function readEach(type: DataType, { b, P, base, step, n, valid }: Cells, slow: Slow, fast: ((b: Uint8Array, s: number, e: number) => number) | null): Vector {
  const out = allocNum(storageOf(type), n);
  let big: BigInt64Array | null = null;
  for (let i = 0, at = base; i < n; i++, at += step) {
    if (valid !== null && valid[i] === 0) continue;
    const s = P[at]!, e = P[at + 1]!, v = fast === null ? NaN : fast(b, s, e);
    if (v === v) { out[i] = v; if (big !== null) big[i] = BigInt(v); continue; }
    const x = slow(textAt(b, s, e), i);
    if (typeof x === 'number') { out[i] = x; if (big !== null) big[i] = BigInt(x); continue; }
    big ??= widen(type, out, i);
    big[i] = x;
  }
  return new Vector(type, n, big ?? out, valid);
}

function fastBool(b: Uint8Array, s: number, e: number): number {
  const n = e - s;
  if (n === 4) return (b[s]! | 32) === 116 && (b[s + 1]! | 32) === 114 && (b[s + 2]! | 32) === 117 && (b[s + 3]! | 32) === 101 ? 1 : NaN;
  return n === 5 && (b[s]! | 32) === 102 && (b[s + 1]! | 32) === 97 && (b[s + 2]! | 32) === 108 && (b[s + 3]! | 32) === 115 && (b[s + 4]! | 32) === 101 ? 0 : NaN;
}
/** Tells how to report a text that has no value of the type. `why` is the reason, for timestamps. */
export type BadCell = (text: string, i: number, why: string) => DataFusionError;
/** Reads a value of the type, or gives null (or why it cannot) for a text without one. */
type CellParser = (c: Cells, bad: BadCell, other?: (i: number) => ((text: string) => number | bigint) | null) => Vector;

/**
 * Builds the reader of the columns of a type from the texts that arrow's parsers accept, or gives null when they have
 * no parser for it. A caller can read some cells in its `other` way.
 */
export function cellParser(type: DataType): CellParser | null {
  const each = (parse: (text: string) => number | bigint | null, fast: ((b: Uint8Array, s: number, e: number) => number) | null): CellParser => (c, bad, other) => readEach(type, c, (text, i) => {
    const o = other?.(i) ?? null, v = o === null ? parse(text) : o(text);
    if (v === null) throw bad(text, i, '');
    return v;
  }, other === undefined ? fast : null);
  switch (type.kind) {
    case 'Boolean': return each(() => null, fastBool);
    case 'Int8': case 'Int16': case 'Int32': case 'Int64': case 'UInt8': case 'UInt16': case 'UInt32': case 'UInt64': case 'Duration': return (c, bad, other) => readInts(type, c, (text, i) => {
      const o = other?.(i) ?? null, v = o === null ? parseInteger(text) : o(text);
      if (v === null || !fitsInt(type.kind === 'Duration' ? D.Int64 : type, v)) throw bad(text, i, '');
      return v;
    });
    case 'Float16': case 'Float32': case 'Float64': return (c, bad) => readFloats(type, c, (text, i) => { const v = parseFloatStrict(text); if (v === null) throw bad(text, i, ''); return v; });
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256': return each((text) => {
      const v = parseDecimal(text, type.precision, type.scale);
      if (v === null) throw arrowErr(`Parser error: Invalid decimal format: ${debugStr(text)}`);
      if (v === undefined) throw arrowErr(`Parser error: ${debugStr(text)} does not fit in ${typeToString(type)}`);
      return v;
    }, fastDecimal(type));
    case 'Date32': return each(parseDate, (b, s, e) => (e - s === 10 ? fastDate(b, s) : NaN));
    case 'Date64': return each((text) => {
      if (Buffer.byteLength(text) > 10) { const t = parseTimestamp(text); return typeof t === 'string' ? null : t.sec * 1000 + Math.trunc(t.nanos / 1e6); }
      const d = /^\d/.test(text) && text.trim() === text ? parseDate(text) : null;
      return d === null ? null : d * 86400000;
    }, null);
    case 'Time32': case 'Time64': {
      const div = 1_000_000_000n / BigInt(unitPerSecond(type.unit)), int = type.kind === 'Time32' ? D.Int32 : D.Int64;
      return each((text) => {
        const t = parseTime(text);
        if (t !== null) return norm(t / div);
        const v = /^[+-]?\d+$/.test(text) ? norm(BigInt(text.replace(/^\+/, ''))) : null;
        return v === null || !fitsInt(int, v) ? null : v;
      }, null);
    }
    case 'Timestamp': return timestampParser(type);
    default: return null;
  }
}
function fastDecimal({ precision, scale }: DecimalType): (b: Uint8Array, s: number, e: number) => number {
  const limit = precision <= 15 ? pow10n(precision) : 1e15;
  return (b, s, e) => {
    let p = s, neg = false, v = 0, dot = -1;
    if (b[p] === 45) { neg = true; p++; }
    if (e - p > 15 || e === p) return NaN;
    for (const from = p; p < e; p++) {
      const d = b[p]! - 48;
      if (d >= 0 && d <= 9) v = v * 10 + d;
      else if (d === -2 && dot < 0 && e - from > 1) dot = p;
      else return NaN;
    }
    const k = scale - (dot < 0 ? 0 : e - dot - 1);
    if (k < 0 || k > 22) return NaN;
    v *= pow10n(k);
    return v >= limit ? NaN : neg ? 0 - v : v;
  };
}
function timestampParser(type: TimestampType): CellParser {
  const { unit, tz } = type, k = unitPerSecond(unit), sub = 1e9 / k, utc = tz === null || tz === 'UTC' || tz === 'Z' || /^[+-]00:?00$/.test(tz);
  /** Whole ticks, rounded down. */
  const slow = (text: string, i: number, bad: BadCell): bigint => {
    const zone = tz === null ? null : getZone(tz), t = parseTimestamp(text, zone);
    if (typeof t === 'string') throw bad(text, i, t);
    const v = BigInt(t.sec) * BigInt(k) + (k === 1 ? 0n : BigInt(Math.floor(t.nanos / sub)));
    if (unit === 'Nanosecond' && !fitsInt(D.Int64, v)) {
      const off = zone === null ? 0 : zone.offsetAtUtc(t.sec), local = t.sec + off, days = Math.floor(local / 86400);
      throw bad(text, i, `${formatDate(days)}T${formatTime(local - days * 86400, t.nanos)}${formatOffset(Math.round(off / 60) * 60, true)} would overflow 64-bit signed nanoseconds`);
    }
    return v;
  };
  if (unit !== 'Nanosecond') return (c, bad, other) => readEach(type, c, (text, i) => norm(BigInt(other?.(i)?.(text) ?? slow(text, i, bad))), other !== undefined ? null : (b, s, e) => {
    const v = fastTimestamp(b, s, e, utc) * k + Math.trunc(fastNanos / sub);
    return v <= MAX_SAFE && v >= -MAX_SAFE ? v : NaN;
  });
  return ({ b, P, base, step, n, valid }, bad, other) => {
    const out = new NanoBuilder(n);
    for (let i = 0, at = base; i < n; i++, at += step) {
      if (valid !== null && valid[i] === 0) continue;
      const s = P[at]!, e = P[at + 1]!, sec = other !== undefined ? NaN : fastTimestamp(b, s, e, utc);
      if (sec < 9223372036 && sec > -9223372036) out.set(i, sec, fastNanos);
      else { const text = textAt(b, s, e); out.setBig(i, BigInt(other?.(i)?.(text) ?? slow(text, i, bad))); }
    }
    return out.finish(type, valid);
  };
}
