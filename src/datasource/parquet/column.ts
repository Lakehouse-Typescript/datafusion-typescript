/* Ported from Apache Arrow parquet-rs (Apache-2.0). Reads one column of one row group, page by page. */
import zlib from 'node:zlib';
import type { DataType as DT } from '../../arrow/datatype.ts';
import { valueType } from '../../arrow/datatype.ts';
import { concat, encodeAs, NO_DATA, storageOf, Vector, type Data, type NumData } from '../../arrow/vector.ts';
import { DataFusionError } from '../../util/errors.ts';
import { align, kernels, SPARE } from '../../util/kernels.ts';
import { snappyInHeap } from '../../util/snappy.ts';
import { ThriftReader } from '../../util/thrift.ts';
import { isDue, pause } from '../../util/turns.ts';
import { decompress, decompressAsync, plausible, threaded } from './codec.ts';
import type { ColumnCipher } from './crypto.ts';
import { decodeHybrid, readLevels, type Levels, type Slices } from './decode.ts';
import { eofErr, parquetErr, readPageHeader, type Codec, type ColumnChunkMeta, type Encoding, type LeafColumn, type PageHeader, type PageLocation } from './format.ts';
import type { TextPool } from './pool.ts';
import { badCode, byteSlices, checkCodes, copyFrom, decodeValues, fromSlices, gather, gatherFrom, isText, spread } from './values.ts';

/** Values of a leaf for some rows: one slot per element of the innermost list around it, plus the levels that place them. */
export interface LeafData {
  readonly vec: Vector;
  /** Number of levels. */
  readonly n: number;
  readonly def: Levels;
  readonly rep: Levels;
}
/** Bytes of a column chunk: all of it, or its dictionary and the pages that are needed. */
export interface ChunkBytes {
  readonly whole: Promise<Uint8Array> | null;
  readonly dictionary: Promise<Uint8Array> | null;
  /** With `whole` null: every data page in order, with its number of rows; `bytes` is null for those not needed. */
  readonly pages: readonly { readonly rows: number; readonly bytes: Promise<Uint8Array> | null }[];
}
interface Packed { readonly header: PageHeader; readonly body: Uint8Array; data: Promise<Uint8Array> | null }
/** Bytes of a page. */
interface Opened {
  readonly src: Uint8Array;
  /** The bytes share memory with other data. */
  readonly shared: boolean;
  /** Where they are in the memory of the kernels, until its next use. Otherwise -1. */
  readonly at: number;
}

/** Pages waiting to be decoded, per column. Their decompression runs on other threads meanwhile. */
const AHEAD = 3;
/** Hands out the pages of a chunk in order, decompressing a few ahead. */
class PageStream {
  private readonly src: ChunkBytes;
  private readonly meta: ColumnChunkMeta;
  private readonly eager: boolean;
  private readonly verify: boolean;
  private readonly name: string;
  private readonly cipher: ColumnCipher | null;
  /** Number of the next page of `whole`: -1 is the dictionary. Encryption binds a page to it. */
  private number: number;
  private reader: ThriftReader | null = null;
  private next = 0;
  private slotsLeft: number;
  private queue: Packed[] = [];

  constructor(src: ChunkBytes, meta: ColumnChunkMeta, eager: boolean, verify: boolean, name: string, cipher: ColumnCipher | null) {
    this.src = src;
    this.meta = meta;
    this.eager = eager;
    this.verify = verify;
    this.name = name;
    this.cipher = cipher;
    this.number = meta.dictionaryPageOffset === null ? 0 : -1;
    this.slotsLeft = meta.numValues;
    if (src.dictionary === null) this.next = 1;
  }
  private page(r: ThriftReader, number: number): Packed {
    const { cipher } = this, header = readPageHeader(cipher === null ? r : cipher.header(r, number)), size = header.compressedSize;
    if (size > r.end - r.pos) throw eofErr(`Page of ${size} bytes does not fit in the ${r.end - r.pos} bytes left of its column chunk`);
    const body = r.buf.subarray(r.pos, r.pos + size);
    r.pos += size;
    if (cipher === null) return { header, body, data: null };
    if (this.verify && !intact({ header, body })) throw parquetErr('Page CRC checksum mismatch');
    return { header: { ...header, crc: null }, body: cipher.body(body, number), data: null };
  }
  /** The next page without its data, or the number of rows of a page that was not loaded. Null at the end. */
  async peek(): Promise<Packed | number | null> {
    const { src } = this;
    if (this.queue.length > 0) return this.queue[0]!;
    if (src.whole === null) {
      while (this.queue.length === 0) {
        const p = this.next === 0 ? { rows: 0, bytes: src.dictionary } : src.pages[this.next - 1];
        if (p === undefined) return null;
        if (p.bytes === null) return p.rows;
        this.next++;
        this.push(this.page(new ThriftReader(await p.bytes), this.next - 2));
      }
      return this.queue[0]!;
    }
    if (this.reader === null) this.reader = new ThriftReader(await src.whole);
    this.fill();
    return this.queue[0] ?? null;
  }
  private push(p: Packed): void {
    if (p.header.type === 'INDEX_PAGE') return;
    if (p.header.type !== 'DICTIONARY_PAGE') this.slotsLeft -= p.header.numValues;
    if (this.eager) this.start(p);
    this.queue.push(p);
  }
  private fill(): void {
    const r = this.reader!;
    // Some old writers understate the size of a chunk, so its number of values says where it ends.
    while (this.queue.length < AHEAD && this.slotsLeft > 0 && r.pos < r.end) { const p = this.page(r, this.number); if (p.header.type !== 'INDEX_PAGE') this.number++; this.push(p); }
  }
  /** Moves past the page `peek` returned. */
  drop(): void { if (this.queue.length > 0) this.queue.shift(); else this.next++; }
  private codec(h: PageHeader): Codec { return h.type === 'DATA_PAGE_V2' && !h.compressed ? 'UNCOMPRESSED' : this.meta.codec; }
  /** Starts to decompress a page on another thread, if that pays off. */
  private start(p: Packed): void {
    const { header: h, body } = p, codec = this.codec(h), levels = levelBytes(h);
    if (!threaded(codec, body.length - levels) || (this.verify && !intact(p))) return;
    const d = decompressAsync(codec, levels === 0 ? body : body.subarray(levels), h.uncompressedSize - levels).then((v) => withLevels(body, levels, v));
    d.catch(() => {});
    p.data = d;
  }
  /** Moves past the page `peek` returned, and gives it. */
  take(): Packed {
    const p = this.queue.shift()!;
    if (this.reader !== null) this.fill();
    return p;
  }
  /** The bytes of a page that no other thread decompresses. */
  open(p: Packed): Opened {
    const { header: h, body } = p, codec = this.codec(h), levels = levelBytes(h), src = levels === 0 ? body : body.subarray(levels), size = h.uncompressedSize - levels;
    try {
      if (this.verify && !intact(p)) throw parquetErr('Page CRC checksum mismatch');
      if (codec === 'UNCOMPRESSED') return { src: plainArray(decompress(codec, body, h.uncompressedSize)), shared: true, at: -1 };
      if (codec === 'SNAPPY' && size > 0) {
        plausible(size, src.length, 22);
        // With room for the values, which take up to 8 bytes each.
        const at = snappyInHeap(plainArray(src), size, levels, h.numValues * 8 + 2 * SPARE);
        if (at >= 0) {
          const { u8 } = kernels!.heap;
          if (levels > 0) u8.set(body.subarray(0, levels), at - levels);
          return { src: u8.subarray(at - levels, at + size), shared: true, at: at - levels };
        }
      }
      return { src: withLevels(body, levels, decompress(codec, src, size)), shared: false, at: -1 };
    } catch (e) { throw e instanceof DataFusionError ? e : parquetErr(`Cannot decompress a page of column '${this.name}': ${(e as Error).message}`); }
  }
}
/** The levels of version 2 pages stay uncompressed in front of the values. */
const levelBytes = (h: PageHeader): number => (h.type === 'DATA_PAGE_V2' ? h.defBytes + h.repBytes : 0);
function withLevels(body: Uint8Array, levels: number, values: Uint8Array): Uint8Array {
  if (levels === 0) return plainArray(values);
  const out = new Uint8Array(levels + values.length);
  out.set(body.subarray(0, levels));
  out.set(values, levels);
  return out;
}
const intact = ({ header: { crc }, body }: Pick<Packed, 'header' | 'body'>): boolean => crc === null || zlib.crc32(body) >>> 0 === crc >>> 0;
/** A Buffer seen as a plain Uint8Array, so loops see one kind of array. */
const plainArray = (b: Uint8Array): Uint8Array => (b.constructor === Uint8Array ? b : new Uint8Array(b.buffer, b.byteOffset, b.byteLength));

/** Numbers of a page, one per slot, in memory that the next page of the column uses again. */
interface Loose { readonly from: NumData; /** What to look them up in. */ readonly dict: NumData | null; /** They are codes that stay codes. */ readonly codes: boolean }
type NumClass = new (n: number) => NumData;
/** A decoded page and how much of it has been handed out. */
interface Piece {
  /** Null when every slot is null, or with `loose`. */
  readonly vec: Vector | null;
  readonly loose: Loose | null;
  readonly n: number;
  readonly def: Levels;
  readonly rep: Levels;
  readonly rows: number;
  /** For repeated columns: where each row starts. */
  readonly starts: Int32Array | null;
  row: number;
  level: number;
  slot: number;
}

/** Rows to skip, then rows to read. */
export type RowRun = readonly [skip: number, take: number];

export interface LeafSpec {
  readonly leaf: LeafColumn;
  readonly type: DT;
  /** Definition level at which the innermost list around the leaf has an element; 0 without a list. */
  readonly listDef: number;
  /** Whether columns with few distinct values stay dictionary-encoded. */
  readonly keepDictionary: boolean;
  /** Finds texts that come again. Only for texts whose type is not a dictionary itself. */
  readonly pool?: TextPool | null;
  /** Opens the pages of an encrypted column. */
  readonly cipher?: ColumnCipher | null;
}

export class LeafReader {
  private readonly spec: LeafSpec;
  private readonly pages: PageStream;
  private readonly numValues: number;
  private dict: Vector | null = null;
  /** Codes in the pool of this column for those of its own dictionary. */
  private pooled: Int32Array | null = null;
  private keep = false;
  private buffer: NumData | null = null;
  private cur: Piece | null = null;
  private started = false;

  constructor(spec: LeafSpec, meta: ColumnChunkMeta, bytes: ChunkBytes, eager: boolean, verify: boolean) {
    this.spec = spec;
    this.numValues = meta.numValues;
    this.pages = new PageStream(bytes, meta, eager, verify, spec.leaf.path.join('.'), spec.cipher ?? null);
  }
  private short(): Error { return parquetErr(`Column '${this.spec.leaf.path.join('.')}' ends before the last row of its row group`); }

  /** Decodes the next page. False at the end of the chunk, or at a page that was not loaded. */
  private async step(): Promise<boolean> {
    if (isDue()) await pause();
    const p = await this.pages.peek();
    this.cur = null;
    if (p === null || typeof p === 'number') return false;
    const h = p.header;
    let ready: Uint8Array | null = null;
    this.pages.take();
    if (p.data !== null) ready = await p.data;
    // The kernels' memory is shared, so nothing may wait between here and the end of decoding.
    const page: Opened = ready === null ? this.pages.open(p) : { src: ready, shared: false, at: -1 };
    try {
      if (h.type === 'DICTIONARY_PAGE') { this.readDictionary(h, page.src, page.shared); return true; }
      this.cur = this.decode(h, page);
    } catch (e) { throw e instanceof DataFusionError ? e : parquetErr(`Cannot decode a page of column '${this.spec.leaf.path.join('.')}': ${(e as Error).message}`); }
    if (!this.started && this.cur.starts !== null && this.cur.n > 0 && this.cur.starts[0] !== 0) throw parquetErr('first repetition level of a column chunk must be 0');
    this.started = true;
    return true;
  }
  /** Loads the next page of values. False at the end of the chunk. */
  private async load(): Promise<boolean> {
    do { if (!(await this.step())) return false; } while (this.cur === null);
    return true;
  }
  private readDictionary(h: PageHeader, src: Uint8Array, shared: boolean): void {
    const { leaf } = this.spec, type = valueType(this.spec.type), k = h.numValues;
    if (this.dict !== null || this.started) throw parquetErr('Column chunk cannot have more than one dictionary');
    if (h.encoding !== 'PLAIN' && h.encoding !== 'PLAIN_DICTIONARY') throw parquetErr(`Invalid encoding for dictionary: ${h.encoding}`);
    if (leaf.physical === 'BOOLEAN') throw parquetErr('Booleans cannot have a dictionary');
    // The same bound as for the values themselves: a fixed width of zero bytes takes no space.
    if (k > Math.max(src.length, 1) * 8) throw parquetErr(`${src.length} bytes cannot hold a dictionary of ${k} values`);
    const s = storageOf(type), { pool } = this.spec;
    if (pool != null && leaf.physical === 'BYTE_ARRAY' && k > 0) {
      const texts = byteSlices(leaf, 'PLAIN', src, 0, k, k);
      this.pooled = pool.adopt(texts, this.numValues);
      this.dict = this.pooled !== null ? pool.dictionary(type) : new Vector(type, k, fromSlices(texts, type, shared, isText(leaf)));
    } else this.dict = new Vector(type, k, decodeValues(leaf, type, 'PLAIN', src, 0, k, k, shared));
    const coded = s === 'str' || s === 'bin' || ArrayBuffer.isView(this.dict.data);
    this.keep = this.spec.type.kind === 'Dictionary' || (this.spec.keepDictionary && coded && (k * 2 <= this.numValues || this.pooled !== null));
  }

  private decode(h: PageHeader, page: Opened): Piece {
    const { src } = page, { leaf, listDef } = this.spec, { maxDef, maxRep } = leaf, n = h.numValues, v2 = h.type === 'DATA_PAGE_V2';
    let rep: Levels = 0, def: Levels = 0, p = 0;
    // Runs can stand for many values, but not for this many in so few bytes.
    const implausible = (): never => { throw parquetErr(`${src.length} bytes cannot hold a page of ${n} values`); };
    const many = n > 1 << 24 && n > src.length * 4096;
    const levels = (end: number, max: number, e: Encoding): Levels | null => { let l: Levels | null; [l, p] = readLevels(src, p, end, max, n, e, !v2, many); return l; };
    rep = levels(v2 ? h.repBytes : src.length, maxRep, v2 ? 'RLE' : h.repEncoding) ?? implausible();
    if (v2) p = h.repBytes;
    def = levels(v2 ? h.repBytes + h.defBytes : src.length, maxDef, v2 ? 'RLE' : h.defEncoding) ?? implausible();
    if (v2) p = h.repBytes + h.defBytes;
    if (many && maxRep > 0) implausible();
    let starts: Int32Array | null = null, rows = n;
    if (maxRep > 0) { starts = rowStarts(rep, n); rows = starts.length; }
    const piece = (v: Vector | Loose | null, slots: number): Piece => {
      const vec = v instanceof Vector ? v : null;
      if (vec !== null && vec.length !== slots) throw parquetErr('Page has a wrong number of values');
      return { vec, loose: vec === null ? (v as Loose | null) : null, n, def, rep, rows, starts, row: 0, level: 0, slot: 0 };
    };
    if (typeof def === 'number') {
      // Every slot is null, or every one has a value.
      if (def < maxDef) return piece(null, def >= listDef ? n : 0);
      if (many) implausible();
      return piece((maxRep === 0 ? this.numbers(h, page, p, n) : null) ?? this.values(h, page, p, n, n, null), n);
    }
    let valid = def, slots = n, count = 0;
    if (listDef === 0) { if (maxDef !== 1) valid = atLeast(def, maxDef); } else { valid = slotValidity(def, listDef, maxDef); slots = valid.length; }
    for (let i = 0; i < slots; i++) count += valid[i]!;
    return piece(count === 0 ? null : this.values(h, page, p, count, slots, count === slots ? null : valid), slots);
  }

  /** Room for the numbers of one page. */
  private roomFor(make: NumClass, n: number): NumData {
    if (this.buffer === null || this.buffer.constructor !== make || this.buffer.length < n) this.buffer = new make(Math.max(n, 1024));
    return this.buffer;
  }
  /** Values of a page without nulls, for the most common types and encodings. Null for the rest. */
  private numbers(h: PageHeader, page: Opened, p: number, n: number): Loose | null {
    const { leaf, type } = this.spec, { src, at } = page, coded = h.encoding === 'RLE_DICTIONARY' || h.encoding === 'PLAIN_DICTIONARY';
    if (coded) {
      const { dict } = this;
      if (dict === null || n === 0 || !(this.keep || ArrayBuffer.isView(dict.data))) return null;
      return { from: this.codes(page, p, n, dict.length, this.roomFor(Int32Array, n) as Int32Array), dict: this.keep ? null : (dict.data as NumData), codes: this.keep };
    }
    if (h.encoding !== 'PLAIN') return null;
    const s = storageOf(type), size = src.length - p;
    if (leaf.physical === 'INT64' && s === 'wide' && type.kind !== 'UInt64' && kernels !== null && size >= n * 8) {
      const from = at >= 0 ? at + p : 0, out = align(at >= 0 ? at + src.length + SPARE : 0);
      if (at < 0) { if (!kernels.room(n * 8 + SPARE)) return null; kernels.heap.u8.set(src.subarray(p, p + n * 8), 0); }
      if (!kernels.run.longs(from, out, n)) return null;
      const room = this.roomFor(Float64Array, n);
      room.set(kernels.heap.f64.subarray(out >> 3, (out >> 3) + n));
      return { from: room, dict: null, codes: false };
    }
    const make = leaf.physical === 'DOUBLE' && s === 'f64' ? Float64Array : leaf.physical === 'FLOAT' && s === 'f32' ? Float32Array : leaf.physical === 'INT32' && s === 'i32' ? Int32Array : null;
    if (make === null || size < n * make.BYTES_PER_ELEMENT) return null;
    const room = this.roomFor(make, n);
    new Uint8Array(room.buffer).set(src.subarray(p, p + n * make.BYTES_PER_ELEMENT));
    return { from: room, dict: null, codes: false };
  }
  /** Reads `n` codes that point into the dictionary, which has `size` values. */
  private codes(page: Opened, p: number, n: number, size: number, out: Int32Array): Int32Array {
    const { pooled } = this;
    if (pooled === null) return this.rawCodes(page, p, n, size, out);
    this.rawCodes(page, p, n, pooled.length, out);
    for (let i = 0; i < n; i++) out[i] = pooled[out[i]!]!;
    this.spec.pool!.note(n);
    return out;
  }
  private rawCodes({ src, at }: Opened, p: number, n: number, k: number, out: Int32Array): Int32Array {
    if (n === 0) return out;
    const end = src.length;
    if (p >= end) throw eofErr('Not enough data to read dictionary indices');
    const width = src[p]!;
    if (width > 32) throw parquetErr(`Invalid or corrupted RLE bit width ${width}. Max allowed is 32`);
    if (width === 0) out.fill(0, 0, n);
    else if (kernels !== null && (at >= 0 || kernels.room(align(end - p + SPARE) + n * 4 + SPARE))) {
      const from = at >= 0 ? at + p + 1 : 0, to = at >= 0 ? at + end : end - p - 1, dst = align(to + SPARE);
      if (at < 0) kernels.heap.u8.set(src.subarray(p + 1), 0);
      const top = kernels.run.hybrid(from, to, width, dst, n);
      if (top < 0) throw eofErr('Not enough data to read levels or dictionary indices');
      if (top >= k) throw badCode(k);
      out.set(kernels.heap.i32.subarray(dst >> 2, (dst >> 2) + n));
      return out;
    } else decodeHybrid(src, p + 1, end, width, out, n, 'code');
    if (width >= 32 || 2 ** width > k) checkCodes(out, n, k);
    return out;
  }
  /** Decodes `n` values and puts them in the valid slots. */
  private values(h: PageHeader, page: Opened, p: number, n: number, slots: number, valid: Uint8Array | null): Vector {
    const { leaf, type } = this.spec, { src, shared } = page, vt = valueType(type);
    if (h.encoding === 'RLE_DICTIONARY' || h.encoding === 'PLAIN_DICTIONARY') {
      const dict = this.dict;
      if (dict === null) throw parquetErr('Dictionary page is missing for a dictionary-encoded page');
      let codes = this.codes(page, p, n, dict.length, new Int32Array(n));
      if (this.keep) {
        if (valid !== null) codes = spread(codes, valid, type) as Int32Array;
        return Vector.encoded(type, codes, dict, valid);
      }
      const d = gather(dict.data, codes);
      return new Vector(vt, slots, valid === null ? d : spread(d, valid, vt), valid);
    }
    if (vt.kind === 'Null') return new Vector(vt, slots, NO_DATA);
    const { pool } = this.spec;
    let d: Data;
    if (pool != null && leaf.physical === 'BYTE_ARRAY') {
      const plain = h.encoding === 'PLAIN', some = (): Slices => { const all = byteSlices(leaf, h.encoding, src, p, n, h.numValues); return all.n > n ? { ...all, n } : all; };
      let s = plain ? null : some();
      const codes = s === null ? pool.plain(src, p, n) : pool.codes(s);
      if (codes !== null) return Vector.encoded(type, valid === null ? codes : (spread(codes, valid, type) as Int32Array), pool.dictionary(vt), valid);
      s ??= some();
      d = fromSlices(s, vt, shared && s.buf === src, isText(leaf));
    } else d = decodeValues(leaf, vt, h.encoding, src, p, n, h.numValues, shared);
    if (d.length > n) d = Array.isArray(d) ? (d.slice(0, n) as Data) : (d as Int32Array).subarray(0, n);
    return new Vector(vt, slots, valid === null ? d : spread(d, valid, vt), valid);
  }

  /** Reads rows: each run skips some rows, then takes some. */
  async read(runs: readonly RowRun[]): Promise<LeafData> {
    const { maxRep } = this.spec.leaf, vecs: Vector[] = [], defs: [Levels, number][] = [], reps: [Levels, number][] = [];
    let left = 0, n = 0, room = 0;
    for (const r of runs) room += r[1];
    /** Values copied out of pages, up to `filled`. */
    let out: NumData | null = null, coded = false, filled = 0;
    const flush = (): void => {
      if (out === null) return;
      const d = filled === out.length ? out : out.subarray(0, filled);
      vecs.push(coded ? Vector.encoded(this.spec.type, d as Int32Array, this.dict!, null) : new Vector(valueType(this.spec.type), filled, d));
      room -= filled;
      out = null;
    };
    const copy = (loose: Loose, at: number, count: number): void => {
      const { from, dict } = loose, make = (dict ?? from).constructor as NumClass, codes = loose.codes;
      if (out !== null && (out.constructor !== make || coded !== codes)) flush();
      if (out === null) { out = new make(room); coded = codes; filled = 0; }
      if (dict === null) copyFrom(from, at, out, filled, count); else gatherFrom(dict, from as Int32Array, at, out, filled, count);
      filled += count;
    };
    const take = (c: Piece, r: number, to: number): void => {
      const from = c.level, levels = to - from;
      if (levels > 0) {
        const def = part(c.def, from, to), slots = this.spec.listDef === 0 ? levels : slotCount(def, levels, this.spec.listDef);
        if (c.loose !== null) copy(c.loose, c.slot, slots);
        else { flush(); vecs.push(c.vec === null ? this.nulls(slots) : c.vec.slice(c.slot, slots)); room -= slots; }
        defs.push([def, levels]);
        if (maxRep > 0) reps.push([part(c.rep, from, to), levels]);
        c.slot += slots;
        n += levels;
      }
      c.level = to;
      c.row += r;
      left -= r;
    };
    for (const [skip, rows] of runs) {
      if (skip > 0) await this.skip(skip);
      left = rows;
      while (left > 0) {
        const c = this.cur;
        if (c === null || c.row === c.rows) { if (!(await this.load())) throw this.short(); continue; }
        const r = Math.min(left, c.rows - c.row), end = c.row + r;
        take(c, r, c.starts === null ? end : end < c.rows ? c.starts[end]! : c.n);
        if (c.starts !== null && end === c.rows) await this.finishRow(take);
      }
    }
    flush();
    const vec = vecs.length === 1 ? vecs[0]! : this.join(vecs);
    return { vec: vec.type === this.spec.type || this.spec.type.kind !== 'Dictionary' ? vec : encodeAs(this.spec.type, vec.plain()), n, def: joinLevels(defs, n), rep: maxRep === 0 ? 0 : joinLevels(reps, n) };
  }
  /** Null slots, sharing the dictionary of the other pages. */
  private nulls(n: number): Vector { return this.keep && this.dict!.length > 0 ? Vector.encoded(this.spec.type, new Int32Array(n), this.dict!, new Uint8Array(n)) : Vector.nulls(this.spec.type, n); }
  private join(vecs: readonly Vector[]): Vector {
    const { type } = this.spec;
    if (vecs.length === 0) return Vector.empty(type);
    // Pages of one chunk may be stored as codes and as values.
    if (type.kind === 'Dictionary' && vecs.some((v) => v.type !== type)) return concat(vecs.map((v) => (v.type === type ? v.plain() : v)), valueType(type));
    return concat(vecs, type);
  }
  /** A row may go on in the next page, which then does not start with repetition level 0. */
  private async finishRow(take: ((c: Piece, r: number, to: number) => void) | null): Promise<void> {
    for (;;) {
      if (!(await this.load())) return;
      const c = this.cur!, to = c.starts!.length > 0 ? c.starts![0]! : c.n;
      if (take !== null) take(c, 0, to); else this.advance(c, 0, to);
      if (c.rows > 0) return;
    }
  }
  private advance(c: Piece, r: number, to: number): void {
    c.slot += this.spec.listDef === 0 ? to - c.level : slotCount(part(c.def, c.level, to), to - c.level, this.spec.listDef);
    c.level = to;
    c.row += r;
  }
  /** Moves past `rows` rows, without decoding the pages that hold nothing else. */
  async skip(rows: number): Promise<void> {
    const flat = this.spec.leaf.maxRep === 0;
    while (rows > 0) {
      const c = this.cur;
      if (c !== null && c.row < c.rows) {
        const r = Math.min(rows, c.rows - c.row), end = c.row + r;
        this.advance(c, r, c.starts === null ? end : end < c.rows ? c.starts[end]! : c.n);
        rows -= r;
        if (c.starts !== null && end === c.rows) await this.finishRow(null);
        continue;
      }
      const p = await this.pages.peek();
      if (p === null) throw this.short();
      const known = typeof p === 'number' ? p : p.header.type === 'DICTIONARY_PAGE' ? -1 : p.header.type === 'DATA_PAGE_V2' ? p.header.numRows : flat ? p.header.numValues : -1;
      if (known >= 0 && known <= rows) { this.pages.drop(); this.cur = null; this.started = true; rows -= known; continue; }
      if (!(await this.step())) throw parquetErr('A page that was not loaded is needed');
    }
  }
}

function rowStarts(rep: Levels, n: number): Int32Array {
  const out = new Int32Array(n);
  let k = 0;
  if (typeof rep === 'number') { if (rep !== 0) return out.subarray(0, 0); for (let i = 0; i < n; i++) out[i] = i; return out; }
  for (let i = 0; i < n; i++) { out[k] = i; k += rep[i] === 0 ? 1 : 0; if (k === n) break; }
  return out.subarray(0, k);
}
export function atLeast(def: Uint8Array, min: number): Uint8Array {
  const out = new Uint8Array(def.length);
  for (let i = 0; i < out.length; i++) out[i] = def[i]! >= min ? 1 : 0;
  return out;
}
/** Validity of the slots a leaf has inside lists: entries that only mark an empty or null list have none. */
function slotValidity(def: Uint8Array, listDef: number, maxDef: number): Uint8Array {
  const out = new Uint8Array(def.length);
  let k = 0;
  for (let i = 0; i < def.length; i++) { const d = def[i]!; if (d >= listDef) out[k++] = d === maxDef ? 1 : 0; }
  return out.subarray(0, k);
}
function slotCount(def: Levels, n: number, listDef: number): number {
  if (typeof def === 'number') return def >= listDef ? n : 0;
  let k = 0;
  for (let i = 0; i < n; i++) k += def[i]! >= listDef ? 1 : 0;
  return k;
}
const part = (l: Levels, from: number, to: number): Levels => (typeof l === 'number' ? l : l.subarray(from, to));
function joinLevels(parts: readonly [Levels, number][], n: number): Levels {
  if (parts.length === 1) return parts[0]![0];
  const first = parts[0]?.[0] ?? 0;
  if (typeof first === 'number' && parts.every(([l]) => l === first)) return first;
  const out = new Uint8Array(n);
  let o = 0;
  for (const [l, k] of parts) { if (typeof l === 'number') out.fill(l, o, o + k); else out.set(l, o); o += k; }
  return out;
}

/** Splits the offset index of a chunk into the pages needed for some row ranges. */
export function pagesFor(locations: readonly PageLocation[], numRows: number, ranges: readonly (readonly [number, number])[]): { rows: number; needed: boolean; at: PageLocation }[] {
  let k = 0;
  return locations.map((at, i) => {
    const end = locations[i + 1]?.firstRow ?? numRows;
    if (end < at.firstRow || at.firstRow > numRows) throw parquetErr('Offset index is not in row order');
    while (k < ranges.length && ranges[k]![1] <= at.firstRow) k++;
    return { rows: end - at.firstRow, needed: k < ranges.length && ranges[k]![0] < end, at };
  });
}
