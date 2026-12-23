/* Ported from Apache Arrow parquet-rs (Apache-2.0). Reads one column of one row group, page by page. */
import zlib from 'node:zlib';
import type { DataType as DT } from '../../arrow/datatype.ts';
import { valueType } from '../../arrow/datatype.ts';
import { concat, encodeAs, NO_DATA, storageOf, Vector, type Data } from '../../arrow/vector.ts';
import { DataFusionError } from '../../util/errors.ts';
import { ThriftReader } from '../../util/thrift.ts';
import { decompress, decompressAsync, threaded } from './codec.ts';
import { decodeHybrid, readLevels, type Levels } from './decode.ts';
import { eofErr, parquetErr, readPageHeader, type ColumnChunkMeta, type Encoding, type LeafColumn, type PageHeader, type PageLocation } from './format.ts';
import { checkCodes, decodeValues, gather, spread } from './values.ts';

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
interface Packed { readonly header: PageHeader; readonly body: Uint8Array; data: Uint8Array | Promise<Uint8Array> | null }

/** Pages waiting to be decoded, per column. Their decompression runs on other threads meanwhile. */
const AHEAD = 3;
/** Hands out the pages of a chunk in order, decompressing a few ahead. */
class PageStream {
  private readonly src: ChunkBytes;
  private readonly meta: ColumnChunkMeta;
  private readonly eager: boolean;
  private readonly verify: boolean;
  private readonly name: string;
  private reader: ThriftReader | null = null;
  private next = 0;
  private slotsLeft: number;
  private queue: Packed[] = [];

  constructor(src: ChunkBytes, meta: ColumnChunkMeta, eager: boolean, verify: boolean, name: string) {
    this.src = src;
    this.meta = meta;
    this.eager = eager;
    this.verify = verify;
    this.name = name;
    this.slotsLeft = meta.numValues;
    if (src.dictionary === null) this.next = 1;
  }
  private page(r: ThriftReader): Packed {
    const header = readPageHeader(r), size = header.compressedSize;
    if (size > r.end - r.pos) throw eofErr(`Page of ${size} bytes does not fit in the ${r.end - r.pos} bytes left of its column chunk`);
    const body = r.buf.subarray(r.pos, r.pos + size);
    r.pos += size;
    return { header, body, data: null };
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
        this.push(this.page(new ThriftReader(await p.bytes)));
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
    while (this.queue.length < AHEAD && this.slotsLeft > 0 && r.pos < r.end) this.push(this.page(r));
  }
  /** Moves past the page `peek` returned. */
  drop(): void { if (this.queue.length > 0) this.queue.shift(); else this.next++; }
  private start(p: Packed): void {
    const { header: h, body } = p, codec = h.type === 'DATA_PAGE_V2' && !h.compressed ? 'UNCOMPRESSED' : this.meta.codec;
    if (this.verify && h.crc !== null && zlib.crc32(body) >>> 0 !== h.crc >>> 0) throw parquetErr('Page CRC checksum mismatch');
    const levels = h.type === 'DATA_PAGE_V2' ? h.defBytes + h.repBytes : 0;
    if (codec === 'UNCOMPRESSED') { p.data = decompress(codec, body, h.uncompressedSize); return; }
    const src = levels === 0 ? body : body.subarray(levels), size = h.uncompressedSize - levels;
    // The levels of version 2 pages stay uncompressed in front.
    const join = (v: Uint8Array): Uint8Array => { if (levels === 0) return plainArray(v); const out = new Uint8Array(levels + v.length); out.set(body.subarray(0, levels)); out.set(v, levels); return out; };
    if (this.eager && threaded(codec, src.length)) { const d = decompressAsync(codec, src, size).then(join); d.catch(() => {}); p.data = d; } else p.data = join(decompress(codec, src, size));
  }
  /** Decompressed bytes of the page `peek` returned, which it also moves past. */
  async take(): Promise<Uint8Array> {
    const p = this.queue.shift()!;
    try { if (p.data === null) this.start(p); } catch (e) { throw e instanceof DataFusionError ? e : parquetErr(`Cannot decompress a page of column '${this.name}': ${(e as Error).message}`); }
    if (this.reader !== null) this.fill();
    return p.data!;
  }
  /** Whether page bytes share memory with the rest of the chunk. */
  get shared(): boolean { return this.meta.codec === 'UNCOMPRESSED'; }
}
/** A Buffer seen as a plain Uint8Array, so loops see one kind of array. */
const plainArray = (b: Uint8Array): Uint8Array => (b.constructor === Uint8Array ? b : new Uint8Array(b.buffer, b.byteOffset, b.byteLength));

/** A decoded page and how much of it has been handed out. */
interface Piece {
  /** Null when every slot is null. */
  readonly vec: Vector | null;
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
  /** Whether strings and binaries with few distinct values stay dictionary-encoded. */
  readonly keepDictionary: boolean;
}

export class LeafReader {
  private readonly spec: LeafSpec;
  private readonly pages: PageStream;
  private readonly numValues: number;
  private dict: Vector | null = null;
  private keep = false;
  private cur: Piece | null = null;
  private started = false;

  constructor(spec: LeafSpec, meta: ColumnChunkMeta, bytes: ChunkBytes, eager: boolean, verify: boolean) {
    this.spec = spec;
    this.numValues = meta.numValues;
    this.pages = new PageStream(bytes, meta, eager, verify, spec.leaf.path.join('.'));
  }
  private short(): Error { return parquetErr(`Column '${this.spec.leaf.path.join('.')}' ends before the last row of its row group`); }

  /** Decodes the next page. False at the end of the chunk, or at a page that was not loaded. */
  private async step(): Promise<boolean> {
    const p = await this.pages.peek();
    this.cur = null;
    if (p === null || typeof p === 'number') return false;
    const h = p.header, shared = this.pages.shared || (h.type === 'DATA_PAGE_V2' && !h.compressed), src = plainArray(await this.pages.take());
    try {
      if (h.type === 'DICTIONARY_PAGE') { this.readDictionary(h, src, shared); return true; }
      this.cur = this.decode(h, src, shared);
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
    this.dict = new Vector(type, k, decodeValues(leaf, type, 'PLAIN', src, 0, k, k, shared));
    const s = storageOf(type);
    this.keep = this.spec.type.kind === 'Dictionary' || (this.spec.keepDictionary && (s === 'str' || s === 'bin') && k * 2 <= this.numValues);
  }

  private decode(h: PageHeader, src: Uint8Array, shared: boolean): Piece {
    const { leaf, listDef } = this.spec, { maxDef, maxRep } = leaf, n = h.numValues, v2 = h.type === 'DATA_PAGE_V2';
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
    const piece = (vec: Vector | null, slots: number): Piece => { if (vec !== null && vec.length !== slots) throw parquetErr('Page has a wrong number of values'); return { vec, n, def, rep, rows, starts, row: 0, level: 0, slot: 0 }; };
    if (typeof def === 'number') {
      // Every slot is null, or every one has a value.
      if (def < maxDef) return piece(null, def >= listDef ? n : 0);
      if (many) implausible();
      return piece(this.values(h, src, p, n, n, null, shared), n);
    }
    let valid = def, slots = n, count = 0;
    if (listDef === 0) { if (maxDef !== 1) valid = atLeast(def, maxDef); } else { valid = slotValidity(def, listDef, maxDef); slots = valid.length; }
    for (let i = 0; i < slots; i++) count += valid[i]!;
    return piece(count === 0 ? null : this.values(h, src, p, count, slots, count === slots ? null : valid, shared), slots);
  }

  /** Decodes `n` values and puts them in the valid slots. */
  private values(h: PageHeader, src: Uint8Array, p: number, n: number, slots: number, valid: Uint8Array | null, shared: boolean): Vector {
    const { leaf, type } = this.spec, vt = valueType(type);
    if (h.encoding === 'RLE_DICTIONARY' || h.encoding === 'PLAIN_DICTIONARY') {
      const dict = this.dict;
      if (dict === null) throw parquetErr('Dictionary page is missing for a dictionary-encoded page');
      let codes = new Int32Array(n);
      if (n > 0) {
        if (p >= src.length) throw eofErr('Not enough data to read dictionary indices');
        const width = src[p]!;
        if (width > 32) throw parquetErr(`Invalid or corrupted RLE bit width ${width}. Max allowed is 32`);
        decodeHybrid(src, p + 1, src.length, width, codes, n, 'code');
        if (width >= 32 || 2 ** width > dict.length) checkCodes(codes, n, dict.length);
      }
      if (this.keep) {
        if (valid !== null) codes = spread(codes, valid, type) as Int32Array<ArrayBuffer>;
        return Vector.encoded(type, codes, dict, valid);
      }
      const d = gather(dict.data, codes);
      return new Vector(vt, slots, valid === null ? d : spread(d, valid, vt), valid);
    }
    if (vt.kind === 'Null') return new Vector(vt, slots, NO_DATA);
    let d = decodeValues(leaf, vt, h.encoding, src, p, n, h.numValues, shared);
    if (d.length > n) d = Array.isArray(d) ? (d.slice(0, n) as Data) : (d as Int32Array).subarray(0, n);
    return new Vector(vt, slots, valid === null ? d : spread(d, valid, vt), valid);
  }

  /** Reads rows: each run skips some rows, then takes some. */
  async read(runs: readonly RowRun[]): Promise<LeafData> {
    const { maxRep } = this.spec.leaf, vecs: Vector[] = [], defs: [Levels, number][] = [], reps: [Levels, number][] = [];
    let left = 0, n = 0;
    const take = (c: Piece, r: number, to: number): void => {
      const from = c.level, levels = to - from;
      if (levels > 0) {
        const def = part(c.def, from, to), slots = this.spec.listDef === 0 ? levels : slotCount(def, levels, this.spec.listDef);
        vecs.push(c.vec === null ? this.nulls(slots) : c.vec.slice(c.slot, slots));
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
