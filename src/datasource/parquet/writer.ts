/* Ported from Apache Arrow parquet-rs (Apache-2.0). Writes record batches as a Parquet file. */
import type { RecordBatch } from '../../arrow/batch.ts';
import { cmpBytes, cmpNum, cmpStr } from '../../arrow/compare.ts';
import { valueType, type DataType as DT, type Schema } from '../../arrow/datatype.ts';
import type { Raw } from '../../arrow/vector.ts';
import type { ByteSink } from '../source.ts';
import { BloomFilter } from './bloom.ts';
import { compress, compressAsync, threaded } from './codec.ts';
import { DICTIONARY, FileEncryptor, PART, type ColumnCipher } from './crypto.ts';
import { bitsFor } from './decode.ts';
import { ByteBuf, DictionaryBuilder, encodeHybrid, expand, hybridSize, makeEncoder, numberRange, type Dense, type Encoder } from './encode.ts';
import {
  leavesOf, parquetErr, writeColumnIndex, writeFileMeta, writeOffsetIndex, writePageHeader, ENCODING_ORDER, type BoundaryOrder, type ColumnChunkMeta, type ColumnIndex, type ColumnOrder, type Encoding, type FileMeta,
  type KeyValue, type LeafColumn, type OffsetIndex, type PageEncodingStats, type PageHeader, type PageLocation, type PageType, type RawStatistics, type RowGroupMeta, type SchemaNode,
} from './format.ts';
import { encodeArrowSchema } from './flatbuf.ts';
import { columnOptions, resolveOptions, type ColumnWriteOptions, type ParquetWriteOptions, type ResolvedOptions } from './options.ts';
import { ARROW_SCHEMA_KEY, embeddableSchema, toParquetSchema } from './schema.ts';
import { shred, type Shredded } from './shred.ts';
import { plainBytes } from './values.ts';

/** A page waiting for its row group to be written. */
interface Page {
  readonly type: PageType;
  readonly encoding: Encoding;
  /** Version 2 keeps the levels in front of the values, uncompressed. */
  readonly levels: Uint8Array;
  readonly repBytes: number;
  readonly plainSize: number;
  body: Uint8Array | Promise<Uint8Array>;
  readonly raw: Uint8Array;
  readonly numValues: number;
  readonly nulls: number;
  readonly rows: number;
}
interface PageStats { readonly nullPage: boolean; readonly min: Raw; readonly max: Raw; readonly nulls: number; readonly nans: number; readonly rep: number[] | null; readonly def: number[] | null; readonly unencoded: number }

const NOTHING = new Uint8Array(0);
/** Compares values the way the column's statistics do. */
function comparer(leaf: LeafColumn): ((a: Raw, b: Raw) => number) | null {
  if (leaf.node.converted === 'INTERVAL' || leaf.physical === 'INT96') return null;
  const { logical, converted } = leaf.node;
  if (leaf.physical === 'BYTE_ARRAY' && logical?.kind === 'String') return cmpStr as (a: Raw, b: Raw) => number;
  if (leaf.physical === 'BYTE_ARRAY' || (leaf.physical === 'FIXED_LEN_BYTE_ARRAY' && logical?.kind !== 'Float16' && logical?.kind !== 'Decimal' && converted !== 'DECIMAL')) return cmpBytes as (a: Raw, b: Raw) => number;
  if (leaf.physical === 'FLOAT' || leaf.physical === 'DOUBLE' || logical?.kind === 'Float16') return cmpNum as (a: Raw, b: Raw) => number;
  return (a, b) => (a! < b! ? -1 : a! > b! ? 1 : 0);
}
const isFloat = (leaf: LeafColumn): boolean => leaf.physical === 'FLOAT' || leaf.physical === 'DOUBLE' || leaf.node.logical?.kind === 'Float16';

/** Cuts a minimum to at most `limit` bytes. */
function cutMin(b: Uint8Array, limit: number | null, text: boolean): [Uint8Array, boolean] {
  if (limit === null || b.length <= limit) return [b, true];
  let n = limit;
  if (text) { while (n > 0 && (b[n]! & 0xc0) === 0x80) n--; if (n === 0) return [b, true]; }
  return [b.slice(0, n), false];
}
/** Cuts a maximum to at most `limit` bytes and raises it, so that it still is an upper bound. */
function cutMax(b: Uint8Array, limit: number | null, text: boolean): [Uint8Array, boolean] {
  if (limit === null || b.length <= limit) return [b, true];
  if (!text) {
    const out = b.slice(0, limit);
    for (let i = limit - 1; i >= 0; i--) { out[i] = out[i]! + 1; if (out[i] !== 0) return [out, false]; }
    return [b, true];
  }
  let n = limit;
  while (n > 0 && (b[n]! & 0xc0) === 0x80) n--;
  // Raises the last character that has a successor of the same length.
  const chars = [...Buffer.from(b.buffer, b.byteOffset, n).toString('utf8')];
  while (chars.length > 0) {
    const last = chars.pop()!.codePointAt(0)!, next = last + 1;
    if (next <= 0x10ffff && !(next >= 0xd800 && next <= 0xdfff) && next !== 0x80 && next !== 0x800 && next !== 0x10000) return [Buffer.from(chars.join('') + String.fromCodePoint(next), 'utf8'), false];
  }
  return [b, true];
}

/** Collects a column chunk: encodes values into pages and keeps those until the row group is complete. */
class ColumnWriter {
  readonly leaf: LeafColumn;
  private readonly type: DT;
  private readonly o: Required<ColumnWriteOptions>;
  private readonly file: ResolvedOptions;
  private readonly v2: boolean;
  private readonly compare: ((a: Raw, b: Raw) => number) | null;
  /** The statistics compare bytes. With a dictionary, only the distinct values of a page are looked at. */
  private readonly bytes: boolean;
  private readonly text: boolean;
  private readonly cuttable: boolean;
  private readonly onPending: (p: Promise<unknown>, bytes: number) => void;
  // The chunk.
  private pages: Page[] = [];
  private stats: PageStats[] = [];
  private dictionaryPage: Page | null = null;
  private dictionary: DictionaryBuilder | null;
  private readonly encoder: Encoder;
  private bloom: BloomFilter | null = null;
  /** The values so far, if the file shall say how many different ones there are. */
  private readonly seen: Set<string | number> | null;
  private size = 0;
  // The current page.
  private def: Uint8Array;
  private rep: Uint8Array;
  private codes = new Int32Array(0);
  private n = 0;
  private values = 0;
  private rows = 0;
  private min: Raw = null;
  private max: Raw = null;
  private nans = 0;

  constructor(leaf: LeafColumn, type: DT, file: ResolvedOptions, onPending: (p: Promise<unknown>, bytes: number) => void) {
    this.leaf = leaf;
    this.type = type;
    this.file = file;
    this.onPending = onPending;
    this.o = columnOptions(file, leaf.path.join('.'));
    this.v2 = file.writerVersion === '2.0';
    this.compare = this.o.statisticsEnabled === 'none' ? null : comparer(leaf);
    this.bytes = this.compare === cmpStr || this.compare === cmpBytes;
    const { logical } = leaf.node, p = leaf.physical;
    this.text = logical?.kind === 'String';
    this.cuttable = (p === 'BYTE_ARRAY' || p === 'FIXED_LEN_BYTE_ARRAY') && logical?.kind !== 'Float16' && logical?.kind !== 'Decimal';
    this.dictionary = this.o.dictionaryEnabled && p !== 'BOOLEAN' ? new DictionaryBuilder() : null;
    const byVersion: Encoding = !this.v2 ? 'PLAIN' : p === 'BOOLEAN' ? 'RLE' : p === 'INT32' || p === 'INT64' ? 'DELTA_BINARY_PACKED' : p === 'BYTE_ARRAY' || p === 'FIXED_LEN_BYTE_ARRAY' ? 'DELTA_BYTE_ARRAY' : 'PLAIN';
    this.encoder = makeEncoder(this.o.encoding ?? byVersion, leaf);
    this.seen = file.distinctValues ? new Set() : null;
    if (this.o.bloomFilterEnabled) this.bloom = BloomFilter.sized(this.o.bloomFilterNdv, this.o.bloomFilterFpp);
    this.def = new Uint8Array(leaf.maxDef > 0 ? 32768 : 0);
    this.rep = new Uint8Array(leaf.maxRep > 0 ? 32768 : 0);
  }

  write(s: Shredded): void {
    const { n, def, rep } = s, { maxDef } = this.leaf, d = s.values.kind === 'codes' && (s.values.dict.kind === 'words' || this.dictionary === null) ? expand(s.values, 0, s.values.n) : s.values;
    if (this.seen !== null) note(this.seen, d);
    // Like parquet-rs, takes a whole page at a time when every level is the same.
    const batch = maxDef > 0 && rep === null && (def === null || (s.values.n === 0 && def.every((x) => x === def[0]))) ? this.file.dataPageRowCountLimit : this.file.writeBatchSize;
    for (let at = 0, v = 0; at < n; ) {
      let end = Math.min(n, at + batch);
      if (rep !== null) while (end < n && rep[end] !== 0) end++;
      let k = end - at;
      if (def !== null) { k = 0; for (let i = at; i < end; i++) if (def[i] === maxDef) k++; }
      // Long byte arrays go in smaller steps, so that a page or dictionary does not grow far beyond its limit.
      const fit = this.fitting(d, v, k, batch), step = fit >= k ? end - at : Math.max(1, Math.ceil((fit * (end - at)) / k));
      while (at < end) {
        let to = Math.min(end, at + step);
        if (rep !== null) while (to < end && rep[to] !== 0) to++;
        k = to - at;
        if (def !== null) { k = 0; for (let i = at; i < to; i++) if (def[i] === maxDef) k++; }
        this.add(s, at, to, d, v, v + k);
        at = to;
        v += k;
      }
    }
  }
  /** How many of the next `n` values fit in the current page or dictionary. `batch` is the usual number of values per step. */
  private fitting(d: Dense, from: number, n: number, batch: number): number {
    if (d.kind === 'codes' || n === 0) return n;
    const { dictionary } = this, limit = dictionary !== null ? this.file.dictionaryPageSizeLimit : this.file.dataPageSizeLimit;
    let left = dictionary !== null ? Math.max(0, limit - dictionary.size()) : limit;
    if (d.kind !== 'str' && d.kind !== 'bin') {
      const width = d.kind === 'fixed' ? d.width : d.kind === 'bool' ? 1 : 4 * d.w;
      return width * batch <= limit ? n : Math.max(1, Math.floor(left / width) + (d.kind === 'fixed' ? 1 : 0));
    }
    if (d.kind === 'str') {
      let most = 4 * n;
      for (let i = from; i < from + n; i++) most += 3 * d.vals[i]!.length;
      if (most <= left) return n;
    }
    for (let i = 0; i < n; i++) { const v = d.vals[from + i]!; left -= 4 + (typeof v === 'string' ? Buffer.byteLength(v) : v.length); if (left < 0) return i + 1; }
    return n;
  }
  private add(s: Shredded, from: number, to: number, d: Dense, v0: number, v1: number): void {
    const { maxDef, maxRep } = this.leaf, n = this.n + to - from;
    if (maxDef > 0) { this.def = room(this.def, this.n, n); if (s.def === null) this.def.fill(maxDef, this.n, n); else this.def.set(s.def.subarray(from, to), this.n); }
    if (maxRep > 0) { this.rep = room(this.rep, this.n, n); if (s.rep === null) this.rep.fill(0, this.n, n); else { this.rep.set(s.rep.subarray(from, to), this.n); for (let i = from; i < to; i++) if (s.rep[i] === 0) this.rows++; } }
    if (s.rep === null) this.rows += to - from;
    this.n = n;
    if (v1 > v0) { if (d.kind === 'codes' && this.dictionary === null) this.addValues(expand(d, v0, v1), 0, v1 - v0); else this.addValues(d, v0, v1); }
    const { file, dictionary } = this, pageBytes = dictionary !== null ? 1 + hybridSize(dictionary.bitWidth, this.values) : this.encoder.size();
    if (this.rows >= file.dataPageRowCountLimit || pageBytes >= file.dataPageSizeLimit) this.endPage();
    if (dictionary !== null && dictionary.size() >= file.dictionaryPageSizeLimit) { this.endPage(); this.endDictionary(); }
  }
  private addValues(d: Dense, from: number, to: number): void {
    const { dictionary } = this, n = to - from;
    if (this.compare !== null && d.kind !== 'codes' && (dictionary === null || !this.bytes)) this.measure(d, from, to);
    if (dictionary !== null) {
      if (this.values + n > this.codes.length) { const c = new Int32Array(Math.max(this.codes.length * 2, this.values + n, 1024)); c.set(this.codes); this.codes = c; }
      dictionary.add(d, from, to, this.codes, this.values);
    } else {
      if (this.bloom !== null) insertAll(this.bloom, d, from, to);
      this.encoder.put(d, from, to);
    }
    this.values += n;
  }
  private widen(min: Raw, max: Raw): void {
    if (min === null) return;
    if (this.min === null || this.compare!(min, this.min) < 0) this.min = min;
    if (this.max === null || this.compare!(max, this.max) > 0) this.max = max;
  }
  private measure(d: Dense, from: number, to: number): void {
    if (d.kind === 'words' || (d.kind === 'fixed' && d.vals !== null && !isBytes(d.vals))) {
      const r = numberRange(d.vals as Float64Array, from, to);
      this.nans += r.nans;
      this.widen(r.min, r.max);
    } else if (d.kind === 'bool') {
      let ones = 0;
      for (let i = from; i < to; i++) ones += d.vals[i]!;
      this.widen(ones === to - from, ones > 0);
    } else if (d.kind === 'str') {
      let min = d.vals[from]!, max = min, lo = min.charCodeAt(0), hi = lo;
      for (let i = from + 1; i < to; i++) {
        const s = d.vals[i]!, c = s.charCodeAt(0);
        // Most values are told apart by their first character. Surrogates need the full comparison.
        if (c > lo && c < hi && c < 0xd800) continue;
        if (cmpStr(s, min) < 0) { min = s; lo = c; } else if (cmpStr(s, max) > 0) { max = s; hi = c; }
      }
      this.widen(min, max);
    } else if (d.kind === 'bin' || d.kind === 'fixed') {
      const vals = d.vals as Uint8Array[] | null;
      if (vals === null) return;
      let min = vals[from]!, max = min;
      for (let i = from + 1; i < to; i++) { const b = vals[i]!; if (cmpBytes(b, min) < 0) min = b; else if (cmpBytes(b, max) > 0) max = b; }
      this.widen(min, max);
    }
  }

  private endPage(): void {
    const { n, values, dictionary, leaf } = this;
    if (n === 0) return;
    let raw: Uint8Array, unencoded = 0;
    const encoding: Encoding = dictionary !== null ? 'RLE_DICTIONARY' : this.encoder.encoding;
    if (dictionary !== null) {
      const width = dictionary.bitWidth, out = new ByteBuf(Math.min(hybridSize(width, values) + 80, 1 << 20));
      out.byte(width);
      encodeHybrid(this.codes, values, width, out);
      raw = out.take();
      if (dictionary.sizes.length > 0) unencoded = this.measureCodes(dictionary);
    } else { unencoded = this.encoder.valueBytes; raw = this.encoder.finish(); }
    const levels = new ByteBuf(256);
    const put = (l: Uint8Array, max: number): void => {
      if (max === 0) return;
      const at = levels.len;
      if (!this.v2) { levels.room(4); levels.len += 4; }
      encodeHybrid(l, n, bitsFor(max), levels);
      if (!this.v2) levels.u32At(at, levels.len - at - 4);
    };
    put(this.rep, leaf.maxRep);
    const repBytes = levels.len;
    put(this.def, leaf.maxDef);
    let head: Uint8Array = levels.take();
    if (!this.v2 && head.length > 0) { raw = Buffer.concat([head, raw]); head = NOTHING; }
    const page: Page = { type: this.v2 ? 'DATA_PAGE_V2' : 'DATA_PAGE', encoding, levels: head, repBytes, plainSize: raw.length, body: raw, raw, numValues: n, nulls: n - values, rows: this.rows };
    this.compressPage(page);
    this.pages.push(page);
    const histogram = (l: Uint8Array, max: number): number[] | null => {
      if (max === 0 || this.o.statisticsEnabled === 'none') return null;
      const h = new Array<number>(max + 1).fill(0);
      for (let i = 0; i < n; i++) h[l[i]!]!++;
      return h;
    };
    // A page with nothing but NaN has NaN as its bounds.
    const nan = this.min === null && this.nans > 0;
    this.stats.push({ nullPage: values === 0, min: nan ? NaN : this.min, max: nan ? NaN : this.max, nulls: n - values, nans: this.nans, rep: histogram(this.rep, leaf.maxRep), def: histogram(this.def, leaf.maxDef), unencoded });
    this.n = this.values = this.rows = this.nans = 0;
    this.min = this.max = null;
  }
  /** Min and max of a page of codes of byte arrays, and the bytes its values stand for. */
  private measureCodes(d: DictionaryBuilder): number {
    const { codes, values } = this, seen = new Uint8Array(d.count), { sizes } = d;
    let bytes = 0;
    for (let i = 0; i < values; i++) { const c = codes[i]!; seen[c] = 1; bytes += sizes[c]!; }
    if (this.bytes) for (let c = 0; c < seen.length; c++) if (seen[c] === 1) this.widen(d.raws[c]!, d.raws[c]!);
    return bytes;
  }
  private compressPage(p: Page): void {
    const { compression } = this.o;
    if (compression.codec !== 'UNCOMPRESSED' && p.raw.length > 0) {
      if (threaded(compression.codec, p.raw.length)) {
        const job = compressAsync(compression, p.raw).then((b) => { p.body = b; this.size += b.length; });
        // Errors surface when the page is written.
        p.body = job.then(() => p.body);
        p.body.catch(() => {});
        this.onPending(p.body, p.raw.length);
        return;
      }
      p.body = compress(compression, p.raw);
    } else if (compression.codec !== 'UNCOMPRESSED' && !this.v2) p.body = compress(compression, p.raw);
    this.size += (p.body as Uint8Array).length;
  }
  /** Writes out the dictionary. Later values are encoded without one. */
  private endDictionary(): void {
    const d = this.dictionary;
    if (d === null) return;
    this.dictionary = null;
    if (d.count === 0 && this.pages.length === 0) return;
    const raw = d.finish(), { count } = d;
    if (this.bloom !== null) {
      if (d.width > 0) for (let i = 0; i < count; i++) this.bloom.insert(raw, i * d.width, (i + 1) * d.width);
      else for (let i = 0, p = 0; i < count; i++) { const n = d.sizes[i]!; if (this.leaf.physical === 'BYTE_ARRAY') p += 4; this.bloom.insert(raw, p, p + n); p += n; }
    }
    const page: Page = { type: 'DICTIONARY_PAGE', encoding: 'PLAIN', levels: NOTHING, repBytes: 0, plainSize: raw.length, body: raw, raw, numValues: count, nulls: 0, rows: 0 };
    this.compressPage(page);
    this.dictionaryPage = page;
  }

  /** Bytes the chunk takes up so far, with the current page before compression. */
  estimate(): number { return this.size + (this.dictionary !== null ? this.dictionary.size() + hybridSize(this.dictionary.bitWidth, this.values) : this.encoder.size()); }

  /** Completes the chunk and writes it. */
  async finish(out: Output, cipher: ColumnCipher | null): Promise<{ meta: ColumnChunkMeta; bloom: BloomFilter | null; columnIndex: ColumnIndex | null; offsetIndex: OffsetIndex }> {
    this.endPage();
    this.endDictionary();
    const start = out.position, encodings = new Set<Encoding>(['RLE']), encodingStats: { pageType: PageType; encoding: Encoding; count: number }[] = [], locations: PageLocation[] = [];
    let uncompressed = 0, dataPageOffset = -1, firstRow = 0, numValues = 0, number = this.dictionaryPage !== null ? DICTIONARY : 0;
    for (const p of this.dictionaryPage !== null ? [this.dictionaryPage, ...this.pages] : this.pages) {
      let body = await p.body, { levels } = p;
      const v2 = p.type === 'DATA_PAGE_V2', compressed = this.o.compression.codec !== 'UNCOMPRESSED' && (!v2 || body.length < p.raw.length);
      if (v2 && !compressed) body = p.raw;
      if (cipher !== null) { body = cipher.seal(number === DICTIONARY ? PART.dictionaryPage : PART.dataPage, levels.length === 0 ? body : Buffer.concat([levels, body]), number); levels = NOTHING; }
      const h: PageHeader = {
        type: p.type, uncompressedSize: p.levels.length + p.plainSize, compressedSize: levels.length + body.length, crc: null, numValues: p.numValues, encoding: p.encoding, defEncoding: 'RLE', repEncoding: 'RLE',
        numRows: p.rows, defBytes: p.levels.length - p.repBytes, repBytes: p.repBytes, compressed,
      };
      const plain = writePageHeader(h, null, p.nulls), offset = out.position, head = cipher === null ? plain : cipher.seal(number === DICTIONARY ? PART.dictionaryPageHeader : PART.dataPageHeader, plain, number);
      number++;
      await out.write(head);
      if (levels.length > 0) await out.write(levels);
      if (body.length > 0) await out.write(body);
      uncompressed += head.length + h.uncompressedSize;
      encodings.add(p.encoding);
      const last = encodingStats.at(-1);
      if (last?.pageType === p.type && last.encoding === p.encoding) last.count++; else encodingStats.push({ pageType: p.type, encoding: p.encoding, count: 1 });
      if (p.type !== 'DICTIONARY_PAGE') {
        if (dataPageOffset < 0) dataPageOffset = offset;
        locations.push({ offset, compressedSize: out.position - offset, firstRow });
        firstRow += p.rows;
        numValues += p.numValues;
      }
    }
    const { stats } = this, bytes = this.leaf.physical === 'BYTE_ARRAY', sum = (f: (s: PageStats) => number): number => stats.reduce((a, s) => a + f(s), 0);
    const total = (f: (s: PageStats) => number[] | null): number[] | null => (stats.length === 0 || f(stats[0]!) === null ? null : f(stats[0]!)!.map((_, i) => sum((s) => f(s)![i]!)));
    this.bloom?.fold(this.o.bloomFilterFpp);
    const meta: ColumnChunkMeta = {
      filePath: null, codec: this.o.compression.codec, encodings: ENCODING_ORDER.filter((e) => encodings.has(e)), numValues, uncompressedSize: uncompressed, compressedSize: out.position - start,
      dataPageOffset: Math.max(dataPageOffset, 0), dictionaryPageOffset: this.dictionaryPage !== null ? start : null, statistics: this.chunkStatistics(), encodingStats: encodingStats as PageEncodingStats[],
      bloomFilterOffset: null, bloomFilterLength: null, unencodedBytes: bytes && this.o.statisticsEnabled !== 'none' ? sum((s) => s.unencoded) : null, repHistogram: total((s) => s.rep), defHistogram: total((s) => s.def), keyValue: [],
      offsetIndexOffset: null, offsetIndexLength: null, columnIndexOffset: null, columnIndexLength: null, crypto: null, sealed: null,
    };
    return { meta, bloom: this.bloom, columnIndex: this.columnIndex(), offsetIndex: { pages: locations, unencodedBytes: bytes ? stats.map((s) => s.unencoded) : null } };
  }
  private chunkStatistics(): RawStatistics | null {
    if (this.o.statisticsEnabled === 'none') return null;
    let min: Raw = null, max: Raw = null, nulls = 0, nans = 0;
    const { compare, stats } = this, isNan = (x: Raw): boolean => x !== null && x !== x;
    for (const s of stats) {
      nulls += s.nulls;
      nans += s.nans;
      if (s.min === null) continue;
      if (min === null || (isNan(min) && !isNan(s.min))) { min = s.min; max = s.max; } else if (!isNan(s.min)) { if (compare!(s.min, min) < 0) min = s.min; if (compare!(s.max, max) > 0) max = s.max; }
    }
    const [lo, minExact] = this.bound(min, this.file.statisticsTruncateLength, cutMin), [hi, maxExact] = this.bound(max, this.file.statisticsTruncateLength, cutMax);
    return { min: lo, max: hi, minExact, maxExact, nullCount: nulls, distinctCount: this.seen?.size || null, nanCount: isFloat(this.leaf) && min !== null ? nans : null, deprecated: false };
  }
  private bound(v: Raw, limit: number | null, cut: typeof cutMin): [Uint8Array | null, boolean] {
    const b = plainBytes(this.leaf, this.type, v);
    return b === null ? [null, false] : cut(b, this.cuttable ? limit : null, this.text);
  }
  private columnIndex(): ColumnIndex | null {
    const { stats, compare } = this, limit = this.file.columnIndexTruncateLength;
    if (this.o.statisticsEnabled !== 'page' || stats.length === 0 || stats.some((s) => !s.nullPage && s.min === null)) return null;
    const full = stats.filter((s) => !s.nullPage);
    const ordered = (sign: number): boolean => full.every((s, i) => i === 0 || (compare!(s.min, full[i - 1]!.min) * sign >= 0 && compare!(s.max, full[i - 1]!.max) * sign >= 0));
    const boundaryOrder: BoundaryOrder = ordered(1) ? 'ASCENDING' : ordered(-1) ? 'DESCENDING' : 'UNORDERED';
    const flat = (f: (s: PageStats) => number[] | null): number[] | null => (f(stats[0]!) === null ? null : stats.flatMap((s) => f(s)!));
    return {
      nullPages: stats.map((s) => s.nullPage), min: stats.map((s) => this.bound(s.min, limit, cutMin)[0] ?? NOTHING), max: stats.map((s) => this.bound(s.max, limit, cutMax)[0] ?? NOTHING), boundaryOrder,
      nullCounts: stats.map((s) => s.nulls), repHistograms: flat((s) => s.rep), defHistograms: flat((s) => s.def), nanCounts: isFloat(this.leaf) ? stats.map((s) => s.nans) : null,
    };
  }
}
const isBytes = (v: ArrayLike<unknown>): boolean => v.length > 0 && v[0] instanceof Uint8Array;
function room(b: Uint8Array, used: number, n: number): Uint8Array { if (n <= b.length) return b; const out = new Uint8Array(Math.max(b.length * 2, n)); out.set(b.subarray(0, used)); return out; }
function insertAll(f: BloomFilter, d: Dense, from: number, to: number): void {
  if (d.kind === 'words') { const b = new Uint8Array(d.words.buffer, d.words.byteOffset, d.words.byteLength), w = d.w * 4; for (let i = from; i < to; i++) f.insert(b, i * w, (i + 1) * w); }
  else if (d.kind === 'fixed') for (let i = from; i < to; i++) f.insert(d.bytes, i * d.width, (i + 1) * d.width);
  else if (d.kind === 'bin') for (let i = from; i < to; i++) f.insert(d.vals[i]!);
  else if (d.kind === 'str') { const t = new ByteBuf(); for (let i = from; i < to; i++) { t.len = 0; t.text(d.vals[i]!); f.insert(t.buf, 0, t.len); } }
  else if (d.kind === 'bool') for (let i = from; i < to; i++) f.insert(d.vals, i, i + 1);
}

/** Adds the values that occur to a set. */
function note(seen: Set<string | number>, d: Dense): void {
  if (d.kind === 'codes') { const { dict } = d; for (const c of new Set(d.codes)) if (c >= 0) seen.add(keyAt(dict, c)); }
  else for (let i = 0; i < d.n; i++) seen.add(keyAt(d, i));
}
const latin1 = (b: Uint8Array): string => Buffer.from(b.buffer, b.byteOffset, b.length).toString('latin1');
function keyAt(d: Dense, i: number): string | number {
  switch (d.kind) {
    case 'str': case 'bool': return d.vals[i]!;
    case 'bin': return latin1(d.vals[i]!);
    case 'fixed': return latin1(d.bytes.subarray(i * d.width, (i + 1) * d.width));
    case 'words': return d.w === 1 ? d.words[i]! : `${d.words[2 * i]},${d.words[2 * i + 1]}`;
    case 'codes': return keyAt(d.dict, d.codes[i]!);
  }
}

/** Counts what goes to the sink. */
class Output {
  position = 0;
  private readonly sink: ByteSink;
  constructor(sink: ByteSink) { this.sink = sink; }
  write(b: Uint8Array): Promise<void> | void { this.position += b.length; return this.sink.write(b); }
}

interface Chunk { meta: ColumnChunkMeta; columnIndex: ColumnIndex | null; offsetIndex: OffsetIndex }
type Mutable<T> = { -readonly [K in keyof T]: T[K] };
const MAGIC = Uint8Array.of(0x50, 0x41, 0x52, 0x31), SEALED_MAGIC = Uint8Array.of(0x50, 0x41, 0x52, 0x45);
/** Bytes that may wait for compression before `write` pauses. */
const MAX_PENDING = 32 << 20;

/**
 * Writes a Parquet file batch by batch. A row group is kept in memory, compressed, until it is complete. Call `write` and
 * `close` one after the other, awaiting each.
 */
export class ParquetWriter {
  readonly schema: Schema;
  readonly parquetSchema: SchemaNode;
  private readonly o: ResolvedOptions;
  private readonly out: Output;
  private readonly sink: ByteSink;
  private readonly leaves: readonly LeafColumn[];
  private readonly encryptor: FileEncryptor | null;
  private readonly magic: Uint8Array;
  private readonly types: DT[] = [];
  /** Leaf columns of each top-level field. */
  private readonly fields: (readonly LeafColumn[])[] = [];
  private readonly groups: { numRows: number; fileOffset: number; chunks: Chunk[] }[] = [];
  private columns: ColumnWriter[] | null = null;
  private rows = 0;
  private pending = 0;
  private jobs: Promise<unknown>[] = [];
  private meta: FileMeta | null = null;

  constructor(sink: ByteSink, schema: Schema, options: ParquetWriteOptions = {}) {
    this.schema = schema;
    this.sink = sink;
    this.out = new Output(sink);
    this.o = resolveOptions(options);
    this.parquetSchema = toParquetSchema(schema);
    this.leaves = leavesOf(this.parquetSchema);
    this.encryptor = this.o.encryption === null ? null : new FileEncryptor(this.o.encryption, this.leaves);
    this.magic = this.encryptor?.sealsFooter === true ? SEALED_MAGIC : MAGIC;
    schema.fields.forEach((f, i) => {
      const before = this.types.length;
      leafTypes(f.type, this.types);
      this.fields[i] = this.leaves.slice(before, this.types.length);
    });
    for (const l of this.leaves) if (l.maxDef > 255 || l.maxRep > 255) throw parquetErr('Columns nested more than 255 levels deep are not supported');
    // Reports settings that do not fit a column before anything is written.
    this.newColumns();
  }
  /** Rows written so far, and bytes that have left for the sink. */
  get numRows(): number { return this.groups.reduce((n, g) => n + g.numRows, this.rows); }
  get bytesWritten(): number { return this.out.position; }

  private newColumns(): ColumnWriter[] {
    const wait = (p: Promise<unknown>, bytes: number): void => { this.pending += bytes; this.jobs.push(p); };
    return this.leaves.map((l, i) => new ColumnWriter(l, this.types[i]!, this.o, wait));
  }
  private async settle(): Promise<void> { const { jobs } = this; this.jobs = []; this.pending = 0; await Promise.all(jobs); }

  async write(batch: RecordBatch): Promise<void> {
    if (this.meta !== null) throw parquetErr('The writer is closed');
    if (batch.columns.length !== this.schema.fields.length) throw parquetErr(`Expected ${this.schema.fields.length} columns but found ${batch.columns.length}`);
    const { maxRowGroupSize, maxRowGroupBytes } = this.o;
    for (let at = 0; at < batch.numRows; ) {
      this.columns ??= this.newColumns();
      let n = Math.min(batch.numRows - at, maxRowGroupSize - this.rows);
      if (maxRowGroupBytes !== null && this.rows > 0) {
        await this.settle();
        const now = this.columns.reduce((s, c) => s + c.estimate(), 0), fits = Math.floor((maxRowGroupBytes - now) / Math.max(1, Math.floor(now / this.rows)));
        if (fits <= 0) { await this.flush(); continue; }
        n = Math.min(n, fits);
      }
      const part = batch.slice(at, n), { columns } = this;
      this.schema.fields.forEach((f, i) => {
        const leaves = this.fields[i]!, parts: Shredded[] = [];
        shred(this.parquetSchema.children![i]!, f.type, part.columns[i]!, leaves, parts);
        parts.forEach((p, k) => columns[leaves[k]!.index]!.write(p));
      });
      at += n;
      this.rows += n;
      if (this.rows >= maxRowGroupSize) await this.flush();
      else if (this.pending > MAX_PENDING) await this.settle();
    }
  }
  /** Ends the current row group. */
  async flush(): Promise<void> {
    const { columns, rows, out } = this;
    if (columns === null || rows === 0) return;
    const ciphers = this.leaves.map((l) => this.encryptor?.column(l, this.groups.length) ?? null);
    this.columns = null;
    this.rows = 0;
    if (out.position === 0) await out.write(this.magic);
    const fileOffset = out.position, chunks: Chunk[] = [], blooms: (BloomFilter | null)[] = [];
    for (const [i, c] of columns.entries()) { const r = await c.finish(out, ciphers[i]!); chunks.push(r); blooms.push(r.bloom); }
    for (const [i, b] of blooms.entries()) {
      if (b === null) continue;
      const bytes = b.serialize(ciphers[i]);
      chunks[i]!.meta = { ...chunks[i]!.meta, bloomFilterOffset: out.position, bloomFilterLength: bytes.length };
      await out.write(bytes);
    }
    await this.settle();
    this.groups.push({ numRows: rows, fileOffset, chunks });
  }
  /** Writes the footer and closes the sink. Returns the file's metadata. */
  async close(): Promise<FileMeta> {
    if (this.meta !== null) return this.meta;
    await this.flush();
    const { out, o } = this;
    if (out.position === 0) await out.write(this.magic);
    const index = async (part: typeof PART.columnIndex | typeof PART.offsetIndex, group: number, column: number, plain: Uint8Array): Promise<[number, number]> => {
      const at = out.position, bytes = this.encryptor?.column(this.leaves[column]!, group)?.seal(part, plain) ?? plain;
      await out.write(bytes);
      return [at, bytes.length];
    };
    for (const [i, g] of this.groups.entries()) for (const [j, c] of g.chunks.entries()) if (c.columnIndex !== null) { const [columnIndexOffset, columnIndexLength] = await index(PART.columnIndex, i, j, writeColumnIndex(c.columnIndex)); c.meta = { ...c.meta, columnIndexOffset, columnIndexLength }; }
    for (const [i, g] of this.groups.entries()) for (const [j, c] of g.chunks.entries()) { const [offsetIndexOffset, offsetIndexLength] = await index(PART.offsetIndex, i, j, writeOffsetIndex(c.offsetIndex)); c.meta = { ...c.meta, offsetIndexOffset, offsetIndexLength }; }
    const keyValue: KeyValue[] = [...o.keyValueMetadata];
    if (!o.skipArrowMetadata && !keyValue.some(([k]) => k === ARROW_SCHEMA_KEY)) keyValue.push([ARROW_SCHEMA_KEY, encodeArrowSchema(embeddableSchema(this.schema))]);
    const meta: Mutable<FileMeta> = {
      version: o.writerVersion === '2.0' ? 2 : 1, schema: this.parquetSchema, leaves: this.leaves, numRows: this.numRows, createdBy: o.createdBy, keyValue,
      columnOrders: this.leaves.map((l): ColumnOrder => (isFloat(l) ? 'IEEE_754_TOTAL_ORDER' : 'TYPE_DEFINED')),
      rowGroups: this.groups.map((g, i): RowGroupMeta => ({ columns: g.chunks.map((c) => c.meta), totalByteSize: g.chunks.reduce((n, c) => n + c.meta.uncompressedSize, 0), numRows: g.numRows, sortingColumns: o.sortingColumns, fileOffset: g.fileOffset, ordinal: i })),
      crypto: null, signingKey: null, decryptor: null,
    };
    const footer = this.encryptor?.footer(meta) ?? writeFileMeta(meta), tail = new Uint8Array(8);
    new DataView(tail.buffer).setUint32(0, footer.length, true);
    tail.set(this.magic, 4);
    await out.write(footer);
    await out.write(tail);
    this.meta = meta;
    await this.sink.close?.();
    return meta;
  }
}
/** Types of the leaf columns of a type, in the order of the Parquet schema. */
function leafTypes(type: DT, out: DT[]): void {
  const t = valueType(type);
  switch (t.kind) {
    case 'Struct': for (const f of t.fields) leafTypes(f.type, out); break;
    case 'Map': leafTypes(t.entries.type, out); break;
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': case 'FixedSizeList': leafTypes(t.item.type, out); break;
    default: out.push(t);
  }
}

/** Writes batches as a whole Parquet file and closes the sink. */
export async function writeParquet(sink: ByteSink, schema: Schema, batches: Iterable<RecordBatch> | AsyncIterable<RecordBatch>, options: ParquetWriteOptions = {}): Promise<FileMeta> {
  const w = new ParquetWriter(sink, schema, options);
  for await (const b of batches) await w.write(b);
  return w.close();
}
