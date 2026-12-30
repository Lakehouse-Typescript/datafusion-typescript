/* Ported from Apache Arrow parquet-rs (Apache-2.0). Opens Parquet files and reads them as record batches. */
import { RecordBatch } from '../../arrow/batch.ts';
import { Schema, type DataType as DT } from '../../arrow/datatype.ts';
import { type Raw, type Vector, storageOf } from '../../arrow/vector.ts';
import { DataFusionError } from '../../util/errors.ts';
import type { ByteSource } from '../source.ts';
import { assemble } from './assemble.ts';
import { readBloomFilter, type BloomFilter } from './bloom.ts';
import { PART, readSealedFileMeta, type ColumnCipher, type FileDecryption } from './crypto.ts';
import { LeafReader, pagesFor, type ChunkBytes, type LeafData, type RowRun } from './column.ts';
import { eofErr, nyiErr, parquetErr, readColumnIndex, readOffsetIndex, type ColumnChunkMeta, type FileMeta, type LeafColumn, type OffsetIndex, type RowGroupMeta } from './format.ts';
import { arrowSchemaOf, prune, type ArrowNode, type SchemaOptions } from './schema.ts';
import { TextPools } from './pool.ts';
import { columnStatistics, pageStatistics, type ColumnStatistics, type PageStatistics } from './stats.ts';

/** How a Parquet file is opened. */
export interface OpenOptions extends SchemaOptions {
  /** Bytes to read from the end of the file at first, hoping that they hold all metadata. */
  readonly metadataSizeHint?: number;
  /** Compare the checksums of pages that have one. */
  readonly verifyChecksums?: boolean;
  /** Keys, for files with encrypted parts. */
  readonly decryption?: FileDecryption | null;
}
/** Rows `[start, end)`. */
export type RowRange = readonly [start: number, end: number];
/** What to read of a Parquet file. Everything that is left out makes reading faster. */
export interface ReadOptions {
  /** Top-level columns to read, in output order. All by default. */
  readonly columns?: readonly number[];
  /** Restricts nested columns to these leaf columns, by index in `metadata.leaves`. Columns that keep none are left out. */
  readonly leaves?: readonly number[];
  readonly rowGroups?: readonly number[];
  /** Largest number of rows per batch. */
  readonly batchSize?: number;
  /** Rows to read of a row group, in order. Null reads them all. Pages without wanted rows are not fetched when the file has an offset index. */
  readonly rowRanges?: (rowGroup: number) => readonly RowRange[] | null | undefined;
  /** Stops after this many rows. */
  readonly limit?: number;
  /** Bytes of the row group fetched by earlier reads that wanted at least the same rows, to be used again and added to. Only for a single row group. */
  readonly fetched?: Map<number, ChunkBytes>;
  /** Texts seen by earlier reads of the same file. */
  readonly pools?: TextPools;
}

const FOOTER = 8, GAP = 1 << 20;
interface Request { readonly start: number; readonly end: number }
/** Reads byte ranges, joining those that are close together. */
function fetchRanges(src: ByteSource, ranges: readonly Request[]): Promise<Uint8Array>[] {
  const gap = src.maxReadGap ?? GAP;
  const order = ranges.map((_, i) => i).sort((a, b) => ranges[a]!.start - ranges[b]!.start), out = new Array<Promise<Uint8Array>>(ranges.length);
  for (let i = 0; i < order.length; ) {
    const start = ranges[order[i]!]!.start;
    let end = ranges[order[i]!]!.end, j = i + 1;
    while (j < order.length && ranges[order[j]!]!.start <= end + gap) { end = Math.max(end, ranges[order[j]!]!.end); j++; }
    const whole = src.read(start, end - start);
    for (; i < j; i++) {
      const k = order[i]!, r = ranges[k]!, p = whole.then((b) => b.subarray(r.start - start, r.end - start));
      // A reader that stops early leaves some of these behind.
      p.catch(() => {});
      out[k] = p;
    }
  }
  return out;
}

/** A row group and what its metadata says about its columns. */
export class RowGroup {
  readonly index: number;
  readonly meta: RowGroupMeta;
  private readonly file: ParquetFile;
  constructor(file: ParquetFile, index: number, meta: RowGroupMeta) { this.file = file; this.index = index; this.meta = meta; }
  get numRows(): number { return this.meta.numRows; }
  /** Size of the column data in the file, for all columns or some leaf columns. */
  compressedSize(leaves?: readonly number[]): number { return (leaves?.map((l) => this.meta.columns[l]!) ?? this.meta.columns).reduce((n, c) => n + c.compressedSize, 0); }
  uncompressedSize(leaves?: readonly number[]): number { return (leaves?.map((l) => this.meta.columns[l]!) ?? this.meta.columns).reduce((n, c) => n + c.uncompressedSize, 0); }
  /** Statistics of a leaf column. */
  statistics(leaf: number): ColumnStatistics { return columnStatistics(this.file.leaf(leaf), this.file.leafType(leaf), this.meta.columns[leaf]!.statistics, this.file.metadata.columnOrders?.[leaf]); }
}

/** A Parquet file that is open, as `openParquet` gives it. `read` gives the rows in batches. */
export class ParquetFile {
  readonly source: ByteSource;
  readonly metadata: FileMeta;
  /** The Arrow schema the file is read as. */
  readonly schema: Schema;
  /** For each field of `schema`, the leaf columns that hold it. */
  readonly nodes: readonly ArrowNode[];
  readonly rowGroups: readonly RowGroup[];
  /** Bytes asked for so far, without metadata. */
  bytesRead = 0;
  private readonly options: OpenOptions;
  /** Bytes to read after each column chunk: parquet-mr before 1.2.9 left the header of the dictionary page out of its size. */
  private readonly padding: number;
  private readonly types = new Map<number, DT>();
  private readonly blooms = new Map<string, Promise<BloomFilter | null>>();
  private readonly offsetIndexes = new Map<string, Promise<OffsetIndex | null>>();
  private readonly pageStats = new Map<string, Promise<PageStatistics | null>>();

  constructor(source: ByteSource, metadata: FileMeta, options: OpenOptions) {
    this.source = source;
    this.metadata = metadata;
    this.options = options;
    const old = /^parquet-mr(?:$|\s(?!version)|\s+version (\d+)\.(\d+)(?:\.(\d+))?)/.exec(metadata.createdBy ?? '');
    this.padding = old !== null && Number(old[1] ?? 0) * 1e6 + Number(old[2] ?? 0) * 1e3 + Number(old[3] ?? 0) < 1002009 ? 100 : 0;
    const { schema, nodes } = arrowSchemaOf(metadata, options);
    this.schema = schema;
    this.nodes = nodes;
    this.rowGroups = metadata.rowGroups.map((m, i) => new RowGroup(this, i, m));
    const walk = (n: ArrowNode): void => { if (n.leaf !== null) this.types.set(n.leaf.index, n.field.type); n.children.forEach(walk); };
    nodes.forEach(walk);
  }
  get numRows(): number { return this.metadata.numRows; }
  leaf(index: number): LeafColumn {
    const l = this.metadata.leaves[index];
    if (l === undefined) throw parquetErr(`Leaf column ${index} does not exist, the file has ${this.metadata.leaves.length}`);
    return l;
  }
  /** Arrow type of a leaf column. */
  leafType(index: number): DT { this.leaf(index); return this.types.get(index)!; }
  /** The leaf column of a top-level field that is not nested, otherwise -1. */
  leafOf(column: number): number { return this.nodes[column]?.leaf?.index ?? -1; }

  /** Schema of the batches `read` gives for a projection. */
  projectedSchema(o: Pick<ReadOptions, 'columns' | 'leaves'> = {}): Schema { return new Schema(this.project(o).map((n) => n.field), this.schema.metadata); }
  private project(o: Pick<ReadOptions, 'columns' | 'leaves'>): ArrowNode[] {
    const nodes = o.columns === undefined ? [...this.nodes] : o.columns.map((c) => { const n = this.nodes[c]; if (n === undefined) throw parquetErr(`Column ${c} does not exist, the file has ${this.nodes.length}`); return n; });
    if (o.leaves === undefined) return nodes;
    const keep = new Set(o.leaves);
    return nodes.map((n) => prune(n, keep)).filter((n) => n !== null);
  }

  /** Reads rows as batches of at most `batchSize` rows. Only the chunks of the wanted columns are fetched, one row group at a time. */
  async *read(o: ReadOptions = {}): AsyncGenerator<RecordBatch, void, undefined> {
    const nodes = this.project(o), schema = new Schema(nodes.map((n) => n.field), this.schema.metadata), batchSize = Math.max(1, o.batchSize ?? 8192);
    const groups = [...(o.rowGroups ?? this.rowGroups.keys())], pools = o.pools ?? new TextPools(Math.min(o.limit ?? Infinity, groups.reduce((n, g) => n + (this.rowGroups[g]?.numRows ?? 0), 0)));
    let left = o.limit ?? Infinity;
    for (const g of groups) {
      const rg = this.rowGroups[g];
      if (rg === undefined) throw parquetErr(`Row group ${g} does not exist, the file has ${this.rowGroups.length}`);
      if (left <= 0) return;
      for await (const b of this.readRowGroup(rg, nodes, schema, batchSize, o.rowRanges?.(g) ?? null, left, pools, o.fetched)) { left -= b.numRows; yield b; }
    }
  }

  private async *readRowGroup(rg: RowGroup, nodes: readonly ArrowNode[], schema: Schema, batchSize: number, wanted: readonly RowRange[] | null, limit: number, pools: TextPools, fetched = new Map<number, ChunkBytes>()): AsyncGenerator<RecordBatch, void, undefined> {
    const ranges = normalise(wanted ?? [[0, rg.numRows]], rg.numRows, limit), some = wanted !== null || limit < rg.numRows;
    if (ranges.length === 0) return;
    // A column that is read twice is decoded once.
    const specs = new Map<number, ConstructorParameters<typeof LeafReader>[0]>();
    const walk = (n: ArrowNode, listDef: number): void => {
      if (n.leaf !== null) specs.set(n.leaf.index, { leaf: n.leaf, type: n.field.type, listDef, keepDictionary: true, pool: storageOf(n.field.type) === 'str' ? pools.of(n.leaf) : null, cipher: this.cipher(rg.index, n.leaf.index) });
      const inner = n.leaf === null && n.field.type.kind !== 'Struct' ? n.def : listDef;
      for (const c of n.children) walk(c, inner);
    };
    for (const n of nodes) walk(n, 0);
    await this.fetchChunks(rg, [...specs.keys()].filter((l) => !fetched.has(l)), some ? ranges : null, fetched);
    const readers = [...specs].map(([i, spec]) => [i, new LeafReader(spec, rg.meta.columns[i]!, fetched.get(i)!, !some, this.options.verifyChecksums === true)] as const);
    let k = 0, at = 0;
    while (k < ranges.length) {
      const runs: RowRun[] = [];
      let n = 0;
      while (k < ranges.length && n < batchSize) {
        const [start, end] = ranges[k]!, from = Math.max(start, at), take = Math.min(end - from, batchSize - n);
        runs.push([from - at, take]);
        n += take;
        at = from + take;
        if (at === end) k++;
      }
      const data = new Map<number, LeafData>();
      for (const [i, r] of readers) data.set(i, await r.read(runs));
      const columns: Vector[] = nodes.map((x) => assemble(x, data));
      for (const c of columns) if (c.length !== n) throw parquetErr(`Expected ${n} rows but found ${c.length}`);
      yield new RecordBatch(schema, columns, n);
    }
  }

  private range(start: number, length: number, what: string): Request {
    if (!(start >= 0 && length >= 0 && start + length <= this.source.size)) throw eofErr(`${what} at offset ${start} with ${length} bytes is outside of the file, which has ${this.source.size} bytes`);
    return { start, end: start + length };
  }
  private async fetchChunks(rg: RowGroup, leaves: readonly number[], ranges: readonly RowRange[] | null, out: Map<number, ChunkBytes>): Promise<void> {
    const requests: Request[] = [], later: ((got: Promise<Uint8Array>[]) => void)[] = [];
    const ask = (r: Request): number => requests.push(r) - 1;
    for (const l of leaves) {
      const m = rg.meta.columns[l]!, name = `Column chunk '${this.leaf(l).path.join('.')}'`, start = chunkStart(m);
      if (m.filePath !== null) throw nyiErr('Column chunks in other files are not supported');
      const index = ranges === null ? null : await this.offsetIndex(rg.index, l);
      if (index === null || index.pages.length === 0) {
        const i = ask(this.range(start, Math.min(m.compressedSize + this.padding, Math.max(m.compressedSize, this.source.size - start)), name));
        later.push((got) => out.set(l, { whole: got[i]!, dictionary: null, pages: [] }));
        continue;
      }
      const first = index.pages[0]!.offset, dict = first > start ? ask(this.range(start, first - start, name)) : -1;
      const pages = pagesFor(index.pages, rg.numRows, ranges!).map((p) => ({ rows: p.rows, i: p.needed ? ask(this.range(p.at.offset, p.at.compressedSize, name)) : -1 }));
      later.push((got) => out.set(l, { whole: null, dictionary: dict < 0 ? null : got[dict]!, pages: pages.map((p) => ({ rows: p.rows, bytes: p.i < 0 ? null : got[p.i]! })) }));
    }
    for (const r of requests) this.bytesRead += r.end - r.start;
    const got = fetchRanges(this.source, requests);
    for (const f of later) f(got);
  }

  /** Opens the parts of a column chunk. Null if it is not encrypted. */
  private cipher(rowGroup: number, leaf: number): ColumnCipher | null {
    const { crypto } = this.rowGroups[rowGroup]!.meta.columns[leaf]!, { decryptor } = this.metadata;
    if (crypto === null) return null;
    if (decryptor === null) throw parquetErr(`Column '${this.leaf(leaf).path.join('.')}' is encrypted but decryption properties were not provided`);
    return decryptor.column(crypto, rowGroup, leaf);
  }
  private offsetIndex(rowGroup: number, leaf: number): Promise<OffsetIndex | null> {
    return cached(this.offsetIndexes, `${rowGroup}/${leaf}`, async () => {
      const m = this.rowGroups[rowGroup]!.meta.columns[leaf]!;
      if (m.offsetIndexOffset === null || m.offsetIndexLength === null) return null;
      const r = this.range(m.offsetIndexOffset, m.offsetIndexLength, 'Offset index');
      const cipher = this.cipher(rowGroup, leaf), bytes = await this.source.read(r.start, r.end - r.start);
      return readOffsetIndex(cipher === null ? bytes : cipher.open(PART.offsetIndex, bytes));
    });
  }
  /** First row of each data page of a leaf column. Empty when the file has no index of them. */
  async pageStarts(rowGroup: number, leaf: number): Promise<readonly number[]> { return this.rowGroups[rowGroup]?.meta.columns[leaf] === undefined ? [] : ((await this.offsetIndex(rowGroup, leaf))?.pages.map((p) => p.firstRow) ?? []); }
  /** Min, max and null count of each page of a leaf column. Null when the file has no page index for it. */
  pageStatistics(rowGroup: number, leaf: number): Promise<PageStatistics | null> {
    return cached(this.pageStats, `${rowGroup}/${leaf}`, () => this.readPageStatistics(rowGroup, leaf));
  }
  private async readPageStatistics(rowGroup: number, leaf: number): Promise<PageStatistics | null> {
    const rg = this.rowGroups[rowGroup], m = rg?.meta.columns[leaf];
    if (rg === undefined || m === undefined || m.columnIndexOffset === null || m.columnIndexLength === null) return null;
    const oi = await this.offsetIndex(rowGroup, leaf), r = this.range(m.columnIndexOffset, m.columnIndexLength, 'Column index');
    if (oi === null) return null;
    const cipher = this.cipher(rowGroup, leaf), bytes = await this.source.read(r.start, r.end - r.start);
    return pageStatistics(this.leaf(leaf), this.leafType(leaf), readColumnIndex(cipher === null ? bytes : cipher.open(PART.columnIndex, bytes)), oi, rg.numRows, this.metadata.columnOrders?.[leaf]);
  }
  /** False when the bloom filter of a leaf column proves that no row equals `value`. True when it might, or when there is no filter. */
  async mightContain(rowGroup: number, leaf: number, value: Raw): Promise<boolean> {
    if (value === null) return true;
    const f = await this.bloomFilter(rowGroup, leaf);
    return f === null || f.mightContain(this.leaf(leaf), this.leafType(leaf), value);
  }
  hasBloomFilter(rowGroup: number, leaf: number): boolean { return (this.rowGroups[rowGroup]?.meta.columns[leaf]?.bloomFilterOffset ?? null) !== null; }
  private bloomFilter(rowGroup: number, leaf: number): Promise<BloomFilter | null> {
    return cached(this.blooms, `${rowGroup}/${leaf}`, async () => {
      const m = this.rowGroups[rowGroup]?.meta.columns[leaf];
      if (m === undefined || m.bloomFilterOffset === null) return null;
      this.bytesRead += m.bloomFilterLength ?? 0;
      return readBloomFilter(this.source, m.bloomFilterOffset, m.bloomFilterLength, this.cipher(rowGroup, leaf));
    });
  }
  async close(): Promise<void> { await this.source.close?.(); }
}

function cached<T>(m: Map<string, Promise<T>>, key: string, make: () => Promise<T>): Promise<T> {
  let p = m.get(key);
  if (p === undefined) { p = make(); m.set(key, p); }
  return p;
}
/** Where a column chunk starts. Some writers set the dictionary offset to 0 when there is none. */
const chunkStart = (m: ColumnChunkMeta): number => (m.dictionaryPageOffset !== null && m.dictionaryPageOffset > 0 && m.dictionaryPageOffset < m.dataPageOffset ? m.dictionaryPageOffset : m.dataPageOffset);
/** Sorts out empty and touching ranges and stops after `limit` rows. */
function normalise(ranges: readonly RowRange[], numRows: number, limit: number): RowRange[] {
  const out: [number, number][] = [];
  let left = limit;
  for (const [a, b] of ranges) {
    const last = out[out.length - 1], start = Math.max(0, a), end = Math.min(b, numRows, start + left);
    if (end <= start) continue;
    if (last !== undefined && start < last[1]) throw parquetErr('Row ranges must be in order and must not overlap');
    left -= end - start;
    if (last !== undefined && last[1] === start) last[1] = end; else out.push([start, end]);
  }
  return out;
}

/** Reads the metadata at the end of a file, and says how many bytes it takes up. */
export async function readMetadata(source: ByteSource, sizeHint = 512 * 1024, keys: FileDecryption | null = null): Promise<{ readonly meta: FileMeta; readonly length: number }> {
  const { size } = source;
  if (size < FOOTER) throw parquetErr(size === 0 ? 'Invalid Parquet file. Corrupt footer' : `Invalid Parquet file. Size is smaller than footer`);
  const want = Math.min(size, Math.max(FOOTER, sizeHint));
  const tail = await source.read(size - want, want);
  const f = tail.subarray(tail.length - FOOTER), magic = String.fromCharCode(...f.subarray(4));
  if (magic !== 'PAR1' && magic !== 'PARE') throw parquetErr('Invalid Parquet file. Corrupt footer');
  const length = (f[0]! | (f[1]! << 8) | (f[2]! << 16) | (f[3]! << 24)) >>> 0;
  if (length + FOOTER > size) throw parquetErr(`Invalid Parquet file. Reported metadata length of ${length} + ${FOOTER} byte footer, but file is only ${size} bytes`);
  const bytes = length + FOOTER > want ? await source.read(size - length - FOOTER, length) : tail.subarray(want - FOOTER - length, want - FOOTER);
  try { return { meta: readSealedFileMeta(bytes, magic === 'PARE', keys), length }; }
  catch (e) { throw e instanceof DataFusionError ? e : parquetErr(`Invalid Parquet file. ${(e as Error).message}`); }
}
/** Opens a Parquet file: reads its metadata and works out its Arrow schema. */
export async function openParquet(source: ByteSource, options: OpenOptions = {}): Promise<ParquetFile> {
  const { meta } = await readMetadata(source, options.metadataSizeHint, options.decryption);
  try { return new ParquetFile(source, meta, options); }
  catch (e) { throw e instanceof DataFusionError ? e : parquetErr(`Invalid Parquet file. ${(e as Error).message}`); }
}
