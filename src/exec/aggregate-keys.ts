/* Numbering the groups that rows belong to. */
import { concat, Vector } from '../arrow/vector.ts';
import type { RecordBatch } from '../arrow/batch.ts';
import type { DataType, Schema } from '../arrow/datatype.ts';
import { KeyTable, withoutNegZero } from '../arrow/intern.ts';
import { GrowingBytes, room, tableBytes, widthOf } from '../arrow/size.ts';
import { runMarks } from '../arrow/runs.ts';
import type { PhysicalExpr } from '../physical/expr.ts';
import { norm } from '../util/num.ts';
import type { PhysicalGroupBy } from './aggregate-group.ts';

/** Gives each distinct key a number, in the order in which they are first seen. */
export interface GroupKeys {
  readonly size: number;
  /** The group of each row. With grouping sets a row is in several groups, so there is a list per set. */
  add(b: RecordBatch): readonly Int32Array[];
  /** Adds the groups that exist without any rows. */
  addEmpty?(): void;
  /** The key columns with a row per group. */
  columns(): readonly Vector[];
  /** Bytes that DataFusion takes for the same keys. */
  byteSize(): number;
  /** Its table has room for at least this many groups, as groups that were taken out leave theirs. Null means what a new one has. */
  most?: number | null;
}
/** Room for `bytes` of text in a buffer that doubles when it is full. */
const textRoom = (bytes: number, from: number): number => { let c = from; while (c < bytes) c *= 2; return c; };
/** Long texts of view columns are in blocks. The first one grows, the others have this size. */
const BLOCK = 1 << 21;
/** Bytes of a column with the keys of `n` groups. */
function columnBytes(t: DataType, n: number, { bytes, count }: { readonly bytes: number; readonly count: number }): number {
  switch (t.kind) {
    case 'Utf8': case 'Binary': case 'LargeUtf8': case 'LargeBinary': { const offset = t.kind.startsWith('Large') ? 8 : 4; return room(n + 1) * offset + textRoom(n * (bytes - offset), 8192); }
    case 'Utf8View': case 'BinaryView': return room(n) * 16 + (bytes > 17 ? textRoom(Math.min(n * (bytes - 16), BLOCK), bytes - 16) + Math.ceil(Math.max(0, n * (bytes - 16) - BLOCK) / BLOCK) * BLOCK : 0);
    case 'Dictionary': return room(n) * 8 + room(count) * 24 + count * bytes;
    default: return room(n) * bytes;
  }
}
const isView = (t: DataType): boolean => t.kind === 'Utf8View' || t.kind === 'BinaryView';
/** Bytes of a table that finds the groups of keys. `rows` is the length of the longest batch so far, and `most` the number of groups there is room for even if there are fewer, or null for a new table. */
function tableSize(types: readonly DataType[], n: number, sizes: readonly { readonly bytes: number; readonly count: number }[], rows: number, most: number | null = null): number {
  const [t] = types, columns = types.reduce((sum, x, i) => sum + columnBytes(x, n, sizes[i]!), 0);
  if (types.length > 1 || t === undefined || t.kind === 'Dictionary') return 400 + 80 * types.length + columns + (tableBytes(Math.max(n, most ?? 0), 15) / 8) * 7 + 24 * rows;
  if (widthOf(t) !== null) { const start = Math.max(n, most ?? 128); return 160 + tableBytes(start, 16) + room(start) * widthOf(t)!; }
  return 160 + columns + tableBytes(Math.max(n, most ?? (isView(t) ? 512 : 128)), 32) + 8 * rows;
}
let zeros = new Int32Array(8192);
/** All rows are one group. */
export class WholeInput implements GroupKeys {
  readonly size = 1;
  add(b: RecordBatch): readonly Int32Array[] {
    if (b.numRows > zeros.length) zeros = new Int32Array(b.numRows);
    return [zeros.subarray(0, b.numRows)];
  }
  columns(): readonly Vector[] { return []; }
  byteSize(): number { return 0; }
}
export class TableKeys implements GroupKeys {
  private readonly exprs: readonly PhysicalExpr[];
  private readonly table: KeyTable;
  private readonly types: readonly DataType[];
  private rows = 0;
  most: number | null = null;
  constructor(exprs: readonly PhysicalExpr[], input: Schema) { this.exprs = exprs; this.types = exprs.map((e) => e.typeOf(input)); this.table = new KeyTable(this.types); }
  get size(): number { return this.table.size; }
  add(b: RecordBatch): readonly Int32Array[] {
    if (b.numRows > this.rows) this.rows = b.numRows;
    return [this.table.intern(this.exprs.map((e) => e.column(b)), b.numRows)];
  }
  columns(): readonly Vector[] { return this.table.keys(); }
  byteSize(): number { return tableSize(this.types, this.size, this.table.columnSizes(), this.rows, this.most); }
}

/** One grouping set: the keys it uses, and the numbers that its groups have among those of all sets. */
interface KeySet { readonly at: readonly number[]; readonly table: KeyTable; numbers: Int32Array; known: number }
export class SetKeys implements GroupKeys {
  size = 0;
  private readonly groupBy: PhysicalGroupBy;
  private readonly types: readonly DataType[];
  private readonly sets: readonly KeySet[];
  private readonly ids: Vector;
  private rows = 0;
  constructor(groupBy: PhysicalGroupBy, input: Schema) {
    this.groupBy = groupBy;
    this.types = groupBy.inputs.map((e) => e.typeOf(input));
    this.sets = groupBy.sets.map((s) => { const at = s.flatMap((out, i) => (out ? [] : [i])); return { at, table: new KeyTable(at.map((i) => this.types[i]!)), numbers: new Int32Array(64), known: 0 }; });
    this.ids = Vector.from(groupBy.fields(input).at(-1)!.type, groupBy.setIds().map(norm));
  }
  add(b: RecordBatch): readonly Int32Array[] {
    if (b.numRows > this.rows) this.rows = b.numRows;
    const cols = this.groupBy.inputs.map((e) => e.column(b));
    return this.sets.map((s) => this.number(s, s.table.intern(s.at.map((i) => cols[i]!), b.numRows)));
  }
  /** Turns numbers within a set into numbers among all groups. */
  private number(s: KeySet, own: Int32Array): Int32Array {
    const { size } = s.table;
    if (size > s.numbers.length) { const more = new Int32Array(size * 2); more.set(s.numbers); s.numbers = more; }
    while (s.known < size) s.numbers[s.known++] = this.size++;
    const { numbers } = s, out = new Int32Array(own.length);
    for (let i = 0; i < out.length; i++) out[i] = numbers[own[i]!]!;
    return out;
  }
  addEmpty(): void { for (const s of this.sets) if (s.at.length === 0) this.number(s, s.table.intern([], 1)); }
  columns(): readonly Vector[] {
    const place = new Int32Array(this.size), setOf = new Int32Array(this.size), keys = this.sets.map((s) => s.table.keys());
    let before = 0;
    this.sets.forEach((s, k) => { for (let i = 0; i < s.known; i++) { place[s.numbers[i]!] = before + i; setOf[s.numbers[i]!] = k; } before += s.known; });
    const columns = this.types.map((t, c) => concat(this.sets.map((s, k) => { const i = s.at.indexOf(c); return i < 0 ? Vector.nulls(t, s.known) : keys[k]![i]!; }), t).take(place));
    return [...columns, this.ids.take(setOf)];
  }
  byteSize(): number {
    const n = this.types.map((_, c) => { let count = 0, bytes = 0; for (const s of this.sets) { const at = s.at.indexOf(c); if (at < 0) continue; const z = s.table.columnSizes()[at]!; count = Math.max(count, z.count); bytes = Math.max(bytes, z.bytes); } return { count, bytes }; });
    return tableSize([...this.types, this.ids.type], this.size, [...n, { count: this.sets.length, bytes: widthOf(this.ids.type)! }], this.rows);
  }
}

/** Finds out where rows with other keys begin, across batches. */
export class RunTracker {
  private readonly exprs: readonly PhysicalExpr[];
  private last: readonly Vector[] | null = null;
  constructor(exprs: readonly PhysicalExpr[]) { this.exprs = exprs; }
  /** A 1 for each row whose key differs from that of the row before, which can be in the previous batch. */
  marks(columns: readonly Vector[], n: number): Uint8Array {
    const marks = runMarks(columns, n), { last } = this;
    if (last !== null) marks[0] = runMarks(columns.map((c, i) => concat([last[i]!, c.slice(0, 1)], c.type)), 2)[1]!;
    this.last = columns.map((c) => c.slice(n - 1, 1));
    return marks;
  }
  /** Row at which the last run of a batch begins, or -1 if it is part of a run that began earlier. */
  lastStart(b: RecordBatch): number { return this.marks(this.exprs.map((e) => withoutNegZero(e.column(b))), b.numRows).lastIndexOf(1); }
}
/** For rows that arrive with those of each group next to each other. */
export class RunKeys implements GroupKeys {
  size = 0;
  most: number | null = null;
  private readonly exprs: readonly PhysicalExpr[];
  private readonly tracker = new RunTracker([]);
  private readonly parts: Vector[][];
  private readonly types: readonly DataType[];
  private readonly bytes: readonly GrowingBytes[];
  private rows = 0;
  constructor(exprs: readonly PhysicalExpr[], input: Schema) { this.exprs = exprs; this.types = exprs.map((e) => e.typeOf(input)); this.parts = exprs.map(() => []); this.bytes = exprs.map(() => new GrowingBytes()); }
  add(b: RecordBatch): readonly Int32Array[] {
    const n = b.numRows, cols = this.exprs.map((e) => withoutNegZero(e.column(b))), marks = this.tracker.marks(cols, n), groups = new Int32Array(n), starts = new Int32Array(n);
    if (n > this.rows) this.rows = n;
    let k = 0, { size } = this;
    for (let i = 0; i < n; i++) { if (marks[i] === 1) { starts[k++] = i; size++; } groups[i] = size - 1; }
    this.size = size;
    if (k > 0) { const at = starts.slice(0, k); cols.forEach((c, i) => this.parts[i]!.push(c.take(at))); }
    return [groups];
  }
  columns(): readonly Vector[] { return this.parts.map((p) => (p.length === 1 ? p[0]! : concat(p, p[0]!.type))); }
  /** DataFusion only does without a table if there are several keys. */
  byteSize(): number {
    const { size } = this;
    if (this.types.length === 1) return tableSize(this.types, size, [{ count: size, bytes: size === 0 ? 0 : this.bytes[0]!.of(this.parts[0]!) / size }], this.rows, this.most);
    return this.parts.reduce((n, p, i) => { const w = widthOf(this.types[i]!); return n + 80 + (w !== null ? room(size) * w : columnBytes(this.types[i]!, size, { count: size, bytes: size === 0 ? 0 : this.bytes[i]!.of(p) / size })); }, room(this.rows) * 8);
  }
}
