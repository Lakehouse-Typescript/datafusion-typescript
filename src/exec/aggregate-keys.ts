/* Numbering the groups that rows belong to. */
import { concat, Vector } from '../arrow/vector.ts';
import type { RecordBatch } from '../arrow/batch.ts';
import type { DataType, Schema } from '../arrow/datatype.ts';
import { KeyTable } from '../arrow/intern.ts';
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
  /** Bytes held, roughly. */
  byteSize(): number;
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
  constructor(exprs: readonly PhysicalExpr[], input: Schema) { this.exprs = exprs; this.table = new KeyTable(exprs.map((e) => e.typeOf(input))); }
  get size(): number { return this.table.size; }
  add(b: RecordBatch): readonly Int32Array[] { return [this.table.intern(this.exprs.map((e) => e.column(b)), b.numRows)]; }
  columns(): readonly Vector[] { return this.table.keys(); }
  byteSize(): number { return this.table.byteSize(); }
}

/** One grouping set: the keys it uses, and the numbers that its groups have among those of all sets. */
interface KeySet { readonly at: readonly number[]; readonly table: KeyTable; numbers: Int32Array; known: number }
export class SetKeys implements GroupKeys {
  size = 0;
  private readonly groupBy: PhysicalGroupBy;
  private readonly types: readonly DataType[];
  private readonly sets: readonly KeySet[];
  private readonly ids: Vector;
  constructor(groupBy: PhysicalGroupBy, input: Schema) {
    this.groupBy = groupBy;
    this.types = groupBy.inputs.map((e) => e.typeOf(input));
    this.sets = groupBy.sets.map((s) => { const at = s.flatMap((out, i) => (out ? [] : [i])); return { at, table: new KeyTable(at.map((i) => this.types[i]!)), numbers: new Int32Array(64), known: 0 }; });
    this.ids = Vector.from(groupBy.fields(input).at(-1)!.type, groupBy.setIds().map(norm));
  }
  add(b: RecordBatch): readonly Int32Array[] {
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
  byteSize(): number { return this.sets.reduce((n, s) => n + s.table.byteSize() + s.numbers.byteLength, 0); }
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
  lastStart(b: RecordBatch): number { return this.marks(this.exprs.map((e) => e.column(b)), b.numRows).lastIndexOf(1); }
}
/** For rows that arrive with those of each group next to each other. */
export class RunKeys implements GroupKeys {
  size = 0;
  private readonly exprs: readonly PhysicalExpr[];
  private readonly tracker = new RunTracker([]);
  private readonly parts: Vector[][];
  constructor(exprs: readonly PhysicalExpr[]) { this.exprs = exprs; this.parts = exprs.map(() => []); }
  add(b: RecordBatch): readonly Int32Array[] {
    const n = b.numRows, cols = this.exprs.map((e) => e.column(b)), marks = this.tracker.marks(cols, n), groups = new Int32Array(n), starts = new Int32Array(n);
    let k = 0, { size } = this;
    for (let i = 0; i < n; i++) { if (marks[i] === 1) { starts[k++] = i; size++; } groups[i] = size - 1; }
    this.size = size;
    if (k > 0) { const at = starts.slice(0, k); cols.forEach((c, i) => this.parts[i]!.push(c.take(at))); }
    return [groups];
  }
  columns(): readonly Vector[] { return this.parts.map((p) => (p.length === 1 ? p[0]! : concat(p, p[0]!.type))); }
  byteSize(): number { return this.parts.reduce((n, p) => n + p.reduce((m, v) => m + v.byteSize(), 0), 0); }
}
