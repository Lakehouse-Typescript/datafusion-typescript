// Ported from Apache DataFusion's physical-plan/joins/hash_join/not_in.rs (Apache-2.0).
/* NOT IN: a null on either side could be equal to anything, so rows without a match may be unknown instead of kept. */
import type { RecordBatch } from '../arrow/batch.ts';
import { compare } from '../arrow/compare.ts';
import { type Vector, andValidity, toVector } from '../arrow/vector.ts';
import type { TaskContext } from '../physical/plan.ts';
import type { HashJoinExec } from './join-hash.ts';
import { type BuildMemory, bitmapBytes, hashTableBytes } from './join-memory.ts';
import { rowsWhere } from './join-rows.ts';
import { type Cursor, JoinTable } from './join-table.ts';
import { type JoinFilter, matchPairs, pick } from './join-utils.ts';
import { mergeMarks } from './parallel/marks.ts';

/** Rows where one of the columns is null; null if there are none. */
function nullRows(keys: readonly Vector[]): Int32Array | null {
  let valid: Uint8Array | null = null;
  for (const k of keys) valid = andValidity(valid, k.validBytes());
  const rows = valid === null ? null : rowsWhere(valid, 0);
  return rows === null || rows.length === 0 ? null : rows;
}
const flagged = (rows: Int32Array | null, n: number): Uint8Array | null => { if (rows === null) return null; const out = new Uint8Array(n); for (const i of rows) out[i] = 1; return out; };

/** What one thread has seen of the right input: whether there are rows, nulls, and which build rows are unknown. */
export interface SeenByNotIn { readonly rows: boolean; readonly nulls: boolean; readonly unknown: Uint8Array | null }
export class NotIn {
  private readonly batch: RecordBatch;
  private readonly keys: readonly Vector[];
  private readonly valueKeys: number;
  private readonly filter: JoinFilter | null;
  /** Whether the rows that are kept come from the right input. */
  private readonly keepsRight: boolean;
  private readonly marks: boolean;
  /** Whether every row is compared with all others: only then one null decides for all rows. */
  private readonly global: boolean;
  /** Build rows with a null among the compared values. */
  private readonly nulls: Int32Array | null;
  /** Build rows by the keys that say which rows are compared with each other, and the same for `nulls` alone. */
  private readonly scope: JoinTable | null = null;
  private readonly nullScope: JoinTable | null = null;
  private readonly unknown: Uint8Array;
  private sawRows = false;
  private sawNull = false;
  constructor({ valueKeys, filter, type }: HashJoinExec, batch: RecordBatch, keys: readonly Vector[], memory: BuildMemory) {
    this.batch = batch; this.keys = keys; this.valueKeys = valueKeys; this.filter = filter;
    this.keepsRight = type === 'RightAnti';
    this.marks = type === 'LeftMark';
    this.global = keys.length === 1 && filter === null;
    this.nulls = nullRows(keys.slice(0, valueKeys));
    this.unknown = new Uint8Array(this.keepsRight ? 0 : batch.numRows);
    if (memory.counts && !this.global) {
      const n = batch.numRows, nulls = this.nulls?.length ?? 0, scoped = keys.length > valueKeys;
      if (!this.keepsRight) memory.take(bitmapBytes(n));
      if (scoped) memory.take(hashTableBytes(n));
      if (nulls > 0) { memory.take(96 + Math.ceil(nulls / 8) * 64); if (scoped) memory.take(hashTableBytes(nulls)); }
    }
    const scope = keys.slice(valueKeys);
    if (scope.length > 0) {
      this.scope = JoinTable.of(scope, batch.numRows, false);
      if (this.nulls !== null) { const { nulls } = this; this.nullScope = JoinTable.of(scope.map((k) => k.take(nulls)), nulls.length, false); }
    }
  }
  /** Takes note of a batch of the right input. Gives the rows that are unknown, null for none, or `skip` if the batch is of no use. */
  async see(b: RecordBatch, keys: readonly Vector[], ctx: TaskContext): Promise<Uint8Array | 'skip' | null> {
    const n = b.numRows, nulls = nullRows(keys.slice(0, this.valueKeys));
    if (this.global) {
      if (this.keepsRight) return this.nulls !== null ? 'skip' : this.batch.numRows === 0 ? null : flagged(nulls, n);
      this.sawRows ||= n > 0;
      this.sawNull ||= nulls !== null;
      return this.sawNull && !this.marks ? 'skip' : null;
    }
    if (this.nulls === null && nulls === null) return null;
    const out = this.keepsRight ? new Uint8Array(n) : this.unknown;
    await this.mark(b, keys, nulls, out, ctx);
    return this.keepsRight ? out : null;
  }
  /** What was seen of the right input, for the thread that decides. */
  get seen(): SeenByNotIn { return { rows: this.sawRows, nulls: this.sawNull, unknown: this.global ? null : this.unknown }; }
  add(all: readonly SeenByNotIn[]): void { for (const s of all) { this.sawRows ||= s.rows; this.sawNull ||= s.nulls; } if (!this.global) mergeMarks(this.unknown, all.map((s) => s.unknown)); }
  /** Build rows for which it is unknown whether a value is equal, once all of the right input was seen. Null for none. */
  unknownRows(): Uint8Array | null {
    if (!this.global) return this.unknown;
    return this.sawNull ? this.unknown.fill(1) : this.sawRows ? flagged(this.nulls, this.batch.numRows) : null;
  }

  /** Marks rows that a comparison with null leaves open, on the side whose rows are kept. */
  private async mark(b: RecordBatch, keys: readonly Vector[], probeNulls: Int32Array | null, out: Uint8Array, ctx: TaskContext): Promise<void> {
    const n = b.numRows, scope = keys.slice(this.valueKeys), { nulls } = this;
    if (this.scope === null) {
      if (nulls !== null) await this.cross(nulls, null, b, keys, out, ctx);
      if (probeNulls !== null) await this.cross(null, probeNulls, b, keys, out, ctx);
      return;
    }
    if (this.nullScope !== null) await this.within(this.nullScope, this.nullScope.find(scope, n), nulls, b, keys, out, ctx);
    if (probeNulls === null) return;
    const all = this.scope.find(scope, n), found = new Int32Array(n).fill(-1);
    for (const i of probeNulls) found[i] = all[i]!;
    await this.within(this.scope, found, null, b, keys, out, ctx);
  }
  /** Compares each probe row with the build rows of its group. `rows` maps the table's rows to build rows. */
  private async within(table: JoinTable, found: Int32Array, rows: Int32Array | null, b: RecordBatch, keys: readonly Vector[], out: Uint8Array, ctx: TaskContext): Promise<void> {
    const { keepsRight } = this, n = found.length;
    if (this.valueKeys === 1 && this.filter === null) {
      // Any row of the group will do, so that each group is looked at only once.
      if (keepsRight) { for (let i = 0; i < n; i++) if (found[i]! >= 0) out[i] = 1; return; }
      const seen = new Set<number>();
      for (let i = 0; i < n; i++) { const g = found[i]!; if (seen.has(g)) found[i] = -1; else seen.add(g); }
    }
    const li = new Int32Array(ctx.batchSize), ri = new Int32Array(ctx.batchSize), c: Cursor = { row: 0, at: -1 };
    while (c.row < n) {
      const m = table.pairs(found, c, li, ri), l = li.subarray(0, m);
      await this.settle(b, keys, rows === null ? l : pick(rows, l), ri.subarray(0, m), out, ctx);
      if (keepsRight && c.at >= 0 && out[c.row] === 1) { c.row++; c.at = -1; }
      await ctx.breathe();
    }
  }
  /** Compares all pairs of the given rows (null for all rows), leaving out rows that are marked already. */
  private async cross(build: Int32Array | null, probe: Int32Array | null, b: RecordBatch, keys: readonly Vector[], out: Uint8Array, ctx: TaskContext): Promise<void> {
    const all = (rows: Int32Array | null, n: number): Int32Array => rows ?? Int32Array.from({ length: n }, (_, i) => i);
    const l = all(build, this.batch.numRows), r = all(probe, b.numRows), [kept, others] = this.keepsRight ? [r, l] : [l, r];
    let open = kept.filter((i) => out[i] === 0);
    // One row of the other side after the other, as many at once as fit into a batch.
    for (let at = 0; at < others.length && open.length > 0;) {
      const k = Math.max(1, Math.min(others.length - at, Math.floor(ctx.batchSize / open.length)));
      for (let from = 0; from < open.length; from += ctx.batchSize) {
        const part = open.subarray(from, from + ctx.batchSize), m = part.length, mine = new Int32Array(m * k), theirs = new Int32Array(m * k);
        for (let j = 0; j < k; j++) { mine.set(part, j * m); theirs.fill(others[at + j]!, j * m, (j + 1) * m); }
        await this.settle(b, keys, this.keepsRight ? theirs : mine, this.keepsRight ? mine : theirs, out, ctx);
        await ctx.breathe();
      }
      at += k;
      open = open.filter((i) => out[i] === 0);
    }
  }
  /** Marks the pairs whose other values do not differ and which pass the filter. */
  private async settle(b: RecordBatch, keys: readonly Vector[], li: Int32Array, ri: Int32Array, out: Uint8Array, ctx: TaskContext): Promise<void> {
    for (let k = 0; this.valueKeys > 1 && k < this.valueKeys && li.length > 0; k++) {
      const rows = maybeEqual(this.keys[k]!.take(li), keys[k]!.take(ri));
      if (rows.length < li.length) { li = pick(li, rows); ri = pick(ri, rows); }
    }
    if (this.filter !== null) { ({ li, ri } = await matchPairs(this.filter, this.batch, li, b, ri, ctx)); }
    const rows = this.keepsRight ? ri : li;
    for (let i = 0; i < rows.length; i++) out[rows[i]!] = 1;
  }
}
/** Positions where two columns are equal, or where one of them is null. */
function maybeEqual(a: Vector, b: Vector): Int32Array {
  const n = a.length, eq = toVector(compare('=', a, b, n), n).plain(), valid = eq.validBytes(), same = eq.data as Uint8Array, open = new Uint8Array(n);
  for (let i = 0; i < n; i++) open[i] = valid !== null && valid[i] === 0 ? 1 : same[i]!;
  return rowsWhere(open, 1);
}
