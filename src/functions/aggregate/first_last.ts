/* first_value, last_value and any_value. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, type DataType, valueType } from '../../arrow/datatype.ts';
import { Vector, concat, type Raw } from '../../arrow/vector.ts';
import { cmpRaw, cmpTotal } from '../../arrow/compare.ts';
import { GrowingBytes, widthOf } from '../../arrow/size.ts';
import { rowComparator, type SortOptions } from '../../arrow/sort.ts';
import { sig, signature } from '../signature.ts';
import type { Accumulator, AggregateArgs, AggregateFunction } from '../types.ts';
import { ObjectBytes, allValid, doc, fit } from './state.ts';

/** Keeps one row per group. Rows are copied out of their batches and thinned out when most have been replaced. */
class Kept {
  private readonly type: DataType;
  private parts: Vector[] = [];
  private readonly bytes = new GrowingBytes();
  /** Rows in `parts`. */
  total = 0;
  /** One more than the position of each group's row in `parts`; 0 without a row. */
  at = new Int32Array(0);
  constructor(type: DataType) { this.type = type; }
  resize(n: number): void { this.at = fit(this.at, n); }
  add(rows: Vector): void {
    if (rows.length === 0) return;
    this.parts.push(rows);
    this.total += rows.length;
    if (this.total < 1024 || this.total < this.at.length * 2) return;
    const at = this.at, keep: number[] = [];
    for (let g = 0; g < at.length; g++) if (at[g] !== 0) { keep.push(at[g]! - 1); at[g] = keep.length; }
    this.parts = [this.joined().take(Int32Array.from(keep))];
    this.total = keep.length;
  }
  private joined(): Vector { return (this.parts = [concat(this.parts, this.type)])[0]!; }
  values(numGroups: number): Vector {
    this.resize(numGroups);
    return this.total === 0 ? Vector.nulls(this.type, numGroups) : this.joined().take(this.at.slice(0, numGroups).map((x) => x - 1), true);
  }
  /** Rows that others have replaced do not count. */
  byteSize(groups: number): number {
    const width = widthOf(this.type), n = this.at.length;
    return width !== null ? n * width : n * 24 + this.bytes.of(this.parts) * Math.min(1, groups / Math.max(1, this.total));
  }
}

/**
 * The first or last row of each group: in the order of arrival, or by the ORDER BY columns when `update` gets them,
 * so the input need not be sorted.
 */
class Edge implements Accumulator {
  private readonly args: AggregateArgs;
  private readonly last: boolean;
  private readonly skipNulls: boolean;
  /** Of rows with equal ORDER BY values in a batch, the last one wins. */
  private readonly lateTies: boolean;
  private readonly kept: Kept;
  private readonly bytes = new ObjectBytes();
  /** The kept row's ORDER BY values, per column and group. */
  private readonly keys: Raw[][];
  /** One more than the best row of the current batch, per group; 0 between batches. */
  private best = new Int32Array(0);
  private readonly compare: ((g: number, cols: readonly Vector[], i: number) => number) | null;
  constructor(args: AggregateArgs, last: boolean, skipNulls: boolean) {
    this.args = args; this.last = last; this.skipNulls = skipNulls;
    this.lateTies = last && (args.grouped !== true || UNGROUPED.has(args.argTypes[0]!.kind));
    this.kept = new Kept(args.argTypes[0]!);
    this.keys = args.orderBy.map(() => []);
    const types = args.orderByTypes.map(valueType);
    this.compare = args.orderBy.length === 0 ? null : (g, cols, i) => {
      for (let k = 0; k < cols.length; k++) { const c = compareKey(types[k]!, args.orderBy[k]!, this.keys[k]![g] ?? null, cols[k]!.get(i)); if (c !== 0) return c; }
      return 0;
    };
  }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number, orderBy: readonly Vector[] = []): void {
    const v = args[0]!;
    this.offer(v, orderBy, this.skipNulls && v.nullCount > 0 ? v.validBytes() : null, groups, numGroups, this.args.presorted === true);
  }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.offer(state[0]!, state.slice(1, -1), state[state.length - 1]!.plain().data as Uint8Array, groups, numGroups);
  }
  protected offer(v: Vector, order: readonly Vector[], usable: Uint8Array | null, groups: Int32Array, numGroups: number, sorted = false): void {
    const { kept, last, lateTies } = this, n = v.length, rows: number[] = [], base = kept.total;
    kept.resize(numGroups);
    this.bytes.note(n, numGroups);
    const at = kept.at;
    if (order.length === 0) {
      if (numGroups === 1) {
        if (!last && at[0] !== 0) return;
        let i = last ? n - 1 : 0;
        while (i >= 0 && i < n && usable !== null && usable[i] === 0) i += last ? -1 : 1;
        if (i >= 0 && i < n) { rows.push(i); at[0] = base + 1; }
      } else for (let i = 0; i < n; i++) {
        const g = groups[i]!, p = at[g]!;
        if ((!last && p !== 0) || (usable !== null && usable[i] === 0)) continue;
        if (p > base) rows[p - base - 1] = i; else { rows.push(i); at[g] = base + rows.length; }
      }
    } else {
      // The best row of this batch first, then against the row kept so far.
      const cmp = sorted ? null : batchOrder(order, this.args.orderBy), best = (this.best = fit(this.best, numGroups)), touched: number[] = [];
      for (let i = 0; i < n; i++) {
        if (usable !== null && usable[i] === 0) continue;
        const g = numGroups === 1 ? 0 : groups[i]!, b = best[g]!;
        if (cmp === null && !last && at[g] !== 0) continue;
        if (b === 0) { best[g] = i + 1; touched.push(g); continue; }
        if (cmp === null) { if (last) best[g] = i + 1; continue; }
        const c = cmp(b - 1, i);
        if (last ? c < 0 || (c === 0 && lateTies) : c > 0) best[g] = i + 1;
      }
      for (const g of touched) {
        const i = best[g]! - 1;
        best[g] = 0;
        if (cmp !== null && at[g] !== 0) { const c = this.compare!(g, order, i); if (last ? c >= 0 : c <= 0) continue; }
        rows.push(i);
        at[g] = base + rows.length;
        for (let k = 0; k < order.length; k++) this.keys[k]![g] = order[k]!.get(i);
      }
    }
    kept.add(v.take(Int32Array.from(rows)));
  }
  evaluate(numGroups: number): Vector { return this.kept.values(numGroups); }
  state(numGroups: number): Vector[] {
    const v = this.evaluate(numGroups);
    const keys = this.keys.map((k, c) => Vector.from(this.args.orderByTypes[c]!, Array.from({ length: numGroups }, (_, g) => k[g] ?? null)));
    return [v, ...keys, new Vector(D.Boolean, numGroups, Uint8Array.from(this.kept.at.subarray(0, numGroups), (x) => (x === 0 ? 0 : 1)))];
  }
  byteSize(): number { const { kept, keys } = this; const { groups } = this.bytes; return keys.length === 0 ? this.bytes.of(88) : kept.byteSize(groups) + 24 * kept.at.length + 64 * keys.length * groups; }
}
/** Types for which DataFusion has no form of these functions that handles many groups at once. */
const UNGROUPED: ReadonlySet<DataType['kind']> = new Set<DataType['kind']>(['Null', 'Boolean', 'Interval', 'Duration', 'FixedSizeBinary', 'Union', 'Dictionary', 'RunEndEncoded']);
function compareKey(t: DataType, o: SortOptions, a: Raw, b: Raw): number {
  if (a === null || b === null) return a === b ? 0 : (a === null) === o.nullsFirst ? -1 : 1;
  // Match rowComparator when comparing the winner of one batch to the next.
  const inside = o.nullsFirst === o.descending ? 1 : -1;
  return (o.descending ? -1 : 1) * cmpRaw(t, a, b, inside, true);
}
/** Compares two rows of a batch, quickly for one numeric column without nulls. */
function batchOrder(cols: readonly Vector[], opts: readonly SortOptions[]): (a: number, b: number) => number {
  const c = cols[0]!, d = c.data;
  if (cols.length === 1 && c.codes === null && c.nullCount === 0 && !Array.isArray(d) && (d as Float64Array).length > 0 && c.children.length === 0 && c.type.kind !== 'Union') {
    const x = d as Float64Array, s = opts[0]!.descending ? -1 : 1;
    return (a, b) => s * cmpTotal(x[a]!, x[b]!);
  }
  return rowComparator(cols.map((values, k) => ({ values, ...opts[k]! })));
}

const edge = (name: string, last: boolean, any: boolean, text: string): AggregateFunction => ({
  name,
  signature: signature(sig.any(1)),
  returnType: ([t]) => t!,
  returnField: ([f]) => f!.withNullable(true).withName(name),
  create: (a) => new Edge(a, last, any || a.ignoreNulls),
  stateTypes: (a) => [a.argTypes[0]!, ...a.orderByTypes, D.Boolean],
  nullTreatment: !any,
  doc: doc('General', text, any ? `${name}(expression)` : `${name}(expression [ORDER BY expression])`),
});
export const firstValue = edge('first_value', false, false, 'Returns the first element in an aggregation group according to the requested ordering. If no ordering is given, returns an arbitrary element from the group.');
export const lastValue = edge('last_value', true, false, 'Returns the last element in an aggregation group according to the requested ordering. If no ordering is given, returns an arbitrary element from the group.');
export const anyValue = edge('any_value', false, true, 'Returns an arbitrary non-null value from a group, or NULL if the group contains only NULL values.');

/** Keep the first non-null value at the minimum or maximum non-null key. */
class ArgExtreme extends Edge {
  constructor(args: AggregateArgs, descending: boolean) {
    super({ ...args, orderBy: [{ descending, nullsFirst: false }, ...args.orderBy], orderByTypes: [args.argTypes[1]!, ...args.orderByTypes], presorted: false }, false, false);
  }
  override update(args: readonly Vector[], groups: Int32Array, numGroups: number, orderBy: readonly Vector[] = []): void {
    this.offer(args[0]!, [args[1]!, ...orderBy], allValid(args), groups, numGroups);
  }
}

function argExtreme(name: string, descending: boolean): AggregateFunction {
  return {
    name, signature: signature(sig.any(2)),
    returnType: ([type]) => type!,
    returnField: ([field]) => field!.withNullable(true).withName(name),
    create: (args) => new ArgExtreme(args, descending),
    stateTypes: (args) => [args.argTypes[0]!, args.argTypes[1]!, ...args.orderByTypes, D.Boolean],
    ignoresDistinct: true,
    doc: doc('General', 'Returns the first value at the ' + (descending ? 'largest' : 'smallest') + ' key, skipping null pairs.', name + '(value, key [ORDER BY expression])'),
  };
}
export const argMin = argExtreme('arg_min', false);
export const argMax = argExtreme('arg_max', true);
