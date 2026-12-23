/* approx_percentile_cont, approx_percentile_cont_with_weight and approx_median: t-digest sketches. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, isNull, isNumeric, isInteger, typeToString } from '../../arrow/datatype.ts';
import { Vector } from '../../arrow/vector.ts';
import { implicitly, native, sig, signature } from '../signature.ts';
import type { Accumulator, AggregateArgs, AggregateFunction } from '../types.ts';
import { notImpl, planErr } from '../../util/errors.ts';
import { Fraction } from './collect.ts';
import { NullResult } from './minmax.ts';
import { ObjectBytes, allValid, doc, fit, fromDoubles, noDistinct } from './state.ts';

/** Total order: -0.0 before 0.0, NaN last. */
const total = (x: number, y: number): number => (x < y ? -1 : x > y ? 1 : x !== y ? (x === x ? -1 : y === y ? 1 : 0) : x !== 0 ? 0 : (Object.is(x, -0) ? 0 : 1) - (Object.is(y, -0) ? 0 : 1));

/** Centroids waiting to be compressed, in order of their mean, and the compressed ones. Shared, as this runs for every group of every batch. */
let IM = new Float64Array(1024), IW = new Float64Array(1024), OM = new Float64Array(1024), OW = new Float64Array(1024);
function reserve(n: number): void {
  if (n <= IM.length) return;
  IM = fit(IM, n); IW = fit(IW, n); OM = fit(OM, n); OW = fit(OW, n);
}
/** The smaller number, preferring any number to NaN. */
const smaller = (a: number, b: number): number => (a !== a || b < a ? b : a);
/** Sorts the first `n` pairs of `mean` and `weight` by mean, keeping equal ones in place. */
function sortPairs(mean: Float64Array, weight: Float64Array, n: number): void {
  let i = 1;
  while (i < n && total(mean[i - 1]!, mean[i]!) <= 0) i++;
  if (i >= n) return;
  const m = mean.slice(0, n), w = weight.slice(0, n), order = Array.from(m, (_, k) => k).sort((a, b) => total(m[a]!, m[b]!));
  for (i = 0; i < n; i++) { mean[i] = m[order[i]!]!; weight[i] = w[order[i]!]!; }
}
/** Sorts a[from..to) in total order. */
function sortRange(a: Float64Array, from: number, to: number): void {
  if (to - from > 24) { a.subarray(from, to).sort(); return; }
  for (let i = from + 1; i < to; i++) {
    const x = a[i]!;
    let j = i;
    for (; j > from && total(a[j - 1]!, x) > 0; j--) a[j] = a[j - 1]!;
    a[j] = x;
  }
}

class Digest {
  readonly size: number;
  mean: number[] = [];
  weight: number[] = [];
  sum = 0;
  count = 0;
  max = NaN;
  min = NaN;
  constructor(size: number) { this.size = size; }

  private limit(k: number): number {
    const x = k / this.size, base = 1 - x;
    return x >= 0.5 ? 1 - 2 * base * base : 2 * x * x;
  }
  /** Joins neighbours among the `n` waiting centroids as far as the size limit wants. `k` is the step after the first limit. */
  compress(n: number, k: number): this {
    const { count } = this;
    let limit = this.limit(1) * count, size = 0, sum = 0, cm = IM[0]!, cw = IW[0]!, soFar = cw, ds = 0, dw = 0;
    for (let i = 1; i <= n; i++) {
      if (i < n) {
        const w = IW[i]!;
        soFar += w;
        if (soFar <= limit) { ds += IM[i]! * w; dw += w; continue; }
      }
      const s = ds + cw * cm, w = cw + dw;
      OW[size] = w; OM[size++] = s / w;
      sum += s;
      ds = dw = 0;
      limit = this.limit(k++) * count;
      cm = IM[i]!; cw = IW[i]!;
    }
    this.sum = sum;
    sortPairs(OM, OW, size);
    for (let i = 0; i < size; i++) { this.mean.push(OM[i]!); this.weight.push(OW[i]!); }
    return this;
  }
  /** Adds values[from..to), which are in ascending order. */
  with(values: Float64Array, from: number, to: number): Digest {
    const out = new Digest(this.size), { mean, weight } = this, c = mean.length, n = c + to - from, first = values[from]!, last = values[to - 1]!;
    reserve(n + 1);
    out.count = this.count + to - from;
    out.min = this.count > 0 ? smaller(this.min, first) : first;
    out.max = this.count > 0 ? -smaller(-this.max, -last) : last;
    for (let i = from, j = 0, k = 0; k < n; k++) {
      if (j < c && (i === to || mean[j]! < values[i]!)) { IM[k] = mean[j]!; IW[k] = weight[j++]!; } else { IM[k] = values[i++]!; IW[k] = 1; }
    }
    return out.compress(n, 2);
  }
  quantile(q: number): number {
    const { mean, weight, count } = this, n = mean.length, rank = q * count;
    if (n === 0) return 0;
    if (q >= 1) return this.max;
    if (q <= 0) return this.min;
    let pos: number, t: number;
    if (q > 0.5) {
      pos = 0; t = count;
      for (let k = n - 1; k >= 0; k--) { t -= weight[k]!; if (rank >= t) { pos = k; break; } }
    } else {
      pos = n - 1; t = 0;
      for (let k = 0; k < n; k++) { if (rank < t + weight[k]!) { pos = k; break; } t += weight[k]!; }
    }
    let { min, max } = this, delta = 0;
    if (n > 1) {
      if (pos > 0) min = mean[pos - 1]!;
      if (pos < n - 1) max = mean[pos + 1]!;
      delta = pos === 0 ? max - mean[0]! : pos === n - 1 ? mean[pos]! - min : (max - min) / 2;
    }
    const value = mean[pos]! + ((rank - t) / weight[pos]! - 0.5) * delta;
    if (min === Infinity || min !== min) min = -Infinity;
    if (max === -Infinity) max = Infinity;
    if (max !== max) return value;
    if (min > max) [min, max] = [max, min];
    return value < min ? min : value > max ? max : value;
  }
}
/** Joins digests and single weighted values into one digest. */
class Merger {
  private n = 0;
  private count = 0;
  private min = Infinity;
  private max = -Infinity;
  add(mean: number, weight: number): void {
    if (!(weight > 0)) return;
    this.bounds(weight, mean, mean);
    reserve(this.n + 2);
    IM[this.n] = mean; IW[this.n++] = weight;
  }
  addAll(d: { count: number; min: number; max: number; mean: ArrayLike<number>; weight: ArrayLike<number> }): void {
    if (!(d.count > 0)) return;
    this.bounds(d.count, d.min, d.max);
    reserve(this.n + d.mean.length + 1);
    for (let i = 0; i < d.mean.length; i++) { IM[this.n] = d.mean[i]!; IW[this.n++] = d.weight[i]!; }
  }
  private bounds(count: number, min: number, max: number): void { this.count += count; this.min = smaller(this.min, min); this.max = -smaller(-this.max, -max); }
  finish(size: number): Digest {
    // DataFusion forgets the size when there is nothing to merge.
    if (this.n === 0) return new Digest(100);
    const out = new Digest(size);
    out.count = this.count; out.min = this.min; out.max = this.max;
    sortPairs(IM, IW, this.n);
    return out.compress(this.n, 1);
  }
}

/** Digests depend on how rows are split into batches; this is DataFusion's batch size. */
const BATCH = 8192;

class Digests implements Accumulator {
  private readonly args: AggregateArgs;
  private readonly size: number;
  private readonly weighted: boolean;
  private readonly fraction: Fraction | null;
  private readonly digests: Digest[] = [];
  /** Groups with rows in the current batch, where their rows start in `rows`, and per group its place among them plus one. */
  private readonly touched: number[] = [];
  private readonly starts: number[] = [];
  private readonly bytes = new ObjectBytes();
  private place = new Int32Array(0);
  private rows = new Int32Array(0);
  private values = new Float64Array(0);
  constructor(args: AggregateArgs, size: number, fraction: Fraction | null, weighted = false) { this.args = args; this.size = size; this.fraction = fraction; this.weighted = weighted; }
  private resize(n: number, rows = 0): void { if (rows > 0) this.bytes.note(rows, n); while (this.digests.length < n) this.digests.push(new Digest(this.size)); this.place = fit(this.place, n); }
  /** Lays out the rows of a batch group by group, leaving out rows where `valid` is 0. */
  private split(groups: Int32Array, from: number, to: number, valid: Uint8Array | null): void {
    const { place, touched, starts } = this, rows = (this.rows = fit(this.rows, to - from));
    touched.length = starts.length = 0;
    for (let i = from; i < to; i++) {
      if (valid !== null && valid[i] === 0) continue;
      const g = groups[i]!;
      if (place[g] === 0) { touched.push(g); starts.push(0); place[g] = touched.length; }
      starts[place[g]! - 1]!++;
    }
    let at = 0;
    for (let k = 0; k < starts.length; k++) { const n = starts[k]!; starts[k] = at; at += n; }
    for (let i = from; i < to; i++) if (valid === null || valid[i] === 1) rows[starts[place[groups[i]!]! - 1]!++] = i;
    for (let k = starts.length - 1; k > 0; k--) starts[k] = starts[k - 1]!;
    if (starts.length > 0) starts[0] = 0;
    starts.push(at);
    for (const g of touched) place[g] = 0;
  }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups, groups.length);
    this.fraction?.read(args[this.weighted ? 2 : 1], groups, numGroups);
    const n = args[0]!.length, valid = allValid(args.slice(0, this.weighted ? 2 : 1)), { touched, starts, digests } = this;
    const x = args[0]!.plain().data as Float64Array, w = this.weighted ? (args[1]!.plain().data as Float64Array) : null;
    for (let from = 0; from < n; from += BATCH) {
      this.split(groups, from, Math.min(from + BATCH, n), valid);
      const { rows } = this, values = (this.values = fit(this.values, starts[touched.length]!));
      if (w === null) for (let i = 0; i < starts[touched.length]!; i++) values[i] = x[rows[i]!]!;
      for (let k = 0; k < touched.length; k++) {
        const g = touched[k]!, d = digests[g]!, a = starts[k]!, b = starts[k + 1]!;
        if (w === null) { sortRange(values, a, b); digests[g] = d.with(values, a, b); continue; }
        const m = new Merger();
        for (let i = a; i < b; i++) m.add(x[rows[i]!]!, w[rows[i]!]!);
        m.addAll(d);
        digests[g] = m.finish(d.size);
      }
    }
  }
  evaluate(numGroups: number): Vector {
    this.resize(numGroups);
    const out = new Float64Array(numGroups);
    let valid: Uint8Array | null = null;
    for (let g = 0; g < numGroups; g++) {
      const d = this.digests[g]!;
      if (d.count === 0) { valid ??= new Uint8Array(numGroups).fill(1); valid[g] = 0; } else out[g] = d.quantile(this.fraction?.get(g) ?? 0.5);
    }
    return fromDoubles(this.args.returnField.type, out, numGroups, valid);
  }
  state(numGroups: number): Vector[] {
    this.resize(numGroups);
    const ds = this.digests.slice(0, numGroups), offsets = new Int32Array(numGroups + 1);
    ds.forEach((d, g) => { offsets[g + 1] = offsets[g]! + d.mean.length * 2; });
    const cs = new Float64Array(offsets[numGroups]!);
    ds.forEach((d, g) => d.mean.forEach((m, k) => { cs[offsets[g]! + 2 * k] = m; cs[offsets[g]! + 2 * k + 1] = d.weight[k]!; }));
    const num = (f: (d: Digest) => number): Vector => new Vector(D.Float64, numGroups, Float64Array.from(ds, f));
    return [new Vector(D.UInt64, numGroups, Float64Array.from(ds, (d) => d.size)), num((d) => d.sum), num((d) => d.count), num((d) => d.max), num((d) => d.min),
      Vector.list(D.List(D.Float64), offsets, new Vector(D.Float64, cs.length, cs)), this.fraction?.column(numGroups) ?? Vector.constant(D.Float64, 0.5, numGroups)];
  }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups, groups.length);
    this.fraction?.read(state[6], groups, numGroups);
    const [size, , count, max, min] = state.map((v) => v.plain().data as Float64Array), cs = state[5]!.plain(), c = cs.children[0]!.plain().data as Float64Array, o = cs.offsets!;
    this.split(groups, 0, cs.length, null);
    this.touched.forEach((g, k) => {
      const m = new Merger(), from = this.starts[k]!;
      for (let j = from; j < this.starts[k + 1]!; j++) {
        const i = this.rows[j]!, own = c.subarray(o[i]!, o[i + 1]!);
        m.addAll({ count: count![i]!, min: min![i]!, max: max![i]!, mean: own.filter((_, q) => q % 2 === 0), weight: own.filter((_, q) => q % 2 === 1) });
      }
      m.addAll(this.digests[g]!);
      this.digests[g] = m.finish(size![this.rows[from]!]!);
    });
  }
  byteSize(): number { return this.digests.reduce((s, d) => s + d.mean.length * 16, this.bytes.of(140)); }
}

const NAME = 'APPROX_PERCENTILE_CONT';
function create(a: AggregateArgs, weighted: boolean): Accumulator {
  const at = weighted ? 2 : 1, fraction = new Fraction(a, at, NAME), size = a.scalars[at + 1];
  if (a.argTypes.length > at + 1) {
    if (!size) throw planErr(`Tdigest max_size value for '${NAME}' must be a literal`);
    if (size.isNull || (Number(size.value) <= 0 && !size.type.kind.startsWith('U'))) throw planErr(`Tdigest max_size value for '${NAME}' must be UInt > 0 literal (got data type ${typeToString(size.type)}).`);
  }
  const t = a.argTypes[0]!;
  if (!t.kind.startsWith('Float')) throw notImpl(`Support for '${NAME}' for data type ${typeToString(t)} is not implemented`);
  return new Digests(a, size ? Number(size.value) : 100, fraction, weighted);
}
const stateTypes = (): D[] => [D.UInt64, D.Float64, D.Float64, D.Float64, D.Float64, D.List(D.Float64), D.Float64];
const float = implicitly('Float', ['Numeric'], native.Float64), fraction = implicitly(native.Float64, ['Numeric'], native.Float64), size = implicitly('Integer', ['Numeric'], native.Int64);

export const approxPercentileCont: AggregateFunction = {
  name: 'approx_percentile_cont',
  signature: signature(sig.oneOf(sig.coercible(float, fraction), sig.coercible(float, fraction, size))),
  returnType(t) {
    if (t.length > 3) throw planErr('approx_percentile_cont requires at most 3 arguments');
    if (!isNumeric(t[0]!)) throw planErr('approx_percentile_cont requires numeric input types');
    if (t.length === 3 && !isInteger(t[2]!)) throw planErr('approx_percentile_cont requires integer centroids input types');
    return t[0]!;
  },
  create: (a) => create(a, false),
  stateTypes,
  withinGroup: true,
  rejectsDistinct: true,
  doc: doc('Approximate', 'Returns the approximate percentile of input values using the t-digest algorithm.', 'approx_percentile_cont(percentile [, centroids]) WITHIN GROUP (ORDER BY expression)', ['expression', 'percentile', 'centroids']),
};
export const approxPercentileContWithWeight: AggregateFunction = {
  name: 'approx_percentile_cont_with_weight',
  signature: signature(sig.oneOf(sig.coercible(float, float, fraction), sig.coercible(float, float, fraction, size))),
  returnType(t) {
    const fail = (what: string) => planErr(`approx_percentile_cont_with_weight requires ${what} input types`);
    if (!isNumeric(t[0]!)) throw fail('numeric');
    if (!isNumeric(t[1]!)) throw fail('numeric weight');
    if (t[2]!.kind !== 'Float64') throw fail('float64 percentile');
    if (t.length === 4 && !isInteger(t[3]!)) throw fail('integer centroids');
    return t[0]!;
  },
  create(a) {
    if (a.distinct) throw notImpl('approx_percentile_cont_with_weight(DISTINCT) aggregations are not available');
    return create(a, true);
  },
  stateTypes,
  withinGroup: true,
  rejectsDistinct: true,
  doc: doc('Approximate', 'Returns the weighted approximate percentile of input values using the t-digest algorithm.',
    'approx_percentile_cont_with_weight(weight, percentile [, centroids]) WITHIN GROUP (ORDER BY expression)', ['expression', 'weight', 'percentile', 'centroids']),
};
export const approxMedian: AggregateFunction = {
  name: 'approx_median',
  signature: signature(sig.oneOf(sig.coercible(float))),
  returnType: ([t]) => t!,
  create(a) {
    noDistinct(a, 'approx_median');
    return isNull(a.argTypes[0]!) ? new NullResult(a.argTypes[0]!) : new Digests(a, 100, null);
  },
  stateTypes: (a) => (isNull(a.argTypes[0]!) ? [D.Null] : stateTypes()),
  rejectsDistinct: true,
  doc: doc('Approximate', 'Returns the approximate median (50th percentile) of input values. It is an alias of `approx_percentile_cont(0.5) WITHIN GROUP (ORDER BY x)`.', 'approx_median(expression)'),
};
