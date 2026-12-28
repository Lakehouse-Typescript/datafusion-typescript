/* Window functions. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, Field, isInteger, isNull } from '../arrow/datatype.ts';
import { Scalar, Vector, concat } from '../arrow/vector.ts';
import { cast } from '../arrow/cast.ts';
import { sig, signature } from './signature.ts';
import type { WindowArgs, WindowEvaluator, WindowFunction, WindowPartition, WindowRows } from './types.ts';
import { execErr, notImpl } from '../util/errors.ts';

/** Makes the `create` of a window function from one that computes complete partitions. */
export const perPartition = (results: (p: WindowPartition, args: WindowArgs) => Vector) => (args: WindowArgs): WindowEvaluator => ({
  evaluate(rows, from, to) {
    const out: Vector[] = [];
    for (let i = from; i < to; i = rows.partEnd[i]!) {
      const start = i, end = rows.partEnd[i]!, relative = (a: Int32Array): Int32Array => a.slice(start, end).map((x) => x - start);
      out.push(results({
        n: end - start, args: rows.args.map((v) => v.slice(start, end - start)), peerStart: relative(rows.peerStart), peerEnd: relative(rows.peerEnd),
        frame: () => ({ start: relative(rows.frameStart), end: relative(rows.frameEnd) }),
      }, args));
    }
    return out.length === 1 ? out[0]! : concat(out, args.returnField.type);
  },
});

type Fill = (rows: WindowRows, from: number, to: number, out: Float64Array) => void;
/** A function of the rows' positions alone. */
const ranking = (name: string, type: typeof D.UInt64 | typeof D.Float64, description: string, fill: Fill): WindowFunction => ({
  name,
  signature: signature(sig.nullary),
  returnField: (_, as) => new Field(as, type, false),
  create: () => ({ evaluate(rows, from, to) { const out = new Float64Array(to - from); fill(rows, from, to, out); return new Vector(type, to - from, out); } }),
  ...(type === D.UInt64 ? { streams: true, lookahead: () => 0 } : {}),
  rises: name !== 'cume_dist',
  usesPeers: name !== 'row_number',
  doc: { section: 'Ranking Functions', description, syntax: `${name}()` },
});

/** A constant argument, or null when it is left out. */
function literal(args: WindowArgs, i: number): Scalar | null {
  if (i >= args.argFields.length) return null;
  const s = args.scalars[i];
  if (!s) throw notImpl(`There is only support Literal types for field at idx: ${i} in Window Function`);
  return s;
}
/** The value of an integer literal, 0 for null. */
function integer(s: Scalar): bigint {
  if (s.isNull) return 0n;
  if (!isInteger(s.type)) throw execErr('Expected an integer value');
  return BigInt((cast(s, D.Int64) as Scalar).value as number | bigint);
}
const clampIndex = (n: bigint): number => Number(n > 4294967296n ? 4294967296n : n < -4294967296n ? -4294967296n : n);

const ntile: WindowFunction = {
  name: 'ntile',
  usesPeers: false,
  signature: signature(sig.uniform(1, D.UInt64, D.UInt32, D.UInt16, D.UInt8, D.Int64, D.Int32, D.Int16, D.Int8)),
  returnField: (_, as) => new Field(as, D.UInt64, false),
  create(args) {
    const s = literal(args, 0);
    if (s?.isNull) throw execErr('NTILE requires a positive integer, but finds NULL');
    const n = s !== null && isInteger(s.type) ? Number(s.value) : 0;
    if (n <= 0) throw execErr('NTILE requires a positive integer');
    return {
      evaluate({ partEnd }, from, to) {
        const out = new Float64Array(to - from);
        for (let start = from; start < to; start = partEnd[start]!) {
          // The first `rem` buckets get one row more than the others.
          const rows = partEnd[start]! - start, size = Math.floor(rows / n), rem = rows % n, large = rem * (size + 1);
          for (let i = 0, o = start - from; i < rows; i++) out[o + i] = i < large ? Math.floor(i / (size + 1)) + 1 : rem + Math.floor((i - large) / size) + 1;
        }
        return new Vector(D.UInt64, to - from, out);
      },
    };
  },
  doc: { section: 'Ranking Functions', description: 'Integer ranging from 1 to the argument value, dividing the partition as equally as possible', syntax: 'ntile(expression)' },
};

/** Positions of the valid rows, and how many come before each row. */
function validRows(v: Vector): { pos: Int32Array; before: Int32Array } {
  const n = v.length, valid = v.validBytes(), pos = new Int32Array(n - v.nullCount), before = new Int32Array(n + 1);
  let k = 0;
  for (let i = 0; i < n; i++) { before[i] = k; if (valid === null || valid[i] === 1) pos[k++] = i; }
  before[n] = k;
  return { pos, before };
}
/** First of the last `k` valid rows between `start` and `end`. */
function lastValid(v: Vector, start: number, end: number, k: number): number {
  const { pos, before } = validRows(v), j = Math.max(before[end]! - k, before[Math.max(start, 0)]!);
  return j < before[end]! ? pos[j]! : end;
}

/** The value `ahead` rows after the current one, or before it if negative. */
function shifted(args: WindowArgs, ahead: number, fallback: Scalar | null): WindowEvaluator {
  const { type } = args.returnField, back = ahead < 0;
  const values = (rows: WindowRows): Vector => { const v = rows.args[0]!; return isNull(v.type) ? Vector.nulls(type, v.length) : v; };
  const counts = (v: Vector): boolean => args.ignoreNulls && v.nullCount > 0;
  return {
    evaluate(rows, from, to) {
      const v = values(rows), { n, partStart, partEnd } = rows, at = new Int32Array(to - from), missing = fallback === null ? -1 : n;
      if (!counts(v)) for (let i = from; i < to; i++) { const j = i + ahead; at[i - from] = j >= partStart[i]! && j < partEnd[i]! ? j : missing; }
      else {
        const { pos, before } = validRows(v);
        for (let i = from; i < to; i++) {
          const j = ahead === 0 ? (before[i + 1]! > before[i]! ? i : -1) : pos[ahead > 0 ? before[i + 1]! + ahead - 1 : before[i]! + ahead] ?? -1;
          at[i - from] = j >= 0 && j >= partStart[i]! && j < partEnd[i]! ? j : missing;
        }
      }
      return fallback === null ? v.take(at, true) : concat([v, fallback.toVector(1)], type).take(at);
    },
    ready(rows) {
      if (ahead <= 0) return rows.n;
      const v = values(rows), after = counts(v) ? validRows(v).pos[v.length - v.nullCount - ahead] ?? 0 : rows.n - ahead;
      return Math.max(rows.closed, after);
    },
    needs(rows, next) {
      if (!back || rows.n === 0) return next;
      const v = values(rows), start = rows.partStart[Math.min(next, rows.n - 1)]!;
      return counts(v) ? lastValid(v, start, next, -ahead) : Math.max(next + ahead, start, 0);
    },
  };
}
const shift = (name: 'lag' | 'lead', where: string): WindowFunction => {
  const f: WindowFunction = {
    name,
    usesPeers: false,
    signature: signature(sig.oneOf(sig.any(1), sig.any(2), sig.any(3)), 'immutable', ['expr', 'offset', 'default']),
    returnField: (a, as) => (isNull(a[0]!.type) ? (a[2] ?? a[0]!) : a[0]!).withNullable(true).withName(as),
    create(args) {
      const given = literal(args, 1), by = given === null ? 1 : clampIndex(integer(given)), other = literal(args, 2);
      return shifted(args, (name === 'lead') === args.reversed ? -by : by, other === null || other.isNull ? null : (cast(other, args.returnField.type) as Scalar));
    },
    streams: true,
    reverse: () => f,
    lookahead([, offset]) {
      if (offset === undefined) return name === 'lead' ? 1 : 0;
      return offset === null || offset.isNull || offset.type.kind !== 'Int64' ? null : Math.max(0, name === 'lead' ? Number(offset.value) : -Number(offset.value));
    },
    nullTreatment: true,
    doc: {
      section: 'Analytical Functions', syntax: `${name}(expression, offset, default)`,
      description: `Returns value evaluated at the row that is offset rows ${where} the current row within the partition; if there is no such row, instead return default (which must be of the same type as value).`,
    },
  };
  return f;
};

/** Row `k` of frames that start with their partition. The row found is remembered, because it may be dropped long before the partition ends. */
function pickFirst(k: number, ignoreNulls: boolean): WindowEvaluator {
  let part = NaN, found = false, at = -1, seen = 0, next = 0, kept: Vector | null = null;
  return {
    evaluate({ args, n, partStart, frameEnd }, from, to) {
      const v = args[0]!, valid = ignoreNulls ? v.validBytes() : null, idx = new Int32Array(to - from);
      const pool = kept === null ? v : concat([v, kept], v.type);
      if (kept !== null) at = n;
      for (let i = from; i < to; i++) {
        if (partStart[i] !== part) { part = partStart[i]!; found = false; at = -1; seen = 0; next = Math.max(part, 0); }
        for (const end = frameEnd[i]!; !found && next < end; next++) if ((valid === null || valid[next] === 1) && ++seen === k) { found = true; at = next; }
        idx[i - from] = at;
      }
      const out = pool.take(idx, true);
      kept = found ? pool.slice(at, 1) : null;
      return out;
    },
    shift(count) { part -= count; next -= count; },
  };
}
/** Row `k` of each frame, counting from 1, or from the end when negative. */
function pick(k: number, ignoreNulls: boolean): WindowEvaluator {
  let lastEnd = 0;
  return {
    evaluate({ args, frameStart: start, frameEnd: end }, from, to) {
      const v = args[0]!, at = new Int32Array(to - from).fill(-1), rows = ignoreNulls && v.nullCount > 0 ? validRows(v) : null;
      if (k !== 0) for (let i = from; i < to; i++) {
        if (start[i]! >= end[i]!) continue;
        const first = Math.max(start[i]!, 0), a = rows === null ? start[i]! : rows.before[first]!, b = rows === null ? end[i]! : rows.before[end[i]!]!, j = k > 0 ? a + k - 1 : b + k;
        if (j >= a && j < b) at[i - from] = rows === null ? j : rows.pos[j]!;
      }
      lastEnd = to > from ? end[to - 1]! : lastEnd;
      return v.take(at, true);
    },
    needs({ args, n, partStart, anchored }, next) {
      if (!anchored || n === 0 || k === 0) return next;
      const v = args[0]!, start = partStart[Math.min(next, n - 1)]!, end = Math.max(lastEnd, start, 0);
      return Math.min(next, ignoreNulls && v.nullCount > 0 ? lastValid(v, start, end, -k) : Math.max(end + k, start, 0));
    },
    shift(count) { lastEnd -= count; },
  };
}
/** Picks between the two once the frames are known. */
function picker(k: number, ignoreNulls: boolean): WindowEvaluator {
  const first = pickFirst(k, ignoreNulls), any = pick(k, ignoreNulls), of = (rows: WindowRows): WindowEvaluator => (rows.anchored && k > 0 ? first : any);
  return {
    evaluate: (rows, from, to) => of(rows).evaluate(rows, from, to),
    needs: (rows, next) => of(rows).needs?.(rows, next) ?? next,
    shift(count) { first.shift!(count); any.shift!(count); },
  };
}
const nth = (name: string, position: (args: WindowArgs) => number, opposite: () => WindowFunction, description: string, syntax: string): WindowFunction => ({
  name,
  signature: signature(sig.oneOf(sig.any(1), sig.any(2))),
  returnField: (f, as) => (f[0] ?? new Field(as, D.Null, true)).withNullable(true).withName(as),
  create(args) {
    if (args.argFields.length === 0) throw execErr(`${name} requires at least one argument`);
    return picker(position(args), args.ignoreNulls);
  },
  streams: true,
  usesFrame: true,
  reverse: opposite,
  lookahead: () => 0,
  nullTreatment: true,
  doc: { section: 'Analytical Functions', description, syntax },
});
function nthPosition(args: WindowArgs): number {
  const s = args.scalars[1];
  if (!s || (!s.isNull && !isInteger(s.type))) throw execErr('Expected a signed integer literal for the second argument of nth_value');
  const n = integer(s);
  if (n === -(2n ** 63n)) throw execErr('The second argument of nth_value must not be i64::MIN');
  return args.reversed ? -clampIndex(n) : clampIndex(n);
}
const firstValue = nth('first_value', () => 1, () => lastValue, 'Returns value evaluated at the row that is the first row of the window frame.', 'first_value(expression)');
const lastValue = nth('last_value', () => -1, () => firstValue, 'Returns value evaluated at the row that is the last row of the window frame.', 'last_value(expression)');
const nthValue: WindowFunction = nth('nth_value', nthPosition, () => nthValue, 'Returns the value evaluated at the nth row of the window frame (counting from 1). Returns NULL if no such row exists.', 'nth_value(expression, n)');

export const rowNumber = ranking('row_number', D.UInt64, 'Number of the current row within its partition, counting from 1.',
  ({ partStart }, from, to, out) => { for (let i = from; i < to; i++) out[i - from] = i - partStart[i]! + 1; });

export const windowFunctions: readonly WindowFunction[] = [
  rowNumber,
  ranking('rank', D.UInt64, 'Returns the rank of the current row within its partition, allowing gaps between ranks. This function provides a ranking similar to `row_number`, but skips ranks for identical values.',
    ({ partStart, peerStart }, from, to, out) => { for (let i = from; i < to; i++) out[i - from] = peerStart[i]! - partStart[i]! + 1; }),
  ranking('dense_rank', D.UInt64, 'Returns the rank of the current row without gaps. This function ranks rows in a dense manner, meaning consecutive ranks are assigned even for identical values.',
    ({ peerIndex }, from, to, out) => { for (let i = from; i < to; i++) out[i - from] = peerIndex[i]! + 1; }),
  ranking('percent_rank', D.Float64, 'Returns the percentage rank of the current row within its partition. The value ranges from 0 to 1 and is computed as `(rank - 1) / (total_rows - 1)`.',
    ({ partStart, partEnd, peerStart }, from, to, out) => { for (let i = from; i < to; i++) { const s = partStart[i]!; out[i - from] = (peerStart[i]! - s) / Math.max(partEnd[i]! - s - 1, 1); } }),
  ranking('cume_dist', D.Float64, 'Relative rank of the current row: (number of rows preceding or peer with the current row) / (total rows).',
    ({ partStart, partEnd, peerEnd }, from, to, out) => { for (let i = from; i < to; i++) { const s = partStart[i]!; out[i - from] = (peerEnd[i]! - s) / (partEnd[i]! - s); } }),
  ntile, shift('lag', 'before'), shift('lead', 'after'), firstValue, lastValue, nthValue,
];
