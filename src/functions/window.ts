/* Window functions. Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, Field, isInteger, isNull } from '../arrow/datatype.ts';
import { Scalar, Vector, concat } from '../arrow/vector.ts';
import { cast } from '../arrow/cast.ts';
import { sig, signature } from './signature.ts';
import type { WindowArgs, WindowFunction, WindowPartition } from './types.ts';
import { execErr, notImpl } from '../util/errors.ts';

type Fill = (p: WindowPartition, out: Float64Array) => void;
/** A function of the rows' positions alone. */
const ranking = (name: string, type: typeof D.UInt64 | typeof D.Float64, description: string, fill: Fill): WindowFunction => ({
  name,
  signature: signature(sig.nullary),
  returnField: (_, as) => new Field(as, type, false),
  evaluate(p) { const out = new Float64Array(p.n); fill(p, out); return new Vector(type, p.n, out); },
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
  signature: signature(sig.uniform(1, D.UInt64, D.UInt32, D.UInt16, D.UInt8, D.Int64, D.Int32, D.Int16, D.Int8)),
  returnField: (_, as) => new Field(as, D.UInt64, false),
  evaluate(p, args) {
    const s = literal(args, 0);
    if (s?.isNull) throw execErr('NTILE requires a positive integer, but finds NULL');
    const n = s !== null && isInteger(s.type) ? Number(s.value) : 0;
    if (n <= 0) throw execErr('NTILE requires a positive integer');
    // The first `rem` buckets get one row more than the others.
    const out = new Float64Array(p.n), size = Math.floor(p.n / n), rem = p.n % n, large = rem * (size + 1);
    for (let i = 0; i < p.n; i++) out[i] = i < large ? Math.floor(i / (size + 1)) + 1 : rem + Math.floor((i - large) / size) + 1;
    return new Vector(D.UInt64, p.n, out);
  },
  doc: { section: 'Ranking Functions', description: 'Integer ranging from 1 to the argument value, dividing the partition as equally as possible.', syntax: 'ntile(expression)' },
};

/** Positions of the valid rows, and how many come before each row. */
function validRows(v: Vector): { pos: Int32Array; before: Int32Array } {
  const n = v.length, valid = v.validBytes(), pos = new Int32Array(n - v.nullCount), before = new Int32Array(n + 1);
  let k = 0;
  for (let i = 0; i < n; i++) { before[i] = k; if (valid === null || valid[i] === 1) pos[k++] = i; }
  before[n] = k;
  return { pos, before };
}

const shift = (name: 'lag' | 'lead', where: string): WindowFunction => ({
  name,
  signature: signature(sig.oneOf(sig.any(1), sig.any(2), sig.any(3)), 'immutable', ['expr', 'offset', 'default']),
  returnField: (f, as) => (isNull(f[0]!.type) ? (f[2] ?? f[0]!) : f[0]!).withNullable(true).withName(as),
  evaluate(p, args) {
    const { n } = p, type = args.returnField.type, given = literal(args, 1), by = given === null ? 1 : clampIndex(integer(given)), ahead = name === 'lead' ? by : -by;
    const other = literal(args, 2), fallback = other === null || other.isNull ? null : (cast(other, type) as Scalar);
    const v = isNull(p.args[0]!.type) ? Vector.nulls(type, n) : p.args[0]!, at = new Int32Array(n), missing = fallback === null ? -1 : n;
    if (!args.ignoreNulls || v.nullCount === 0) for (let i = 0; i < n; i++) at[i] = i + ahead >= 0 && i + ahead < n ? i + ahead : missing;
    else {
      const { pos, before } = validRows(v);
      for (let i = 0; i < n; i++) at[i] = ahead === 0 ? (before[i + 1]! > before[i]! ? i : missing) : pos[ahead > 0 ? before[i + 1]! + ahead - 1 : before[i]! + ahead] ?? missing;
    }
    if (fallback === null) return v.take(at, true);
    return concat([v, fallback.toVector(1)], type).take(at);
  },
  nullTreatment: true,
  doc: {
    section: 'Analytical Functions', syntax: `${name}(expression, offset, default)`,
    description: `Returns value evaluated at the row that is offset rows ${where} the current row within the partition; if there is no such row, instead return default (which must be of the same type as value).`,
  },
});

/** Picks row `n` of each frame, counting from 1, or from the end when negative. */
const nth = (name: string, position: (args: WindowArgs) => number, description: string, syntax: string): WindowFunction => ({
  name,
  signature: signature(sig.oneOf(sig.any(1), sig.any(2))),
  returnField: (f, as) => (f[0] ?? new Field(as, D.Null, true)).withNullable(true).withName(as),
  evaluate(p, args) {
    const v = p.args[0];
    if (v === undefined) throw execErr(`${name} requires at least one argument`);
    const k = position(args), { start, end } = p.frame(), at = new Int32Array(p.n).fill(-1);
    const rows = args.ignoreNulls && v.nullCount > 0 ? validRows(v) : null;
    if (k !== 0) for (let i = 0; i < p.n; i++) {
      if (start[i]! >= end[i]!) continue;
      const from = rows === null ? start[i]! : rows.before[start[i]!]!, to = rows === null ? end[i]! : rows.before[end[i]!]!, j = k > 0 ? from + k - 1 : to + k;
      if (j >= from && j < to) at[i] = rows === null ? j : rows.pos[j]!;
    }
    return v.take(at, true);
  },
  nullTreatment: true,
  doc: { section: 'Analytical Functions', description, syntax },
});
function nthPosition(args: WindowArgs): number {
  const s = args.scalars[1];
  if (!s || (!s.isNull && !isInteger(s.type))) throw execErr('Expected a signed integer literal for the second argument of nth_value');
  const n = integer(s);
  if (n === -(2n ** 63n)) throw execErr('The second argument of nth_value must not be i64::MIN');
  return clampIndex(n);
}

export const windowFunctions: readonly WindowFunction[] = [
  ranking('row_number', D.UInt64, 'Number of the current row within its partition, counting from 1.', (p, out) => { for (let i = 0; i < p.n; i++) out[i] = i + 1; }),
  ranking('rank', D.UInt64, 'Returns the rank of the current row within its partition, allowing gaps between ranks. It skips ranks for identical values.',
    (p, out) => { for (let i = 0; i < p.n; i++) out[i] = p.peerStart[i]! + 1; }),
  ranking('dense_rank', D.UInt64, 'Returns the rank of the current row without gaps: consecutive ranks are assigned even for identical values.',
    (p, out) => { let r = 0; for (let i = 0; i < p.n; i++) out[i] = p.peerStart[i] === i ? ++r : r; }),
  ranking('percent_rank', D.Float64, 'Returns the percentage rank of the current row within its partition: a value from 0 to 1 computed as `(rank - 1) / (total_rows - 1)`.',
    (p, out) => { const d = Math.max(p.n - 1, 1); for (let i = 0; i < p.n; i++) out[i] = p.peerStart[i]! / d; }),
  ranking('cume_dist', D.Float64, 'Relative rank of the current row: (number of rows preceding or peer with the current row) / (total rows).',
    (p, out) => { for (let i = 0; i < p.n; i++) out[i] = p.peerEnd[i]! / p.n; }),
  ntile, shift('lag', 'before'), shift('lead', 'after'),
  nth('first_value', () => 1, 'Returns value evaluated at the row that is the first row of the window frame.', 'first_value(expression)'),
  nth('last_value', () => -1, 'Returns value evaluated at the row that is the last row of the window frame.', 'last_value(expression)'),
  nth('nth_value', nthPosition, 'Returns the value evaluated at the nth row of the window frame (counting from 1). Returns NULL if no such row exists.', 'nth_value(expression, n)'),
];
