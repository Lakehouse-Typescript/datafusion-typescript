import type { DataType } from '../arrow/datatype.ts';
import { Scalar, Vector, allocNum, storageOf, type Datum, type NumData, type Raw } from '../arrow/vector.ts';
import type { CallContext } from './types.ts';

type Get = (i: number) => Raw;
/** Reads a column or a repeated scalar row by row. Null for null. */
export function reader(d: Datum): Get {
  if (d instanceof Scalar) { const v = d.value; return () => v; }
  const v = d;
  if (v.codes === null && v.validity === null) {
    const s = storageOf(v.type);
    if (s === 'str' || s === 'i32' || s === 'f64') { const x = v.data as string[]; return (i) => x[i]!; }
  }
  return (i) => v.get(i);
}
export const allScalar = (args: readonly Datum[]): args is readonly Scalar[] => args.every((a) => a instanceof Scalar);

/** Applies `f` to each row's values, nulls included. The result has type `t`. */
export function mapRows(args: readonly Datum[], ctx: CallContext, f: (...v: Raw[]) => Raw, t: DataType = ctx.returnType): Datum {
  if (allScalar(args)) return new Scalar(t, f(...args.map((a) => a.value)));
  // One dictionary-encoded column with constants beside it needs work only once per distinct value.
  const cols = args.filter((a): a is Vector => a instanceof Vector);
  if (cols.length === 1 && cols[0]!.codes !== null && cols[0]!.dict!.length < ctx.n && cols[0]!.dict!.nullCount === 0 && cols[0]!.validity === null) {
    const c = cols[0]!, d = c.dict!;
    return Vector.encoded(t, c.codes!, plainMap(args.map((a) => (a === c ? d : a)), d.length, f, t));
  }
  return plainMap(args, ctx.n, f, t);
}
function plainMap(args: readonly Datum[], n: number, f: (...v: Raw[]) => Raw, t: DataType): Vector {
  const out = new Array<Raw>(n), g = args.map(reader);
  if (g.length === 1) { const a = g[0]!; for (let i = 0; i < n; i++) out[i] = f(a(i)); }
  else if (g.length === 2) { const a = g[0]!, b = g[1]!; for (let i = 0; i < n; i++) out[i] = f(a(i), b(i)); }
  else if (g.length === 3) { const a = g[0]!, b = g[1]!, c = g[2]!; for (let i = 0; i < n; i++) out[i] = f(a(i), b(i), c(i)); }
  else for (let i = 0; i < n; i++) out[i] = f(...g.map((x) => x(i)));
  return Vector.from(t, out);
}
/** Like `mapRows`, but any null argument gives null without calling `f`. */
export function mapStrict(args: readonly Datum[], ctx: CallContext, f: (...v: never[]) => Raw, t: DataType = ctx.returnType): Datum {
  const g = f as unknown as (...v: Raw[]) => Raw;
  if (args.some((a) => a instanceof Scalar && a.value === null)) return allScalar(args) ? Scalar.null(t) : Vector.nulls(t, ctx.n);
  switch (args.length) {
    case 1: return mapRows(args, ctx, (a) => (a === null ? null : g(a)), t);
    case 2: return mapRows(args, ctx, (a, b) => (a === null || b === null ? null : g(a!, b!)), t);
    case 3: return mapRows(args, ctx, (a, b, c) => (a === null || b === null || c === null ? null : g(a!, b!, c!)), t);
    default: return mapRows(args, ctx, (...v) => (v.some((x) => x === null) ? null : g(...v)), t);
  }
}
/** Maps a numeric column stored in typed arrays (not 64-bit integers or decimals) to another, keeping nulls. */
export function mapNumbers(d: Datum, t: DataType, f: (x: number) => number): Datum {
  if (d instanceof Scalar) return new Scalar(t, d.value === null ? null : f(d.value as number));
  const v = d.plain(), n = v.length, src = v.data as NumData, out = allocNum(storageOf(t), n), valid = v.validity;
  if (valid === null) for (let i = 0; i < n; i++) out[i] = f(src[i]!);
  else for (let i = 0; i < n; i++) if (valid[i] === 1) out[i] = f(src[i]!);
  return new Vector(t, n, out, valid);
}
