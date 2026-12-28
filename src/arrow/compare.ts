import { DataType as D, type DataType, isFloat, typeToString, type UnionType } from './datatype.ts';
import { Vector, Scalar, type Datum, type Raw, UnionValue, andValidity, storageOf, type WideData, type NumData } from './vector.ts';
import { compile, cls } from '../util/specialize.ts';
import { IntervalValue } from '../util/time.ts';
import { notImpl } from '../util/errors.ts';
import { cmpNaN } from '../util/num.ts';

const HIGH = /[\ud800-\uffff]/;
/** A comparison of two values. The result is null if one of them is. */
export type CmpOp = '=' | '!=' | '<' | '<=' | '>' | '>=';

/** Orders strings by code point (UTF-8 byte order), which differs from JavaScript's `<` only around surrogates. */
export function cmpStr(a: string, b: string): number {
  if (a === b) return 0;
  if (!HIGH.test(a) || !HIGH.test(b)) return a < b ? -1 : 1;
  return cmpStrUnits(a, b);
}
/** Compare from the first differing UTF-16 unit, with surrogates after the BMP. */
export function cmpStrUnits(a: string, b: string): number {
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    const x = a.charCodeAt(i), y = b.charCodeAt(i);
    if (x === y) continue;
    if (x >= 0xd800 && y >= 0xd800 && (x <= 0xdfff) !== (y <= 0xdfff)) return x <= 0xdfff ? 1 : -1;
    return x < y ? -1 : 1;
  }
  return a.length === b.length ? 0 : a.length < b.length ? -1 : 1;
}
export function cmpBytes(a: Uint8Array, b: Uint8Array): number {
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) if (a[i] !== b[i]) return a[i]! < b[i]! ? -1 : 1;
  return a.length - b.length;
}
/** Like `cmpNum`, with -0.0 below 0.0, which is how sorting sees floats. */
export function cmpTotal(a: number, b: number): number { return a === b && a === 0 ? (Object.is(a, b) ? 0 : Object.is(a, -0) ? -1 : 1) : cmpNum(a, b); }
export function cmpNum(a: number, b: number): number { return a < b ? -1 : a > b ? 1 : a === b ? 0 : cmpNaN(a, b); }
/** Arrow compares intervals field by field: months, then days, then nanoseconds. */
export function cmpInterval(a: IntervalValue, b: IntervalValue): number { return a.months - b.months || a.days - b.days || (a.nanos < b.nanos ? -1 : a.nanos > b.nanos ? 1 : 0); }

/** Total order over two non-null values of one type. `nulls` says where nulls inside nested values go: 1 is last, as in sorting, and -1 first, as for the operators. */
export function cmpRaw(t: DataType, a: Raw, b: Raw, nulls: 1 | -1 = 1, total = false): number {
  if (a === null || b === null) return a === b ? 0 : a === null ? nulls : -nulls;
  if (typeof a === 'string') return cmpStr(a, b as string);
  if (typeof a === 'number' && typeof b === 'number') return total ? cmpTotal(a, b) : cmpNum(a, b);
  if (typeof a === 'bigint' || typeof b === 'bigint' || typeof a === 'boolean') return (a as bigint) < (b as bigint) ? -1 : (a as bigint) > (b as bigint) ? 1 : 0;
  if (a instanceof Uint8Array) return cmpBytes(a, b as Uint8Array);
  if (a instanceof IntervalValue) return cmpInterval(a, b as IntervalValue);
  if (a instanceof Vector) {
    const v = b as Vector, n = Math.min(a.length, v.length);
    for (let i = 0; i < n; i++) { const c = cmpRaw(a.type, a.get(i), v.get(i), nulls, total); if (c !== 0) return c; }
    return a.length - v.length;
  }
  if (a instanceof UnionValue) { const o = b as UnionValue; return a.typeId - o.typeId || cmpRaw((t as UnionType).fields.find((f) => f[0] === a.typeId)?.[1].type ?? D.Null, a.value, o.value, nulls, total); }
  const x = a as readonly Raw[], y = b as readonly Raw[];
  for (let i = 0; i < x.length; i++) { const c = cmpRaw(D.Null, x[i]!, y[i]!, nulls, total); if (c !== 0) return c; }
  return 0;
}
export const eqRaw = (a: Raw, b: Raw): boolean => (a === b ? true : a === null || b === null ? false : cmpRaw(D.Null, a, b) === 0);

type CmpKernel = (A: ArrayLike<unknown> | unknown, B: ArrayLike<unknown> | unknown, out: Uint8Array, n: number, cmpNaN: (a: number, b: number) => number) => void;
const cache = new Map<string, CmpKernel>();
const EXPR: Record<CmpOp, string> = { '=': 'a==b', '!=': 'a!=b', '<': 'a<b', '<=': 'a<=b', '>': 'a>b', '>=': 'a>=b' };
/* NaN equals itself and is greater than everything else. */
const forFloats = (op: CmpOp): string => `if(a===a&&b===b)out[i]=(${EXPR[op]})|0;else out[i]=(cmpNaN(a,b)${op === '=' ? '==' : op}0)|0;`;
const FFN: Record<CmpOp, (c: number) => boolean> = { '=': (c) => c === 0, '!=': (c) => c !== 0, '<': (c) => c < 0, '<=': (c) => c <= 0, '>': (c) => c > 0, '>=': (c) => c >= 0 };

function cmpKernel(op: CmpOp, float: boolean, sa: boolean, sb: boolean, key: string): CmpKernel {
  const k = `${op}${float ? 'f' : ''}|${key}`;
  let f = cache.get(k);
  if (!f) {
    const step = float ? forFloats(op) : `out[i]=(${EXPR[op]})|0;`; // without a branch, which would be hard to predict
    f = compile<CmpKernel>(['A', 'B', 'out', 'n', 'cmpNaN'], `${sa ? 'const a=A;' : ''}${sb ? 'const b=B;' : ''}for(let i=0;i<n;i++){${sa ? '' : 'const a=A[i];'}${sb ? '' : 'const b=B[i];'}${step}}`,
      () => (A, B, out, n) => {
        const test = FFN[op];
        for (let i = 0; i < n; i++) { const a = (sa ? A : (A as unknown[])[i]) as number, b = (sb ? B : (B as unknown[])[i]) as number; out[i] = test(a < b ? -1 : a > b ? 1 : a == b ? 0 : cmpNum(a, b)) ? 1 : 0; }
      });
    cache.set(k, f);
  }
  return f;
}

/** `l op r` over two columns or scalars of one type. Null operands give null. */
export function compare(op: CmpOp, l: Datum, r: Datum, n: number): Datum {
  if (l instanceof Scalar && r instanceof Scalar) {
    if (l.isNull || r.isNull) return Scalar.bool(null);
    return Scalar.bool(FFN[op](cmpRaw(l.type, l.value, r.value, -1)));
  }
  if ((l instanceof Scalar && l.isNull) || (r instanceof Scalar && r.isNull)) return Scalar.bool(null);
  // Compare each dictionary entry once.
  if (l instanceof Vector && l.codes !== null && r instanceof Scalar && l.dict!.length <= l.length) return spread(l, compare(op, l.dict!, r, l.dict!.length) as Vector);
  if (r instanceof Vector && r.codes !== null && l instanceof Scalar && r.dict!.length <= r.length) return spread(r, compare(op, l, r.dict!, r.dict!.length) as Vector);
  if (l instanceof Vector) l = l.plain();
  if (r instanceof Vector) r = r.plain();
  const out = new Uint8Array(n);
  const valid = andValidity(l instanceof Vector ? l.validBytes() : null, r instanceof Vector ? r.validBytes() : null);
  const s = storageOf(l.type), rs = storageOf(r.type);
  const da = l instanceof Scalar ? l.value : l.data, db = r instanceof Scalar ? r.value : r.data;
  const ka = l instanceof Scalar ? 's' : cls(l.data), kb = r instanceof Scalar ? 's' : cls(r.data);
  switch (s) {
    case 'null': return Scalar.bool(null);
    case 'bin': case 'interval': case 'list': case 'struct': case 'union': case 'code': {
      const test = FFN[op], t = l.type;
      for (let i = 0; i < n; i++) if (valid === null || valid[i] === 1) out[i] = test(cmpRaw(t, l instanceof Scalar ? l.value : l.get(i), r instanceof Scalar ? r.value : r.get(i), -1)) ? 1 : 0;
      break;
    }
    case 'str': {
      if (op !== '=' && op !== '!=' && !(l instanceof Scalar && !HIGH.test(l.value as string)) && !(r instanceof Scalar && !HIGH.test(r.value as string))) {
        const test = FFN[op];
        for (let i = 0; i < n; i++) out[i] = test(cmpStr(l instanceof Scalar ? (l.value as string) : (da as string[])[i]!, r instanceof Scalar ? (r.value as string) : (db as string[])[i]!)) ? 1 : 0;
      } else cmpKernel(op === '=' ? '=' : op, false, ka === 's', kb === 's', `str|${ka}|${kb}`)(da, db, out, n, cmpNaN);
      break;
    }
    case 'bool': cmpKernel(op, false, ka === 's', kb === 's', `b|${ka}|${kb}`)(ka === 's' ? Number(da) : da, kb === 's' ? Number(db) : db, out, n, cmpNaN); break;
    default: {
      if (rs === 'bin' || rs === 'str') throw notImpl(`comparison of ${typeToString(l.type)} and ${typeToString(r.type)}`);
      cmpKernel(op, isFloat(l.type), ka === 's', kb === 's', `${ka}|${kb}|${typeof da === 'bigint' || typeof db === 'bigint' ? 'B' : ''}`)(da as WideData | NumData, db, out, n, cmpNaN);
    }
  }
  return new Vector(D.Boolean, n, out, valid);
}
/** Like `=`, but -0.0 is not 0.0. */
export function identical(l: Datum, r: Datum, n: number): Datum {
  if (!isFloat(l.type)) return compare('=', l, r, n);
  const nums = (d: Datum): ((i: number) => unknown) => { if (d instanceof Scalar) return () => d.value; const { data } = d.plain(); return (i) => (data as NumData)[i]; };
  const m = compare('=', l, r, l instanceof Scalar && r instanceof Scalar ? 1 : n), a = nums(l), b = nums(r);
  if (m instanceof Scalar) return Object.is(a(0), b(0)) || a(0) !== 0 ? m : Scalar.bool(false);
  const out = m.data as Uint8Array;
  for (let i = 0; i < n; i++) if (out[i] === 1 && a(i) === 0 && !Object.is(a(i), b(i))) out[i] = 0;
  return m;
}
/** Expands a per-dictionary-entry boolean result to one per row. */
export function spread(v: Vector, per: Vector): Vector {
  const n = v.length, codes = v.codes!, out = new Uint8Array(n), d = per.data as Uint8Array, pv = per.validBytes();
  let valid = v.validity;
  for (let i = 0; i < n; i++) out[i] = d[codes[i]!]!;
  if (pv !== null) { const x = new Uint8Array(n); for (let i = 0; i < n; i++) x[i] = pv[codes[i]!]! & (valid === null ? 1 : valid[i]!); valid = x; }
  return new Vector(D.Boolean, n, out, valid);
}

/** SQL `IS [NOT] DISTINCT FROM` with a boolean result for every pair, including nulls. */
export function distinctFrom(l: Datum, r: Datum, n: number, negated: boolean): Datum {
  const lv = l instanceof Scalar ? l.toVector(n) : l, rv = r instanceof Scalar ? r.toVector(n) : r;
  const out = new Uint8Array(n);
  const eq = lv.type.kind === 'Null' || rv.type.kind === 'Null' ? null : (compare('=', lv, rv, n) as Vector);
  for (let i = 0; i < n; i++) {
    const a = lv.isValid(i), b = rv.isValid(i);
    const same = a && b ? (eq!.data as Uint8Array)[i] === 1 : a === b;
    out[i] = same === negated ? 1 : 0;
  }
  const v = new Vector(D.Boolean, n, out);
  return l instanceof Scalar && r instanceof Scalar ? Scalar.fromVector(v, 0) : v;
}

const boolParts = (d: Datum, n: number): [Uint8Array, Uint8Array | null] => {
  if (d instanceof Scalar) return d.isNull ? [new Uint8Array(n), new Uint8Array(n)] : [new Uint8Array(n).fill(d.value ? 1 : 0), null];
  const p = d.plain();
  return p.type.kind === 'Null' ? [new Uint8Array(n), new Uint8Array(n)] : [p.data as Uint8Array, p.validity];
};
/** Three-valued AND. */
export function and(l: Datum, r: Datum, n: number): Datum {
  if (l instanceof Scalar && r instanceof Scalar) return Scalar.bool(l.value === false || r.value === false ? false : l.value === null || r.value === null ? null : true);
  if (l instanceof Scalar && l.value === true && r.type.kind === 'Boolean') return r;
  if (r instanceof Scalar && r.value === true && l.type.kind === 'Boolean') return l;
  if ((l instanceof Scalar && l.value === false) || (r instanceof Scalar && r.value === false)) return Scalar.bool(false);
  const [a, va] = boolParts(l, n), [b, vb] = boolParts(r, n);
  const out = new Uint8Array(n);
  if (va === null && vb === null) { for (let i = 0; i < n; i++) out[i] = a[i]! & b[i]!; return new Vector(D.Boolean, n, out); }
  const valid = new Uint8Array(n);
  for (let i = 0; i < n; i++) {
    const x = va === null ? 1 : va[i]!, y = vb === null ? 1 : vb[i]!;
    const t = a[i]! & b[i]! & x & y, f = (x & (a[i]! ^ 1)) | (y & (b[i]! ^ 1));
    out[i] = t; valid[i] = t | f;
  }
  return new Vector(D.Boolean, n, out, valid);
}
/** Three-valued OR. */
export function or(l: Datum, r: Datum, n: number): Datum {
  if (l instanceof Scalar && r instanceof Scalar) return Scalar.bool(l.value === true || r.value === true ? true : l.value === null || r.value === null ? null : false);
  if (l instanceof Scalar && l.value === false && r.type.kind === 'Boolean') return r;
  if (r instanceof Scalar && r.value === false && l.type.kind === 'Boolean') return l;
  if ((l instanceof Scalar && l.value === true) || (r instanceof Scalar && r.value === true)) return Scalar.bool(true);
  const [a, va] = boolParts(l, n), [b, vb] = boolParts(r, n);
  const out = new Uint8Array(n);
  if (va === null && vb === null) { for (let i = 0; i < n; i++) out[i] = a[i]! | b[i]!; return new Vector(D.Boolean, n, out); }
  const valid = new Uint8Array(n);
  for (let i = 0; i < n; i++) {
    const x = va === null ? 1 : va[i]!, y = vb === null ? 1 : vb[i]!;
    const t = (a[i]! & x) | (b[i]! & y), f = x & (a[i]! ^ 1) & y & (b[i]! ^ 1);
    out[i] = t; valid[i] = t | f;
  }
  return new Vector(D.Boolean, n, out, valid);
}
/** SQL's `NOT`: null stays null. */
export function not(v: Datum): Datum {
  if (v instanceof Scalar) return Scalar.bool(v.value === null ? null : !v.value);
  const p = v.plain();
  if (p.type.kind === 'Null') return Vector.nulls(D.Boolean, p.length);
  const d = p.data as Uint8Array, out = new Uint8Array(d.length);
  for (let i = 0; i < out.length; i++) out[i] = d[i]! ^ 1;
  return new Vector(D.Boolean, p.length, out, p.validity);
}
export function isNullMask(v: Datum, n: number, negated: boolean): Datum {
  if (v instanceof Scalar) return Scalar.bool(v.isNull !== negated);
  const b = v.validBytes(), out = new Uint8Array(n);
  if (b === null) { if (negated) out.fill(1); } else for (let i = 0; i < n; i++) out[i] = negated ? b[i]! : b[i]! ^ 1;
  return new Vector(D.Boolean, n, out);
}

