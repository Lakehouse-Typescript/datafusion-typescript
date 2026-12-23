/* Sending plans, and whatever else is made of the engine's classes, to other threads. */
import { DataFusionError, type ErrorCode } from '../../util/errors.ts';
import { Binary, Case, DynamicFilter, PhysicalExprBase, ScalarCall, TRUE } from '../../physical/expr.ts';
import { ExecutionPlan } from '../../physical/plan.ts';
import { FileScan } from '../file-scan.ts';
import { JoinTable } from '../join-table.ts';
import { type Known, classIds, classes } from './classes.ts';

/** Thrown for something that only its own thread can use, such as a function of the user. */
export class Unshippable extends Error {
  /** The innermost operator that it belongs to. */
  within: ExecutionPlan | null = null;
  constructor(what: string) { super(`cannot be sent to another thread: ${what}`); this.name = 'Unshippable'; }
}
/** An instance: which class, and its fields. */
interface Shipped { readonly $c: number; readonly f: Record<string, unknown> }
/** NaN, whose sign would get lost. */
interface NotANumber { readonly $n: Float64Array }
/** Something all threads have. */
interface Named { readonly $k: string }

/** Fields that only remember what can be computed again, each with the value it starts with. */
const CACHES: readonly (readonly [abstract new (...args: never[]) => object, Readonly<Record<string, unknown>>])[] = [
  [PhysicalExprBase, { key_: null, used: null, lastSchema: null, lastField: null }], [ScalarCall, { argFields: null, forSchema: null }], [Case, { lookup: undefined }], [Binary, { parts: null }], [FileScan, { eq: null, valid_: null }],
  [DynamicFilter, { seen: -1 }], [JoinTable, { dict: null, dictGroups: null }],
];
const NO_CACHES: Readonly<Record<string, unknown>> = {};
const cachesByClass = new Map<number, Readonly<Record<string, unknown>>>();
function cachesOf(x: object, c: number): Readonly<Record<string, unknown>> {
  let r = cachesByClass.get(c);
  if (r === undefined) { r = CACHES.reduce((all, [k, f]) => (x instanceof k ? { ...all, ...f } : all), NO_CACHES); cachesByClass.set(c, r); }
  return r;
}
/** Bytes from which a typed array is shared rather than copied for each thread. */
const LARGE = 1 << 14;
type Typed = NodeJS.TypedArray;
const isTyped = (x: object): x is Typed => ArrayBuffer.isView(x) && !(x instanceof DataView);

/** The same values in memory that all threads can use. */
export function shared<T extends Typed>(a: T): T {
  if (a.buffer instanceof SharedArrayBuffer) return a;
  const out = new (a.constructor as new (b: SharedArrayBuffer) => T)(new SharedArrayBuffer(a.byteLength));
  (out as unknown as Uint8Array).set(a as unknown as Uint8Array);
  return out;
}
/** Turns a graph of objects into one that `postMessage` takes. What is there twice stays one object. `several`: more than one thread gets it. `instead`: objects that others are sent for. */
export function pack(root: unknown, known: Known, several = false, instead: ReadonlyMap<object, object> | null = null): unknown {
  const done = new Map<object, unknown>(), cells = new Map<object, object>();
  const keep = <T>(from: object, to: T): T => { done.set(from, to); return to; };
  const go = (x: unknown): unknown => {
    if (typeof x === 'function') { const name = known.names.get(x); if (name === undefined) throw new Unshippable(`function ${x.name}`); return { $k: name } satisfies Named; }
    if (typeof x === 'symbol') throw new Unshippable('symbol');
    if (typeof x === 'number' && x !== x) return { $n: Float64Array.of(x) } satisfies NotANumber;
    if (typeof x !== 'object' || x === null) return x;
    const have = done.get(x);
    if (have !== undefined) return have;
    const other = instead?.get(x);
    if (other !== undefined) return keep(x, go(other));
    const name = known.names.get(x);
    if (name !== undefined) return keep(x, { $k: name } satisfies Named);
    if (Array.isArray(x)) { const out: unknown[] = keep(x, new Array<unknown>(x.length)); for (let i = 0; i < x.length; i++) out[i] = go(x[i]); return out; }
    if (isTyped(x)) return keep(x, several && x.byteLength >= LARGE ? shared(x) : x.byteLength === x.buffer.byteLength && !Buffer.isBuffer(x) ? x : copied(x));
    const proto: unknown = Object.getPrototypeOf(x);
    if (proto === Object.prototype || proto === null) { const out: Record<string, unknown> = keep(x, {}); for (const [k, v] of Object.entries(x)) out[k] = go(v); return out; }
    if (x instanceof Map) { const out = keep(x, new Map<unknown, unknown>()); for (const [k, v] of x) out.set(go(k), go(v)); return out; }
    if (x instanceof Set) { const out = keep(x, new Set<unknown>()); for (const v of x) out.add(go(v)); return out; }
    if (x instanceof RegExp || x instanceof Date) return x;
    const c = classIds.get(proto);
    if (c === undefined) {
      const e = new Unshippable(`instance of ${(proto as { constructor?: { name: string } }).constructor?.name ?? 'an unknown class'}`);
      if (x instanceof ExecutionPlan) e.within = x;
      throw e;
    }
    const f: Record<string, unknown> = {}, out = keep(x, { $c: c, f } satisfies Shipped);
    const fresh = cachesOf(x, c), dynamic = x instanceof DynamicFilter;
    try { for (const [k, v] of Object.entries(x)) f[k] = k in fresh ? fresh[k] : dynamic && k === 'cell' ? cell(v as object) : dynamic && k === 'current_' ? go(TRUE) : go(v); } catch (e) {
      if (e instanceof Unshippable && x instanceof ExecutionPlan) e.within ??= x;
      throw e;
    }
    return out;
  };
  /** What a filter found out in an earlier run is not for this one. */
  const cell = (old: object): object => {
    let c = cells.get(old);
    if (c === undefined) cells.set(old, (c = { generation: 1, expr: go(TRUE), complete: false, waiting: [] }));
    return c;
  };
  return go(root);
}
/** A typed array without the rest of the memory that it is part of. */
const copied = (x: Typed): Typed => (Buffer.isBuffer(x) ? new Uint8Array(x) : x.slice() as Typed);

/** The objects that `pack` was given. */
export function unpack(root: unknown, known: Known): unknown {
  const done = new Map<object, unknown>();
  const go = (x: unknown): unknown => {
    if (typeof x !== 'object' || x === null || ArrayBuffer.isView(x)) return x;
    const have = done.get(x);
    if (have !== undefined) return have;
    if (Array.isArray(x)) { done.set(x, x); for (let i = 0; i < x.length; i++) { const v = x[i] as unknown; if (typeof v === 'object' && v !== null) x[i] = go(v); } return x; }
    if (x instanceof Map) { const out = new Map<unknown, unknown>(); done.set(x, out); for (const [k, v] of x) out.set(go(k), go(v)); return out; }
    if (x instanceof Set) { const out = new Set<unknown>(); done.set(x, out); for (const v of x) out.add(go(v)); return out; }
    if (x instanceof RegExp || x instanceof Date) return x;
    if ('$n' in x) return (x as NotANumber).$n[0];
    if ('$k' in x) { const out = known.byName.get((x as Named).$k); done.set(x, out); return out; }
    if ('$c' in x) {
      const { $c, f } = x as Shipped, out = Object.create(classes[$c]!.prototype as object) as object;
      done.set(x, out);
      // Fields may have the name of a getter further up, so that they cannot just be assigned.
      for (const k in f) Object.defineProperty(out, k, { value: go(f[k]), writable: true, enumerable: true, configurable: true });
      return out;
    }
    done.set(x, x);
    const o = x as Record<string, unknown>;
    for (const k in o) { const v = o[k]; if (typeof v === 'object' && v !== null) o[k] = go(v); }
    return o;
  };
  return go(root);
}

/** An error on its way to another thread. */
export interface PackedError { readonly name: string; readonly message: string; readonly stack?: string; readonly cause?: PackedError; readonly code?: string; readonly detail?: string; readonly by?: string; readonly inner?: PackedError }
export function packError(e: unknown, depth = 0): PackedError {
  if (!(e instanceof Error)) return { name: 'Error', message: String(e) };
  const cause = e.cause === undefined || depth > 20 ? {} : { cause: packError(e.cause, depth + 1) }, { name, message, stack } = e, base = { name, message, ...(stack !== undefined && { stack }), ...cause };
  if (e instanceof DataFusionError) return { ...base, code: e.code, detail: e.detail, ...(e.wrapped !== null && { by: e.wrapped.by, inner: packError(e.wrapped.error, depth + 1) }) };
  const { code } = e as NodeJS.ErrnoException;
  return code === undefined ? base : { ...base, code: String(code) };
}
export function unpackError(p: PackedError): Error {
  const cause = p.cause === undefined ? undefined : { cause: unpackError(p.cause) };
  let e: Error;
  if (p.detail !== undefined) {
    const inner = p.inner === undefined ? null : (unpackError(p.inner) as DataFusionError);
    e = new DataFusionError(p.code as ErrorCode, p.detail, inner === null ? cause : { cause: inner }, inner === null ? null : { by: p.by!, error: inner });
  } else {
    e = new Error(p.message, cause);
    if (p.code !== undefined) (e as NodeJS.ErrnoException).code = p.code;
  }
  e.name = p.name;
  e.message = p.message;
  if (p.stack !== undefined) e.stack = p.stack;
  return e;
}
