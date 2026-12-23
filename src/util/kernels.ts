/*
 * Runs the loops of `wasm/kernels.ts`. Input is copied into one WebAssembly memory, and results stay there until the next
 * call. Without WebAssembly, `kernels` is null and callers use the same loops in JavaScript.
 */
import { WASM } from './wasm-code.ts';

interface Exports {
  snappy(ip: number, end: number, start: number, limit: number): number;
  longs(p: number, out: number, n: number): number;
  hybrid(p: number, end: number, width: number, out: number, n: number): number;
  slices(p: number, end: number, starts: number, ends: number, n: number): number;
  rehash(from: number, places: number, to: number, room: number, by: number): void;
  texts(starts: number, ends: number, i: number, n: number, out: number, table: number, places: number, state: number, limit: number): number;
}
interface Memory { readonly buffer: ArrayBuffer; grow(pages: number): number }
/** The declarations of Node.js leave it out. */
declare const WebAssembly: {
  readonly Memory: new (size: { readonly initial: number }) => Memory;
  readonly Module: new (code: Uint8Array) => object;
  readonly Instance: new (module: object, imports: Readonly<Record<string, Readonly<Record<string, unknown>>>>) => { readonly exports: unknown };
};
/** Views of the memory. They are replaced when it grows. */
export interface Heap { readonly u8: Uint8Array; readonly i32: Int32Array; readonly f64: Float64Array }

/** Spare bytes after everything put in the memory, which the loops may read or write. */
export const SPARE = 32;
/** The next multiple of 16. */
export const align = (at: number): number => (at + 15) & ~15;
const PAGE = 65536, MOST = 1 << 30;

class Kernels {
  readonly run: Exports;
  private readonly memory: Memory;
  heap: Heap;
  constructor(run: Exports, memory: Memory) { this.run = run; this.memory = memory; this.heap = this.views(); }
  private views(): Heap { const b = this.memory.buffer; return { u8: new Uint8Array(b), i32: new Int32Array(b), f64: new Float64Array(b) }; }
  /** Makes sure the memory has `bytes` bytes. False when that is too many. */
  room(bytes: number): boolean {
    const have = this.heap.u8.length;
    if (bytes <= have) return true;
    if (bytes > MOST) return false;
    try { this.memory.grow(Math.ceil((Math.max(bytes, Math.min(have * 2, MOST)) - have) / PAGE)); } catch { return false; }
    this.heap = this.views();
    return true;
  }
}
export type { Kernels };

let module: object | null = null;
/** The loops with a memory of their own, for results that have to stay. */
export function start(): Kernels | null {
  try {
    const memory = new WebAssembly.Memory({ initial: 32 });
    module ??= new WebAssembly.Module(Buffer.from(WASM, 'base64'));
    return new Kernels(new WebAssembly.Instance(module, { env: { memory } }).exports as Exports, memory);
  } catch { return null; }
}
export const kernels: Kernels | null = start();
