/* A memory limit for several threads together. */
import { GreedyMemoryPool } from '../memory.ts';

/** Bytes per unit in which threads tell each other what they use. */
const UNIT = 256;
/** Threads that can share a pool. */
const SLOTS = 256;
let pools = 0;
/** Like `GreedyMemoryPool`, but every thread has one of its own, and all of them share the limit. */
export class SharedMemoryPool extends GreedyMemoryPool {
  /** What each thread uses. Only the thread itself writes there. */
  readonly used: Int32Array<SharedArrayBuffer>;
  private readonly slot: number;
  /** Tells apart pools of the same process. */
  readonly id = ++pools;
  constructor(limit: number, used = new Int32Array(new SharedArrayBuffer(SLOTS * 4)), slot = SLOTS - 1) { super(limit); this.used = used; this.slot = slot; }
  protected override get elsewhere(): number { let n = 0; for (let i = 0; i < SLOTS; i++) if (i !== this.slot) n += Atomics.load(this.used, i); return n * UNIT; }
  protected override changed(): void { Atomics.store(this.used, this.slot, Math.ceil(this.own / UNIT)); }
  /** The first threads have gone, and what they used with them. */
  forget(threads: number): void { for (let i = 0; i < threads; i++) Atomics.store(this.used, i, 0); }
}
