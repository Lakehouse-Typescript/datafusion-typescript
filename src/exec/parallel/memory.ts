/* A memory limit for several threads together. */
import { GreedyMemoryPool } from '../memory.ts';

/** Bytes per unit in which threads tell each other what they use. */
const UNIT = 256;
/** Threads that can share a pool. */
const SLOTS = 256;
let pools = 0;
/** Like `GreedyMemoryPool`, but every thread has one of its own, and all of them share the limit. */
export class SharedMemoryPool extends GreedyMemoryPool {
  /** What each thread uses, where only the thread itself writes, and then the sum of all. */
  readonly used: Int32Array<SharedArrayBuffer>;
  private readonly slot: number;
  private units = 0;
  /** Tells apart pools of the same process. */
  readonly id = ++pools;
  constructor(limit: number, used = new Int32Array(new SharedArrayBuffer((SLOTS + 1) * 4)), slot = SLOTS - 1) { super(limit); this.used = used; this.slot = slot; }
  override get reserved(): number { return this.own + (Atomics.load(this.used, SLOTS) - this.units) * UNIT; }
  private keep(own: number, units: number): void { this.own = own; this.units = units; Atomics.store(this.used, this.slot, units); }
  protected override add(bytes: number): void {
    const own = this.own + bytes, units = Math.ceil(own / UNIT);
    Atomics.add(this.used, SLOTS, units - this.units);
    this.keep(own, units);
  }
  protected override take(bytes: number): boolean {
    const own = this.own + bytes, units = Math.ceil(own / UNIT);
    // Others may take some of what is left between looking and taking. Then it has to look again.
    for (let sum = Atomics.load(this.used, SLOTS); ;) {
      if ((sum - this.units) * UNIT + own > this.limit) return false;
      const now = Atomics.compareExchange(this.used, SLOTS, sum, sum + units - this.units);
      if (now === sum) break;
      sum = now;
    }
    this.keep(own, units);
    return true;
  }
  /** The first threads have gone, and what they used with them. */
  forget(threads: number): void { for (let i = 0; i < threads; i++) Atomics.sub(this.used, SLOTS, Atomics.exchange(this.used, i, 0)); }
}
