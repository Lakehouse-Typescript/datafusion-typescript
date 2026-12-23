/* The memory that a join takes for the rows it keeps. */
import type { Metric } from '../physical/metrics.ts';
import type { TaskContext } from '../physical/plan.ts';
import type { MemoryReservation } from './memory.ts';

/** Counts memory in the metric of a join and, if there is a limit, takes it from the pool. */
export class BuildMemory {
  readonly reservation: MemoryReservation;
  private readonly metric: Metric | null;
  constructor(ctx: TaskContext, name: string, metric: Metric | null) { this.reservation = ctx.reserve(name); this.metric = metric; }
  /** Whether anybody asks for sizes, which take time to work out. */
  get counts(): boolean { return this.metric !== null || this.reservation.limited; }
  /** Takes memory, or fails if there is none left. */
  take(bytes: number): void {
    if (this.reservation.limited) this.reservation.mustGrow(bytes);
    if (this.metric !== null) this.metric.value += bytes;
  }
  /** Takes memory if there is enough. */
  tryTake(bytes: number): boolean {
    if (this.reservation.limited && !this.reservation.tryGrow(bytes)) return false;
    if (this.metric !== null) this.metric.value += bytes;
    return true;
  }
  give(bytes: number): void {
    if (this.reservation.limited) this.reservation.shrink(bytes);
    if (this.metric !== null) this.metric.value -= bytes;
  }
  /** Takes or gives back what is missing from `from` to `to`. */
  move(from: number, to: number): void { if (to > from) this.take(to - from); else this.give(from - to); }
}
/** Bytes of a hash table that says for each of `n` rows which one with the same key comes next. */
export function hashTableBytes(n: number): number {
  let buckets = 1;
  while (buckets < Math.floor((n * 8) / 7)) buckets *= 2;
  return buckets * 17 + 64 + n * 4;
}
/** Bytes of one bit per row. */
export const bitmapBytes = (n: number): number => Math.ceil(n / 8);
