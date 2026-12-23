// Ported from Apache DataFusion's execution/memory_pool (Apache-2.0).
/* Limits how much memory queries use. Operators reserve what they keep, and write rows to disk or fail when they get no more. */
import { DataFusionError } from '../util/errors.ts';
import { readableSize } from '../physical/metrics.ts';

/** Hands out memory. The sizes are those of the columns in Arrow's layout, so they are estimates for JavaScript. */
export interface MemoryPool {
  /** Bytes there are in all, or null without a limit. */
  readonly limit: number | null;
  readonly reserved: number;
  register(r: MemoryReservation): void;
  unregister(r: MemoryReservation): void;
  /** Takes memory even if there is none left. */
  grow(r: MemoryReservation, bytes: number): void;
  /** Takes memory if there is enough. Otherwise gives the reason why not. */
  tryGrow(r: MemoryReservation, bytes: number): string | null;
  shrink(r: MemoryReservation, bytes: number): void;
}
const refusal = (r: MemoryReservation, bytes: number, left: number, pool: string): string =>
  `Failed to allocate additional ${readableSize(bytes)} for ${r.name} with ${readableSize(r.size)} already allocated for this reservation - ${readableSize(left)} remain available for the total memory pool: ${pool}`;

/** Never refuses. */
export class UnboundedMemoryPool implements MemoryPool {
  readonly limit = null;
  reserved = 0;
  register(): void {}
  unregister(): void {}
  grow(_: MemoryReservation, bytes: number): void { this.reserved += bytes; }
  tryGrow(_: MemoryReservation, bytes: number): null { this.reserved += bytes; return null; }
  shrink(_: MemoryReservation, bytes: number): void { this.reserved -= bytes; }
  toString(): string { return `unbounded(used: ${readableSize(this.reserved)})`; }
}
/** Gives memory to whoever asks first. This is what `datafusion.runtime.memory_limit` sets up. */
export class GreedyMemoryPool implements MemoryPool {
  readonly limit: number;
  /** Bytes that this pool has handed out itself. */
  protected own = 0;
  constructor(limit: number) { this.limit = limit; }
  /** Bytes that others have who share the limit. */
  protected get elsewhere(): number { return 0; }
  protected changed(): void {}
  get reserved(): number { return this.own + this.elsewhere; }
  register(): void {}
  unregister(): void {}
  grow(_: MemoryReservation, bytes: number): void { this.own += bytes; this.changed(); }
  tryGrow(r: MemoryReservation, bytes: number): string | null {
    const { reserved } = this;
    if (reserved + bytes > this.limit) return refusal(r, bytes, Math.max(0, this.limit - reserved), String(this));
    this.own += bytes;
    this.changed();
    return null;
  }
  shrink(_: MemoryReservation, bytes: number): void { this.own -= bytes; this.changed(); }
  toString(): string { return `greedy(used: ${readableSize(this.reserved)}, pool_size: ${readableSize(this.limit)})`; }
}
/** Splits what others leave evenly between the operators that can write to disk. */
export class FairSpillPool implements MemoryPool {
  readonly limit: number;
  private spillers = 0;
  private spillable = 0;
  private fixed = 0;
  constructor(limit: number) { this.limit = limit; }
  get reserved(): number { return this.spillable + this.fixed; }
  register(r: MemoryReservation): void { if (r.canSpill) this.spillers++; }
  unregister(r: MemoryReservation): void { if (r.canSpill) this.spillers--; }
  grow(r: MemoryReservation, bytes: number): void { if (r.canSpill) this.spillable += bytes; else this.fixed += bytes; }
  tryGrow(r: MemoryReservation, bytes: number): string | null {
    const left = r.canSpill ? Math.floor(Math.max(0, this.limit - this.fixed) / Math.max(1, this.spillers)) : Math.max(0, this.limit - this.reserved);
    if ((r.canSpill ? r.size : 0) + bytes > left) return refusal(r, bytes, left, String(this));
    this.grow(r, bytes);
    return null;
  }
  shrink(r: MemoryReservation, bytes: number): void { this.grow(r, -bytes); }
  toString(): string { return `fair(pool_size: ${readableSize(this.limit)})`; }
}
/** Adds to a pool that errors name the largest users of memory. */
export class TrackingPool implements MemoryPool {
  readonly inner: MemoryPool;
  /** How many of the largest reservations a refusal names. */
  readonly top: number;
  private readonly users = new Set<MemoryReservation>();
  constructor(inner: MemoryPool, top = 5) { this.inner = inner; this.top = top; }
  get limit(): number | null { return this.inner.limit; }
  get reserved(): number { return this.inner.reserved; }
  register(r: MemoryReservation): void { this.inner.register(r); this.users.add(r); }
  unregister(r: MemoryReservation): void { this.inner.unregister(r); this.users.delete(r); }
  grow(r: MemoryReservation, bytes: number): void { this.inner.grow(r, bytes); }
  tryGrow(r: MemoryReservation, bytes: number): string | null {
    const why = this.inner.tryGrow(r, bytes);
    return why === null ? null : `Additional allocation failed for ${r.name} with top memory consumers (across reservations) as:\n${this.report()}\nError: ${why}`;
  }
  shrink(r: MemoryReservation, bytes: number): void { this.inner.shrink(r, bytes); }
  private report(): string {
    const all = [...this.users].sort((a, b) => b.size - a.size).slice(0, this.top);
    return `${all.map((r) => `  ${r.name}#${r.id}(can spill: ${r.canSpill}) consumed ${readableSize(r.size)}, peak ${readableSize(r.peak)}`).join(',\n')}.`;
  }
}

let ids = 0;
/** The memory one operator holds. Get one from `TaskContext.reserve`, which gives it back when the query ends. */
export class MemoryReservation {
  readonly id = ids++;
  readonly name: string;
  readonly canSpill: boolean;
  private readonly pool: MemoryPool;
  private held = 0;
  private most = 0;
  private open = true;
  constructor(pool: MemoryPool, name: string, canSpill = false) { this.pool = pool; this.name = name; this.canSpill = canSpill; pool.register(this); }
  get size(): number { return this.held; }
  get peak(): number { return this.most; }
  /** Whether asking for memory can fail. Without a limit there is no need to work out sizes. */
  get limited(): boolean { return this.pool.limit !== null; }
  /** Bytes that anyone could still get. */
  get available(): number { return this.pool.limit === null ? Infinity : Math.max(0, this.pool.limit - this.pool.reserved); }
  private keep(bytes: number): void { this.held += bytes; if (this.held > this.most) this.most = this.held; }
  /** Takes memory even if there is none left. Once closed, a reservation gets nothing: work that goes on after its query must not take memory from others. */
  grow(bytes: number): void { if (this.open) { this.pool.grow(this, bytes); this.keep(bytes); } }
  /** Takes memory if there is enough. */
  tryGrow(bytes: number): boolean {
    if (!this.open || this.pool.tryGrow(this, bytes) !== null) return false;
    this.keep(bytes);
    return true;
  }
  /** Takes memory, or fails with an error that says who has it. */
  mustGrow(bytes: number): void {
    const why = this.open ? this.pool.tryGrow(this, bytes) : `${this.name} has been closed`;
    if (why !== null) throw new DataFusionError('RESOURCES', why);
    this.keep(bytes);
  }
  shrink(bytes: number): void { if (this.open) { this.held -= bytes; this.pool.shrink(this, bytes); } }
  resize(to: number): void { if (to > this.held) this.grow(to - this.held); else this.shrink(this.held - to); }
  tryResize(to: number): boolean { if (to > this.held) return this.tryGrow(to - this.held); this.shrink(this.held - to); return true; }
  mustResize(to: number): void { if (to > this.held) this.mustGrow(to - this.held); else this.shrink(this.held - to); }
  /** Gives everything back. The reservation can be used again. */
  free(): number { const n = this.held; if (n !== 0) this.shrink(n); return n; }
  /** Gives everything back for good. */
  close(): void { if (!this.open) return; this.free(); this.open = false; this.pool.unregister(this); }
}
