/** Small seeded random numbers (mulberry32). */
export class Rng {
  private s: number;
  constructor(seed: number) { this.s = (Math.imul(seed, 0x9e3779b1) ^ 0x5bd1e995) >>> 0; for (let i = 0; i < 3; i++) this.next(); }
  next(): number { this.s = (this.s + 0x6d2b79f5) >>> 0; let t = this.s; t = Math.imul(t ^ (t >>> 15), t | 1); t ^= t + Math.imul(t ^ (t >>> 7), t | 61); return ((t ^ (t >>> 14)) >>> 0) / 4294967296; }
  int(n: number): number { return Math.floor(this.next() * n); }
  range(a: number, b: number): number { return a + this.int(b - a + 1); }
  chance(p: number): boolean { return this.next() < p; }
  pick<T>(a: readonly T[]): T { return a[this.int(a.length)]!; }
  weighted<T>(a: readonly (readonly [number, T])[]): T { let n = 0; for (const [w] of a) n += w; let x = this.next() * n; for (const [w, v] of a) { x -= w; if (x < 0) return v; } return a.at(-1)![1]; }
  shuffle<T>(a: readonly T[]): T[] { const o = [...a]; for (let i = o.length - 1; i > 0; i--) { const j = this.int(i + 1); [o[i], o[j]] = [o[j]!, o[i]!]; } return o; }
}
