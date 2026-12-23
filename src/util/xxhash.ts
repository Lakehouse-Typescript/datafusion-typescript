/* xxHash32, the checksum of LZ4 frames. */
const P1 = 0x9e3779b1, P2 = 0x85ebca77, P3 = 0xc2b2ae3d, P4 = 0x27d4eb2f, P5 = 0x165667b1;
const rotl = (x: number, r: number): number => (x << r) | (x >>> (32 - r));
const le32 = (b: Uint8Array, p: number): number => b[p]! | (b[p + 1]! << 8) | (b[p + 2]! << 16) | (b[p + 3]! << 24);
const round = (a: number, x: number): number => Math.imul(rotl((a + Math.imul(x, P2)) | 0, 13), P1);

export class XxHash32 {
  private readonly seed: number;
  private a: number;
  private b: number;
  private c: number;
  private d: number;
  private readonly tail = new Uint8Array(16);
  private n = 0;
  private total = 0;
  constructor(seed = 0) { this.seed = seed; this.a = (seed + P1 + P2) | 0; this.b = (seed + P2) | 0; this.c = seed | 0; this.d = (seed - P1) | 0; }
  update(src: Uint8Array): this {
    this.total += src.length;
    let p = 0;
    if (this.n > 0) {
      const k = Math.min(16 - this.n, src.length);
      this.tail.set(src.subarray(0, k), this.n);
      this.n += k;
      p = k;
      if (this.n < 16) return this;
      this.blocks(this.tail, 0, 16);
      this.n = 0;
    }
    const end = p + ((src.length - p) & ~15);
    this.blocks(src, p, end);
    this.tail.set(src.subarray(end), 0);
    this.n = src.length - end;
    return this;
  }
  private blocks(s: Uint8Array, p: number, end: number): void {
    let { a, b, c, d } = this;
    for (; p < end; p += 16) { a = round(a, le32(s, p)); b = round(b, le32(s, p + 4)); c = round(c, le32(s, p + 8)); d = round(d, le32(s, p + 12)); }
    this.a = a;
    this.b = b;
    this.c = c;
    this.d = d;
  }
  digest(): number {
    let h = this.total >= 16 ? rotl(this.a, 1) + rotl(this.b, 7) + rotl(this.c, 12) + rotl(this.d, 18) : this.seed + P5;
    h = (h + this.total) | 0;
    let p = 0;
    for (; p + 4 <= this.n; p += 4) h = Math.imul(rotl((h + Math.imul(le32(this.tail, p), P3)) | 0, 17), P4);
    for (; p < this.n; p++) h = Math.imul(rotl((h + Math.imul(this.tail[p]!, P5)) | 0, 11), P1);
    h = Math.imul(h ^ (h >>> 15), P2);
    h = Math.imul(h ^ (h >>> 13), P3);
    return (h ^ (h >>> 16)) >>> 0;
  }
}
export const xxhash32 = (b: Uint8Array, seed = 0): number => new XxHash32(seed).update(b).digest();
