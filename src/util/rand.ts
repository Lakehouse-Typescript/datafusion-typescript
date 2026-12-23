/* The seeded random numbers of Rust's `rand` crate, version 0.9, so that a seed gives the same order. Ported from rand (Apache-2.0 or MIT). */

const rotl = (x: number, r: number): number => (x << r) | (x >>> (32 - r));
/** `StdRng`, which is ChaCha with 12 rounds. */
export class StdRng {
  /** Constants, key and block counter. */
  private readonly input = new Int32Array(16);
  private readonly block = new Int32Array(16);
  private at = 16;

  /** Like `seed_from_u64`: a PCG generator stretches the seed to a key. */
  constructor(seed: bigint) {
    this.input.set([0x61707865, 0x3320646e, 0x79622d32, 0x6b206574]);
    for (let i = 4; i < 12; i++) {
      seed = BigInt.asUintN(64, seed * 6364136223846793005n + 11634580027462260723n);
      const x = Number(BigInt.asUintN(32, ((seed >> 18n) ^ seed) >> 27n)), r = Number(seed >> 59n);
      this.input[i] = r === 0 ? x : rotl(x, 32 - r);
    }
  }
  /** The next 32 bits, as an unsigned number. */
  next(): number {
    if (this.at === 16) { this.refill(); this.at = 0; }
    return this.block[this.at++]! >>> 0;
  }
  private refill(): void {
    const { input, block: s } = this;
    s.set(input);
    const quarter = (a: number, b: number, c: number, d: number): void => {
      s[a]! += s[b]!; s[d] = rotl(s[d]! ^ s[a]!, 16);
      s[c]! += s[d]!; s[b] = rotl(s[b]! ^ s[c]!, 12);
      s[a]! += s[b]!; s[d] = rotl(s[d]! ^ s[a]!, 8);
      s[c]! += s[d]!; s[b] = rotl(s[b]! ^ s[c]!, 7);
    };
    for (let i = 0; i < 6; i++) {
      quarter(0, 4, 8, 12); quarter(1, 5, 9, 13); quarter(2, 6, 10, 14); quarter(3, 7, 11, 15);
      quarter(0, 5, 10, 15); quarter(1, 6, 11, 12); quarter(2, 7, 8, 13); quarter(3, 4, 9, 14);
    }
    for (let i = 0; i < 16; i++) s[i]! += input[i]!;
    if (++input[12]! === 0) input[13]!++;
  }
  /** A number below `bound`. */
  below(bound: number): number {
    const product = BigInt(this.next()) * BigInt(bound), low = Number(product & 0xffffffffn);
    let high = Number(product >> 32n);
    // The upper bits of a second product decide the cases that would make the result uneven.
    if (low > (-bound >>> 0) && low + Number((BigInt(this.next()) * BigInt(bound)) >> 32n) > 0xffffffff) high++;
    return high;
  }
  /** Puts the items from `start` up to `end` in a random order. One number serves for several swaps. */
  shuffle(items: Int32Array, start: number, end: number): void {
    if (end - start < 2) return;
    let chunk = 0, left = 1;
    for (let i = 0; i < end - start; i++) {
      const n = i + 1;
      if (left === 0) {
        let bound = n;
        for (left = 1; bound * (n + left) <= 0xffffffff; left++) bound *= n + left;
        chunk = this.below(bound);
      }
      left--;
      const j = left === 0 ? chunk : chunk % n, x = items[start + i]!;
      if (left > 0) chunk = Math.floor(chunk / n);
      items[start + i] = items[start + j]!;
      items[start + j] = x;
    }
  }
}
