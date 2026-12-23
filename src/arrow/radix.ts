/* Sorting by unsigned words. */

/** Sorts positions by the words at them, least significant key first. Equal ones keep their order. Overwrites `idx0`. */
export function radix(keys: readonly Uint32Array[], idx0: Int32Array, n: number): Int32Array {
  let idx: Int32Array = idx0, tmp: Int32Array = new Int32Array(n);
  const wide = n > 60000, bits = wide ? 16 : 8, size = 1 << bits, m = size - 1;
  const count = new Int32Array(size);
  for (const k of keys) {
    let or = 0, and = 0xffffffff;
    for (let i = 0; i < n; i++) { or |= k[i]!; and &= k[i]!; }
    const vary = (or ^ and) >>> 0;
    for (let shift = 0; shift < 32; shift += bits) {
      if (((vary >>> shift) & m) === 0) continue;
      count.fill(0);
      for (let i = 0; i < n; i++) count[(k[i]! >>> shift) & m]!++;
      let at = 0;
      for (let i = 0; i < size; i++) { const c = count[i]!; count[i] = at; at += c; }
      for (let i = 0; i < n; i++) { const j = idx[i]!; tmp[count[(k[j]! >>> shift) & m]!++] = j; }
      const t = idx; idx = tmp; tmp = t;
    }
  }
  return idx;
}

