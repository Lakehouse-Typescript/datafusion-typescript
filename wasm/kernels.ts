/*
 * Loops over bytes that JavaScript can only run one byte at a time, in AssemblyScript. `npm run wasm` compiles them into
 * `src/util/wasm-code.ts`. They work on addresses in one memory, which `src/util/kernels.ts` fills and reads.
 */

/**
 * Decompresses Snappy's raw format, without its header: from `ip` to `end` into `start` to `limit`. Both need 16 spare bytes
 * after their end. Returns where the output ends, or 0 if the input is broken.
 */
export function snappy(ip: usize, end: usize, start: usize, limit: usize): usize {
  let op = start;
  while (ip < end) {
    const tag = <u32>load<u8>(ip++), kind = tag & 3;
    let len: usize, off: usize;
    if (kind == 0) {
      len = (tag >> 2) + 1;
      if (len > 60) {
        const n = <u32>len - 60;
        if (ip + n > end) return 0;
        // A length of 2 ** 32 becomes 0 here, but no output is that long.
        len = (load<u32>(ip) & (0xffffffff >>> ((4 - n) << 3))) + 1;
        ip += n;
        if (len == 0) return 0;
      }
      if (len > end - ip || len > limit - op) return 0;
      if (len <= 16) v128.store(op, v128.load(ip)); else memory.copy(op, ip, len);
      ip += len;
      op += len;
      continue;
    }
    if (kind == 1) { if (ip >= end) return 0; len = ((tag >> 2) & 7) + 4; off = ((tag & 0xe0) << 3) | load<u8>(ip++); }
    else if (kind == 2) { if (end - ip < 2) return 0; len = (tag >> 2) + 1; off = load<u16>(ip); ip += 2; }
    else { if (end - ip < 4) return 0; len = (tag >> 2) + 1; off = load<u32>(ip); ip += 4; }
    if (off == 0 || off > op - start || len > limit - op) return 0;
    const stop = op + len;
    let from = op - off;
    if (off >= 16) do { v128.store(op, v128.load(from)); op += 16; from += 16; } while (op < stop);
    else if (off >= 8) do { store<u64>(op, load<u64>(from)); op += 8; from += 8; } while (op < stop);
    else while (op < stop) store<u8>(op++, load<u8>(from++));
    op = stop;
  }
  return op;
}

/** Turns `n` signed 64-bit integers into doubles, which may take their place. False, leaving garbage, when one is not exact as a double. */
export function longs(p: usize, out: usize, n: i32): bool {
  let bad: u64 = 0;
  for (const end = p + (<usize>n << 3); p < end; p += 8, out += 8) {
    const v = load<i64>(p);
    // Exact from -(2 ** 53 - 1) to 2 ** 53 - 1: the sum then lies between 0 and 2 ** 54 - 2.
    const s = <u64>(v + 0x1fffffffffffff);
    bad |= s | (s + 1);
    store<f64>(out, <f64>v);
  }
  return bad >> 54 == 0;
}

/**
 * Decodes `n` values of Parquet's hybrid of runs and bit-packed groups, each `width` bits (1 to 32), to 32-bit integers.
 * The input needs 8 spare bytes after its end, the output 32. Returns the largest value as unsigned, or -1 if there is
 * too little input.
 */
export function hybrid(p: usize, end: usize, width: u32, out: usize, n: i32): f64 {
  const bytes: usize = (width + 7) >> 3, mask: u32 = 0xffffffff >>> (32 - width), stop = out + (<usize>n << 2);
  let top: u32 = 0;
  while (out < stop) {
    let h: u64 = 0, shift: u32 = 0, b: u32 = 128;
    while (b >= 128) {
      if (p >= end || shift > 35) return -1;
      b = load<u8>(p++);
      h |= <u64>(b & 127) << shift;
      shift += 7;
    }
    const m = h >> 1;
    if (h & 1) {
      const left = <u64>(stop - out) >> 2, values: u64 = m << 3, count = values < left ? values : left;
      const need = (count * width + 7) >> 3;
      if (need > <u64>(end - p)) return -1;
      const to = out + (<usize>count << 2);
      let bit: u32 = 0, q = p;
      // Eight values take `width` bytes. Each is in the 8 bytes from the one it starts in.
      while (out < to) {
        const v = <u32>(load<u64>(q + (bit >> 3)) >>> (bit & 7)) & mask;
        store<u32>(out, v);
        if (v > top) top = v;
        out += 4;
        bit += width;
      }
      const whole = m * width;
      p = whole > <u64>(end - p) ? end : p + <usize>whole;
    } else {
      if (<usize>(end - p) < bytes) return -1;
      const v = load<u32>(p) & (0xffffffff >>> ((4 - <u32>bytes) << 3)), left = <u64>(stop - out) >> 2, to = out + (<usize>(m < left ? m : left) << 2);
      p += bytes;
      if (v > top) top = v;
      const all = i32x4.splat(v);
      while (out < to) { v128.store(out, all); out += 16; }
      out = to;
    }
  }
  return top;
}
