// Keeping multiples of 2^1023 separately leaves room to add any two remainders.
const UNIT = 2 ** 1023;
const bits = new DataView(new ArrayBuffer(8));

/** Exact fallback for overflow and rounding boundaries. Express the total in units of 2^-1074,
 * divide, then round once to the nearest binary64 value, breaking ties toward even. */
function rounded(units: number, parts: number[], divisor: number): number {
  let total = BigInt(units) << 2097n;
  const hidden = 1n << 52n;
  for (const part of parts) {
    bits.setFloat64(0, Math.abs(part));
    const raw = bits.getBigUint64(0), exponent = raw >> 52n, fraction = raw & (hidden - 1n);
    const magnitude = exponent ? (hidden + fraction) << (exponent - 1n) : fraction;
    total += part < 0 ? -magnitude : magnitude;
  }
  const negative = total < 0n, magnitude = negative ? -total : total, count = BigInt(divisor);
  const shift = Math.max(0, (magnitude / count).toString(2).length - 53), step = count << BigInt(shift);
  let mantissa = magnitude / step;
  const twice = (magnitude % step) * 2n;
  if (twice > step || (twice === step && (mantissa & 1n))) mantissa++;
  const result = Number(mantissa) * 2 ** (shift - 1074);
  return negative ? -result : result;
}

/** Finite inputs only. Removing a row adds its opposite, including the bits lost to rounding on entry. */
export class WindowSum {
  private units = 0;
  private readonly parts: number[] = [];

  clear(): void { this.units = this.parts.length = 0; }

  add(x: number): void {
    if (Math.abs(x) >= UNIT) { const sign = Math.sign(x); this.units += sign; x -= sign * UNIT; }
    // FastTwoSum keeps the rounding error of each addition as a smaller, non-overlapping
    // term. The number of occupied bits is bounded by the exponent range, not the frame size.
    const parts = this.parts;
    let kept = 0;
    for (let i = 0; i < parts.length; i++) {
      let y = parts[i]!;
      if (Math.abs(y) > Math.abs(x)) { const tmp = x; x = y; y = tmp; }
      const sum = x + y, error = y - (sum - x);
      if (error !== 0) parts[kept++] = error;
      x = sum;
    }
    if (Math.abs(x) >= UNIT) { const sign = Math.sign(x); this.units += sign; x -= sign * UNIT; }
    if (x !== 0) parts[kept++] = x;
    if (kept < parts.length) parts.length = kept;
  }

  value(divisor: number): number {
    const parts = this.parts;
    if (this.units !== 0) return rounded(this.units, parts, divisor);
    if (parts.length <= 1) return (parts[0] ?? 0) / divisor;
    if (parts.length === 2 && divisor === 1) return parts[0]! + parts[1]!;
    const last = parts.length - 1, high = parts[last]!, q = high / divisor, magnitude = Math.abs(q);
    // Split q into 26 and 27 significant bits so both products with a 26-bit count
    // are exact. Use the fast result only when the correction rounds unambiguously.
    if (divisor < 2 ** 26 && magnitude >= 2 ** -900 && magnitude <= 2 ** 900) {
      const split = (2 ** 27 + 1) * q, upper = split - (split - q);
      let remainder = high - upper * divisor - (q - upper) * divisor;
      for (let i = 0; i < last; i++) remainder += parts[i]!;
      const correction = remainder / divisor, margin = magnitude * 2 ** -90;
      const lower = q + (correction - margin);
      if (lower === q + (correction + margin)) return lower;
    }
    return rounded(0, parts, divisor);
  }
}
