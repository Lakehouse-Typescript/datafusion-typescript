/** Floating point arithmetic rounded towards one side, and stepping to neighbouring floats. */

const F64 = new Float64Array(1), U64 = new BigUint64Array(F64.buffer);
const F32 = new Float32Array(1), U32 = new Uint32Array(F32.buffer);
export const F32_MAX = 3.4028234663852886e38;
const F32_TINY = 1.401298464324817e-45;
const SIGN64 = 1n << 63n;

/** The bit pattern of a float, moved so that larger floats have larger keys. */
export function floatOrderKey(v: number, f32: boolean): bigint {
  if (f32) { F32[0] = v; const b = U32[0]!; return BigInt(b >= 0x80000000 ? ~b >>> 0 : b + 0x80000000); }
  F64[0] = v;
  const b = U64[0]!;
  return b & SIGN64 ? BigInt.asUintN(64, ~b) : b | SIGN64;
}

/** The float next to a non-zero finite `v`, away from zero or towards it. */
function step(v: number, away: boolean, f32: boolean): number {
  if (f32) { F32[0] = v; U32[0] = U32[0]! + (away ? 1 : -1); return F32[0]!; }
  F64[0] = v;
  U64[0] = U64[0]! + (away ? 1n : -1n);
  return F64[0]!;
}
/** Next larger float; -0.0 and 0.0 count as two neighbours. */
export function nextUp(v: number, f32 = false): number {
  if (v !== v || v === Infinity) return v;
  if (v === 0) return Object.is(v, -0) ? 0 : f32 ? F32_TINY : Number.MIN_VALUE;
  return step(v, v > 0, f32);
}
/** Next smaller float; -0.0 and 0.0 count as two neighbours. */
export const nextDown = (v: number, f32 = false): number => -nextUp(-v, f32);

/** Splits a finite float into an integer and a power of two. */
function split(v: number): [bigint, number] {
  F64[0] = v;
  const b = U64[0]!, exp = Number((b >> 52n) & 0x7ffn), frac = b & 0xfffffffffffffn;
  const m = exp === 0 ? frac : frac | (1n << 52n);
  return [v < 0 ? -m : m, (exp || 1) - 1075];
}
const signOf = (v: bigint): number => (v > 0n ? 1 : v < 0n ? -1 : 0);
/** Sign of the exact sum of integers scaled by powers of two. */
function sumSign(terms: readonly (readonly [bigint, number])[]): number {
  const e = Math.min(...terms.map((t) => t[1]));
  return signOf(terms.reduce((s, [m, x]) => s + (m << BigInt(x - e)), 0n));
}
/** How the exact result of `a op b` compares to `r`. */
function exactSign(op: '+' | '-' | '*' | '/', a: number, b: number, r: number): number {
  const [ma, ea] = split(a), [mb, eb] = split(b), [mr, er] = split(-r);
  switch (op) {
    case '+': return sumSign([[ma, ea], [mb, eb], [mr, er]]);
    case '-': return sumSign([[ma, ea], [-mb, eb], [mr, er]]);
    case '*': return sumSign([[ma * mb, ea + eb], [mr, er]]);
    case '/': return sumSign([[ma, ea], [mr * mb, er + eb]]) * (b < 0 ? -1 : 1);
  }
}

/** `a op b` rounded up or down instead of to the nearest float. */
export function roundTowards(op: '+' | '-' | '*' | '/', a: number, b: number, up: boolean, f32: boolean): number {
  const near = op === '+' ? a + b : op === '-' ? a - b : op === '*' ? a * b : a / b;
  const r = f32 ? Math.fround(near) : near;
  if (!Number.isFinite(a) || !Number.isFinite(b) || r !== r || (op === '/' && b === 0)) return r;
  if (r === Infinity || r === -Infinity) return r > 0 === up ? r : (f32 ? F32_MAX : Number.MAX_VALUE) * Math.sign(r);
  const s = exactSign(op, a, b, r);
  // A sum that cancels out is -0.0 when rounding down.
  if (s === 0) return r === 0 && (op === '+' || op === '-') && !Object.is(a, op === '-' ? -b : b) ? (up ? 0 : -0) : r;
  if (s > 0 !== up) return r;
  if (r === 0) return up ? nextUp(0, f32) : -nextUp(0, f32);
  return up ? nextUp(r, f32) : nextDown(r, f32);
}
