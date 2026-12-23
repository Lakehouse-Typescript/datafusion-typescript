/*
 * Elementary functions as in the GNU C library, whose results `Math.*` often misses in the last digit.
 *
 * exp, log, log2 and pow give the library's results bit for bit, as it computes them on processors with fused
 * multiply-add. They follow the Arm Optimized Routines, Copyright (c) 2018-2019 Arm Limited (MIT). So do expm1, log1p,
 * log10, sinh, cosh and tanh, which follow fdlibm: Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
 * Developed at SunPro, a Sun Microsystems, Inc. business. Permission to use, copy, modify, and distribute this software
 * is freely granted, provided that this notice is preserved.
 *
 * sin, cos, tan, asin, acos, atan and atan2 return the closest double. So does the library, except for one or two
 * results in a thousand.
 */
import { LOG2_INVERSES, LOG_INVERSES, POW_INVERSES, atanTable, expTable, logTable, reduceExactly, sineTable } from './libm-tables.ts';

// ------------------------------------------------------------------------------------------------- pieces of a double

const F = new Float64Array(1), U = new Uint32Array(F.buffer), LEAST = 2 ** -1022;
/** The upper half of the bits, as a signed number. */
const high = (x: number): number => { F[0] = x; return U[1]! | 0; };
/** 2 ** (i - 1074). */
const TWO = new Float64Array(2098);
for (let i = 0, x = 5e-324; i < TWO.length; i++, x *= 2) TWO[i] = x;
/** What rounding took from the product `p` of `a` and `b`. */
function rest(a: number, b: number, p: number): number {
  const s = 134217729 * a, a1 = s - (s - a), a2 = a - a1, t = 134217729 * b, b1 = t - (t - b), b2 = b - b1;
  return a2 * b2 - (p - a1 * b1 - a2 * b1 - a1 * b2);
}
/** a * b + c rounded once, if nothing overflows or underflows. */
function fma(a: number, b: number, c: number): number {
  const p = a * b, e = rest(a, b, p), u = c + e, v = u - c, ul = c - (u - v) + (e - v), h = p + u, w = h - p, hl = p - (h - w) + (u - w), s = hl + ul, y = h + s * 1.000000000000001;
  return y === h + s * 0.999999999999999 ? y : h + toOdd(s, hl, ul);
}
/** The sum `s` of `a` and `b`, moved to an odd number if it was rounded, so that rounding again does no harm. */
function toOdd(s: number, a: number, b: number): number {
  const x = s - a, lost = a - (s - x) + (b - x);
  F[0] = s;
  if (lost !== 0 && (U[0]! & 1) === 0) { if (lost > 0 === s > 0) U[0]!++; else if (U[0]!-- === 0) U[1]!--; }
  return F[0]!;
}

/*
 * Most functions compute a double and a small correction, without fused operations. If adding the correction gives the same
 * after moving it by more than it can be off, that is the result. Otherwise the library's operations are repeated.
 */

// ----------------------------------------------------------------------------------------------------------- exp, pow

const EXP = expTable(), EXP_HEAD = EXP.head, EXP_TAIL = EXP.tail;
const STEPS = 184.6649652337873, SHIFT = 2 ** 52 * 1.5, STEP_HI = -0.005415212348111709, STEP_LO = -1.2864023111638346e-14;
const E2 = 0.49999999999996786, E3 = 0.16666666666665886, E4 = 0.0416666808410674, E5 = 0.008333335853059549, EXP_DOUBT = 2.6e-18;
/** exp(x + tail). */
function expFused(x: number, tail: number): number {
  if (!(x > -746)) return x !== x ? x : 0;
  if (x > 710) return Infinity;
  if (Math.abs(x) < 2 ** -54) return 1 + x;
  const k = fma(STEPS, x, SHIFT) - SHIFT, i = k & 127, e = k >> 7, r = fma(k, STEP_LO, fma(k, STEP_HI, x)) + tail, r2 = r * r, h = EXP_HEAD[i]!;
  const t = fma(r2 * r2, fma(r, E5, E4), fma(r2, fma(r, E3, E2), EXP_TAIL[i]! + r));
  if (e > 0) return fma(h, t, h) * TWO[e + 1073]! * 2;
  // Compilers do not fuse the last step where the result may be subnormal.
  if (e > -1022) return (x > -512 ? fma(h, t, h) : h + h * t) * TWO[e + 1074]!;
  // Subnormal results have fewer bits to round to.
  const s = h * TWO[e + 2096]!, y = s + s * t, sum = 1 + y;
  return (y >= 1 ? y : sum + (1 - sum + y + (s - y + s * t)) - 1) * LEAST;
}
export function exp(x: number): number {
  if (!(x > -708 && x < 709)) return expFused(x, 0);
  const k = x * STEPS + SHIFT - SHIFT, i = k & 127, r = x + k * STEP_HI + k * STEP_LO, r2 = r * r, h = EXP_HEAD[i]!;
  const l = h * (EXP_TAIL[i]! + r + r2 * (E2 + r * E3) + r2 * r2 * (E4 + r * E5)), y = h + (l - EXP_DOUBT);
  return y === h + (l + EXP_DOUBT) ? y * TWO[(k >> 7) + 1074]! : expFused(x, 0);
}

const LN2_HI = 0.6931471805598903, LN2_LO = 5.497923018708371e-14, POW_LOG = logTable(POW_INVERSES, 43), POW_HEAD = POW_LOG.head, POW_TAIL = POW_LOG.tail;
const P1 = -0.6666666666666679, P2 = 0.5000000000000007, P3 = 0.7999999995323976, P4 = -0.6666666663487739, P5 = -1.142909628459501, P6 = 1.0000415263675542;
/** x ** y for positive x and y not 0, both finite. */
function powFused(x: number, y: number): number {
  const down = x < LEAST ? 52 : 0, v = down > 0 ? x * 2 ** 52 : x, t = high(v) - 0x3fe69555, i = (t >> 13) & 127, k = (t >> 20) - down;
  const r = fma(v * TWO[1074 - (t >> 20)]!, POW_INVERSES[i]!, -1), a = k * LN2_HI + POW_HEAD[i]!, b = a + r, ar = -0.5 * r, ar2 = r * ar, h = b + ar2;
  const l = fma(r * ar2, fma(ar2, fma(ar2, fma(r, P6, P5), fma(r, P4, P3)), fma(r, P2, P1)), fma(k, LN2_LO, POW_TAIL[i]!) + (a - b + r) + fma(ar, r, -ar2) + (b - h + ar2));
  const lh = h + l, p = y * lh;
  return Math.abs(p) < 1000 ? expFused(p, fma(y, h - lh + l, fma(y, lh, -p))) : p > 0 ? Infinity : 0;
}
export function pow(x: number, y: number): number {
  if (!(x >= LEAST && x < Infinity && y !== 0 && Math.abs(y) < 2 ** 500)) return powEdge(x, y);
  const t = high(x) - 0x3fe69555, i = (t >> 13) & 127, k = t >> 20, z = x * TWO[1074 - k]!, z1 = Math.fround(z), c = POW_INVERSES[i]!;
  const r1 = z1 * c - 1, r2 = (z - z1) * c, r = r1 + r2, a = k * LN2_HI + POW_HEAD[i]!, b = a + r, ar = -0.5 * r, ar2 = r * ar, ar1 = -0.5 * r1, sq = r1 * ar1, h = b + sq;
  const l = k * LN2_LO + POW_TAIL[i]! + (a - b + r) + r2 * (ar + ar1) + (b - h + sq) + r * ar2 * (P1 + r * P2 + ar2 * (P3 + r * P4 + ar2 * (P5 + r * P6)));
  const lh = h + l, p = y * lh;
  if (!(p > -708 && p < 709)) return powFused(x, y);
  const n = p * STEPS + SHIFT - SHIFT, j = n & 127, s = p + n * STEP_HI + n * STEP_LO + (y * (h - lh + l) + rest(y, lh, p)), s2 = s * s, f = EXP_HEAD[j]!;
  const m = f * (EXP_TAIL[j]! + s + s2 * (E2 + s * E3) + s2 * s2 * (E4 + s * E5)), doubt = EXP_DOUBT + Math.abs(p) * 2 ** -66 + Math.abs(y) * 2 ** -75, u = f + (m - doubt);
  return u === f + (m + doubt) ? u * TWO[(n >> 7) + 1074]! : powFused(x, y);
}
function powEdge(x: number, y: number): number {
  if (y === 0 || x === 1 || (x === -1 && (y === Infinity || y === -Infinity))) return 1;
  if (x === 0 || !Number.isFinite(x) || !Number.isFinite(y)) return x ** y;
  if (x > 0) return powFused(x, y);
  return y !== Math.trunc(y) ? NaN : y % 2 === 0 ? pow(-x, y) : -pow(-x, y);
}

// --------------------------------------------------------------------------------------------------------- logarithms

const LOG_HEAD = logTable(LOG_INVERSES, 43).head, LOG_C1 = LOG_INVERSES.map(Math.fround), LOG_C2 = LOG_INVERSES.map((c) => c - Math.fround(c));
const A0 = -0.5000000000000001, A1 = 0.33333333331825593, A2 = -0.2499999999622955, A3 = 0.20000304511814496, A4 = -0.16667054827627667, LOG_DOUBT = 2 ** -66;
const B1 = 0.3333333333333352, B2 = -0.24999999999998432, B3 = 0.19999999999320328, B4 = -0.16666666669929706, B5 = 0.14285715076560868;
const B6 = -0.12499997863982555, B7 = 0.11110712032936046, B8 = -0.10000486757818193, B9 = 0.09181994006195467, B10 = -0.08328363062289341;
/** The logarithm of 0, infinity and what has none. */
const noLog = (x: number): number => (x === 0 ? -Infinity : x > 0 ? x : NaN);
function logNear1(x: number): number {
  const r = x - 1, r2 = r * r, r3 = r * r2, w = r * 2 ** 27, r1 = r + w - w, half = -0.5 * (r - r1), sq = r1 * r1 * -0.5, h = r + sq, e = r - h + sq;
  const l = e + half * (r1 + r) + r3 * (B1 + r * B2 + r2 * B3 + r3 * (B4 + r * B5 + r2 * B6 + r3 * (B7 + r * B8 + r2 * B9 + r3 * B10))), doubt = Math.abs(r3) * 2 ** -52, y = h + (l - doubt);
  if (y === h + (l + doubt)) return y;
  const p = fma(r3, fma(r3, fma(r3, B10, fma(r2, B9, fma(r, B8, B7))), fma(r2, B6, fma(r, B5, B4))), fma(r2, B3, fma(r, B2, B1)));
  return fma(r3, p, fma(half, r1 + r, e)) + h;
}
/** log(x / 2 ** down) for x that is not subnormal. */
function logOf(x: number, down: number): number {
  const t = high(x) - 0x3fe60000, i = (t >> 13) & 127, k = (t >> 20) - down, z = x * TWO[1074 - (t >> 20)]!, z1 = Math.fround(z), z2 = z - z1, c1 = LOG_C1[i]!, c2 = LOG_C2[i]!;
  const r = z1 * c1 - 1 + (z1 * c2 + z2 * c1 + z2 * c2), w = k * LN2_HI + LOG_HEAD[i]!, h = w + r, r2 = r * r;
  const l = w - h + r + k * LN2_LO + r2 * A0 + r * r2 * (A1 + r * A2 + r2 * (A3 + r * A4)), y = h + (l - LOG_DOUBT);
  if (y === h + (l + LOG_DOUBT)) return y;
  const s = fma(z, LOG_INVERSES[i]!, -1), g = w + s, s2 = s * s;
  return fma(s * s2, fma(s2, fma(s, A4, A3), fma(s, A2, A1)), fma(s2, A0, fma(k, LN2_LO, w - g + s))) + g;
}
export function log(x: number): number {
  if (x >= 0.9375 && x < 1.064697265625) return logNear1(x);
  return x >= LEAST && x < Infinity ? logOf(x, 0) : x > 0 && x < 1 ? logOf(x * 2 ** 52, 52) : noLog(x);
}

const LOG2 = logTable(LOG2_INVERSES, 42, true), LOG2_HEAD = LOG2.head, LOG2_C1 = LOG2_INVERSES.map(Math.fround), LOG2_C2 = LOG2_INVERSES.map((c) => c - Math.fround(c));
/** 1 / ln(2), the first part also as a sum of numbers with few bits. */
const IL = 1.4426950407214463, IL_LO = 1.6751713164886512e-10, IL1 = Math.fround(IL), IL2 = IL - IL1;
const C0 = -0.7213475204444882, C1 = 0.4808983469629985, C2 = -0.36067375954075914, C3 = 0.2885390073180969, C4 = -0.2404693555628422, C5 = 0.2061202382173603;
const D0 = -0.7213475204444817, D1 = 0.48089834696298744, D2 = -0.360673760222145, D3 = 0.2885390081805197, D4 = -0.24044917405728863;
const D5 = 0.2060992861022954, D6 = -0.18033596705327856, D7 = 0.1603032746063156, D8 = -0.14483316576701266, D9 = 0.13046826811283835;
/** What rounding took from `p`, the product of `r` and `IL`. */
const restOfIL = (r: number, p: number): number => { const r1 = Math.fround(r), r2 = r - r1; return r1 * IL1 - p + r1 * IL2 + r2 * IL1 + r2 * IL2; };
function log2Near1(x: number): number {
  const r = x - 1, h = r * IL, l = r * IL_LO + restOfIL(r, h), r2 = r * r, r4 = r2 * r2, p = r2 * (D0 + r * D1), y = h + p;
  const c = l + (h - y + p) + r4 * (D2 + r * D3 + r2 * (D4 + r * D5) + r4 * (D6 + r * D7 + r2 * (D8 + r * D9))), doubt = r2 * 2 ** -52, z = y + (c - doubt);
  if (z === y + (c + doubt)) return z;
  const q = fma(r, D1, D0), s = fma(r2, q, h), e = fma(r, IL_LO, fma(r, IL, -h)) + fma(r2, q, h - s);
  return s + fma(r4, fma(r4, fma(r2, fma(r, D9, D8), fma(r, D7, D6)), fma(r2, fma(r, D5, D4), fma(r, D3, D2))), e);
}
/** log2(x / 2 ** down) for x that is not subnormal. */
function log2Of(x: number, down: number): number {
  const t = high(x) - 0x3fe60000, i = (t >> 14) & 63, k = (t >> 20) - down, z = x * TWO[1074 - (t >> 20)]!, z1 = Math.fround(z), z2 = z - z1, c1 = LOG2_C1[i]!, c2 = LOG2_C2[i]!;
  const r = z1 * c1 - 1 + (z1 * c2 + z2 * c1 + z2 * c2), p = r * IL, w = k + LOG2_HEAD[i]!, h = w + p, r2 = r * r;
  const l = w - h + p + (r * IL_LO + restOfIL(r, p)) + r2 * (C0 + r * C1 + r2 * (C2 + r * C3) + r2 * r2 * (C4 + r * C5)), y = h + (l - LOG_DOUBT);
  if (y === h + (l + LOG_DOUBT)) return y;
  const s = fma(z, LOG2_INVERSES[i]!, -1), q = s * IL, g = w + q, s2 = s * s;
  return fma(s2, fma(s2 * s2, fma(s, C5, C4), fma(s2, fma(s, C3, C2), fma(s, C1, C0))), w - g + q + fma(s, IL_LO, fma(s, IL, -q))) + g;
}
export function log2(x: number): number {
  if (x >= 0.9576029777526855 && x < 1.0442743301391602) return log2Near1(x);
  return x >= LEAST && x < Infinity ? log2Of(x, 0) : x > 0 && x < 1 ? log2Of(x * 2 ** 52, 52) : noLog(x);
}

const LOG10_2_HI = 0.30102999566361177, LOG10_2_LO = 3.694239077158931e-13, IL10 = 0.4342944819032518;
export function log10(x: number): number {
  if (!(x > 0 && x < Infinity)) return noLog(x);
  const down = x < LEAST ? 54 : 0, v = down > 0 ? x * 2 ** 54 : x, k = (high(v) >> 20) - 1023, n = k - down < 0 ? k + 1 : k, y = n - down;
  return y * LOG10_2_LO + IL10 * log(v * TWO[1074 - n]!) + y * LOG10_2_HI;
}

// ---------------------------------------------------------------------------------- expm1, log1p, hyperbolic functions

const FD_LN2_HI = 0.6931471803691238, FD_LN2_LO = 1.9082149292705877e-10, IL2N = 1.4426950408889634;
const Q1 = -0.03333333333333313, Q2 = 0.0015873015872548146, Q3 = -7.93650757867488e-5, Q4 = 4.008217827329362e-6, Q5 = -2.0109921818362437e-7;
export function expm1(x0: number): number {
  const a = Math.abs(x0);
  if (!(a < 38.81622314453125) && !(x0 > 0 && x0 <= 709.782712893384)) return x0 > 0 ? Infinity : x0 < 0 ? -1 : x0;
  if (a < 2 ** -54) return x0;
  let x = x0, k = 0, c = 0;
  if (a >= 0.3465735912322998) {
    k = a < 1.0397205352783203 ? (x < 0 ? -1 : 1) : Math.trunc(fma(IL2N, x, x < 0 ? -0.5 : 0.5));
    const h = x - k * FD_LN2_HI, l = k * FD_LN2_LO;
    x = h - l;
    c = h - x - l;
  }
  const half = 0.5 * x, s = x * half, s2 = s * s, r = fma(s2 * s2, fma(s, Q5, Q4), fma(s2, fma(s, Q3, Q2), fma(s, Q1, 1))), t = fma(-r, half, 3), e = s * ((r - t) / fma(-x, t, 6));
  if (k === 0) return x - fma(x, e, -s);
  const d = fma(x, e - c, -c) - s;
  if (k === -1) return 0.5 * (x - d) - 0.5;
  if (k === 1) return x < -0.25 ? -2 * (d - (x + 0.5)) : 1 + 2 * (x - d);
  if (k <= -2 || k > 56) return (1 - (d - x)) * TWO[k + 1073]! * 2 - 1;
  const down = TWO[1074 - k]!;
  return (k < 20 ? 1 - down - (d - x) : x - (d + down) + 1) * TWO[k + 1074]!;
}
const L1 = 0.6666666666666735, L2 = 0.3999999999940942, L3 = 0.2857142874366239, L4 = 0.22222198432149784, L5 = 0.1818357216161805, L6 = 0.15313837699209373, L7 = 0.14798198605116586;
export function log1p(x: number): number {
  if (!(x > -1 && x < Infinity)) return x === -1 ? -Infinity : x > 0 ? x : NaN;
  const a = Math.abs(x);
  if (a < 2 ** -29) return a < 2 ** -54 ? x : fma(-(x * x), 0.5, x);
  let k = 0, f = x, c = 0, near1 = false;
  if (x >= 0.4142136573791504 || x <= -0.2928934097290039) {
    const u = x < 2 ** 53 ? 1 + x : x, bits = high(u), m = bits & 0xfffff, up = m < 0x6a09e;
    k = (bits >> 20) - 1023;
    if (x < 2 ** 53) c = (k > 0 ? 1 - (u - x) : x - (u - 1)) / u;
    if (!up) k++;
    f = u * TWO[1074 - k]! - 1;
    near1 = m === 0 || m > 0xffffc;
  }
  const half = 0.5 * f * f;
  if (near1) {
    if (f === 0) return k * FD_LN2_HI + fma(k, FD_LN2_LO, c);
    return k * FD_LN2_HI - (half * fma(-0.6666666666666666, f, 1) - fma(k, FD_LN2_LO, c) - f);
  }
  const s = f / (2 + f), z = s * s, z2 = z * z, z4 = z2 * z2, r = fma(z4 * z2, fma(z, L7, L6), fma(z4, fma(z, L5, L4), fma(z, L1, z2 * fma(z, L3, L2)))), t = s * (half + r);
  return k === 0 ? f - (half - t) : k * FD_LN2_HI - (half - (t + fma(k, FD_LN2_LO, c)) - f);
}
export function sinh(x: number): number {
  const a = Math.abs(x), half = x < 0 ? -0.5 : 0.5;
  if (a < 22) {
    if (a < 2 ** -28) return x;
    const t = expm1(a);
    return half * (a < 1 ? 2 * t - (t * t) / (t + 1) : t + t / (t + 1));
  }
  return byHalves(a, half);
}
export function cosh(x: number): number {
  const a = Math.abs(x);
  if (a < 0.3465735912322998) { const t = expm1(a), w = 1 + t; return 1 + (t * t) / (w + w); }
  if (a < 22) { const t = exp(a); return 0.5 * t + 0.5 / t; }
  return byHalves(a, 0.5);
}
/** exp(a) * half, also where exp(a) alone overflows. */
function byHalves(a: number, half: number): number {
  if (a < 709.7822265625) return half * exp(a);
  const w = exp(0.5 * a);
  return a > 710.4758600739439 ? half * Infinity : half * w * w;
}
export function tanh(x: number): number {
  const a = Math.abs(x);
  if (!(a >= 2 ** -55)) return x;
  const t = a < 1 ? expm1(-2 * a) : a < 22 ? expm1(2 * a) : 0, y = a < 1 ? -t / (t + 2) : a < 22 ? 1 - 2 / (t + 2) : 1;
  return x < 0 ? -y : y;
}
export function asinh(x: number): number {
  const a = Math.abs(x);
  if (!(a >= 2 ** -28 && a < Infinity)) return x;
  const t = a * a, y = a >= 268435712 ? log(a) + Math.LN2 : a >= 2.000001907348633 ? log(2 * a + 1 / (Math.sqrt(t + 1) + a)) : log1p(a + t / (1 + Math.sqrt(1 + t)));
  return x < 0 ? -y : y;
}
export function acosh(x: number): number {
  if (!(x >= 1)) return NaN;
  if (x >= 2 ** 28) return log(x) + Math.LN2;
  const t = x - 1;
  return x > 2 ? log(2 * x - 1 / (x + Math.sqrt(x * x - 1))) : log1p(t + Math.sqrt(2 * t + t * t));
}
/** The formula of Rust's standard library, which does not call the C library here. */
export const atanh = (x: number): number => 0.5 * log1p((2 * x) / (1 - x));

// ---------------------------------------------------------------------------------------------------------- cbrt, hypot

/** Rounded correctly, as by Rust's standard library, which does not call the C library here. */
export function cbrt(x: number): number {
  const a = Math.abs(x);
  if (!(a > 0 && a < Infinity)) return x;
  if (a < 2 ** -900) return cbrt(x * 2 ** 300) * 2 ** -100;
  if (a > 2 ** 900) return cbrt(x * 2 ** -300) * 2 ** 100;
  // One step of Newton's method with an exact cube.
  const y = Math.cbrt(x), q = y * y, c = q * y;
  return y + (x - c - rest(q, y, c) - rest(y, y, q) * y) / (3 * q);
}
/** Follows C. F. Borges, "An Improved Algorithm for hypot(a,b)". */
function hypotOf(x: number, y: number): number {
  const h = Math.sqrt(x * x + y * y), near = h <= 2 * y, d = h - (near ? y : x);
  const e = near ? x * (2 * d - x) + (d - 2 * (x - y)) * d : 2 * d * (x - 2 * y) + ((4 * d - y) * y + d * d);
  return h - e / (2 * h);
}
export function hypot(a: number, b: number): number {
  const p = Math.abs(a), q = Math.abs(b), x = p < q ? q : p, y = p < q ? p : q;
  if (!(x < Infinity && y < Infinity)) return p === Infinity || q === Infinity ? Infinity : NaN;
  if (y <= x * 2 ** -54) return x + y;
  if (x > 2 ** 511) return hypotOf(x * 2 ** -600, y * 2 ** -600) * 2 ** 600;
  return y < 2 ** -459 ? hypotOf(x * 2 ** 600, y * 2 ** 600) * 2 ** -600 : hypotOf(x, y);
}

// ------------------------------------------------------------------------------------------------------- sin, cos, tan

const SIN = sineTable(), SIN_HEAD = SIN.head, SIN_TAIL = SIN.tail, SIN1 = SIN.front, SIN2 = SIN.back;
/** Pi / 64 is the sum of these. Products of the first two with whole numbers below 2 ** 26 are exact. */
const ANGLE1 = 0.04908738564699888, ANGLE2 = -4.34658364856233e-10, ANGLE3 = 1.9135106236677394e-18;
/** Where functions leave what they return in two parts. The third is a number of steps of pi / 64. */
export const R = new Float64Array(3);
/** Writes x = n * pi / 64 + r to `R`, with n modulo 128. */
export function reduce(x: number): void {
  const n = Math.round(x * 20.371832715762604), a = x - n * ANGLE1, b = n * ANGLE2, c = a - b, d = c - a, l = a - (c - d) - (b + d) - n * ANGLE3, r = c + l;
  if (!(Math.abs(x) < 3e6 && (Math.abs(r) > 1e-6 || n === 0))) { reduceExactly(x, R); return; }
  R[0] = r;
  R[1] = c - r + l;
  R[2] = n & 127;
}
/** Writes the sine of r + tail + i * pi / 64 to `R`, in two parts of which the first is the closest double. */
function sineOf(r: number, tail: number, i: number): void {
  const s = SIN_HEAD[i]!, c1 = SIN1[i + 32]!, c2 = SIN2[i + 32]!, r1 = Math.fround(r), q = r * r, p = c1 * r1, h = s + p;
  const l = s - h + p + (c1 * (r - r1) + (SIN_TAIL[i]! + c2 * r + c1 * tail + s * q * (-0.5 + q * (1 / 24 + q * (-1 / 720 + q / 40320))) + (c1 + c2) * r * q * (-1 / 6 + q * (1 / 120 - q / 5040)))), y = h + l;
  R[0] = y;
  R[1] = h - y + l;
}
export function sin(x: number): number {
  if (!(Math.abs(x) < Infinity)) return NaN;
  if (Math.abs(x) < 2 ** -27) return x;
  reduce(x);
  sineOf(R[0]!, R[1]!, R[2]!);
  return R[0]!;
}
export function cos(x: number): number {
  if (!(Math.abs(x) < Infinity)) return NaN;
  reduce(x);
  sineOf(R[0]!, R[1]!, (R[2]! + 32) & 127);
  return R[0]!;
}
export function tan(x: number): number {
  if (!(Math.abs(x) < Infinity)) return NaN;
  if (Math.abs(x) < 2 ** -27) return x;
  reduce(x);
  const r = R[0]!, tail = R[1]!, i = R[2]!;
  sineOf(r, tail, i);
  const s = R[0]!, sl = R[1]!;
  sineOf(r, tail, (i + 32) & 127);
  const c = R[0]!, cl = R[1]!, t = s / c, p = t * c;
  return t + (s - p - rest(t, c, p) + sl - t * cl) / c;
}

// ------------------------------------------------------------------------------------------------------ arc functions

const ATAN = atanTable(), ATAN_HEAD = ATAN.head, ATAN_TAIL = ATAN.tail, HALF_PI = 1.5707963267948966, HALF_PI_LO = 6.123233995736766e-17;
/** The angle whose tangent is (y + yl) / (x + xl), in two parts. 0 <= y <= x, up to rounding. */
function angle(y: number, yl: number, x: number, xl: number): void {
  // From the closest tangent k / 64: atan(y / x) = atan(c) + atan((y - c * x) / (x + c * y)).
  const k = Math.round((y / x) * 64), c = k / 64, s = 134217729 * x, x1 = s - (s - x), t = 134217729 * y, y1 = t - (t - y), p = c * x1, n0 = y - p, v = n0 - y, q = c * y1, d0 = x + q;
  const n1 = y - (n0 - v) - (p + v) - c * (x - x1) + (yl - c * xl), d1 = x - d0 + q + (c * (y - y1) + xl + c * yl), n = n0 + n1, m = n - n0, d = d0 + d1;
  const u = n / d, w = u * d, z = u * u, ul = (n - w - rest(u, d, w) + (n0 - (n - m) + (n1 - m)) - u * (d0 - d + d1)) / d, a = ATAN_HEAD[k]!, h = a + u;
  R[0] = h;
  R[1] = a - h + u + (ATAN_TAIL[k]! + ul + u * z * (-1 / 3 + z * (1 / 5 + z * (-1 / 7 + z * (1 / 9 - z / 11)))));
}
/** `turns` right angles plus or minus the angle in `R`. */
function add(turns: 0 | 1 | 2, sign: 1 | -1): number {
  const h = R[0]! * sign, l = R[1]! * sign, a = turns * HALF_PI, s = a + h;
  return s + (a - s + h + (turns * HALF_PI_LO + l));
}
export function atan(x: number): number {
  const a = Math.abs(x);
  if (!(a > 2 ** -27)) return x;
  if (a > 2 ** 60) return x > 0 ? HALF_PI : -HALF_PI;
  if (a <= 1) angle(a, 0, 1, 0); else angle(1, 0, a, 0);
  const y = a <= 1 ? add(0, 1) : add(1, -1);
  return x > 0 ? y : -y;
}
export function atan2(y: number, x: number): number {
  let a = Math.abs(y), b = Math.abs(x);
  if (!(a > 0 && b > 0 && a < Infinity && b < Infinity)) return Math.atan2(y, x);
  if (a > b * 2 ** 60) return y > 0 ? HALF_PI : -HALF_PI;
  if (b > a * 2 ** 60) return x > 0 ? y / x : y > 0 ? Math.PI : -Math.PI;
  const f = a > 2 ** 900 || b > 2 ** 900 ? 2 ** -200 : a < 2 ** -900 || b < 2 ** -900 ? 2 ** 200 : 1;
  a *= f;
  b *= f;
  if (a <= b) angle(a, 0, b, 0); else angle(b, 0, a, 0);
  const r = a <= b ? (x > 0 ? add(0, 1) : add(2, -1)) : add(1, x > 0 ? -1 : 1);
  return y > 0 ? r : -r;
}
/** Writes sqrt(1 - x * x) to `R`. */
function cofactor(x: number): void {
  const u = x * x, w = 1 - u, l = 1 - w - u - rest(x, x, u), s = Math.sqrt(w), p = s * s;
  R[0] = s;
  R[1] = (w - p - rest(s, s, p) + l) / (2 * s);
}
export function asin(x: number): number {
  const a = Math.abs(x);
  if (!(a > 2 ** -27)) return x;
  if (a >= 1) return a === 1 ? x * HALF_PI : NaN;
  cofactor(a);
  const c = R[0]!, cl = R[1]!;
  if (a <= c) angle(a, 0, c, cl); else angle(c, cl, a, 0);
  const y = a <= c ? add(0, 1) : add(1, -1);
  return x > 0 ? y : -y;
}
export function acos(x: number): number {
  const a = Math.abs(x);
  if (!(a < 1)) return x === 1 ? 0 : x === -1 ? Math.PI : NaN;
  cofactor(a);
  const c = R[0]!, cl = R[1]!;
  if (a <= c) angle(a, 0, c, cl); else angle(c, cl, a, 0);
  return a <= c ? add(1, x < 0 ? 1 : -1) : x < 0 ? add(2, -1) : add(0, 1);
}
