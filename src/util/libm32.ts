/*
 * Elementary functions of single-precision numbers as in the GNU C library. Arguments must be single-precision numbers.
 *
 * exp, log, log2, pow, sin and cos compute with doubles and round once. They follow the Arm Optimized Routines,
 * Copyright (c) 2017-2019 Arm Limited (MIT). The others round after every operation and follow fdlibm: Copyright (C) 1993
 * by Sun Microsystems, Inc. All rights reserved. Developed at SunPro, a Sun Microsystems, Inc. business. Permission to use,
 * copy, modify, and distribute this software is freely granted, provided that this notice is preserved.
 */
import { expTable } from './libm-tables.ts';
import { R, pow as powWide, reduce } from './libm.ts';

const f = Math.fround, F = new Float32Array(1), I = new Int32Array(F.buffer), LEAST = 2 ** -126;
const bits = (x: number): number => { F[0] = x; return I[0]!; };
/** `x` without its last 12 bits. */
const cut = (x: number): number => { F[0] = x; I[0]! &= ~0xfff; return F[0]!; };
/** a * b + c, rounded twice. */
const ma = (a: number, b: number, c: number): number => f(f(a * b) + c);
const list = (...v: number[]): Float64Array => Float64Array.from(v);

// ---------------------------------------------------------------------------------------------- exp, pow, logarithms

/** 2 ** (i / 32), and 2 ** (i - 200). */
const ROOTS = expTable().head.filter((_, i) => i % 4 === 0), TWO = Float64Array.from({ length: 400 }, (_, i) => 2 ** (i - 200));
/** 2 ** ((k + r) / 32) for whole numbers k and small r. */
function power(k: number, r: number): number {
  return f(((1.6938359250920212e-6 * r + 0.00023459809789509004) * (r * r) + (0.021660849396613134 * r + 1)) * (ROOTS[k & 31]! * TWO[(k >> 5) + 200]!));
}
export function exp(x: number): number {
  if (!(x > -104 && x < 89)) return x > 0 ? Infinity : x < 0 ? 0 : NaN;
  const z = 46.16624130844683 * x, k = Math.round(z);
  return power(k, z - k);
}

/** For 16 parts of [0.69921875, 1.3984375): inverses of numbers near the middle, and the logarithms of these numbers. */
const INVERSES = list(1.398907162146528, 1.3403141896637998, 1.286432210124115, 1.2367150214269895, 1.1906977166711752, 1.1479821020556429,
  1.1082251448272158, 1.0711297413057381, 1.036437278977283, 1, 0.9492859795739057, 0.8951049428609004,
  0.8476821620351103, 0.8050314851692001, 0.7664671008843108, 0.731428603316328);
const LN = list(-0.33569133332882284, -0.2929040563774074, -0.2518726580937369, -0.21245868807117255, -0.17453945183745634, -0.1380057072319758,
  -0.10275976698545139, -0.06871392447020525, -0.0357891387398228, 0, 0.05204517742929496, 0.11081431298787942,
  0.1652495223695143, 0.21687389031699977, 0.2659635028121397, 0.3127556664073557);
const LOG2 = list(-0.48430022186289673, -0.42257122959194704, -0.3633754347673556, -0.30651309567405577, -0.25180720160537634, -0.19910014943794563,
  -0.14825100623281615, -0.09913323807318392, -0.051632812977629436, 0, 0.07508531937943004, 0.15987125980713107,
  0.2384046664317681, 0.31288288605863257, 0.38370422656453185, 0.451211048935815);
/** The logarithm of 0, infinity and what has none. */
const noLog = (x: number): number => (x === 0 ? -Infinity : x > 0 ? x : NaN);
export function log(x: number): number {
  if (!(x > 0 && x < Infinity)) return noLog(x);
  const down = x < LEAST ? 23 : 0, t = bits(x * TWO[200 + down]!) - 0x3f330000, i = (t >> 19) & 15, k = (t >> 23) - down;
  const r = x * TWO[200 - k]! * INVERSES[i]! - 1, r2 = r * r;
  return f((-0.25089342214237154 * r2 + (0.333456765744066 * r - 0.4999997485802103)) * r2 + (LN[i]! + k * Math.LN2 + r));
}
export function log2(x: number): number {
  if (!(x > 0 && x < Infinity)) return noLog(x);
  const down = x < LEAST ? 23 : 0, t = bits(x * TWO[200 + down]!) - 0x3f330000, i = (t >> 19) & 15, k = (t >> 23) - down;
  const r = x * TWO[200 - k]! * INVERSES[i]! - 1, r2 = r * r;
  return f((-0.36051725506874704 * r2 + (0.4811247078767291 * r - 0.7213476299867769)) * r2 + (1.4426950186867042 * r + (LOG2[i]! + k)));
}
export function pow(x: number, y: number): number {
  if (!(x > 0 && x < Infinity && y !== 0 && Math.abs(y) < Infinity)) {
    if (!(x < 0 && x > -Infinity && y !== 0 && Number.isInteger(y))) return powWide(x, y);
    return y % 2 === 0 ? pow(-x, y) : -pow(-x, y);
  }
  const down = x < LEAST ? 23 : 0, t = bits(x * TWO[200 + down]!) - 0x3f330000, i = (t >> 19) & 15, k = (t >> 23) - down;
  const r = x * TWO[200 - k]! * INVERSES[i]! - 1, r2 = r * r;
  const p = y * ((0.288457581109214 * r - 0.36092606229713164) * (r2 * r2) + ((0.480898481472577 * r - 0.7213474675006291) * r2 + (1.4426950408774342 * r + (LOG2[i]! + k))));
  if (!(Math.abs(p) < 151)) return p > 0 ? Infinity : 0;
  const n = Math.round(p * 32);
  return power(n, p * 32 - n);
}
const LOG10_2_HI = f(0.30102920532), LOG10_2_LO = f(7.9034151668e-7), IL10 = f(0.43429449201);
export function log10(x: number): number {
  if (!(x > 0 && x < Infinity)) return noLog(x);
  const down = x < LEAST ? 25 : 0, e = (bits(x * TWO[200 + down]!) >> 23) - 127 - down, n = e < 0 ? e + 1 : e;
  return f(f(f(n * LOG10_2_LO) + f(IL10 * log(x * TWO[200 - n]!))) + f(n * LOG10_2_HI));
}

// ------------------------------------------------------------------------------------------------------- sin, cos, tan

/** The sine of a small angle, moved by `n` right angles. */
function sineOf(r: number, n: number): number {
  const q = r * r, q2 = q * q;
  const y = (n & 1) === 0
    ? r + r * q * -0.16666654943701084 + r * q2 * (0.008332178146138854 + q * -0.00019517298981385725)
    : 1 + q * -0.49999999725108224 + q2 * 0.041666623324344516 + q2 * q * (-0.001388676379437604 + q * 2.4390450703564542e-5);
  return f((n & 2) === 0 ? y : -y);
}
/** The closest number of right angles, whose rest is left in `R`. */
function rightAngles(x: number): number {
  if (Math.abs(x) < 120) {
    const n = Math.round(x * 0.6366197723675814);
    // Pi / 2 in two parts, the first with few digits so that the product is exact.
    R[0] = x - n * 1.5707963267950618 + n * 1.652011860642233e-13;
    return n;
  }
  reduce(x);
  const i = R[2]!, n = (i + (R[0]! < 0 ? 15 : 16)) >> 5;
  R[0] = R[0]! + (i - 32 * n) * 0.04908738521234052;
  return n;
}
export function sin(x: number): number {
  const a = Math.abs(x);
  if (!(a >= 2 ** -12 && a < Infinity)) return a === Infinity ? NaN : x;
  const n = a < 0.78125 ? 0 : rightAngles(x);
  return sineOf(n === 0 && a < 0.78125 ? x : R[0]!, n);
}
export function cos(x: number): number {
  const a = Math.abs(x);
  if (!(a >= 2 ** -12 && a < Infinity)) return a < 1 ? 1 : NaN;
  const n = a < 0.78125 ? 0 : rightAngles(x);
  return sineOf(n === 0 && a < 0.78125 ? x : R[0]!, n + 1);
}
const T0 = f(0.33333334327), T1 = f(0.13333334029), T2 = f(0.053968254477), T3 = f(0.02186948806), T4 = f(0.0088632395491), T5 = f(0.0035920790397), T6 = f(0.0014562094584);
const T7 = f(5.8804126456e-4), T8 = f(2.4646313977e-4), T9 = f(7.8179444245e-5), T10 = f(7.1407252108e-5), T11 = f(-1.8558637748e-5), T12 = f(2.5907305826e-5);
const QUARTER_PI = f(0.78539812565), QUARTER_PI_LO = f(3.7748947079e-8);
/** The tangent of x + y, or its negative inverse if `sign` is -1. */
function tangent(x0: number, y0: number, sign: 1 | -1): number {
  let x = x0, y = y0;
  if (Math.abs(x) < 2 ** -13) return sign === 1 ? x : f(-1 / x);
  const large = Math.abs(x) >= 0.6743354797363281, side = x < 0 ? -1 : 1;
  if (large) {
    x = f(f(QUARTER_PI - x * side) + f(QUARTER_PI_LO - y * side));
    y = 0;
    if (Math.abs(x) < 2 ** -13) return f(side * sign * f(1 - 2 * sign * x));
  }
  const z = f(x * x), w = f(z * z), s = f(z * x), p = ma(w, ma(w, ma(w, ma(w, ma(w, T11, T9), T7), T5), T3), T1), q = f(z * ma(w, ma(w, ma(w, ma(w, ma(w, T12, T10), T8), T6), T4), T2));
  const r = f(f(y + f(z * f(f(s * f(p + q)) + y))) + f(T0 * s)), t = f(x + r);
  if (large) return f(side * f(sign - f(2 * f(x - f(f(f(t * t) / f(t + sign)) - r)))));
  if (sign === 1) return t;
  const t1 = cut(t), a = f(-1 / t), a1 = cut(a);
  return f(a1 + f(a * f(f(1 + f(a1 * t1)) + f(a1 * f(r - f(t1 - x))))));
}
export function tan(x: number): number {
  const a = Math.abs(x);
  if (a <= QUARTER_PI) return tangent(x, 0, 1);
  if (!(a < Infinity)) return NaN;
  const n = rightAngles(x), rest = a < 120 ? x - n * (Math.PI / 2) : R[0]!, r = f(rest);
  return tangent(r, f(rest - r), (n & 1) === 0 ? 1 : -1);
}

// ------------------------------------------------------------------------------------------------------ arc functions

const HALF_PI_HI = f(1.57079637050628662109375), HALF_PI_LO = f(-4.37113900018624283e-8), ASIN0 = f(0.1666675248), ASIN1 = f(0.07495297643), ASIN2 = f(0.04547037598), ASIN3 = f(0.02417951451), ASIN4 = f(0.0421663088);
export function asin(x: number): number {
  const a = Math.abs(x);
  if (!(a >= 2 ** -27)) return x;
  if (a >= 1) return a === 1 ? f(f(x * HALF_PI_HI) + f(x * HALF_PI_LO)) : NaN;
  const t = a < 0.5 ? f(x * x) : f(f(1 - a) * 0.5), p = f(t * ma(t, ma(t, ma(t, ma(t, ASIN4, ASIN3), ASIN2), ASIN1), ASIN0));
  if (a < 0.5) return f(x + f(x * p));
  const s = f(Math.sqrt(t));
  let y: number;
  if (a >= 0.9750000238418579) y = f(HALF_PI_HI - f(f(2 * f(s + f(s * p))) - HALF_PI_LO));
  else {
    const w = cut(s), c = f(f(t - f(w * w)) / f(s + w));
    y = f(QUARTER - f(f(f(f(2 * s) * p) - f(HALF_PI_LO - f(2 * c))) - f(QUARTER - f(2 * w))));
  }
  return x > 0 ? y : -y;
}
const QUARTER = f(0.785398185253143310546875), PI_DOWN = f(3.1415925026), HALF_DOWN = f(1.5707962513), HALF_REST = f(7.5497894159e-8);
const PS0 = f(0.16666667163), PS1 = f(-0.32556581497), PS2 = f(0.20121252537), PS3 = f(-0.040055535734), PS4 = f(7.9153501429e-4), PS5 = f(3.4793309169e-5);
const QS1 = f(-2.4033949375), QS2 = f(2.0209457874), QS3 = f(-0.68828397989), QS4 = f(0.077038154006);
export function acos(x: number): number {
  const a = Math.abs(x);
  if (!(a < 1)) return x === 1 ? 0 : x === -1 ? f(PI_DOWN + f(2 * HALF_REST)) : NaN;
  if (a <= 2 ** -26) return f(HALF_DOWN + HALF_REST);
  const z = a < 0.5 ? f(x * x) : f(f(1 - a) * 0.5), r = f(f(z * ma(z, ma(z, ma(z, ma(z, ma(z, PS5, PS4), PS3), PS2), PS1), PS0)) / ma(z, ma(z, ma(z, ma(z, QS4, QS3), QS2), QS1), 1));
  if (a < 0.5) return f(HALF_DOWN - f(x - f(HALF_REST - f(x * r))));
  const s = f(Math.sqrt(z));
  if (x < 0) return f(PI_DOWN - f(2 * f(s + f(f(r * s) - HALF_REST))));
  const d = cut(s), c = f(f(z - f(d * d)) / f(s + d));
  return f(2 * f(d + f(f(r * s) + c)));
}
const AT0 = f(0.33333334327), AT1 = f(-0.20000000298), AT2 = f(0.14285714924), AT3 = f(-0.11111110449), AT4 = f(0.090908870101), AT5 = f(-0.076918758452);
const AT6 = f(0.066610731184), AT7 = f(-0.058335702866), AT8 = f(0.049768779427), AT9 = f(-0.036531571299), AT10 = f(0.016285819933);
/** Arc tangents of 1/2, 1, 3/2 and infinity. */
const ATAN_HI = list(0.46364760399, 0.78539812565, 0.98279368877, 1.5707962513).map(f), ATAN_LO = list(5.012158244e-9, 3.7748947079e-8, 3.447321717e-8, 7.5497894159e-8).map(f);
export function atan(x0: number): number {
  const a = Math.abs(x0);
  if (!(a >= 2 ** -29)) return x0;
  if (a >= 2 ** 25) return x0 > 0 ? f(ATAN_HI[3]! + ATAN_LO[3]!) : f(-ATAN_HI[3]! - ATAN_LO[3]!);
  const i = a < 0.4375 ? -1 : a < 0.6875 ? 0 : a < 1.1875 ? 1 : a < 2.4375 ? 2 : 3;
  const x = i < 0 ? x0 : i === 0 ? f(f(2 * a - 1) / f(2 + a)) : i === 1 ? f(f(a - 1) / f(a + 1)) : i === 2 ? f(f(a - 1.5) / f(1 + f(1.5 * a))) : f(-1 / a);
  const z = f(x * x), w = f(z * z), s = f(z * ma(w, ma(w, ma(w, ma(w, ma(w, AT10, AT8), AT6), AT4), AT2), AT0)), t = f(w * ma(w, ma(w, ma(w, ma(w, AT9, AT7), AT5), AT3), AT1)), p = f(x * f(s + t));
  if (i < 0) return f(x - p);
  const y = f(ATAN_HI[i]! - f(f(p - ATAN_LO[i]!) - x));
  return x0 < 0 ? -y : y;
}
const PI = f(Math.PI), PI_LO = f(-8.7422776573e-8);
export function atan2(y: number, x: number): number {
  if (x === 1) return atan(y);
  if (!(y !== 0 && x !== 0 && Math.abs(y) < Infinity && Math.abs(x) < Infinity)) return f(Math.atan2(y, x));
  const k = ((bits(y) & 0x7fffffff) - (bits(x) & 0x7fffffff)) >> 23, z = k > 60 ? f(HALF_PI_HI + f(0.5 * PI_LO)) : x < 0 && k < -60 ? 0 : atan(Math.abs(f(y / x))), r = x > 0 ? z : f(PI - f(z - PI_LO));
  return y > 0 ? r : -r;
}

// ---------------------------------------------------------------------------------- expm1, log1p, hyperbolic functions

const LN2_HI = f(0.69313812256), LN2_LO = f(9.0580006145e-6), IL2 = f(1.4426950216), Q1 = f(-0.033333335072), Q2 = f(0.0015873016091), Q3 = f(-7.936507609e-5), Q4 = f(4.0082177293e-6), Q5 = f(-2.0109921195e-7);
export function expm1(x0: number): number {
  const a = Math.abs(x0);
  if (!(a < 18.714973449707031) && !(x0 > 0 && x0 < 88.72283935546875)) return x0 > 0 ? Infinity : x0 < 0 ? -1 : x0;
  if (a < 2 ** -25) return x0;
  let x = x0, k = 0, c = 0;
  if (a > 0.3465735912322998) {
    k = a < 1.0397207736968994 ? (x < 0 ? -1 : 1) : Math.trunc(f(f(IL2 * x) + (x < 0 ? -0.5 : 0.5)));
    const h = f(x - f(k * LN2_HI)), l = f(k * LN2_LO);
    x = f(h - l);
    c = f(f(h - x) - l);
  }
  const half = f(0.5 * x), s = f(x * half), r = ma(s, ma(s, ma(s, ma(s, ma(s, Q5, Q4), Q3), Q2), Q1), 1), t = f(3 - f(r * half)), e = f(s * f(f(r - t) / f(6 - f(x * t))));
  if (k === 0) return f(x - f(f(x * e) - s));
  const d = f(f(f(x * f(e - c)) - c) - s);
  if (k === -1) return f(f(0.5 * f(x - d)) - 0.5);
  if (k === 1) return x < -0.25 ? f(-2 * f(d - f(x + 0.5))) : f(1 + f(2 * f(x - d)));
  const up = TWO[k + 200]!, down = TWO[200 - k]!;
  if (k <= -2 || k > 56) return f(f(f(1 - f(d - x)) * up) - 1);
  return f((k < 23 ? f(1 - down - f(d - x)) : f(f(x - f(d + down)) + 1)) * up);
}
const L1 = f(0.66666668653), L2 = f(0.40000000596), L3 = f(0.28571429849), L4 = f(0.22222198546), L5 = f(0.1818357259), L6 = f(0.15313838422), L7 = f(0.1479819864), TWO_THIRDS = f(0.66666666666666666);
export function log1p(x: number): number {
  if (!(x > -1 && x < Infinity)) return x === -1 ? -Infinity : x > 0 ? x : NaN;
  const a = Math.abs(x);
  if (a < 2 ** -29) return a < 2 ** -54 ? x : f(x - f(f(x * x) * 0.5));
  let k = 0, g = x, c = 0, near1 = false;
  if (x >= 0.4142138659954071 || x <= -0.2928933799266815) {
    const u = x < 2 ** 53 ? f(1 + x) : x, b = bits(u), m = b & 0x7fffff, up = m >= 0x3504f7;
    k = (b >> 23) - 127;
    if (x < 2 ** 53) c = f((k > 0 ? f(1 - f(u - x)) : f(x - f(u - 1))) / u);
    if (up) k++;
    g = f(u * TWO[200 - k]! - 1);
    near1 = m === 0 || m > 0x7ffffc;
  }
  const half = f(f(0.5 * g) * g), hi = f(k * LN2_HI), lo = f(f(k * LN2_LO) + c);
  if (near1) return g === 0 ? f(hi + lo) : f(hi - f(f(f(half * f(1 - f(TWO_THIRDS * g))) - lo) - g));
  const s = f(g / f(2 + g)), z = f(s * s), r = f(z * ma(z, ma(z, ma(z, ma(z, ma(z, ma(z, L7, L6), L5), L4), L3), L2), L1)), t = f(s * f(half + r));
  return k === 0 ? f(g - f(half - t)) : f(hi - f(f(half - f(t + lo)) - g));
}
export function sinh(x: number): number {
  const a = Math.abs(x), half = x < 0 ? -0.5 : 0.5;
  if (!(a >= 2 ** -28)) return x;
  if (a >= 22) return byHalves(a, half);
  const t = expm1(a), q = f(t + 1);
  return f(half * (a < 1 ? f(f(2 * t) - f(f(t * t) / q)) : f(t + f(t / q))));
}
export function cosh(x: number): number {
  const a = Math.abs(x);
  if (a < 0.3465735912322998) { const t = a < 2 ** -55 ? 0 : expm1(a), w = f(1 + t); return f(1 + f(f(t * t) / f(w + w))); }
  if (!(a < 22)) return byHalves(a, 0.5);
  const t = exp(a);
  return f(f(0.5 * t) + f(0.5 / t));
}
/** exp(a) * half, also where exp(a) alone overflows. */
function byHalves(a: number, half: number): number {
  if (a < 88.7216796875) return f(half * exp(a));
  const w = exp(f(0.5 * a));
  return a > 89.41598510742188 ? half * Infinity : f(f(half * w) * w);
}
export function tanh(x: number): number {
  const a = Math.abs(x);
  if (!(a >= 2 ** -55)) return x;
  const t = a < 1 ? expm1(f(-2 * a)) : a < 22 ? expm1(f(2 * a)) : 0, y = a < 1 ? f(-t / f(t + 2)) : a < 22 ? f(1 - f(2 / f(t + 2))) : 1;
  return x < 0 ? -y : y;
}
export function asinh(x: number): number {
  const a = Math.abs(x);
  if (!(a >= 2 ** -15 && a < Infinity)) return x;
  const t = f(a * a), y = a > 32768 ? f(log(a) + f(Math.LN2)) : a > 2 ? log(f(f(2 * a) + f(1 / f(f(Math.sqrt(f(t + 1))) + a)))) : log1p(f(a + f(t / f(1 + f(Math.sqrt(f(1 + t)))))));
  return x < 0 ? -y : y;
}
export function acosh(x: number): number {
  if (!(x >= 1)) return NaN;
  if (x >= 2 ** 28) return f(log(x) + f(Math.LN2));
  const t = f(x - 1);
  return x > 2 ? log(f(f(2 * x) - f(1 / f(x + f(Math.sqrt(f(f(x * x) - 1))))))) : log1p(f(t + f(Math.sqrt(f(f(2 * t) + f(t * t))))));
}
/** The formula of Rust's standard library, which does not call the C library here. */
export const atanh = (x: number): number => f(0.5 * log1p(f(f(2 * x) / f(1 - x))));

// ---------------------------------------------------------------------------------------------------------- cbrt, hypot

export const cbrt = (x: number): number => f(Math.cbrt(x));
export const hypot = (x: number, y: number): number => (Math.abs(x) === Infinity || Math.abs(y) === Infinity ? Infinity : f(Math.sqrt(x * x + y * y)));
