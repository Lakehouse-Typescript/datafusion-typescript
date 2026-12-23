export const MAX_SAFE = Number.MAX_SAFE_INTEGER;
export const MAX_SAFE_BIG = BigInt(MAX_SAFE);
export const I64_MAX = 9223372036854775807n;
export const I64_MIN = -9223372036854775808n;
export const U64_MAX = 18446744073709551615n;

/** Canonical raw integer: a `number` when exact, otherwise a `bigint`. Equal integers are always `===`. */
export const norm = (b: bigint): number | bigint => (b <= MAX_SAFE_BIG && b >= -MAX_SAFE_BIG ? Number(b) : b);

const pow10Cache: bigint[] = [1n];
export function pow10(n: number): bigint {
  for (let i = pow10Cache.length; i <= n; i++) pow10Cache.push(pow10Cache[i - 1]! * 10n);
  return pow10Cache[n]!;
}
const pow10Num: number[] = [];
for (let i = 0; i <= 22; i++) pow10Num.push(Number('1e' + i));
export const pow10n = (n: number): number => (n <= 22 ? pow10Num[n]! : Number('1e' + n));

/** Whether the digits `d` are all of `v`, not just the start of it. */
function isTie(v: number, d: string): boolean { const all = v.toExponential(60); return all.startsWith(d) && /^0*e/.test(all.slice(d.length)); }
/** Splits a finite float into shortest decimal digits and exponent: value = 0.d1d2d3... * 10^k. Halfway between two candidates, ryu takes the even digit and Rust itself the greater. */
function digits(v: number, f32: boolean, even = false): { d: string; k: number } {
  let s: string;
  if (f32) {
    s = '';
    for (let p = 1; p <= 9; p++) {
      s = v.toExponential(p - 1);
      if (Math.fround(Number(s)) !== v) continue;
      const more = v.toExponential(p), at = s.indexOf('e') - 1;
      if (even && more[more.indexOf('e') - 1] === '5' && Number(s[at]) % 2 === 1 && isTie(v, more.slice(0, more.indexOf('e')))) {
        const less = s.slice(0, at) + String(Number(s[at]) - 1) + s.slice(at + 1);
        if (Math.fround(Number(less)) === v) s = less;
      }
      break;
    }
  } else s = v.toExponential();
  const e = s.indexOf('e');
  let d = s.slice(0, e).replace('.', '');
  d = d.replace(/0+$/, '');
  if (d === '') d = '0';
  return { d, k: Number(s.slice(e + 1)) + 1 };
}

/** Rust's `Display` for floats: shortest round-trip digits, never an exponent. */
export function rustFloat(v: number, f32 = false): string {
  if (Number.isNaN(v)) return 'NaN';
  if (v === Infinity) return 'inf';
  if (v === -Infinity) return '-inf';
  if (v === 0) return Object.is(v, -0) ? '-0' : '0';
  if (!f32) {
    const s = String(v);
    if (!s.includes('e')) return s;
  }
  const neg = v < 0;
  const { d, k } = digits(Math.abs(v), f32);
  let out: string;
  if (k <= 0) out = '0.' + '0'.repeat(-k) + d;
  else if (k >= d.length) out = d + '0'.repeat(k - d.length);
  else out = d.slice(0, k) + '.' + d.slice(k);
  return neg ? '-' + out : out;
}

/** The `ryu` crate's pretty format, which arrow uses to turn floats into text: `1.0`, `1.5e-7`, `1e16`. */
export function ryuFloat(v: number, f32 = false): string {
  if (Number.isNaN(v)) return 'NaN';
  if (v === Infinity) return 'inf';
  if (v === -Infinity) return '-inf';
  if (v === 0) return Object.is(v, -0) ? '-0.0' : '0.0';
  const neg = v < 0, size = neg ? -v : v;
  // In this range JavaScript writes the same digits, also without an exponent.
  if (!f32 && size >= 1e-5 && size < 1e16) return Number.isInteger(v) ? `${v}.0` : String(v);
  const { d, k } = digits(size, f32, true);
  const n = d.length;
  const maxK = f32 ? 13 : 16;
  let out: string;
  if (n <= k && k <= maxK) out = d + '0'.repeat(k - n) + '.0';
  else if (0 < k && k <= maxK) out = d.slice(0, k) + '.' + d.slice(k);
  else if (-(f32 ? 6 : 5) < k && k <= 0) out = '0.' + '0'.repeat(-k) + d;
  else if (n === 1) out = `${d}e${k - 1}`;
  else out = `${d[0]}.${d.slice(1)}e${k - 1}`;
  return neg ? '-' + out : out;
}

/** Rust's `{:?}` for f64: like Display but keeps `.0`, and switches to exponents at 1e16 and below 1e-5. */
export function rustFloatDebug(v: number, f32 = false): string {
  if (!Number.isFinite(v)) return rustFloat(v, f32);
  const a = Math.abs(v);
  if (a !== 0 && (a >= 1e16 || a < 1e-5)) {
    const { d, k } = digits(a, f32);
    return `${v < 0 ? '-' : ''}${d.length === 1 ? d : `${d[0]}.${d.slice(1)}`}e${k - 1}`;
  }
  const s = rustFloat(v, f32);
  return s.includes('.') ? s : s + '.0';
}

/** Text form of a decimal's unscaled value. */
export function formatDecimal(v: number | bigint, scale: number): string {
  let s = v.toString();
  if (scale === 0) return s;
  if (scale < 0) return v == 0 ? '0' : s + '0'.repeat(-scale);
  let neg = false;
  if (s.charCodeAt(0) === 45) { neg = true; s = s.slice(1); }
  if (s.length <= scale) s = '0'.repeat(scale - s.length + 1) + s;
  const p = s.length - scale;
  return `${neg ? '-' : ''}${s.slice(0, p)}.${s.slice(p)}`;
}

const INT_RE = /^[ \t\n\r\f]*([+-]?\d+)[ \t\n\r\f]*$/;
/** Parses an integer the way arrow does; null when the text is not an integer. */
export function parseInteger(s: string): number | bigint | null {
  const m = INT_RE.exec(s);
  if (!m) return null;
  const t = m[1]!;
  if (t.length <= 15) return Number(t) + 0;
  return norm(BigInt(t.charCodeAt(0) === 43 ? t.slice(1) : t));
}

const FLOAT_RE = /^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$/;
/* JavaScript does not say which sign the NaN of a computation has. A NaN written with a minus sign therefore carries bits of its own. */
const NAN_BITS = new DataView(new ArrayBuffer(8)), NEGATIVE_NAN_HIGH = 0xfffde000;
NAN_BITS.setUint32(0, NEGATIVE_NAN_HIGH);
export const NEGATIVE_NAN = NAN_BITS.getFloat64(0);
/** Orders two numbers of which one or both are NaN: `-NaN` is less than everything, `NaN` greater. */
export function cmpNaN(a: number, b: number): number { return nanRank(a) - nanRank(b); }
function nanRank(v: number): number {
  if (!Number.isNaN(v)) return 0;
  NAN_BITS.setFloat64(0, v);
  return NAN_BITS.getUint32(0) === NEGATIVE_NAN_HIGH ? -1 : 1;
}
export function parseFloatStrict(str: string): number | null {
  const s = str.trim();
  if (FLOAT_RE.test(s)) return Number(s);
  const l = s.toLowerCase();
  switch (l) {
    case 'nan': case '+nan': return NaN;
    case '-nan': return NEGATIVE_NAN;
    case 'inf': case '+inf': case 'infinity': case '+infinity': return Infinity;
    case '-inf': case '-infinity': return -Infinity;
    default: return null;
  }
}

/** Rounds half away from zero, as arrow does when it drops decimal digits. */
export function divRoundHalfUp(v: bigint, div: bigint): bigint {
  const q = v / div, r = v % div;
  const half = div / 2n;
  return r >= half ? q + 1n : r <= -half ? q - 1n : q;
}

const DEC_RE = /^\s*([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?\s*$/;
/** Parses decimal text into an unscaled integer, rounding half up. Null if malformed, undefined if it needs more than `precision` digits. */
export function parseDecimal(s: string, precision: number, scale: number): number | bigint | null | undefined {
  const m = DEC_RE.exec(s);
  if (!m || (!m[2] && !m[3])) return null;
  const neg = m[1] === '-';
  const int = m[2] ?? '', frac = m[3] ?? '';
  const exp = m[4] ? Number(m[4]) : 0;
  const all = int + frac;
  const shift = scale - frac.length + exp;
  let v: bigint;
  if (shift >= 0) {
    if (all.length < 16 && shift < 16 && all.length + shift < 16) {
      const n = Number(all) * pow10n(shift);
      if (precision < 16 && n >= pow10n(precision)) return undefined;
      return neg ? -n + 0 : n;
    }
    const stripped = all.replace(/^0+/, '');
    if (stripped === '') return 0;
    if (stripped.length + shift > 80) return undefined;
    v = BigInt(stripped) * pow10(shift);
  } else {
    const cut = all.length + shift;
    const digit = cut < 0 ? 0 : cut === 0 ? all.charCodeAt(0) - 48 : all.charCodeAt(cut) - 48;
    v = cut <= 0 ? 0n : BigInt(all.slice(0, cut));
    if (digit >= 5) v += 1n;
  }
  if (v >= pow10(precision)) return undefined;
  return norm(neg ? -v : v);
}

/** Decimal unscaled value to the nearest double. */
export function decimalToFloat(v: number | bigint, scale: number): number {
  if (typeof v === 'number') {
    if (scale <= 22 && scale >= 0) return v / pow10n(scale);
    return Number(`${v}e${-scale}`);
  }
  return Number(`${v}e${-scale}`);
}

/** Rust's `powi`: repeated squaring, so results differ from `**` in the last digits. */
export function powi(base: number, n: number, f32 = false): number {
  const r = f32 ? Math.fround : (v: number): number => v;
  let e = Math.abs(n), b = base, out = 1;
  for (;;) {
    if (e % 2 === 1) out = r(out * b);
    e = Math.floor(e / 2);
    if (e === 0) break;
    b = r(b * b);
  }
  return n < 0 ? r(1 / out) : out;
}
/** Powers of ten as Rust computes them, which are not the closest doubles above 10 ** 22. */
const TENS = Array.from({ length: 77 }, (_, i) => powi(10, i));
/** Double to a decimal's unscaled value, rounding half away from zero; null when out of range. */
export function floatToDecimal(f: number, precision: number, scale: number): number | bigint | null {
  if (!Number.isFinite(f)) return null;
  const m = f * (scale >= 0 ? TENS[scale]! : 1 / TENS[-scale]!);
  const r = m < 0 ? -Math.round(-m) : Math.round(m);
  if (Math.abs(r) <= MAX_SAFE) return precision < 16 && Math.abs(r) >= pow10n(precision) ? null : r + 0;
  if (!Number.isFinite(r)) return null;
  const b = BigInt(r);
  return (b < 0n ? -b : b) >= pow10(precision) ? null : b;
}

const f16buf = new Float32Array(1);
const f16int = new Uint32Array(f16buf.buffer);
/** Rounds to the nearest half-precision value. */
export function f16round(v: number): number {
  if (!Number.isFinite(v) || v === 0) return v;
  const a = Math.abs(v);
  if (a >= 65520) return v < 0 ? -Infinity : Infinity;
  const e = Math.max(Math.floor(Math.log2(a)), -14);
  const ulp = 2 ** (e - 10);
  const q = a / ulp;
  let r = Math.floor(q);
  const d = q - r;
  if (d > 0.5 || (d === 0.5 && r % 2 === 1)) r++;
  const out = r * ulp;
  return v < 0 ? -out : out;
}
export function f16ToBits(v: number): number {
  f16buf[0] = f16round(v);
  const x = f16int[0]!;
  const sign = (x >>> 16) & 0x8000;
  if (Number.isNaN(v)) return 0x7e00;
  const a = Math.abs(f16buf[0]!);
  if (a === Infinity) return sign | 0x7c00;
  if (a < 2 ** -14) return sign | Math.round(a / 2 ** -24);
  return sign | ((((x >>> 23) & 0xff) - 112) << 10) | ((x >>> 13) & 0x3ff);
}
export function f16FromBits(b: number): number {
  const s = b & 0x8000 ? -1 : 1, e = (b >> 10) & 31, m = b & 0x3ff;
  if (e === 31) return m ? NaN : s * Infinity;
  return e === 0 ? s * m * 2 ** -24 : s * (1 + m / 1024) * 2 ** (e - 15);
}
/** Rust prints a half-precision value as the single-precision number it equals. */
export const rustF16 = (v: number): string => rustFloat(v, true);
