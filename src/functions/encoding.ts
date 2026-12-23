// Ported from Apache DataFusion (Apache-2.0).
import { DataType as D, type DataType } from '../arrow/datatype.ts';
import { EMPTY_BYTES, Scalar, type Datum } from '../arrow/vector.ts';
import { execErr, notImpl, planErr } from '../util/errors.ts';
import { implicitly, native, sig, signature } from './signature.ts';
import { STR, mapValues } from './string.ts';
import type { ScalarFunction } from './types.ts';

type Encoding = 'base64' | 'base64pad' | 'hex';
function encodingOf(d: Datum): Encoding {
  if (!(d instanceof Scalar)) throw notImpl('Encoding must be a scalar; array specified encoding is not yet supported');
  const name = d.value;
  if (typeof name !== 'string') throw execErr('Encoding must be a non-null string');
  if (name !== 'base64' && name !== 'base64pad' && name !== 'hex') throw planErr(`There is no built-in encoding named '${name}', currently supported encodings are: base64, base64pad, hex`);
  return name;
}

const buffer = (b: Uint8Array): Buffer => Buffer.from(b.buffer, b.byteOffset, b.length);
const ENCODE: Readonly<Record<Encoding, (b: Uint8Array) => string>> = {
  base64: (b) => { const s = buffer(b).toString('base64'); return s.endsWith('==') ? s.slice(0, -2) : s.endsWith('=') ? s.slice(0, -1) : s; },
  base64pad: (b) => buffer(b).toString('base64'),
  hex: (b) => buffer(b).toString('hex'),
};

const BAD = 0xff, PAD = 61;
const table = (alphabet: string): Uint8Array => { const t = new Uint8Array(256).fill(BAD); [...alphabet].forEach((c, i) => { t[c.charCodeAt(0)] = i; }); return t; };
const BASE64 = table('ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/');
const HEX = table('0123456789abcdef');
'ABCDEF'.split('').forEach((c, i) => { HEX[c.charCodeAt(0)] = 10 + i; });

/** A byte as Rust's `Debug` shows it as a character. */
function showByte(b: number): string {
  const c = String.fromCharCode(b), named = { '\0': '\\0', '\t': '\\t', '\n': '\\n', '\r': '\\r', "'": "\\'", '\\': '\\\\' }[c];
  return `'${named ?? (b < 32 || (b >= 127 && b <= 160) || b === 173 ? `\\u{${b.toString(16)}}` : c)}'`;
}
/** Decodes base64 with or without padding. Bad input is reported the way the `base64` crate does. */
function decodeBase64(b: Uint8Array): Uint8Array {
  const n = b.length;
  if (n === 0) return EMPTY_BYTES;
  const symbol = (at: number): string => `Invalid symbol ${b[at]}, offset ${at}.`;
  if (n % 4 === 1 && b[n - 1] !== PAD && BASE64[b[n - 1]!] === BAD) throw symbol(n - 1);
  // The last group of up to four characters may hold padding.
  const whole = n - (n % 4 || 4), out = new Uint8Array((whole >> 2) * 3 + 3);
  let to = 0;
  for (let i = 0; i < whole; i += 4) {
    const w = BASE64[b[i]!]!, x = BASE64[b[i + 1]!]!, y = BASE64[b[i + 2]!]!, z = BASE64[b[i + 3]!]!;
    if ((w | x | y | z) > 63) throw symbol(i + [w, x, y, z].indexOf(BAD));
    out[to++] = (w << 2) | (x >> 4);
    out[to++] = (x << 4) | (y >> 2);
    out[to++] = (y << 6) | z;
  }
  let end = whole, bits = 0;
  for (let i = whole, pad = -1; i < n; i++) {
    if (b[i] === PAD) { if (i < whole + 2) throw symbol(i); if (pad < 0) pad = i; continue; }
    if (pad >= 0) throw symbol(pad);
    const v = BASE64[b[i]!]!;
    if (v === BAD) throw symbol(i);
    bits = (bits << 6) | v;
    end = i + 1;
  }
  const size = end - whole;
  if (size < 2) throw `Invalid input length: ${end}`;
  const extra = size === 4 ? 0 : size === 3 ? 2 : 4;
  if (bits & ((1 << extra) - 1)) {
    const last = b[end - 1]!;
    throw `Invalid last symbol 0x${last.toString(16).toUpperCase().padStart(2, '0')} (${showByte(last)}) at offset ${end - 1}, decoded as 0b${BASE64[last]!.toString(2).padStart(8, '0')}.`;
  }
  bits >>= extra;
  for (let k = size - 2; k >= 0; k--) out[to++] = bits >> (8 * k);
  return out.subarray(0, to);
}
function decodeHex(b: Uint8Array): Uint8Array {
  if (b.length % 2 === 1) throw 'Odd number of digits';
  const out = new Uint8Array(b.length / 2);
  for (let i = 0; i < out.length; i++) {
    const hi = HEX[b[2 * i]!]!, lo = HEX[b[2 * i + 1]!]!;
    if ((hi | lo) > 15) { const at = 2 * i + (hi === BAD ? 0 : 1); throw `Invalid character ${showByte(b[at]!)} at position ${at}`; }
    out[i] = (hi << 4) | lo;
  }
  return out;
}

const SIGNATURE = signature(sig.coercible(implicitly('Binary', [native.String], native.Binary), STR));
const large = (t: DataType): boolean => t.kind === 'LargeBinary';
const SECTION = 'Binary String Functions';

export const encodingFunctions: readonly ScalarFunction[] = [
  {
    name: 'encode', signature: SIGNATURE, returnType: (a) => (large(a.types[0]!) ? D.LargeUtf8 : D.Utf8),
    invoke: ([value, encoding], ctx) => mapValues(value!, ctx.returnType, ENCODE[encodingOf(encoding!)]),
    doc: { description: 'Encodes binary data as text. The formats are `base64` (without padding), `base64pad` and `hex`.', syntax: 'encode(expression, format)', example: "encode('Azure', 'hex') = '417a757265'", section: SECTION },
  },
  {
    name: 'decode', signature: SIGNATURE, returnType: (a) => (large(a.types[0]!) ? D.LargeBinary : D.Binary),
    invoke([value, encoding], ctx) {
      const name = encodingOf(encoding!), run = name === 'hex' ? decodeHex : decodeBase64;
      const where = value instanceof Scalar ? `value using ${name}: ` : `from ${name === 'hex' ? 'hex: ' : 'base64: DecodeError: '}`;
      return mapValues(value!, ctx.returnType, (b: Uint8Array) => { try { return run(b); } catch (e) { throw typeof e === 'string' ? execErr(`Failed to decode ${where}${e}`) : e; } });
    },
    doc: { description: 'Decodes text to binary data. The formats are `base64`, `base64pad` (both accept missing padding) and `hex`.', syntax: 'decode(expression, format)', example: "decode('417a757265', 'hex') = 'Azure'", section: SECTION },
  },
];
