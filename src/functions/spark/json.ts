/* `json_tuple`, which behaves as in Apache Spark. Ported from Apache DataFusion (Apache-2.0). JSON is read and written as serde_json does it. */
import { DataType as D, Field, type DataType, type StructType } from '../../arrow/datatype.ts';
import { Vector } from '../../arrow/vector.ts';
import { execErr } from '../../util/errors.ts';
import { ryuFloat } from '../../util/num.ts';
import { kernel } from '../array-math.ts';
import { allScalar } from '../kernels.ts';
import { sig, signature } from '../signature.ts';
import { cells } from '../string.ts';
import type { ScalarFunction } from '../types.ts';

/** Thrown for a text that is not JSON. */
const INVALID = Symbol('invalid JSON');
const MAX_DEPTH = 127, U64_MAX = 18446744073709551615n, I32_MAX = 2147483647;
const ESCAPES: Readonly<Record<string, string>> = { '"': '"', '\\': '\\', '/': '/', b: '\b', f: '\f', n: '\n', r: '\r', t: '\t' };
const NUMBER = /-?(0|[1-9]\d*)(?:\.(\d+))?(?:[eE]([+-]?\d+))?/y;

/** Reads one JSON text. Values come back in compact form, with members in the order of the text. */
class JsonReader {
  private readonly text: string;
  private at = 0;
  private depth = 0;
  constructor(text: string) { this.text = text; }

  /** Puts the members of an object that are asked for into `out`: strings as they are, other values as JSON, and null for `null`. False for anything else. */
  static members(text: string, places: ReadonlyMap<string, number>, out: (string | null)[]): boolean {
    const r = new JsonReader(text);
    try {
      if (r.space() !== 123) return false;
      r.object(false, (key) => {
        const c = r.space(), at = places.get(key), keep = at !== undefined, s = c === 34 ? r.string(keep) : r.value(keep);
        if (keep) out[at] = c === 110 ? null : s;
      });
      return Number.isNaN(r.space());
    } catch (e) { if (e === INVALID) return false; throw e; }
  }

  /** Skips white space and gives the next character, or NaN at the end. */
  private space(): number {
    for (;;) {
      const c = this.text.charCodeAt(this.at);
      if (c !== 32 && c !== 10 && c !== 13 && c !== 9) return c;
      this.at++;
    }
  }
  private enter(): void { this.at++; if (++this.depth > MAX_DEPTH) throw INVALID; }
  private word(s: string): string { if (!this.text.startsWith(s, this.at)) throw INVALID; this.at += s.length; return s; }

  /** Calls `member` in front of each value, with `keep` also with the key as JSON. */
  private object(keep: boolean, member: (key: string, quoted: string) => void): void {
    this.enter();
    if (this.space() === 125) this.at++;
    else for (;;) {
      if (this.space() !== 34) throw INVALID;
      const from = this.at, key = this.string(), quoted = keep ? this.quoted(key, from) : '';
      if (this.space() !== 58) throw INVALID;
      this.at++;
      member(key, quoted);
      if (this.next(125)) break;
    }
    this.depth--;
  }
  /** Whether the bracket ends here. Otherwise there must be a comma. */
  private next(close: number): boolean {
    const c = this.space();
    if (c !== close && c !== 44) throw INVALID;
    this.at++;
    return c === close;
  }
  /** Checks a value and, with `keep`, gives its compact form. */
  private value(keep: boolean): string {
    switch (this.space()) {
      case 34: { const from = this.at, s = this.string(keep); return keep ? this.quoted(s, from) : ''; }
      case 123: {
        // A repeated key keeps its place and takes the last value.
        let places: Map<string, number> | null = null;
        const keys: string[] = [], members: string[] = [];
        this.object(keep, (key, quoted) => {
          const s = this.value(keep);
          if (!keep) return;
          const before = keys.length < 20 ? keys.indexOf(key) : (places ??= new Map(keys.map((k, i) => [k, i]))).get(key) ?? -1;
          if (before < 0) { places?.set(key, keys.length); keys.push(key); members.push(`${quoted}:${s}`); } else members[before] = `${quoted}:${s}`;
        });
        return keep ? `{${members.join(',')}}` : '';
      }
      case 91: {
        let out = '';
        this.enter();
        if (this.space() === 93) this.at++;
        else for (;;) { const s = this.value(keep); if (keep) out += out === '' ? s : `,${s}`; if (this.next(93)) break; }
        this.depth--;
        return keep ? `[${out}]` : '';
      }
      case 116: return this.word('true');
      case 102: return this.word('false');
      case 110: return this.word('null');
      default: return this.number(keep);
    }
  }
  /** A string that began at `from` as JSON. Without escapes that is the text itself. */
  private quoted(s: string, from: number): string { return s.length === this.at - from - 2 ? this.text.slice(from, this.at) : JSON.stringify(s); }
  private string(keep = true): string {
    const { text } = this;
    let out = '', p = this.at + 1, from = p;
    for (;; p++) {
      const c = text.charCodeAt(p);
      if (c === 34) { this.at = p + 1; return !keep ? '' : out === '' ? text.slice(from, p) : out + text.slice(from, p); }
      if (!(c >= 32)) throw INVALID;
      if (c !== 92) continue;
      out += text.slice(from, p);
      const e = text[++p]!;
      if (e === 'u') {
        const unit = this.unit(p + 1);
        p += 4;
        // Halves of a character must come in pairs.
        if (unit >= 0xd800 && unit < 0xe000) {
          const low = unit < 0xdc00 && text.startsWith('\\u', p + 1) ? this.unit(p + 3) : 0;
          if (low < 0xdc00 || low > 0xdfff) throw INVALID;
          p += 6;
          out += String.fromCharCode(unit, low);
        } else out += String.fromCharCode(unit);
      } else if (e !== undefined && Object.hasOwn(ESCAPES, e)) out += ESCAPES[e]!;
      else throw INVALID;
      from = p + 1;
    }
  }
  private unit(p: number): number { const s = this.text.slice(p, p + 4); if (!/^[0-9a-fA-F]{4}$/.test(s)) throw INVALID; return parseInt(s, 16); }

  private number(keep: boolean): string {
    const { text } = this, from = this.at, digits = (at: number): number => { let p = at; for (let c = text.charCodeAt(p); c >= 48 && c <= 57;) c = text.charCodeAt(++p); return p; };
    // Most numbers need no second look: they are short and have no exponent, and no zero in front.
    const first = text.charCodeAt(from) === 45 ? from + 1 : from, dot = digits(first), end = text.charCodeAt(dot) === 46 ? digits(dot + 1) : dot, after = text.charCodeAt(end);
    if (dot > first && end - first < 16 && end !== dot + 1 && after !== 46 && (after | 32) !== 101 && text.charCodeAt(first) !== 48) {
      this.at = end;
      return !keep ? '' : end === dot ? text.slice(from, end) : ryuFloat(Number(text.slice(from, end)));
    }
    NUMBER.lastIndex = from;
    const found = NUMBER.exec(text);
    if (found === null) throw INVALID;
    const [all, whole, fraction, exponent] = found, negative = all.startsWith('-');
    this.at += all.length;
    // A digit after a leading zero, or a dot or exponent without digits.
    if (/[\d.eE]/.test(text[this.at] ?? '')) throw INVALID;
    if (fraction === undefined && exponent === undefined && all !== '-0' && (whole!.length < 19 || BigInt(whole!) <= (negative ? 9223372036854775808n : U64_MAX))) return all;
    const x = toFloat(whole!, fraction ?? '', exponent);
    if (x === null) throw INVALID;
    if (!keep) return '';
    const s = ryuFloat(negative ? -x : x), e = s.indexOf('e');
    return e < 0 || s[e + 1] === '-' ? s : `${s.slice(0, e + 1)}+${s.slice(e + 1)}`;
  }
}
/** The digits up to the first that would go over 64 bits, and the power of ten they are to be multiplied with. */
function significand(whole: string, fraction: string): [digits: bigint, exponent: number] {
  let digits = 0n, exponent = 0, full = false;
  for (const c of whole) { const more = digits * 10n + BigInt(c); full ||= more > U64_MAX; if (full) exponent++; else digits = more; }
  for (const c of fraction) { const more = digits * 10n + BigInt(c); if (more > U64_MAX) break; digits = more; exponent--; }
  return [digits, exponent];
}
/** Scales with one rounding of the digits and one of the power, so the last digit may differ from the nearest number. Null when it is too large. */
function toFloat(whole: string, fraction: string, written: string | undefined): number | null {
  const [digits, shift] = whole.length + fraction.length < 16 ? [Number(whole + fraction), -fraction.length] : significand(whole, fraction), given = Number(written ?? 0);
  if (Math.abs(given) > I32_MAX) return Number(digits) !== 0 && given > 0 ? null : 0;
  let x = Number(digits), exponent = Math.min(Math.max(shift + given, -I32_MAX - 1), I32_MAX);
  for (; x !== 0 && Math.abs(exponent) > 308; exponent += 308) { if (exponent > 0) return null; x /= 1e308; }
  if (x === 0) return 0;
  x = exponent >= 0 ? x * Number(`1e${exponent}`) : x / Number(`1e${-exponent}`);
  return x === Infinity ? null : x;
}

const tupleType = (n: number): DataType => {
  if (n < 2) throw execErr(`json_tuple requires at least 2 arguments (json_string, field1), got ${n}`);
  return D.Struct(Array.from({ length: n - 1 }, (_, i) => new Field(`c${i}`, D.Utf8, true)));
};
const jsonTuple: ScalarFunction = {
  name: 'json_tuple', signature: signature(sig.variadic(D.Utf8)), returnType: ({ types }) => tupleType(types.length), returnField: ({ fields }) => new Field('json_tuple', tupleType(fields.length), true),
  invoke: kernel(([json, ...names], n, { returnType }) => {
    const textAt = cells(json!), nameAt = names.map(cells), out = names.map(() => new Array<string | null>(n).fill(null)), valid = new Uint8Array(n), found = new Array<string | null>(names.length);
    const wantedAt = (i: number): (string | null)[] => nameAt.map((at) => at(i) as string | null), placesOf = (wanted: readonly (string | null)[]): Map<string, number> => new Map(wanted.flatMap((name, k) => (name === null ? [] : [[name, k]])));
    const fixed = allScalar(names) ? wantedAt(0) : null, fixedPlaces = fixed && placesOf(fixed);
    for (let i = 0; i < n; i++) {
      const s = textAt(i) as string | null;
      if (s === null) continue;
      const wanted = fixed ?? wantedAt(i), places = fixedPlaces ?? placesOf(wanted);
      found.fill(null);
      if (!JsonReader.members(s, places, found)) continue;
      valid[i] = 1;
      // A name may be there twice.
      for (let k = 0; k < wanted.length; k++) if (wanted[k] !== null) out[k]![i] = found[places.get(wanted[k]!)!]!;
    }
    return Vector.struct(returnType as StructType, out.map((col) => Vector.from(D.Utf8, col)), n, valid);
  }),
};
export const jsonFunctions: readonly ScalarFunction[] = [jsonTuple];
