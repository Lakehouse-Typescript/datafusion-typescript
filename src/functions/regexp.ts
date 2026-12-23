// Ported from Apache DataFusion (Apache-2.0).
import { DataType as D, Field, isBinary, isString, typeEquals, type DataType } from '../arrow/datatype.ts';
import { regexCoercion } from '../arrow/coercion.ts';
import { Scalar, Vector, type Datum } from '../arrow/vector.ts';
import { BinaryExpr } from '../logical/expr.ts';
import { execErr, planErr } from '../util/errors.ts';
import { RegexError, compileRegex, forEachMatch, isCostlyRegex, regexIsMatch, regexReplacer } from '../util/regex.ts';
import { allScalar } from './kernels.ts';
import { sig, signature, type TypeSignature } from './signature.ts';
import { STR, astral, cells, charCount, charIndex, mapBound, mapLeaf, type Int } from './string.ts';
import type { FunctionDoc, ScalarFunction } from './types.ts';

const SECTION = 'Regular Expression Functions';
const PATTERN_NOTE = 'Patterns use the syntax of the Rust regex crate.';
const doc = (description: string, syntax: string, example: string): FunctionDoc => ({ description: `${description} ${PATTERN_NOTE}`, syntax, example, section: SECTION });

function compile(name: string, pattern: string, flags = ''): RegExp {
  refuseGlobal(name, flags);
  try { return compileRegex(pattern, flags); } catch (e) {
    if (e instanceof RegexError) throw execErr(`Regular expression did not compile: ${e.message}`);
    throw e;
  }
}

const TEXT = [D.Utf8View, D.LargeUtf8, D.Utf8];
/** Signatures for each text type, where 's' stands for the text type and 'i' for Int64. */
const each = (args: string, text: readonly DataType[] = TEXT): TypeSignature[] => text.map((t) => sig.exact(...[...args].map((a) => (a === 's' ? t : D.Int64))));

const refuseGlobal = (name: string, flags: string): void => { if (flags.includes('g')) throw planErr(`${name}() does not support the "global" option`); };
/** Makes null flags count as none, and refuses `g` even in rows that have nothing to match. */
function plainFlags(name: string, args: readonly Datum[]): Datum[] {
  const f = args[2];
  if (!f) return [...args];
  const at = cells(f), flags = Array.from({ length: f instanceof Scalar ? 1 : f.length }, (_, i) => (at(i) as string | null) ?? '');
  for (const x of flags) refuseGlobal(name, x);
  return [args[0]!, args[1]!, f instanceof Scalar ? new Scalar(f.type, flags[0]!) : new Vector(f.type.kind === 'Dictionary' ? f.type.value : f.type, flags.length, flags)];
}
/** What follows character `start` (from 1), or null when `start` is beyond the end. */
function tail(s: string, start: Int): string | null {
  if (start === 1) return s;
  const from = charIndex(s, Number(start) - 1);
  return from === s.length && start > charCount(s) + 1 ? null : s.slice(from);
}

const count = (pattern: string, start: Int = 1, flags?: string): ((s: string) => number) => {
  const re = compile('regexp_count', pattern, flags);
  return (s) => {
    if (start < 1) throw execErr('regexp_count() requires start to be 1 based');
    const rest = tail(s, start);
    let n = 0;
    if (rest !== null) forEachMatch(re, rest, 0, () => { n++; });
    return n;
  };
};
const instr = (pattern: string, start: Int = 1, n: Int = 1, flags?: string, group: Int = 0): ((s: string) => number) => {
  let re: RegExp | null = null;
  return (s) => {
    re ??= compile('regexp_instr', pattern, flags);
    if (start < 1) throw execErr('regexp_instr() requires start to be 1-based');
    if (n < 1) throw execErr('N must be 1 or greater');
    const rest = tail(s, start), g = Number(group);
    let left = Number(n), at = -1;
    if (rest === null) return 0;
    forEachMatch(re, rest, 0, (m) => {
      if (--left > 0) return true;
      at = g > 0 ? m.indices![g]?.[0] ?? -1 : m.index;
      return false;
    }, g > 0);
    if (at < 0) return 0;
    at += s.length - rest.length;
    return (astral(s) ? charCount(s.slice(0, at)) : at) + 1;
  };
};
const like = (pattern: string, flags?: string): ((s: string) => boolean) => {
  const re = compile('regexp_like', pattern, flags);
  return pattern === '' ? () => true : (s) => regexIsMatch(re, s);
};

/** The groups of the first match, or the whole match when there are none. Groups that took no part are left out. */
const match = (pattern: string, flags?: string): ((s: string) => string[] | null) => {
  const re = compile('regexp_match', pattern, flags);
  return (s) => {
    const m = re.exec(s);
    return m === null ? null : m.length === 1 ? [m[0]] : m.slice(1).filter((g) => g !== undefined);
  };
};
function matchRows(args: readonly Datum[], n: number, t: DataType): Vector {
  const [value, pattern, flags] = args.map(cells), constant = args[0] instanceof Vector && allScalar(args.slice(1)), offsets = new Int32Array(n + 1), valid = new Uint8Array(n), items: string[] = [];
  let run: ((s: string) => string[] | null) | null = null;
  for (let i = 0; i < n; i++) {
    const s = value!(i), p = pattern!(i);
    if (p !== null && (s !== null || constant)) {
      if (run === null || !constant) run = match(p as string, flags ? (flags(i) as string) : '');
      const found = s === null ? null : run(s as string);
      if (found !== null) { valid[i] = 1; for (const x of found) items.push(x); }
    }
    offsets[i + 1] = items.length;
  }
  return Vector.list(t, offsets, new Vector((t as { item: Field }).item.type, items.length, items), valid.includes(0) ? valid : null);
}

const replace = (pattern: string, replacement: string, flags: string = ''): ((s: string) => string) => {
  const re = compile('regexp_replace', pattern, flags.replaceAll('g', ''));
  // PostgreSQL writes groups as \1.
  return regexReplacer(re, replacement.replace(/\\{1,2}(\p{Nd}+)/gu, (_, d: string) => `\${${d}}`), flags.includes('g'));
};
const leaf = (t: DataType): DataType => (t.kind === 'Dictionary' ? t.value : t);
const replaceTypes = (types: readonly DataType[]): DataType[] => {
  if (types.length < 3 || types.length > 4) throw planErr(`regexp_replace expects 3 or 4 arguments, got ${types.length}`);
  const t = leaf(types[0]!), text = isString(t) || isBinary(t);
  const to = t.kind === 'Utf8' || t.kind === 'Binary' ? D.Utf8 : t.kind === 'LargeUtf8' || t.kind === 'LargeBinary' ? D.LargeUtf8 : D.Utf8View;
  return types.map((x, i) => (i === 0 && text ? mapLeaf(x, () => to) : to));
};

export const regexpFunctions: readonly ScalarFunction[] = [
  {
    name: 'regexp_count', signature: signature(sig.oneOf(sig.uniform(2, ...TEXT), ...each('ssi'), ...each('ssis'))), returnType: () => D.Int64,
    invoke: (args, ctx) => mapBound(args, ctx, count, 'all'),
    doc: doc('Counts the matches of a regular expression in a string, from character `start` on.', 'regexp_count(str, regexp[, start, flags])', "regexp_count('abcAbAbc', 'abc', 2, 'i') = 1"),
  },
  {
    name: 'regexp_instr', signature: signature(sig.oneOf(sig.uniform(2, ...TEXT), ...each('ssi'), ...each('ssii'), ...each('ssiis'), ...each('ssiisi'))), returnType: () => D.Int64,
    invoke: (args, ctx) => mapBound(args, ctx, instr),
    doc: doc('Gives the character position, from 1, of the `N`-th match of a regular expression (or of its group `subexpr`), or 0 when there is none.', 'regexp_instr(str, regexp[, start[, N[, flags[, subexpr]]]])', "regexp_instr('ABCDEF', 'C(.)(..)') = 3"),
  },
  {
    name: 'regexp_like', signature: signature(sig.oneOf(sig.coercible(STR, STR), sig.coercible(STR, STR, STR))),
    returnType: (a) => (a.types[0]!.kind === 'Null' ? D.Null : D.Boolean),
    invoke: (args, ctx) => mapBound(plainFlags('regexp_like', args), ctx, like),
    /** The operators know faster ways for simple patterns. */
    simplify([s, pattern, flags], info) {
      const f = flags === undefined ? '' : flags.kind === 'literal' && flags.value.type.kind === 'Utf8' ? flags.value.value : null, op = f === '' ? '~' : f === 'i' ? '~*' : null;
      if (op === null) return null;
      const a = info.typeOf(s!), b = info.typeOf(pattern!), t = regexCoercion(a, b);
      return t === null ? null : new BinaryExpr(typeEquals(a, t) ? s! : s!.cast(t), op, typeEquals(b, t) ? pattern! : pattern!.cast(t));
    },
    keepCall: ([s, pattern, flags]) => !s!.isNull && typeof pattern!.value === 'string' && !(typeof flags?.value === 'string' && flags.value.includes('g')) && isCostlyRegex(pattern!.value, (flags?.value as string | null | undefined) ?? ''),
    doc: doc('Tests whether a regular expression matches somewhere in a string.', 'regexp_like(str, regexp[, flags])', "regexp_like('Köln', '[a-zA-Z]ö[a-zA-Z]{2}') = true"),
  },
  {
    name: 'regexp_match', signature: signature(sig.oneOf(...each('ss', [D.Utf8View, D.Utf8, D.LargeUtf8]), ...each('sss', [D.Utf8View, D.Utf8, D.LargeUtf8]))),
    returnType: (a) => D.List(new Field('item', a.types[0]!, true)),
    invoke(args, ctx) {
      const all = plainFlags('regexp_match', args);
      return allScalar(all) ? Scalar.fromVector(matchRows(all, 1, ctx.returnType), 0) : matchRows(all, ctx.n, ctx.returnType);
    },
    doc: doc('Gives the capture groups of the first match of a regular expression as a list, or the whole match when it has no groups.', 'regexp_match(str, regexp[, flags])', "regexp_match('Köln', '[a-zA-Z]ö[a-zA-Z]{2}') = [Köln]"),
  },
  {
    name: 'regexp_replace', signature: signature(sig.userDefined), coerceTypes: replaceTypes,
    returnType: (a) => (a.types[0]!.kind === 'Dictionary' && a.scalars.slice(1).every((s) => s) ? a.types[0]! : leaf(a.types[0]!)),
    invoke: (args, ctx) => mapBound(args, ctx, replace, 'constants'),
    doc: doc('Replaces the first match of a regular expression, or every match with the flag `g`. The replacement may use groups as `\\1` or `${1}`.', 'regexp_replace(str, regexp, replacement[, flags])', "regexp_replace('foobarbaz', 'b(..)', 'X\\\\1Y', 'g') = 'fooXarYXazY'"),
  },
];
