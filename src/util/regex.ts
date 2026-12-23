/*
 * Regular expressions in the syntax of Rust's `regex` crate, run by JavaScript's engine.
 *
 * The parser follows the crate's grammar and error texts, and writes an equivalent pattern for the `v` flag. A few patterns
 * would match differently that way, or take exponential time as `(a+)+$` does; they run on a matcher of our own instead (see
 * `Machine`). Rust guarantees linear time for all patterns. We do so only for nested repetitions, not for `(a|a)*$`.
 */

export class RegexError extends Error {}

interface Info {
  /** Group numbers by name. The groups themselves are unnamed, because JavaScript allows fewer names. */
  readonly names: ReadonlyMap<string, number>;
  readonly groups: number;
  readonly mayBeEmpty: boolean;
  /** Finds the matches when JavaScript's engine should not. */
  readonly machine: Machine | null;
  /** Variants of the expression for finding every match, with and without group positions. */
  global: RegExp | null;
  indexed: RegExp | null;
}
const infos = new WeakMap<RegExp, Info>();
const infoOf = (re: RegExp): Info => {
  const info = infos.get(re);
  if (!info) throw new Error('the pattern was not made by compileRegex');
  return info;
};
const globalOf = (re: RegExp, info: Info): RegExp => (info.global ??= new RegExp(re.source, `${re.flags}g`));
const cache = new Map<string, RegExp>();
const CACHE_SIZE = 512;

/**
 * Compiles a pattern, with `flags` as in `(?flags)`. Throws a `RegexError` with the text the Rust crate would give.
 * The result finds one match at a time from the start of a text; use `forEachMatch` for all of them.
 */
export function compileRegex(pattern: string, flags = ''): RegExp {
  const text = flags === '' ? pattern : `(?${flags})${pattern}`;
  let re = cache.get(text);
  if (re) return re;
  re = translate(text);
  if (cache.size >= CACHE_SIZE) cache.clear();
  cache.set(text, re);
  return re;
}
export const regexIsMatch = (re: RegExp, s: string): boolean => re.test(s);

function translate(text: string): RegExp {
  let p = new Parser(text), piece = p.parse();
  if (p.mixed || (p.folded && p.exact)) { p = new Parser(text, true); piece = p.parse(); }
  if (piece.cost > SIZE_LIMIT) throw tooBig();
  const flags = p.folded && !p.spellOut ? 'iv' : 'v';
  let re: RegExp;
  try {
    re = new RegExp(piece.src, flags);
    re.test('');
  } catch { throw tooBig(); }
  const machine = p.unlike || p.explosive ? new Machine(piece.node, flags, p.groups + 1) : null;
  infos.set(re, { names: new Map([...p.names].map(([k, v]) => [k, v.index])), groups: p.groups, mayBeEmpty: !piece.consumes, machine, global: null, indexed: null });
  if (machine !== null) {
    // `test` calls `exec`. Whether there is a match at all does not depend on the engine, so the fast one may tell.
    if (!p.explosive) { const fast = new RegExp(re); re.test = (s) => fast.test(s); }
    re.exec = (s) => machine.find(s, 0);
  }
  return re;
}
const SIZE_LIMIT = 10485760;
const tooBig = (): RegexError => new RegexError(`Compiled regex exceeds size limit of ${SIZE_LIMIT} bytes.`);
const PLANNING_LIMIT = 256 * 1024;
/** Whether a pattern takes Rust too much memory to be compiled while planning. A pattern with an error does not. */
export function isCostlyRegex(pattern: string, flags = ''): boolean {
  try { return new Parser(flags === '' ? pattern : `(?${flags})${pattern}`).parse().cost > PLANNING_LIMIT; } catch (e) { if (e instanceof RegexError) return false; throw e; }
}

/** The structure of a pattern made of text, ends, groups and alternatives only. */
export type RegexShape = 'start' | 'end' | 'empty' | { readonly text: string } | { readonly group: RegexShape | null } | { readonly all: readonly RegexShape[] } | { readonly any: readonly RegexShape[] };
/** The structure of a pattern as Rust's `regex-syntax` simplifies it, or null when it has any other parts. Throws a `RegexError` for a wrong pattern. */
export const regexShape = (pattern: string): RegexShape | null => shapeOf(new Parser(pattern).parse().node);
/** Whether the shape may match some text; an unknown one may. */
const hasText = (s: RegexShape | null): boolean =>
  s === null || (typeof s === 'object' && ('text' in s || ('group' in s ? hasText(s.group) : ('all' in s ? s.all : s.any).some(hasText))));
function shapeOf(n: Node): RegexShape | null {
  if ('set' in n) return n.char === undefined ? null : { text: n.char };
  if ('look' in n) return n.look === '^' ? 'start' : n.look === '$' ? 'end' : null;
  if ('group' in n) return { group: shapeOf(n.body) };
  if ('repeat' in n) {
    const s = shapeOf(n.repeat), once = !hasText(s), min = once ? Math.min(n.min, 1) : n.min, max = once ? Math.min(n.max, 1) : n.max;
    return max === 0 ? 'empty' : min === 1 && max === 1 ? s : null;
  }
  if ('any' in n) {
    const alts = n.any.map(shapeOf).flatMap((s): readonly (RegexShape | null)[] => (s !== null && typeof s === 'object' && 'any' in s ? s.any : [s]));
    if (alts.includes(null)) return null;
    const known = alts as RegexShape[], texts = known.map((s) => (typeof s === 'object' && 'text' in s ? s.text : ''));
    if (texts.every((t) => t !== '' && t.length === String.fromCodePoint(t.codePointAt(0)!).length)) return texts.every((t) => t === texts[0]) ? known[0]! : null;
    // A common first part is moved in front, which leaves something else than plain alternatives.
    const heads = known.map((s) => (typeof s === 'object' && 'all' in s ? JSON.stringify(s.all[0]) : null));
    return heads[0] !== null && heads.every((h) => h === heads[0]) ? null : { any: known };
  }
  const parts: RegexShape[] = [];
  for (const x of n.all) {
    const s = shapeOf(x);
    if (s === null) return null;
    for (const y of typeof s === 'object' && 'all' in s ? s.all : [s]) {
      const last = parts.at(-1);
      if (y === 'empty') continue;
      if (typeof y === 'object' && 'text' in y && typeof last === 'object' && 'text' in last) parts[parts.length - 1] = { text: last.text + y.text };
      else parts.push(y);
    }
  }
  return parts.length === 0 ? 'empty' : parts.length === 1 ? parts[0]! : { all: parts };
}

// ---- Searching and replacing ----

/**
 * Calls `each` for every match from `from` on until it returns false. As in Rust, an empty match right after the previous
 * match does not count. With `indices`, matches carry the positions of their groups.
 */
export function forEachMatch(re: RegExp, s: string, from: number, each: (m: RegExpExecArray) => boolean | void, indices = false): void {
  const info = infoOf(re), g = indices ? (info.indexed ??= new RegExp(re.source, `d${re.flags}g`)) : globalOf(re, info), machine = info.machine;
  const find = (i: number): RegExpExecArray | null => { if (machine !== null) return machine.find(s, i); g.lastIndex = i; return g.exec(s); };
  let at = from, last = -1;
  while (at <= s.length) {
    let m = find(at);
    if (m !== null && m[0] === '' && m.index === last) {
      at += s.codePointAt(at)! > 0xffff ? 2 : 1;
      if (at > s.length) return;
      m = find(at);
    }
    if (m === null || each(m) === false) return;
    at = last = m.index + m[0].length;
  }
}

/** Splits a replacement with `$1`, `$name`, `${name}` and `$$` into text and group numbers. Unknown groups are left out. */
function replacementParts(text: string, info: Info): (string | number)[] {
  const parts: (string | number)[] = [];
  let at = 0;
  for (const m of text.matchAll(/\$(?:(\$)|\{([^}]*)\}|(\w+))/g)) {
    if (m.index > at) parts.push(text.slice(at, m.index));
    at = m.index + m[0].length;
    if (m[1]) { parts.push('$'); continue; }
    const name = m[2] ?? m[3]!, group = /^\+?\d+$/.test(name) ? Number(name) : info.names.get(name);
    if (group !== undefined && group <= info.groups) parts.push(group);
  }
  if (at < text.length) parts.push(text.slice(at));
  return parts;
}
/** A function that replaces the first or every match of `re`, with a replacement in Rust's syntax. */
export function regexReplacer(re: RegExp, replacement: string, all: boolean): (s: string) => string {
  const info = infoOf(re), parts = replacementParts(replacement, info);
  if ((!all || !info.mayBeEmpty) && info.machine === null && info.groups < 100) {
    const by = parts.map((p) => (typeof p === 'string' ? p.replaceAll('$', '$$$$') : p === 0 ? '$&' : `$${String(p).padStart(2, '0')}`)).join('');
    const search = all ? globalOf(re, info) : re;
    return (s) => s.replace(search, by);
  }
  return (s) => {
    let out = '', at = 0;
    forEachMatch(re, s, 0, (m) => {
      out += s.slice(at, m.index);
      for (const p of parts) out += typeof p === 'string' ? p : m[p] ?? '';
      at = m.index + m[0].length;
      return all;
    });
    return at === 0 && out === '' ? s : out + s.slice(at);
  };
}

/** What a pattern means, for `Machine`. Sets and assertions are JavaScript sources. */
type Node = { readonly set: string; /** The only character in the set. */ readonly char?: string } | { readonly look: string } | { readonly all: readonly Node[] } | { readonly any: readonly Node[] }
  | { readonly group: number; readonly body: Node } | { readonly repeat: Node; readonly consumes: boolean; readonly min: number; readonly max: number; readonly lazy: boolean };
type Step = { test: (c: number) => boolean } | { look: RegExp } | { save: number } | { go: number[] } | null;
type Thread = readonly [pc: number, slots: readonly number[]];

/**
 * A matcher in the manner of Rust's `regex` (a Pike VM), in time linear in the text. It serves patterns with a repetition of
 * something that may be empty, where JavaScript refuses empty rounds; of a group that a round may skip, where JavaScript
 * forgets what the group matched before; or of another repetition with nothing fixed beside it, where JavaScript may try
 * every way to divide the text between the two.
 */
class Machine {
  private readonly steps: Step[] = [];
  private readonly flags: string;
  private readonly groups: number;
  constructor(node: Node, flags: string, groups: number) { this.flags = flags; this.groups = groups; this.add({ group: 0, body: node }); this.steps.push(null); }

  private add(n: Node): void {
    const p = this.steps;
    if ('set' in n) {
      const re = new RegExp(`^${n.set}$`, this.flags), seen = new Map<number, boolean>();
      p.push({ test: (c) => { let ok = seen.get(c); if (ok === undefined) seen.set(c, (ok = re.test(String.fromCodePoint(c)))); return ok; } });
    } else if ('look' in n) p.push({ look: new RegExp(n.look, `${this.flags}y`) });
    else if ('all' in n) for (const x of n.all) this.add(x);
    else if ('group' in n) { p.push({ save: 2 * n.group }); this.add(n.body); p.push({ save: 2 * n.group + 1 }); }
    else if ('any' in n) {
      const fork: number[] = [], ends: number[][] = [];
      p.push({ go: fork });
      for (const x of n.any) { fork.push(p.length); this.add(x); const end: number[] = []; ends.push(end); p.push({ go: end }); }
      for (const end of ends) end.push(p.length);
    } else {
      const { min, max, lazy } = n, exits: number[][] = [];
      const order = (go: number[], next: number, exit: number): void => { go.push(...(lazy ? [exit, next] : [next, exit])); };
      /** A choice between what follows and leaving the repetition. */
      const maybe = (): void => { const go: number[] = [p.length + 1]; exits.push(go); p.push({ go }); };
      if (max === Infinity && min === 0 && n.consumes) {
        const start = p.length;
        maybe();
        this.add(n.repeat);
        p.push({ go: [start] });
      } else if (max === Infinity) {
        for (let i = 1; i < min; i++) this.add(n.repeat);
        // A round that matched nothing ends the loop, which this order of steps takes care of.
        if (min === 0) maybe();
        const start = p.length, go: number[] = [];
        this.add(n.repeat);
        p.push({ go });
        order(go, start, p.length);
      } else {
        for (let i = 0; i < min; i++) this.add(n.repeat);
        for (let i = min; i < max; i++) { maybe(); this.add(n.repeat); }
      }
      for (const go of exits) order(go, go.pop()!, p.length);
    }
  }

  /** The first match at or after `from`. */
  find(s: string, from: number): RegExpExecArray | null {
    const steps = this.steps, seen = new Int32Array(steps.length).fill(-1);
    let now: Thread[] = [], found: readonly number[] | null = null;
    /** Adds the threads that `pc` leads to without reading a character, by priority. */
    const follow = (list: Thread[], pc: number, slots: readonly number[], at: number): void => {
      const stack: Thread[] = [[pc, slots]];
      for (let t; (t = stack.pop()); ) {
        const [i, saved] = t, step = steps[i]!;
        if (seen[i] === at) continue;
        seen[i] = at;
        if (step === null || 'test' in step) list.push(t);
        else if ('save' in step) { const copy = [...saved]; copy[step.save] = at; stack.push([i + 1, copy]); }
        else if ('look' in step) { step.look.lastIndex = at; if (step.look.test(s)) stack.push([i + 1, saved]); }
        else for (let k = step.go.length - 1; k >= 0; k--) stack.push([step.go[k]!, saved]);
      }
    };
    for (let at = from; ; ) {
      if (found === null) follow(now, 0, [], at);
      if (now.length === 0 && (found !== null || at >= s.length)) break;
      const c = at < s.length ? s.codePointAt(at)! : -1, after = at + (c > 0xffff ? 2 : 1), next: Thread[] = [];
      for (const [pc, slots] of now) {
        const step = steps[pc]!;
        if (step === null) { found = slots; break; }
        if (c >= 0 && 'test' in step && step.test(c)) follow(next, pc + 1, slots, after);
      }
      if (c < 0) break;
      now = next;
      at = after;
    }
    if (found === null) return null;
    const slots = found, indices = Array.from({ length: this.groups }, (_, g): [number, number] | undefined => (slots[2 * g + 1] === undefined ? undefined : [slots[2 * g]!, slots[2 * g + 1]!]));
    return Object.assign(indices.map((x) => x && s.slice(...x)), { index: slots[0]!, input: s, indices }) as unknown as RegExpExecArray;
  }
}

// ---- Character sets, written for the `v` flag ----

const ASCII_WORD = '[0-9A-Z_a-z]', WORD = '[\\p{Alphabetic}\\p{M}\\p{Nd}\\p{Pc}\\p{Join_Control}]';
const PERL: Readonly<Record<string, { set: string; ascii: string; cost: number }>> = {
  d: { set: '\\p{Nd}', ascii: '[0-9]', cost: 5125 }, s: { set: '\\p{White_Space}', ascii: '[\\t\\n\\v\\f\\r\\x20]', cost: 680 }, w: { set: WORD, ascii: ASCII_WORD, cost: 50171 },
};
const POSIX: Readonly<Record<string, string>> = {
  alnum: '0-9A-Za-z', alpha: 'A-Za-z', ascii: '\\x00-\\x7f', blank: '\\t\\x20', cntrl: '\\x00-\\x1f\\x7f', digit: '0-9', graph: '\\x21-\\x7e', lower: 'a-z',
  print: '\\x20-\\x7e', punct: '\\x21-\\x2f\\x3a-\\x40\\x5b-\\x60\\x7b-\\x7e', space: '\\t\\n\\v\\f\\r\\x20', upper: 'A-Z', word: '0-9A-Z_a-z', xdigit: '0-9A-Fa-f',
};
const inSet = (cp: number): string => ((cp >= 48 && cp <= 57) || (cp >= 65 && cp <= 90) || (cp >= 97 && cp <= 122) ? String.fromCharCode(cp) : `\\u{${cp.toString(16)}}`);
const negate = (set: string): string => (set.startsWith('\\p') ? `\\P${set.slice(2)}` : set.startsWith('\\P') ? `\\p${set.slice(2)}` : `[^${set}]`);

const CASED = '[\\p{Changes_When_Casemapped}\\p{Changes_When_Casefolded}]';
let casedChars: number[] | null = null;
/** Adds the other-case forms to a set, for patterns where only some parts ignore case. */
function spellCases(set: string, ascii: boolean): string {
  if (ascii) {
    const re = new RegExp(set, 'v');
    let extra = '';
    for (let c = 65; c <= 90; c++) for (const [a, b] of [[c, c + 32], [c + 32, c]] as const) if (re.test(String.fromCharCode(a))) extra += String.fromCharCode(b);
    return extra === '' ? set : `[${set}${extra}]`;
  }
  if (casedChars === null) {
    const re = new RegExp(CASED, 'v');
    casedChars = [];
    for (let c = 0; c < 0x20000; c++) if ((c < 0xd800 || c > 0xdfff) && re.test(String.fromCodePoint(c))) casedChars.push(c);
  }
  const re = new RegExp(set, 'iv'), hits = casedChars.filter((c) => re.test(String.fromCodePoint(c)));
  let list = '';
  for (let i = 0, j; i < hits.length; i = j) {
    for (j = i + 1; j < hits.length && hits[j] === hits[j - 1]! + 1; j++);
    list += inSet(hits[i]!) + (j - i > 1 ? `-${inSet(hits[j - 1]!)}` : '');
  }
  return `[[${set}--${CASED}]${list}]`;
}

// Names are compared without case, spaces, hyphens and underscores. JavaScript wants the exact spelling.
const plainName = (s: string): string => {
  const n = s.toLowerCase().replace(/[\s_-]/g, '');
  return n.startsWith('is') && n !== 'isc' ? n.slice(2) : n;
};
const byPlainName = (names: string): Map<string, string> => new Map(names.split(' ').flatMap((entry) => { const all = entry.split('='); return all.map((n) => [plainName(n), all[0]!] as const); }));
const CATEGORIES = byPlainName('Cased_Letter=LC Close_Punctuation=Pe Connector_Punctuation=Pc Control=Cc=cntrl Currency_Symbol=Sc Dash_Punctuation=Pd Decimal_Number=Nd=digit Enclosing_Mark=Me Final_Punctuation=Pf Format=Cf Initial_Punctuation=Pi Letter=L Letter_Number=Nl Line_Separator=Zl Lowercase_Letter=Ll Mark=M=Combining_Mark Math_Symbol=Sm Modifier_Letter=Lm Modifier_Symbol=Sk Nonspacing_Mark=Mn Number=N Open_Punctuation=Ps Other=C Other_Letter=Lo Other_Number=No Other_Punctuation=Po Other_Symbol=So Paragraph_Separator=Zp Private_Use=Co Punctuation=P=punct Separator=Z Space_Separator=Zs Spacing_Mark=Mc Symbol=S Titlecase_Letter=Lt Unassigned=Cn Uppercase_Letter=Lu Any Assigned ASCII');
const BINARY = byPlainName('ASCII_Hex_Digit=AHex Alphabetic=Alpha Bidi_Control=Bidi_C Bidi_Mirrored=Bidi_M Case_Ignorable=CI Cased Changes_When_Casefolded=CWCF Changes_When_Casemapped=CWCM Changes_When_Lowercased=CWL Changes_When_Titlecased=CWT Changes_When_Uppercased=CWU Dash Default_Ignorable_Code_Point=DI Deprecated=Dep Diacritic=Dia Emoji Emoji_Component=EComp Emoji_Modifier=EMod Emoji_Modifier_Base=EBase Emoji_Presentation=EPres Extended_Pictographic=ExtPict Extender=Ext Grapheme_Base=Gr_Base Grapheme_Extend=Gr_Ext Hex_Digit=Hex IDS_Binary_Operator=IDSB IDS_Trinary_Operator=IDST ID_Continue=IDC ID_Start=IDS Ideographic=Ideo Join_Control=Join_C Logical_Order_Exception=LOE Lowercase=Lower Math Noncharacter_Code_Point=NChar Pattern_Syntax=Pat_Syn Pattern_White_Space=Pat_WS Quotation_Mark=QMark Radical Regional_Indicator=RI Sentence_Terminal=STerm Soft_Dotted=SD Terminal_Punctuation=Term Unified_Ideograph=UIdeo Uppercase=Upper Variation_Selector=VS White_Space=WSpace=space XID_Continue=XIDC XID_Start=XIDS');
const SCRIPTS = byPlainName('Anatolian_Hieroglyphs Beria_Erfe Canadian_Aboriginal Caucasian_Albanian Dives_Akuru Egyptian_Hieroglyphs Gunjala_Gondi Gurung_Khema Hanifi_Rohingya Imperial_Aramaic Inscriptional_Pahlavi Inscriptional_Parthian Kayah_Li Khitan_Small_Script Kirat_Rai Linear_A Linear_B Masaram_Gondi Meetei_Mayek Mende_Kikakui Meroitic_Cursive Meroitic_Hieroglyphs Nag_Mundari New_Tai_Lue Nyiakeng_Puachue_Hmong Ol_Chiki Ol_Onal Old_Hungarian Old_Italic Old_North_Arabian Old_Permic Old_Persian Old_Sogdian Old_South_Arabian Old_Turkic Old_Uyghur Pahawh_Hmong Pau_Cin_Hau Phags_Pa Psalter_Pahlavi SignWriting Sora_Sompeng Syloti_Nagri Tai_Le Tai_Tham Tai_Viet Tolong_Siki Tulu_Tigalari Zanabazar_Square');
// Known to Unicode data in Rust, but not to JavaScript.
const UNSUPPORTED = new Set('age ea eastasianwidth gcb graphemeclusterbreak wb wordbreak sb sentencebreak hyphen graphemelink grlink othermath omath otheralphabetic oalpha otherlowercase olower otheruppercase oupper otherdefaultignorablecodepoint odi othergraphemeextend ogrext otheridstart oids otheridcontinue oidc prependedconcatenationmark pcm idsunaryoperator idsu idcompatmathstart idcompatmathcontinue incb modifiercombiningmark mcm'.split(' '));

const script = (name: string, property = 'Script'): string | null => {
  const n = plainName(name), known = SCRIPTS.get(n) ?? n.charAt(0).toUpperCase() + n.slice(1);
  if (!/^\w+$/.test(known) || n === 'zzzz' || n === 'unknown') return null;
  try { new RegExp(`\\p{${property}=${known}}`, 'v'); return `\\p{${property}=${known}}`; } catch { return null; }
};
const NO_PROPERTY = 'Unicode property not found', NO_VALUE = 'Unicode property value not found', NOT_HERE = 'Unicode property not supported by this implementation';
/** The JavaScript form of a Unicode property, or `{ error }`. */
function property(text: string): string | { error: string } {
  const m = /^(.*?)(!=|:|=)(.*)$/s.exec(text);
  // V8 overlooks the two characters outside ASCII that fold into it when it is given \p{ASCII}.
  const category = (n: string): string | null => { const c = CATEGORIES.get(n); return !c ? null : c === 'ASCII' ? '[\\x00-\\x7f]' : `\\p{${c}}`; };
  if (m === null) {
    const n = plainName(text), special = n === 'cf' || n === 'sc' || n === 'lc';
    if (n === 'cs' || n === 'surrogate' || n === 'unknown' || n === 'zzzz') return { error: NO_VALUE };
    if (!special && BINARY.has(n)) return `\\p{${BINARY.get(n)}}`;
    if (!special && UNSUPPORTED.has(n) && !/^(age|ea|gcb|wb|sb|.*break|.*width|incb)$/.test(n)) return { error: NOT_HERE };
    return category(n) ?? script(n) ?? { error: NO_PROPERTY };
  }
  const p = plainName(m[1]!);
  const found = p === 'gc' || p === 'generalcategory' ? category(plainName(m[3]!)) : p === 'sc' || p === 'script' ? script(m[3]!) : p === 'scx' || p === 'scriptextensions' ? script(m[3]!, 'Script_Extensions')
    : UNSUPPORTED.has(p) ? NOT_HERE : BINARY.has(p) ? null : NO_PROPERTY;
  if (found === null || found === NOT_HERE || found === NO_PROPERTY) return { error: found ?? NO_VALUE };
  return m[2] === '!=' ? negate(found) : found;
}

// ---- The parser ----

type Span = readonly [start: number, end: number];
/** A translated part of the pattern. */
interface Piece {
  readonly src: string;
  /** Whether a quantifier can follow directly. */
  readonly atom: boolean;
  /** Whether every match takes at least one character. */
  readonly consumes: boolean;
  /** Roughly the bytes Rust needs for it, to refuse patterns that it finds too big. */
  readonly cost: number;
  readonly node: Node;
  /** Whether it has a group, and whether a match may leave one out. */
  readonly groups?: boolean;
  readonly skips?: boolean;
  /** Whether it is a repetition without an upper limit, apart from optional parts. */
  readonly open?: boolean;
}
interface Flags { readonly i: boolean; readonly m: boolean; readonly s: boolean; readonly U: boolean; readonly u: boolean; readonly x: boolean; readonly R: boolean }
type Escape = { lit: number; byte?: boolean } | { set: string; cost: number; cased: boolean } | { look: string };
interface SetPart { readonly src: string; readonly cased: boolean; readonly cost: number; readonly char?: string }

const SET_FLAGS: Piece = { src: '', atom: false, consumes: false, cost: 0, node: { all: [] } };
const isSpace = (c: string | undefined): boolean => c !== undefined && /\p{White_Space}/u.test(c);
const hasCases = (c: string): boolean => new RegExp(CASED, 'v').test(c);
const isCased = (cp: number): boolean => { const c = String.fromCodePoint(cp); return cp > 127 || c.toLowerCase() !== c.toUpperCase(); };
const total = (items: readonly Piece[], each: number): number => items.reduce((n, x) => n + x.cost + each, 0);
const seq = (items: readonly Piece[]): Piece => (items.length === 1 ? items[0]! : {
  src: items.map((x) => x.src).join(''), atom: false, consumes: items.some((x) => x.consumes), cost: total(items, 0), node: { all: items.map((x) => x.node) },
  groups: items.some((x) => x.groups), skips: items.some((x) => x.skips), open: items.some((x) => x.open) && items.every((x) => x.open || !x.consumes),
});
const look = (src: string): Piece => ({ src, atom: false, consumes: false, cost: 0, node: { look: src } });
const one = (src: string, cost: number, char?: string): Piece => ({ src, atom: true, consumes: true, cost, node: char === undefined ? { set: src } : { set: src, char } });
const NEST_LIMIT = 250;

class Parser {
  /** The pattern by characters, so that positions are columns. */
  readonly c: string[];
  readonly spellOut: boolean;
  readonly names = new Map<string, { index: number; span: Span }>();
  groups = 0;
  /** Whether some part ignores case, some part does not, or some part needs its cases written out. */
  folded = false;
  exact = false;
  mixed = false;
  /** Whether JavaScript would match a repetition differently. */
  unlike = false;
  /** Whether JavaScript might need exponential time. */
  explosive = false;
  private at = 0;
  private f: Flags = { i: false, m: false, s: false, U: false, u: true, x: false, R: false };
  /** The first error of the kind that Rust reports only for patterns with correct syntax. */
  private late: RegexError | null = null;
  private depth = 0;
  private nested: RegexError | null = null;

  constructor(pattern: string, spellOut = false) { this.c = [...pattern]; this.spellOut = spellOut; }

  parse(): Piece {
    const p = this.alternatives(-1);
    const e = this.nested ?? this.late;
    if (e) throw e;
    return p;
  }

  private error(message: string, ...spans: Span[]): RegexError {
    if (spans.length === 0) spans = [[this.at, Math.min(this.at + 1, this.c.length)]];
    return new RegexError(describe(this.c, message, spans));
  }
  private later(message: string, start: number): void { this.late ??= this.error(message, [start, this.at]); }
  /** Ends a group or set that began at `open`. */
  private leave(open: number): void {
    if (this.depth-- === NEST_LIMIT + 1) this.nested ??= this.error(`exceed the maximum number of nested parentheses/brackets (${NEST_LIMIT})`, [open, this.at]);
  }
  private has(text: string): boolean {
    for (let i = 0; i < text.length; i++) if (this.c[this.at + i] !== text[i]) return false;
    this.at += text.length;
    return true;
  }
  /** In verbose mode, the position after spaces and comments. */
  private past(at: number): number {
    if (!this.f.x) return at;
    for (;;) {
      if (isSpace(this.c[at])) at++;
      else if (this.c[at] === '#') { while (at < this.c.length && this.c[at++] !== '\n'); } else return at;
    }
  }
  private skip(): string | undefined { this.at = this.past(this.at); return this.c[this.at]; }
  private next(): string | undefined { this.at++; return this.skip(); }

  private alternatives(open: number): Piece {
    const before = this.f, alts: Piece[][] = [[]];
    for (;;) {
      const c = this.skip(), items = alts.at(-1)!;
      if (c === undefined) { if (open >= 0) throw this.error('unclosed group', [open, open + 1]); break; }
      if (c === ')') { if (open < 0) throw this.error('unopened group'); this.at++; this.f = before; break; }
      if (c === '|') { this.at++; alts.push([]); }
      else if (c === '(') items.push(this.group());
      else if (c === '[') items.push(this.setPiece(this.bracket()));
      else if (c === '?' || c === '*' || c === '+' || c === '{') this.repeat(c, items);
      else items.push(this.single(c));
    }
    if (alts.length === 1) return seq(alts[0]!);
    const all = alts.map(seq), groups = all.some((x) => x.groups);
    return { src: `(?:${all.map((x) => x.src).join('|')})`, atom: true, consumes: all.every((x) => x.consumes), cost: total(all, 8), node: { any: all.map((x) => x.node) }, groups, skips: groups, open: all.some((x) => x.open) };
  }

  private group(): Piece {
    const open = this.at, before = this.f;
    this.next();
    const inner = this.at;
    for (const p of ['?=', '?!', '?<=', '?<!']) if (this.has(p)) throw this.error('look-around, including look-ahead and look-behind, is not supported', [open, this.at]);
    let capture = true;
    if (this.has('?P<') || this.has('?<')) this.name(this.groups + 1);
    else if (this.has('?')) {
      if (this.at >= this.c.length) throw this.error('unclosed group', [open, open + 1]);
      const f = this.flags();
      if (this.c[this.at++] === ')') {
        if (f === null) throw this.error('repetition operator missing expression', [inner, inner + 1]);
        this.f = f;
        return SET_FLAGS;
      }
      if (f !== null) this.f = f;
      capture = false;
    }
    const index = capture ? ++this.groups : 0;
    this.depth++;
    const body = this.alternatives(open);
    this.leave(open);
    this.f = before;
    return capture ? { ...body, src: `(${body.src})`, atom: true, cost: body.cost + 64, node: { group: index, body: body.node }, groups: true } : body.atom ? body : { ...body, src: `(?:${body.src})`, atom: true };
  }
  private name(index: number): void {
    const start = this.at, eof = 'unclosed capture group name';
    if (this.c[start] === undefined) throw this.error(eof);
    for (let c; (c = this.c[this.at]) !== '>'; this.at++) {
      if (c === undefined) throw this.error(eof);
      if (!(this.at === start ? /[_\p{Alphabetic}]/u : /[_.[\]\p{Alphabetic}\p{N}]/u).test(c)) throw this.error('invalid capture group character');
    }
    const span: Span = [start, this.at], name = this.c.slice(...span).join('');
    if (name === '') throw this.error('empty capture group name', [start, start]);
    const twin = this.names.get(name);
    if (twin) throw this.error('duplicate capture group name', twin.span, span);
    this.names.set(name, { index, span });
    this.at++;
  }
  /** Reads flags up to `:` or `)`. Null when there are none. */
  private flags(): Flags | null {
    const seen = new Map<string, number>(), f: Record<string, boolean> = { ...this.f };
    let on = true;
    for (let c; (c = this.c[this.at]) !== ':' && c !== ')'; this.at++) {
      if (c === undefined) throw this.error('expected flag but got end of regex');
      if (c !== '-' && !/^[imsUuRx]$/.test(c)) throw this.error('unrecognized flag');
      const twin = seen.get(c);
      if (twin !== undefined) throw this.error(c === '-' ? 'flag negation operator repeated' : 'duplicate flag', [twin, twin + 1], [this.at, this.at + 1]);
      seen.set(c, this.at);
      if (c === '-') on = false; else f[c] = on;
    }
    if (this.c[this.at - 1] === '-') throw this.error('dangling flag negation operator', [this.at - 1, this.at]);
    return seen.size === 0 ? null : (f as unknown as Flags);
  }

  private repeat(op: string, items: Piece[]): void {
    const start = this.at, body = items.pop();
    if (body === undefined || body === SET_FLAGS) throw this.error('repetition operator missing expression');
    let min = op === '+' ? 1 : 0, max = op === '?' ? 1 : Infinity, src = op;
    if (op === '{') {
      const unclosed = (): RegexError => this.error('unclosed counted repetition', [start, this.at]);
      if (this.next() === undefined) throw unclosed();
      const a = this.decimal();
      if (this.at >= this.c.length) throw unclosed();
      let b = a;
      if (this.c[this.at] === ',') {
        if (this.next() === undefined) throw unclosed();
        if (a instanceof RegexError) throw a;
        b = this.c[this.at] === '}' ? Infinity : this.decimal();
      }
      if (a instanceof RegexError) throw a;
      if (b instanceof RegexError) throw b;
      if (this.c[this.at] !== '}') throw unclosed();
      [min, max] = [a, b];
      src = a === b ? `{${a}}` : `{${a},${b === Infinity ? '' : b}}`;
      this.next();
    } else this.at++;
    let lazy = this.f.U;
    if (this.c[this.at] === '?') { lazy = !lazy; this.at++; }
    if (max < min) throw this.error('invalid repetition count range, the start must be <= the end', [start, this.at]);
    if ((!body.consumes && body.cost > 0 && max > min) || (body.skips && max > 1)) this.unlike = true;
    if (body.open && max > 10) this.explosive = true;
    items.push({
      ...body, node: { repeat: body.node, consumes: body.consumes, min, max, lazy }, skips: body.skips || (body.groups && min === 0), open: max === Infinity || body.open,
      src: `${body.atom ? body.src : `(?:${body.src})`}${src}${lazy ? '?' : ''}`, atom: false, consumes: min > 0 && body.consumes,
      cost: min * body.cost + (max === Infinity ? body.cost + 40 : (max - min) * (body.cost + 40)),
    });
  }
  private decimal(): number | RegexError {
    while (isSpace(this.c[this.at])) this.at++;
    const start = this.at;
    let digits = '';
    for (let c; (c = this.c[this.at]) !== undefined && c >= '0' && c <= '9'; this.next()) digits += c;
    const span: Span = [start, this.at];
    while (isSpace(this.c[this.at])) this.next();
    if (digits === '') return this.error('repetition quantifier expects a valid decimal', span);
    if (Number(digits) > 0xffffffff) throw this.error('decimal literal invalid', span);
    return Number(digits);
  }

  /** A character, an escape, or one of `.`, `^` and `$`. */
  private single(c: string): Piece {
    const f = this.f, start = this.at;
    if (c === '\\') {
      const e = this.escape();
      if ('look' in e) return look(e.look);
      if ('set' in e) return this.setPiece({ src: e.set, cased: e.cased, cost: e.cost });
      if (e.byte) this.later('pattern can match invalid UTF-8', start);
      return this.literal(e.lit);
    }
    this.at++;
    if (c === '.') {
      if (!f.u) this.later('pattern can match invalid UTF-8', start);
      return one(f.s ? '[^]' : f.R ? '[^\\r\\n]' : '[^\\n]', 1000);
    }
    // V8 also tries assertions between the halves of a surrogate pair, so each of them must require something.
    if (c === '^') return look(!f.m ? '^' : f.R ? '(?:^|(?<=\\n)|(?<=\\r)(?!\\n))' : '(?:^|(?<=\\n))');
    if (c === '$') return look(!f.m ? '$' : f.R ? '(?:$|(?=\\r)|(?<!\\r)(?=\\n))' : '(?:$|(?=\\n))');
    return this.literal(c.codePointAt(0)!);
  }
  private literal(cp: number): Piece {
    const c = String.fromCodePoint(cp), cased = isCased(cp), bytes = cp < 0x80 ? 1 : cp < 0x800 ? 2 : cp < 0x10000 ? 3 : 4;
    let src = /[\^$\\.*+?()[\]{}|/]/.test(c) ? `\\${c}` : c;
    if (cased) {
      const ascii = !this.f.u;
      this.fold(ascii && cp < 128);
      if (this.f.i && this.spellOut && !(ascii && cp > 127)) src = spellCases(`[${inSet(cp)}]`, ascii);
    }
    return one(src, this.f.i && cased ? 80 * bytes : 32 * bytes, this.f.i && hasCases(c) ? undefined : c);
  }
  /** Notes how a part with cased letters treats case. */
  private fold(ascii: boolean): void {
    if (!this.f.i) this.exact = true;
    else { this.folded = true; if (ascii) this.mixed = true; }
  }
  /** ASCII words exclude the characters outside ASCII that JavaScript's flag `i` would let in. */
  private asciiWord(): void { if (this.f.i) this.mixed = true; else this.exact = true; }
  private setPiece(s: SetPart): Piece {
    let src = s.src;
    if (s.cased) { this.fold(!this.f.u); if (this.f.i && this.spellOut) src = spellCases(src, !this.f.u); }
    return one(src, s.cost, s.char === undefined || (this.f.i && hasCases(s.char)) ? undefined : s.char);
  }

  private escape(): Escape {
    const start = this.at++, c = this.c[this.at], f = this.f;
    if (c === undefined) throw this.error('incomplete escape sequence, reached end of pattern prematurely', [start, start + 1]);
    if (c >= '0' && c <= '9') throw this.error('backreferences are not supported', [start, this.at + 1]);
    if (c === 'x' || c === 'u' || c === 'U') return this.hex(c, start);
    if (c === 'p' || c === 'P') return this.unicodeClass(c === 'P', start);
    this.at++;
    const perl = PERL[c.toLowerCase()];
    if (perl) {
      const negated = c < 'a', set = f.u ? perl.set : perl.ascii;
      if (negated && !f.u) this.later('pattern can match invalid UTF-8', start);
      if (!f.u) this.asciiWord();
      return { set: negated ? negate(set) : set, cost: f.u ? perl.cost : 72, cased: false };
    }
    if (c <= '\x7f' && !/[A-Za-z<>]/.test(c)) return { lit: c.charCodeAt(0) };
    const control = 'aftnrv'.indexOf(c);
    if (control >= 0) return { lit: [7, 12, 9, 10, 13, 11][control]! };
    if (c === 'A') return { look: '^' };
    if (c === 'z') return { look: '$' };
    const w = f.u ? WORD : ASCII_WORD, before = `(?:^|(?<=${negate(w)}))`, after = `(?:$|(?=${negate(w)}))`;
    if (!f.u && /[bB<>]/.test(c)) this.asciiWord();
    if (c === 'B') return { look: `(?:(?<=${w})(?=${w})|${before}${after})` };
    const kind = c === 'b' ? (this.c[this.at] === '{' ? this.wordBoundary(start) : null) : c === '<' ? 'start' : c === '>' ? 'end' : undefined;
    switch (kind) {
      case null: return { look: `(?:(?<=${w})(?!${w})|(?<!${w})(?=${w}))` };
      case 'start': return { look: `(?<!${w})(?=${w})` };
      case 'end': return { look: `(?<=${w})(?!${w})` };
      case 'start-half': return { look: before };
      case 'end-half': return { look: after };
      default: throw this.error('unrecognized escape sequence', [start, this.at]);
    }
  }
  /** Reads `{start}` and the like after `\b`. Null when it is a counted repetition instead. */
  private wordBoundary(start: number): string | null {
    const open = this.at, letter = (c: string | undefined): c is string => c !== undefined && /^[-A-Za-z]$/.test(c);
    if (this.next() === undefined) throw this.error('found either the beginning of a special word boundary or a bounded repetition on a \\b with an opening brace, but no closing brace', [start, this.at]);
    const from = this.at;
    if (!letter(this.c[from])) { this.at = open; return null; }
    let name = '';
    for (let c; letter((c = this.c[this.at])); this.next()) name += c;
    if (this.c[this.at] !== '}') throw this.error('special word boundary assertion is either unclosed or contains an invalid character', [open, this.at]);
    if (!/^(start|end)(-half)?$/.test(name)) throw this.error('unrecognized special word boundary assertion, valid choices are: start, end, start-half or end-half', [from, this.at]);
    this.at++;
    return name;
  }
  private hex(kind: 'x' | 'u' | 'U', start: number): Escape {
    const eof = 'incomplete escape sequence, reached end of pattern prematurely', isHex = (c: string): boolean => /^[0-9A-Fa-f]$/.test(c);
    let c = this.next(), digits = '', span: Span;
    if (c === undefined) throw this.error(eof);
    const brace = this.at;
    if (c === '{') {
      while ((c = this.next()) !== undefined && c !== '}') { if (!isHex(c)) throw this.error('invalid hexadecimal digit'); digits += c; }
      if (c === undefined) throw this.error(eof, [brace, this.at]);
      span = [brace + 1, this.at];
      this.next();
      if (digits === '') throw this.error('hexadecimal literal empty', [brace, this.at]);
    } else {
      for (let n = kind === 'x' ? 2 : kind === 'u' ? 4 : 8; n > 0; n--, c = this.next()) {
        if (c === undefined) throw this.error(eof);
        if (!isHex(c)) throw this.error('invalid hexadecimal digit');
        digits += c;
      }
      span = [brace, this.at];
    }
    const cp = parseInt(digits, 16);
    if (cp > 0x10ffff || (cp >= 0xd800 && cp <= 0xdfff)) throw this.error('hexadecimal literal is not a Unicode scalar value', span);
    return { lit: cp, byte: !this.f.u && cp > 127 && kind === 'x' && this.c[start + 2] !== '{' };
  }
  private unicodeClass(negated: boolean, start: number): Escape {
    const eof = 'incomplete escape sequence, reached end of pattern prematurely';
    let c = this.next(), name = '';
    if (c === undefined) throw this.error(eof);
    if (c === '{') {
      while ((c = this.next()) !== undefined && c !== '}') name += c;
      if (c === undefined) throw this.error(eof);
      this.at++;
    } else {
      if (c === '\\') throw this.error('invalid Unicode character class');
      name = c;
      this.next();
    }
    let p = this.f.u ? property(name) : { error: 'Unicode not allowed here' };
    if (typeof p !== 'string') { this.later(p.error, start); p = '\\p{L}'; }
    return { set: negated ? negate(p) : p, cost: 1000, cased: p !== '\\p{Any}' };
  }

  /** A bracketed set, with nested sets and the operators `&&`, `--` and `~~`. */
  private bracket(): SetPart {
    const open = this.at, unclosed = (end: number): RegexError => this.error('unclosed character class', [open, end]);
    this.depth++;
    let items = '', left: string | null = null, op = '', cased = false, cost = 56, parts = 0, char: string | undefined;
    const negated = this.next() === '^';
    if (negated) this.next();
    if (this.at >= this.c.length) throw unclosed(this.at);
    while (this.c[this.at] === '-') { items += '\\-'; parts++; char = '-'; if (this.next() === undefined) throw unclosed(open + 1); }
    if (items === '' && this.c[this.at] === ']') { items = '\\]'; parts++; char = ']'; if (this.next() === undefined) throw unclosed(this.at); }
    const head = this.at;
    const combine = (): string => {
      let right = `[${items}]`;
      if (cased && !this.f.i) this.exact = true;
      else if (cased) {
        // V8 overlooks some case pairs when it combines sets, so spell them out before.
        this.folded = this.mixed = true;
        if (this.spellOut) right = spellCases(right, !this.f.u);
      }
      if (left === null) return right;
      return op === '~' ? `[[${left}--${right}][${right}--${left}]]` : `[${left}${op}${op}${right}]`;
    };
    const add = (src: string, isCasedPart: boolean, more = 16, only?: string): void => { items += src; cased ||= isCasedPart; cost += more; char = parts++ === 0 || char === only ? only : undefined; };
    for (;;) {
      const c = this.skip();
      if (c === undefined) throw unclosed(head);
      if (c === '[') {
        const posix = /^\[:(\^?)([a-z]+):\]/.exec(this.c.slice(this.at, this.at + 12).join('')), set = posix && POSIX[posix[2]!];
        if (set) { this.at += posix[0].length; add(posix[1] ? `[^${set}]` : set, true); }
        else { const s = this.bracket(); add(s.src, s.cased, s.cost, s.char); }
      } else if (c === ']') break;
      else if ((c === '&' || c === '-' || c === '~') && this.c[this.at + 1] === c) { this.at += 2; left = combine(); op = c; items = ''; }
      else this.range(add, () => unclosed(head));
    }
    this.at++;
    this.leave(open);
    if (!this.f.u && negated) this.later('pattern can match invalid UTF-8', open);
    const src = left === null ? `[${items}]` : combine();
    return { src: negated ? (left === null ? `[^${items}]` : `[^${src}]`) : src, cased: cased && left === null, cost: negated ? Math.max(cost, 1000) : cost, char: negated || left !== null ? undefined : char };
  }
  /** One character, range or escape inside brackets. */
  private range(add: (src: string, cased: boolean, cost?: number, only?: string) => void, unclosed: () => RegexError): void {
    const item = (): { e: Escape; span: Span } => {
      const start = this.at, c = this.c[start]!;
      if (c === '\\') { const e = this.escape(); return { e, span: [start, this.at] }; }
      this.at++;
      return { e: { lit: c.codePointAt(0)! }, span: [start, this.at] };
    };
    const literal = ({ e, span }: { e: Escape; span: Span }): number => {
      if (!('lit' in e)) throw this.error('invalid range boundary, must be a literal', span);
      if (!this.f.u && e.lit > 127) this.late ??= this.error(e.byte ? 'pattern can match invalid UTF-8' : 'Unicode not allowed here', span);
      return e.lit;
    };
    const a = item(), after = this.skip();
    if (after === undefined) throw unclosed();
    const beyond = after === '-' ? this.c[this.past(this.at + 1)] : undefined;
    if (after !== '-' || beyond === ']' || beyond === '-') {
      if ('look' in a.e) throw this.error('invalid escape sequence found in character class', a.span);
      if ('set' in a.e) return add(a.e.set, a.e.cased, a.e.cost);
      const cp = literal(a);
      return add(inSet(cp), isCased(cp), 16, String.fromCodePoint(cp));
    }
    if (this.next() === undefined) throw unclosed();
    const b = item(), lo = literal(a), hi = literal(b);
    if (lo > hi) throw this.error('invalid character class range, the start must be <= the end', [a.span[0], b.span[1]]);
    add(`${inSet(lo)}-${inSet(hi)}`, hi > 127 || (hi >= 65 && lo <= 90) || (hi >= 97 && lo <= 122), hi > 127 ? 500 : 16, lo === hi ? String.fromCodePoint(lo) : undefined);
  }
}

/** Shows an error below the pattern the way Rust's `regex-syntax` does. */
function describe(c: readonly string[], message: string, spans: readonly Span[]): string {
  const breaks = [-1], pattern = c.join('');
  c.forEach((x, i) => { if (x === '\n') breaks.push(i); });
  const place = (at: number): [line: number, column: number] => { const line = breaks.findLastIndex((b) => b < at); return [line, at - breaks[line]! - 1]; };
  const lines = pattern.split('\n').map((l) => l.replace(/\r$/, '')), many = breaks.length > 1, width = String(lines.length).length;
  if (many && lines.at(-1) === '') lines.pop();
  let marked = '';
  const across: string[] = [], marks = new Map<number, [number, number][]>();
  for (const [s, e] of spans) {
    const [l1, c1] = place(s), [l2, c2] = place(e);
    if (l1 !== l2) across.push(`on line ${l1 + 1} (column ${c1 + 1}) through line ${l2 + 1} (column ${c2})\n`);
    else marks.set(l1, [...(marks.get(l1) ?? []), [c1, Math.max(1, c2 - c1)]]);
  }
  lines.forEach((line, i) => {
    marked += `${many ? `${String(i + 1).padStart(width)}: ` : '    '}${line}\n`;
    const here = marks.get(i);
    if (!here) return;
    let note = '';
    for (const [column, n] of here.sort((a, b) => a[0] - b[0])) note = note.padEnd(column) + '^'.repeat(n);
    marked += `${' '.repeat(many ? width + 2 : 4)}${note}\n`;
  });
  const rule = `${'~'.repeat(79)}\n`;
  return `regex parse error:\n${many ? rule + marked + rule + across.join('') : marked}error: ${message}`;
}
