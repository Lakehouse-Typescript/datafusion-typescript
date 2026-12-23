/* Writes results the way DataFusion's own sqllogictest runner does. */
import type { RecordBatch } from '../../src/arrow/batch.ts';
import { type DataType, type Schema, isDecimal, isInteger, isString } from '../../src/arrow/datatype.ts';
import { DEFAULT_FORMAT, formatter } from '../../src/arrow/display.ts';
import type { Vector } from '../../src/arrow/vector.ts';
import { DataFusionError } from '../../src/util/errors.ts';

const NULL_TEXT = { ...DEFAULT_FORMAT, null: 'NULL' };

/** Digits and position of the decimal point of a finite number's shortest text. */
function digitsOf(text: string): [digits: bigint, scale: number] {
  const m = /^(-?)(\d+)(?:\.(\d*))?(?:e([+-]?\d+))?$/i.exec(text)!;
  const frac = m[3] ?? '';
  return [BigInt(`${m[1]}${m[2]}${frac}`), frac.length - Number(m[4] ?? 0)];
}
/** Rounds half to even at `places` decimal places and leaves out trailing zeros. */
export function floatText(v: number, places: number, single = false): string {
  if (Number.isNaN(v)) return 'NaN';
  if (!Number.isFinite(v)) return v > 0 ? 'Infinity' : '-Infinity';
  let [d, scale] = digitsOf(single ? shortest32(v) : String(v));
  if (scale > places) {
    const by = 10n ** BigInt(scale - places), neg = d < 0n, a = neg ? -d : d;
    let q = a / by;
    const twice = (a % by) * 2n;
    if (twice > by || (twice === by && q % 2n === 1n)) q++;
    d = neg ? -q : q;
    scale = places;
  }
  if (d === 0n) return '0';
  while (d % 10n === 0n) { d /= 10n; scale--; }
  const neg = d < 0n, s = (neg ? -d : d).toString();
  const body = scale <= 0 ? s + '0'.repeat(-scale) : s.length > scale ? `${s.slice(0, -scale)}.${s.slice(-scale)}` : `0.${s.padStart(scale, '0')}`;
  return neg ? `-${body}` : body;
}
/** The shortest text that reads back as the same 32-bit float. */
function shortest32(v: number): string {
  for (let p = 1; p < 9; p++) { const s = v.toPrecision(p); if (Math.fround(Number(s)) === v) return String(Number(s)); }
  return String(Number(v.toPrecision(9)));
}

type Cell = (v: Vector, i: number) => string;
function cellFormat(t: DataType, spark: boolean): Cell {
  switch (t.kind) {
    case 'Null': return () => 'NULL';
    case 'Boolean': return (v, i) => (v.get(i) ? 'true' : 'false');
    case 'Float64': return (v, i) => floatText(v.get(i) as number, spark ? 15 : 12);
    case 'Float16': case 'Float32': return (v, i) => floatText(v.get(i) as number, 12, true);
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': return (v, i) => { const s = v.get(i) as string; return s === '' ? '(empty)' : s.replace(/\n+$/, '').replaceAll('\0', '\\0'); };
    case 'Dictionary': return cellFormat(t.value, spark);
    default: { const f = formatter(t, NULL_TEXT); return (v, i) => { try { return f(v.get(i) as never); } catch (e) { if (e instanceof DataFusionError) return `ERROR: ${e.detail}`; throw e; } }; }
  }
}
/** Every cell of the result as text; a last cell of several lines becomes rows of their own. */
export function resultRows(batches: readonly RecordBatch[], schema: Schema, spark: boolean, root: string): string[][] {
  const cells = schema.fields.map((f) => cellFormat(f.type, spark)), out: string[][] = [];
  const clean = (s: string): string => s.replaceAll(root, 'WORKSPACE_ROOT');
  for (const b of batches) for (let i = 0; i < b.numRows; i++) {
    const row = cells.map((f, c) => { const v = b.columns[c]!; return v.isNull(i) ? 'NULL' : f(v, i); }), lines = row.at(-1)?.split('\n') ?? [];
    if (lines.length < 2) { out.push(row.map(clean)); continue; }
    out.push(row.slice(0, -1).map(clean));
    lines.forEach((l, n) => { const text = l.trimStart(); out.push([clean(`${String(n + 1).padStart(2, '0')})${'-'.repeat(l.length - text.length)}${text}`)]); });
  }
  return out;
}
/** One letter per column, as after the word `query` in a test. */
export function typeLetters(schema: Schema): string {
  const letter = (t: DataType): string => {
    if (t.kind === 'Boolean') return 'B';
    if (isInteger(t)) return 'I';
    if (isDecimal(t) || t.kind.startsWith('Float')) return 'R';
    if (isString(t)) return 'T';
    if (t.kind === 'Timestamp') return 'P';
    if (t.kind.startsWith('Date') || t.kind.startsWith('Time')) return 'D';
    return t.kind === 'Dictionary' && isInteger(t.key) && isString(t.value) ? 'T' : '?';
  };
  return schema.fields.map((f) => letter(f.type)).join('');
}
