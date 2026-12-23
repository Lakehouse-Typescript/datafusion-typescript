/* Compares two results. */
import { type DataType, type Field, type Schema, typeToString } from '../../src/arrow/datatype.ts';
import type { RecordBatch } from '../../src/arrow/batch.ts';
import type { Vector, Raw } from '../../src/arrow/vector.ts';
import type { IntervalValue } from '../../src/util/time.ts';

/** A row as text with a mark for every float, plus the floats. */
export interface Row { readonly text: string; readonly floats: readonly number[] }
const FLOAT = '\u0001';
function write(v: Raw, t: DataType, floats: number[]): string {
  if (v === null || v === undefined) return 'NULL';
  switch (t.kind) {
    case 'Float16': case 'Float32': case 'Float64': floats.push(v as number); return FLOAT;
    case 'Utf8': case 'LargeUtf8': case 'Utf8View': return JSON.stringify(v);
    case 'Binary': case 'LargeBinary': case 'BinaryView': case 'FixedSizeBinary': return `x${Buffer.from(v as Uint8Array).toString('hex')}`;
    case 'Interval': { const i = v as IntervalValue; return `${i.months}m${i.days}d${i.nanos}n`; }
    case 'List': case 'LargeList': case 'ListView': case 'LargeListView': case 'FixedSizeList': case 'Map': {
      const e = t.kind === 'Map' ? t.entries.type : (t as { readonly item: Field }).item.type, items = v as Vector, out: string[] = [];
      for (let i = 0; i < items.length; i++) out.push(write(items.get(i), e, floats));
      return `[${out.join(',')}]`;
    }
    case 'Struct': return `{${(v as readonly Raw[]).map((x, i) => write(x, t.fields[i]!.type, floats)).join(',')}}`;
    case 'Dictionary': return write(v, t.value, floats);
    case 'RunEndEncoded': return write(v, t.values.type, floats);
    default: return String(v);
  }
}
export function rowsOf(batches: readonly RecordBatch[]): Row[] {
  const out: Row[] = [];
  for (const b of batches) {
    const types = b.schema.fields.map((f) => f.type);
    for (let i = 0; i < b.numRows; i++) {
      const floats: number[] = [];
      out.push({ text: b.columns.map((c, k) => write(c.get(i), types[k]!, floats)).join('|'), floats });
    }
  }
  return out;
}
export function show(r: Row): string { let i = 0; return r.text.replaceAll(FLOAT, () => { const x = r.floats[i++]!; return Object.is(x, -0) ? '-0.0' : String(x); }); }
const exact = (r: Row): string => show(r);
const near = (a: number, b: number): boolean => Object.is(a, b) || a === b || Math.abs(a - b) <= 1e-9 * Math.max(1, Math.abs(a), Math.abs(b)) || (Math.fround(a) === a && Math.fround(b) === b && Math.abs(a - b) <= 2e-6 * Math.max(Math.abs(a), Math.abs(b)));
const close = (a: Row, b: Row): boolean => a.text === b.text && a.floats.every((x, i) => near(x, b.floats[i]!));

export type Verdict = { readonly kind: 'same' } | { readonly kind: 'float' | 'rows'; readonly detail: string };
/** Compares rows, as lists when `ordered`, otherwise as multisets. `float`: they differ by rounding only. */
export function compareRows(ours: readonly Row[], theirs: readonly Row[], ordered: boolean): Verdict {
  if (ours.length !== theirs.length) return { kind: 'rows', detail: `${ours.length} rows instead of ${theirs.length}\n${example(ours, theirs)}` };
  if (ordered) {
    let float = '';
    for (const [i, a] of ours.entries()) {
      const b = theirs[i]!;
      if (exact(a) === exact(b)) continue;
      if (!close(a, b)) return { kind: 'rows', detail: `row ${i}: ${show(a).slice(0, 600)}\n instead of ${show(b).slice(0, 600)}` };
      float ||= `${show(a)} / ${show(b)}`;
    }
    return float === '' ? { kind: 'same' } : { kind: 'float', detail: float };
  }
  const { left, right } = unmatched(ours, theirs);
  if (left.length === 0) return { kind: 'same' };
  let float = '';
  for (const a of left) {
    const i = right.findIndex((b) => close(a, b));
    if (i < 0) return { kind: 'rows', detail: example(ours, theirs) };
    float ||= `${show(a)} / ${show(right[i]!)}`;
    right.splice(i, 1);
  }
  return { kind: 'float', detail: float };
}
function unmatched(ours: readonly Row[], theirs: readonly Row[]): { left: Row[]; right: Row[] } {
  const count = new Map<string, Row[]>(), left: Row[] = [];
  for (const b of theirs) { const k = exact(b), l = count.get(k); if (l === undefined) count.set(k, [b]); else l.push(b); }
  for (const a of ours) { const l = count.get(exact(a)); if (l === undefined || l.length === 0) left.push(a); else l.pop(); }
  return { left, right: [...count.values()].flat() };
}
function example(ours: readonly Row[], theirs: readonly Row[]): string {
  const { left, right } = unmatched(ours, theirs), some = (r: Row[]): string => r.slice(0, 3).map((x) => `    ${show(x).slice(0, 400)}`).join('\n');
  return `  only ours (${left.length}):\n${some(left)}\n  only theirs (${right.length}):\n${some(right)}`;
}
export function compareSchemas(ours: Schema, theirs: Schema): string | null {
  const text = (s: Schema): string[] => s.fields.map((f) => `${f.name}: ${typeToString(f.type)}`), a = text(ours), b = text(theirs);
  if (a.length !== b.length) return `${a.length} columns instead of ${b.length}`;
  const i = a.findIndex((x, k) => x !== b[k]);
  return i < 0 ? null : `column ${i}: ${a[i]}\n instead of ${b[i]}`;
}
