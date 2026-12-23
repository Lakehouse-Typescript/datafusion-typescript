/* Finding runs of equal rows. */
import { cmpRaw, cmpTotal } from './compare.ts';
import { isFloat, valueType } from './datatype.ts';
import { type Raw, type Vector, storageOf } from './vector.ts';

/** Marks rows whose value differs from that of the row before. NaNs are equal to each other, -0.0 differs from 0.0. */
function markChanges(v: Vector, n: number, marks: Uint8Array): void {
  const valid = v.validBytes(), t = valueType(v.type), s = storageOf(t);
  if (s === 'null') return;
  const same = (a: Raw, b: Raw): boolean => cmpRaw(t, a, b, 1, true) === 0;
  if (v.codes !== null) {
    const { codes } = v, d = v.dict!, differs = (a: number, b: number): boolean => a !== b && !same(d.get(a), d.get(b));
    for (let i = 1; i < n; i++) {
      const here = valid === null || valid[i] === 1, before = valid === null || valid[i - 1] === 1;
      if (here !== before || (here && differs(codes[i]!, codes[i - 1]!))) marks[i] = 1;
    }
    return;
  }
  const simple = s !== 'list' && s !== 'struct' && s !== 'union' && s !== 'bin' && s !== 'interval';
  if (!simple) {
    for (let i = 1; i < n; i++) if (marks[i] === 0 && !same(v.get(i), v.get(i - 1))) marks[i] = 1;
    return;
  }
  const d = v.data as Float64Array;
  if (isFloat(t)) {
    for (let i = 1; i < n; i++) {
      const here = valid === null || valid[i] === 1, before = valid === null || valid[i - 1] === 1;
      if (here !== before || (here && ((d[i] !== d[i - 1]) || d[i] === 0) && cmpTotal(d[i]!, d[i - 1]!) !== 0)) marks[i] = 1;
    }
  } else if (valid === null) for (let i = 1; i < n; i++) { if (d[i] !== d[i - 1]) marks[i] = 1; }
  else for (let i = 1; i < n; i++) if (valid[i] !== valid[i - 1] || (valid[i] === 1 && d[i] !== d[i - 1])) marks[i] = 1;
}
/** A 1 for each row that starts a run of rows with equal values in all columns. The first row always does. */
export function runMarks(columns: readonly Vector[], n: number): Uint8Array {
  const marks = new Uint8Array(n);
  if (n > 0) marks[0] = 1;
  for (const c of columns) markChanges(c, n, marks);
  return marks;
}
/** First rows of the runs, followed by `n`. */
export function runStarts(columns: readonly Vector[], n: number): Int32Array {
  const marks = runMarks(columns, n);
  let k = 0;
  for (let i = 0; i < n; i++) k += marks[i]!;
  const out = new Int32Array(k + 1);
  out[k] = n;
  for (let i = 0, at = 0; i < n; i++) if (marks[i] === 1) out[at++] = i;
  return out;
}
