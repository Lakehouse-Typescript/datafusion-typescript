/* Compares functions with the real Apache DataFusion (Python package `datafusion`), when DATAFUSION_PYTHON points at an interpreter that has it. */
import { spawnSync } from 'node:child_process';
import { DataType as D, Field, typeToString, typeEquals, type DataType } from '../../src/arrow/datatype.ts';
import { Scalar, Vector, toVector, type Datum } from '../../src/arrow/vector.ts';
import { castVector } from '../../src/arrow/cast.ts';
import { verifyArguments } from '../../src/functions/signature.ts';
import type { FunctionSession, ScalarFunction } from '../../src/functions/types.ts';

export const python = process.env.DATAFUSION_PYTHON ?? '';
const PY = `
import sys, json, datafusion
c = datafusion.SessionContext()
out = []
for q in json.load(sys.stdin):
    try:
        r = c.sql(q).collect()
        cols = [[] for _ in (r[0].schema if r else [])]
        for b in r:
            for i, a in enumerate(b.columns): cols[i] += [None if v is None else v if isinstance(v, (str, int, bool)) else str(v) for v in a.to_pylist()]
        out.append({"cols": cols})
    except BaseException as e: out.append({"error": str(e)})
json.dump(out, sys.stdout)
`;
export type OracleResult = { cols: (string | number | boolean | null)[][] } | { error: string };
/** Runs queries in one Python process. Every query sees the same session. */
export function oracle(queries: readonly string[]): OracleResult[] {
  const r = spawnSync(python, ['-I', '-c', PY], { input: JSON.stringify(queries), encoding: 'utf8', maxBuffer: 1 << 30 });
  if (r.status !== 0) throw new Error(`oracle failed: ${r.stderr}`);
  return JSON.parse(r.stdout) as OracleResult[];
}

export const session: FunctionSession = { now: 1_700_000_000_123_456_789n, timeZone: null, get: () => null };
export interface FnCase {
  fn: ScalarFunction;
  /** Name to call in SQL when it is not `fn.name`. */
  as?: string;
  types: readonly DataType[];
  /** Rows of argument values in text form (cast from string to the type), null for NULL. */
  rows: readonly (readonly (string | null)[])[];
  /** Positions passed as constants (the first row's value) instead of columns. */
  constants?: readonly number[];
}
const quote = (s: string | null): string => (s === null ? 'NULL' : `'${s.replaceAll("'", "''")}'`);
const castSql = (x: string, t: DataType): string => (t.kind === 'Null' ? 'NULL' : t.kind === 'Duration' ? `arrow_cast(arrow_cast(${x}, 'Int64'), '${typeToString(t)}')` : `arrow_cast(${x}, '${typeToString(t).replaceAll("'", "''")}')`);
/** Text as a column of a type. Durations are numbers of ticks. */
const fromText = (text: (string | null)[], t: DataType): Vector => { const v = Vector.from(D.Utf8, text); return t.kind === 'Null' ? Vector.nulls(t, v.length) : castVector(t.kind === 'Duration' ? castVector(v, D.Int64) : v, t); };

export function toSql(c: FnCase): string {
  const args = c.types.map((t, i) => (c.constants?.includes(i) ? (t.kind === 'Utf8' && c.rows[0]![i] !== null ? quote(c.rows[0]![i]!) : castSql(quote(c.rows[0]![i]!), t)) : castSql(`column${i + 2}`, t)));
  const rows = c.rows.map((r, i) => `(${[i, ...r.map(quote)].join(', ')})`).join(', ');
  return `SELECT arrow_typeof(y), arrow_cast(y, 'Utf8') FROM (SELECT column1 AS k, ${c.as ?? c.fn.name}(${args.join(', ')}) AS y FROM (VALUES ${rows})) ORDER BY k`;
}
/**
 * Runs a case through our function. Gives the result type and each row as text, or the error message. With `sliced`, the
 * columns are parts of longer ones.
 */
export function runOurs(c: FnCase, on: FunctionSession = session, sliced = false): { type: string; rows: (string | null)[] } | { error: string } {
  try {
    const n = c.rows.length, rows = sliced ? [c.rows[n - 1]!, ...c.rows, c.rows[0]!] : c.rows;
    let args: Datum[] = c.types.map((t, i) => {
      const all = fromText(rows.map((r) => r[i]!), t), v = sliced ? all.slice(1, n) : all;
      return c.constants?.includes(i) ? Scalar.fromVector(v, 0) : v;
    });
    const fields = verifyArguments(c.fn, c.types.map((t, i) => new Field(`a${i}`, t)));
    args = args.map((a, i) => (typeEquals(a.type, fields[i]!.type) ? a : a instanceof Scalar ? Scalar.fromVector(castVector(a.toVector(1), fields[i]!.type), 0) : castVector(a, fields[i]!.type)));
    const ra = { fields, types: fields.map((f) => f.type), scalars: args.map((a) => (a instanceof Scalar ? a : null)) };
    const returnField = c.fn.returnField ? c.fn.returnField(ra) : new Field(c.fn.name, c.fn.returnType(ra), true);
    const out = toVector(c.fn.invoke(args, { n, returnField, returnType: returnField.type, argFields: fields, session: on }), n);
    if (!typeEquals(out.type, returnField.type)) return { error: `returned ${typeToString(out.type)} instead of ${typeToString(returnField.type)}` };
    return { type: typeToString(out.type), rows: [...castVector(out, D.Utf8)] as (string | null)[] };
  } catch (e) { return { error: (e as Error).message }; }
}
/** Differences between our functions and the oracle, as readable text. Errors only have to occur on both sides unless `strictErrors`. */
export function diffCases(cases: readonly FnCase[], strictErrors = false): string[] {
  const theirs = oracle(cases.map(toSql)), out: string[] = [];
  cases.forEach((c, k) => {
    const a = runOurs(c), b = theirs[k]!, label = `${c.as ?? c.fn.name}(${c.types.map(typeToString).join(', ')})${c.constants ? ` constants ${c.constants.join()}` : ''}`;
    if ('error' in b || 'error' in a) {
      if (!('error' in a)) out.push(`${label}: expected error ${(b as { error: string }).error}, got ${JSON.stringify(a).slice(0, 300)}`);
      else if (!('error' in b)) out.push(`${label}: unexpected error ${a.error}; expected ${JSON.stringify(b.cols[1]!.slice(0, 5))}`);
      else if (strictErrors && !b.error.includes(a.error.slice(0, 60))) out.push(`${label}: error text differs\n  ours:   ${a.error}\n  theirs: ${b.error}`);
      return;
    }
    if (b.cols.length > 0 && b.cols[0]![0] !== a.type) out.push(`${label}: type ${a.type}, expected ${b.cols[0]![0]}`);
    b.cols[1]?.forEach((want, i) => { if (want !== a.rows[i]) out.push(`${label} on ${JSON.stringify(c.rows[i])}: got ${JSON.stringify(a.rows[i])}, expected ${JSON.stringify(want)}`); });
  });
  return out;
}
