/* Runs the Spark functions through SQL, for tests. */
import assert from 'node:assert/strict';
import { DataType as D, Field, typeToString, type DataType } from '../../src/arrow/datatype.ts';
import { castVector } from '../../src/arrow/cast.ts';
import { parseDataType } from '../../src/arrow/type-parser.ts';
import { sparkFunctions } from '../../src/functions/spark/index.ts';
import type { ScalarFunction } from '../../src/functions/types.ts';
import { TestSession } from './engine.ts';
import { runOurs, toSql, type FnCase } from './oracle.ts';

export type Cell = string | null;
export interface Options {
  readonly ansi?: boolean;
  readonly zone?: string;
  /** Positions of the arguments that are always constants. */
  readonly constants?: readonly number[];
}
const sessions = new Map<string, TestSession>();
export function sparkSession({ ansi = false, zone = '' }: Options = {}): TestSession {
  const key = `${ansi} ${zone}`;
  let s = sessions.get(key);
  if (s === undefined) {
    s = new TestSession({ 'execution.enable_ansi_mode': ansi, ...(zone !== '' && { 'execution.time_zone': zone }) });
    s.state.useSparkFunctions();
    sessions.set(key, s);
  }
  return s;
}
/** The type and the values of a query's only column. */
export async function column(sql: string, o?: Options): Promise<{ type: string; rows: Cell[] }> {
  const cols = (await sparkSession(o).batches(sql)).map((b) => b.columns[0]!);
  return { type: typeToString(cols[0]!.type), rows: cols.flatMap((c) => [...castVector(c, D.Utf8)] as Cell[]) };
}
function parse(call: string): { fn: ScalarFunction; as: string; types: DataType[] } {
  const [, as, types] = /^(\w+)\((.*)\)$/.exec(call) as unknown as [string, string, string];
  return { fn: sparkFunctions.scalar.find((f) => f.name === as || f.aliases?.includes(as))!, as, types: types === '' ? [] : types.split(/, (?![^(]*\))/).map(parseDataType) };
}
const cells = (row: string): Cell[] => row.split(' | ').map((x) => (x === 'null' ? null : x));
/**
 * Checks a call like `pmod(Int32, Int32)`: `table` maps the arguments, separated by ' | ', to the result. The arguments
 * are columns, columns that are part of longer ones, and constants.
 */
export async function check(call: string, type: string, table: Readonly<Record<string, Cell>>, o: Options = {}): Promise<void> {
  const { fn, as, types } = parse(call), rows = Object.keys(table).map((r) => (types.length === 0 ? [] : cells(r))), want = Object.values(table), s = sparkSession(o), fixed = o.constants ?? [];
  const run = async (c: FnCase): Promise<unknown> => ((r) => ({ type: r[0]![0], rows: r.map((x) => x[1]) }))(await s.rows(toSql(c)));
  const all = types.map((_, i) => i);
  if (fixed.length === 0 && all.length > 0) {
    const c = { fn, as, types, rows };
    assert.deepEqual(await run(c), { type, rows: want }, `${call} on columns`);
    if (fn.simplify === undefined) assert.deepEqual(runOurs(c, s.state.functionSession(), true), { type, rows: want }, `${call} on parts of columns`);
  }
  for (const [i, r] of rows.entries()) {
    if (fixed.length > 0 && fixed.length < all.length) assert.deepEqual(await run({ fn, as, types, rows: [r, r], constants: fixed }), { type, rows: [want[i], want[i]] }, `${call} on ${r.join(', ')}, some constant`);
    assert.deepEqual(await run({ fn, as, types, rows: [r], constants: all }), { type, rows: [want[i]] }, `${call} on constants ${r.join(', ')}`);
  }
}
/** Checks that a call fails on one row of arguments, both as columns and as constants, and how its message starts. */
export async function fails(call: string, row: string, message: string, o: Options = {}): Promise<void> {
  const { fn, as, types } = parse(call), all = types.map((_, i) => i);
  for (const constants of o.constants === undefined ? [[], all] : [o.constants]) {
    await assert.rejects(sparkSession(o).rows(toSql({ fn, as, types, rows: [cells(row)], constants })), (e: Error) => {
      assert.ok(e.message.includes(message), `${call} on ${row}: ${e.message}`);
      return true;
    }, `${call} on ${row}`);
  }
}
/** Checks the nullability of the result for arguments that are all not nullable and for each one nullable. */
export function nullable(call: string, plain: boolean, each: boolean): void {
  const { fn, types } = parse(call);
  const of = (at: number): boolean => { const fields = types.map((t, i) => new Field('a', t, i === at)); return fn.returnField === undefined || fn.returnField({ fields, types, scalars: types.map(() => null) }).nullable; };
  assert.deepEqual([of(-1), ...types.map((_, i) => of(i))], [plain, ...types.map(() => each)], call);
}
