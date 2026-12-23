/* Random columns of every type, and ways to compare columns. */
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import { DataType as D, Field, Schema, UNITS, isDecimal, type DataType } from '../../src/arrow/datatype.ts';
import { UnionValue, Vector, elementField, storageOf, type Raw } from '../../src/arrow/vector.ts';
import { RecordBatch, formatBatches } from '../../src/arrow/batch.ts';
import { DEFAULT_FORMAT, formatter } from '../../src/arrow/display.ts';
import { IntervalValue } from '../../src/util/time.ts';
import { fitsInt } from '../../src/arrow/cast.ts';
import { parseDataType } from '../../src/arrow/type-parser.ts';
import { IpcWriter } from '../../src/datasource/ipc.ts';
import { python } from '../support/oracle.ts';

/** Repeatable pseudo random numbers. */
export function random(seed: number): (n: number) => number { return (n) => { seed = (Math.imul(seed, 1103515245) + 12345) >>> 0; return Math.floor(((seed >>> 8) / 2 ** 24) * n); }; }
export const split = (b: Uint8Array, n: number): Uint8Array[] => { const out: Uint8Array[] = []; for (let i = 0; i < b.length; i += n) out.push(b.subarray(i, i + n)); return out; };

const f = (name: string, type: DataType, nullable = true): Field => new Field(name, type, nullable);
const nested = D.List(D.Struct([f('x', D.List(D.LargeList(D.Int8))), f('m', D.Map(D.Int32, D.Utf8))]));
export const TYPES: DataType[] = [
  D.Null, D.Boolean, D.Int8, D.Int16, D.Int32, D.Int64, D.UInt8, D.UInt16, D.UInt32, D.UInt64, D.Float16, D.Float32, D.Float64,
  D.Utf8, D.LargeUtf8, D.Utf8View, D.Binary, D.LargeBinary, D.BinaryView, D.FixedSizeBinary(5), D.FixedSizeBinary(0),
  D.Decimal32(7, 2), D.Decimal64(15, 3), D.Decimal128(10, 2), D.Decimal128(38, 10), D.Decimal256(70, 5), D.Decimal128(5, -2),
  D.Date32, D.Date64, D.Time32('Second'), D.Time32('Millisecond'), D.Time64('Microsecond'), D.Time64('Nanosecond'),
  ...UNITS.flatMap((u) => [D.Timestamp(u, null), D.Timestamp(u, '+02:00'), D.Duration(u)]),
  D.Interval('YearMonth'), D.Interval('DayTime'), D.Interval('MonthDayNano'),
  D.List(D.Int32), D.LargeList(D.Utf8), D.ListView(D.Int64), D.LargeListView(D.Utf8), D.FixedSizeList(D.Int16, 3), D.FixedSizeList(D.Utf8, 0),
  D.Struct([f('a', D.Int32), f('b', D.Utf8), f('c', D.List(D.Float64))]), D.Struct([]), D.Map(D.Utf8, D.Int64), nested,
  D.Dictionary(D.Int8, D.Utf8), D.Dictionary(D.UInt16, D.Int64), D.Dictionary(D.Int64, D.Float64), D.Dictionary(D.Int32, D.List(D.Int32)), D.List(D.Dictionary(D.Int32, D.Utf8)),
  D.RunEndEncoded(D.Int32, D.Utf8), D.RunEndEncoded(D.Int64, D.Int64),
  D.Union([[5, f('i', D.Int32)], [7, f('s', D.Utf8)]], 'Dense'), D.Union([[0, f('i', D.Int64)], [1, f('s', D.Utf8)]], 'Sparse'),
];
const TEXT = ['', 'a', 'hello', 'Zürich', '日本語', 'exactly12byt', 'a string that is longer than twelve bytes', '😀', 'with "quotes"', 'a,b\nc', ' x '];

export function randomValue(t: DataType, r: (n: number) => number, nulls = 5): Raw {
  if (nulls > 0 && r(nulls) === 0) return null;
  const kind = storageOf(t), bits = (n: number): bigint => { let x = 0n; for (let i = 0; i < n; i += 16) x = (x << 16n) | BigInt(r(65536)); return x >> BigInt(n - 1 - r(n)); };
  switch (kind) {
    case 'null': return null;
    case 'bool': return r(2) === 1;
    case 'str': return TEXT[r(TEXT.length)]!;
    case 'bin': return Uint8Array.from({ length: t.kind === 'FixedSizeBinary' ? t.size : r(20) }, () => r(256));
    case 'f16': return r(2000) / 32;
    case 'f32': return Math.fround(r(1e7) / 7);
    case 'f64': return [r(1e9) / 7, -r(100), 0, 1e300, -1.5e-7][r(5)]!;
    case 'interval': return new IntervalValue(t.kind === 'Interval' && t.unit !== 'DayTime' ? r(100) - 50 : 0, t.kind === 'Interval' && t.unit !== 'YearMonth' ? r(100) - 50 : 0,
      t.kind === 'Interval' && t.unit === 'MonthDayNano' ? bits(60) - (1n << 40n) : t.kind === 'Interval' && t.unit === 'DayTime' ? BigInt(r(86400000)) * 1000000n : 0n);
    case 'struct': return t.kind === 'Struct' ? t.fields.map((x) => randomValue(x.type, r, x.nullable ? nulls : 0)) : null;
    case 'union': { const [id, x] = (t as Extract<DataType, { kind: 'Union' }>).fields[r(2)]!; return new UnionValue(id, randomValue(x.type, r, nulls)); }
    case 'list': {
      if (t.kind === 'Map') { const e = t.entries.type as Extract<DataType, { kind: 'Struct' }>; return Array.from({ length: r(4) }, (_, i) => [e.fields[0]!.type.kind === 'Utf8' ? `k${i}` : i, randomValue(e.fields[1]!.type, r, nulls)]); }
      const { type } = elementField(t);
      return Array.from({ length: t.kind === 'FixedSizeList' ? t.size : r(4) }, () => randomValue(type, r, nulls));
    }
    case 'code': return randomValue(t.kind === 'Dictionary' ? t.value : (t as Extract<DataType, { kind: 'RunEndEncoded' }>).values.type, r, nulls);
    default:
  }
  if (t.kind === 'Time32' || t.kind === 'Time64') return r(86400) * { Second: 1, Millisecond: 1e3, Microsecond: 1e6, Nanosecond: 1e9 }[t.unit];
  if (t.kind === 'Date32') return r(40000) - 5000;
  if (t.kind === 'Date64') return (r(40000) - 5000) * 86400000;
  if (t.kind === 'Timestamp') return (r(2e9) - 5e8) * { Second: 1, Millisecond: 1e3, Microsecond: 1e6, Nanosecond: 1 }[t.unit];
  if (isDecimal(t)) { const x = bits(t.precision * 3) % 10n ** BigInt(t.precision); return r(2) === 1 ? -x : x; }
  if (kind === 'wide') { const x = bits(63); return t.kind === 'UInt64' ? x * 2n : r(2) === 1 ? -x : x; }
  for (;;) { const x = Number(bits(32)) * (r(2) ? 1 : -1); if (fitsInt(t, x)) return x; }
}
export const randomColumn = (t: DataType, n: number, r: (n: number) => number, nulls = 5): Vector => Vector.from(t, Array.from({ length: n }, () => randomValue(t, r, nulls)));

export const schemaOf = (types: readonly DataType[]): Schema => new Schema(types.map((t, i) => new Field(`c${i}`, t, true, i % 7 === 0 ? { key: `value ${i}`, 'ключ': '' } : undefined)), { about: 'test' });
export const randomBatch = (schema: Schema, n: number, r: (n: number) => number, nulls = 5): RecordBatch => new RecordBatch(schema, schema.fields.map((x) => randomColumn(x.type, n, r, nulls)), n);

/** Every value as text. */
export function texts(v: Vector): (string | null)[] { const fmt = formatter(v.type, { ...DEFAULT_FORMAT, null: 'NULL' }); return Array.from({ length: v.length }, (_, i) => { const x = v.get(i); return x === null ? null : fmt(x); }); }
export const batchTexts = (bs: readonly RecordBatch[]): (string | null)[][][] => bs.map((b) => b.columns.map(texts));

/** An answer of the real DataFusion for one file: its schema and rows as a printed table, or the error it gave. */
export interface FileCase {
  readonly file?: string; readonly data?: string; readonly latin1?: boolean; readonly columns?: string; readonly options?: Readonly<Record<string, string>>;
  readonly schema?: readonly (readonly [name: string, type: string, nullable: 'YES' | 'NO'])[]; readonly table?: string; readonly inferError?: string; readonly error?: string;
}
export const fixture = (path: string): Buffer => readFileSync(new URL(`../fixtures/${path}`, import.meta.url));
export const fileCases = (format: string): FileCase[] => JSON.parse(fixture(`${format}/expected.json`).toString()) as FileCase[];
export const caseBytes = (format: string, c: FileCase): Buffer => (c.file === undefined ? Buffer.from(c.data!, c.latin1 === true ? 'latin1' : 'utf8') : fixture(`${format}/${c.file}`));
export const caseSchema = (c: FileCase): Schema => new Schema(c.schema!.map(([name, type, nullable]) => new Field(name, parseDataType(type), nullable === 'YES')));
export async function toArray<T>(all: AsyncIterable<T>): Promise<T[]> { const out: T[] = []; for await (const x of all) out.push(x); return out; }
/** DataFusion's message without the lines that only say which file it was. */
export const plainError = (m: string): string => m.replace(/^Error when processing (CSV|JSON) file .*\ncaused by\n/, '');
/** What DataFusion's `show()` prints. */
export const table = (all: readonly RecordBatch[], schema: Schema): string => (all.every((b) => b.numRows === 0) ? 'DataFrame has no rows' : schema.fields.length === 0 ? '++\n++\n++' : formatBatches(all, schema));

function formats(args: readonly string[], input = ''): string {
  const r = spawnSync(python, ['-I', fileURLToPath(new URL('formats.py', import.meta.url)), ...args], { input, encoding: 'utf8', maxBuffer: 1 << 30 });
  if (r.status !== 0) throw new Error(`formats.py failed: ${r.stderr}`);
  return r.stdout;
}
/** Random files and what the real DataFusion makes of them. */
export const randomCases = (format: string, seed: number, n: number): FileCase[] => JSON.parse(formats([format, String(seed), String(n)])) as FileCase[];
/** The files that `COPY` of the real DataFusion writes for some batches. */
export function copies(format: string, jobs: readonly { readonly batch: RecordBatch; readonly options?: Readonly<Record<string, string>> }[]): Buffer[] {
  const dir = mkdtempSync(`${tmpdir()}/copy-`);
  try {
    const list = jobs.map(({ batch, options = {} }, i) => {
      const w = new IpcWriter(batch.schema, { format: 'stream' }), input = `${dir}/${i}.arrows`;
      writeFileSync(input, Buffer.concat([w.encode(batch), w.finish()]));
      return { input, output: `${dir}/${i}.${format}`, format, options };
    });
    formats(['copy'], JSON.stringify(list));
    return list.map((x) => readFileSync(x.output));
  } finally { rmSync(dir, { recursive: true }); }
}
