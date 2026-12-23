// Ported from Apache DataFusion's functions-table/generate_series.rs (Apache-2.0).
/* The table functions `generate_series` and `range`. */
import { addInterval } from '../arrow/arith.ts';
import { RecordBatch } from '../arrow/batch.ts';
import { DataType as D, Field, Schema, debugType, typeToString } from '../arrow/datatype.ts';
import { sizeFor } from '../arrow/size.ts';
import { Vector } from '../arrow/vector.ts';
import type { ScanRequest, TableProvider } from '../catalog/provider.ts';
import { type BatchGenerator, LazyMemoryExec } from '../exec/stream.ts';
import { type Expr, scalarDebug } from '../logical/expr.ts';
import { Column, PhysicalSortKey } from '../physical/expr.ts';
import type { ExecutionPlan, SessionState } from '../physical/plan.ts';
import { planErr } from '../util/errors.ts';
import type { IntervalValue } from '../util/time.ts';
import type { TableFunction } from './registry.ts';

type Step = bigint | IntervalValue;
/** `end` belongs to the series if `inclusive`. */
interface Range { readonly start: bigint; readonly end: bigint; readonly step: Step; readonly inclusive: boolean }
const LEAST = -(2n ** 63n), GREATEST = 2n ** 63n - 1n;
const isDown = (s: Step): boolean => (typeof s === 'bigint' ? s < 0n : s.months < 0 || s.days < 0 || s.nanos < 0n);

/** A table with the single column `value`. Without a range it has no rows. */
class SeriesTable implements TableProvider {
  readonly type = 'base';
  readonly schema: Schema;
  private readonly name: string;
  private readonly range: Range | null;
  constructor(name: string, type: Field['type'], range: Range | null) { this.name = name; this.schema = new Schema([new Field('value', type, false)]); this.range = range; }
  async scan(session: SessionState, { projection }: ScanRequest): Promise<ExecutionPlan> {
    const { range } = this, ordered = range !== null && typeof range.step === 'bigint' && projection?.length !== 0;
    const orderings = ordered ? [[new PhysicalSortKey(new Column('value', 0), isDown(range.step), false)]] : [];
    return new LazyMemoryExec(this.schema, [new Series(this.name, this.schema, range, session.config.num('execution.batch_size'))], { projection, orderings });
  }
}
class Series implements BatchGenerator {
  private readonly name: string;
  private readonly schema: Schema;
  private readonly range: Range | null;
  private readonly size: number;
  constructor(name: string, schema: Schema, range: Range | null, size: number) { this.name = name; this.schema = schema; this.range = range; this.size = size; }
  toString(): string { const r = this.range; return `${this.name}: ${r === null ? 'empty' : `start=${r.start}, end=${r.end}, batch_size=${this.size}`}`; }
  *batches(): Generator<RecordBatch, void, undefined> {
    const { range: r, size } = this;
    if (r === null) return;
    const { start, end, step, inclusive } = r;
    if (typeof step === 'bigint') {
      const up = step > 0n, room = (up ? end - start : start - end) - (inclusive ? 0n : 1n);
      yield* this.integers(start, step, room < 0n ? 0n : room / (up ? step : -step) + 1n);
    } else {
      const { type } = this.schema.fields[0]!, tz = type.kind === 'Timestamp' ? type.tz : null, down = isDown(step);
      const inside = (v: bigint): boolean => (v === end ? inclusive : down ? v > end : v < end);
      let v: bigint | null = start;
      while (v !== null && inside(v)) {
        const values: bigint[] = [];
        while (v !== null && values.length < size && inside(v)) { values.push(v); try { v = v === end ? null : addInterval(v, 'Nanosecond', tz, step); } catch { v = null; } }
        yield this.batch(Vector.from(type, values));
      }
    }
  }
  private *integers(start: bigint, step: bigint, count: bigint): Generator<RecordBatch, void, undefined> {
    const last = start + (count - 1n) * step, limit = BigInt(Number.MAX_SAFE_INTEGER), small = (v: bigint): boolean => v <= limit && v >= -limit;
    for (let at = 0n; at < count; at += BigInt(this.size)) {
      const n = Number(count - at < BigInt(this.size) ? count - at : BigInt(this.size)), from = start + at * step;
      if (small(from) && small(last)) {
        const out = new Float64Array(n), a = Number(from), d = n > 1 ? Number(step) : 0;
        for (let i = 0; i < n; i++) out[i] = a + i * d;
        yield this.batch(new Vector(D.Int64, n, out));
      } else yield this.batch(Vector.from(D.Int64, Array.from({ length: n }, (_, i) => from + BigInt(i) * step)));
    }
  }
  private batch(v: Vector): RecordBatch { sizeFor(v, this.size); return new RecordBatch(this.schema, [v], v.length); }
}

const PER_UNIT = { Second: 1_000_000_000n, Millisecond: 1_000_000n, Microsecond: 1000n, Nanosecond: 1n };
const typeOf = (e: Expr): string => (e.kind === 'literal' ? typeToString(e.value.type) : String(e)), isUntypedNull = (e: Expr): boolean => e.kind === 'literal' && e.value.type.kind === 'Null';
const literalText = (e: Expr): string => (e.kind === 'literal' ? `Literal(${scalarDebug(e.value)}, None)` : String(e));
function checkStep({ months, days, nanos }: IntervalValue): void {
  const up = months > 0 || days > 0 || nanos > 0n, down = months < 0 || days < 0 || nanos < 0n;
  if (!up && !down) throw planErr('Step interval cannot be zero');
  if (up && down) throw planErr('Step interval cannot have mixed signs');
}
class SeriesFunction implements TableFunction {
  readonly name: string;
  private readonly inclusive: boolean;
  constructor(name: string, inclusive: boolean) { this.name = name; this.inclusive = inclusive; }
  call(args: readonly Expr[]): TableProvider {
    if (args.length === 0 || args.length > 3) throw planErr(`${this.name} function requires 1 to 3 arguments`);
    const first = args[0]!;
    if (first.kind !== 'literal') throw planErr('Arguments must be literals');
    switch (first.value.type.kind) {
      case 'Null': case 'Int64': return this.integers(args);
      case 'Timestamp': return this.timestamps(args);
      case 'Date32': return this.dates(args);
      default: throw planErr(`Argument #1 must be an INTEGER, TIMESTAMP, DATE or NULL, got ${typeOf(first)}`);
    }
  }
  private table(type: Field['type'], start: bigint | null, end: bigint | null, step: Step | null): TableProvider {
    return new SeriesTable(this.name, type, start === null || end === null || step === null ? null : { start, end, step, inclusive: this.inclusive });
  }
  private integers(args: readonly Expr[]): TableProvider {
    const values: bigint[] = [];
    args.forEach((e, i) => {
      if (isUntypedNull(e)) return;
      if (e.kind !== 'literal' || e.value.type.kind !== 'Int64' || e.value.isNull) throw planErr(`Argument #${i + 1} must be an INTEGER or NULL, got ${literalText(e)}`);
      values.push(BigInt(e.value.value as number | bigint));
    });
    if (values.length !== args.length) return this.table(D.Int64, null, null, null);
    const [start, end, step] = values.length === 1 ? [0n, values[0]!, 1n] : [values[0]!, values[1]!, values[2] ?? 1n];
    if (step === 0n) throw planErr('Step cannot be zero');
    return this.table(D.Int64, start, end, step);
  }
  private interval(e: Expr): IntervalValue | null {
    if (isUntypedNull(e)) return null;
    if (e.kind === 'literal' && e.value.type.kind === 'Interval' && e.value.type.unit === 'MonthDayNano') return e.value.value as IntervalValue | null;
    throw planErr(`Third argument for ${this.name} must be an INTERVAL or NULL constant, got ${typeOf(e)}`);
  }
  private timestamps(args: readonly Expr[]): TableProvider {
    const { name } = this;
    if (args.length !== 3) throw planErr(`${name} function with timestamps requires exactly 3 arguments`);
    const nanos = (e: Expr, which: string): bigint | null => {
      if (isUntypedNull(e)) return null;
      if (e.kind !== 'literal' || e.value.type.kind !== 'Timestamp') throw planErr(`${which} argument for ${name} must be a TIMESTAMP or NULL constant, got ${typeOf(e)}`);
      if (e.value.isNull) return null;
      const v = e.value.value as number | bigint, n = BigInt(v) * PER_UNIT[e.value.type.unit];
      if (n < LEAST || n > GREATEST) throw planErr(`${which} argument for ${name} is out of range of nanosecond timestamps: ${v} (${debugType(e.value.type)}) is outside 1677-09-21T00:12:43.145224192 to 2262-04-11T23:47:16.854775807`);
      return n;
    };
    const start = nanos(args[0]!, 'First'), end = nanos(args[1]!, 'Second'), step = this.interval(args[2]!), t = args[0]!;
    if (start !== null && end !== null && step !== null) checkStep(step);
    return this.table(D.Timestamp('Nanosecond', t.kind === 'literal' && t.value.type.kind === 'Timestamp' ? t.value.type.tz : null), start, end, step);
  }
  private dates(args: readonly Expr[]): TableProvider {
    const { name } = this, type = D.Timestamp('Nanosecond', null);
    if (args.length !== 3) throw planErr(`${name} function with dates requires exactly 3 arguments`);
    const nanos: bigint[] = [];
    for (const [i, which] of ['First', 'Second'].entries()) {
      const e = args[i]!;
      if (e.kind !== 'literal' || (e.value.type.kind !== 'Date32' && !isUntypedNull(e))) throw planErr(`${which} argument for ${name} must be a DATE or NULL constant, got ${typeOf(e)}`);
      if (e.value.isNull) return this.table(type, null, null, null);
      nanos.push(BigInt(e.value.value as number) * 86_400_000_000_000n);
    }
    const step = this.interval(args[2]!);
    if (step === null) return this.table(type, null, null, null);
    ['First', 'Second'].forEach((which, i) => { if (nanos[i]! < LEAST || nanos[i]! > GREATEST) throw planErr(`${which} argument for ${name} is out of range of nanosecond timestamps`); });
    checkStep(step);
    return this.table(type, nanos[0]!, nanos[1]!, step);
  }
}
export const seriesFunctions: readonly TableFunction[] = [new SeriesFunction('generate_series', true), new SeriesFunction('range', false)];
