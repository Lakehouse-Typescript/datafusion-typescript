// Ported from Apache DataFusion's PhysicalGroupBy (Apache-2.0).
/* What rows are grouped by. */
import { type DataType, Field, type Schema } from '../arrow/datatype.ts';
import { GROUPING_ID, groupingIdType } from '../logical/plan.ts';
import { Column, type PhysicalExpr } from '../physical/expr.ts';
import type { ProjectionExpr } from '../physical/projection.ts';
import { notImpl } from '../util/errors.ts';

const sameExprs = (a: readonly ProjectionExpr[], b: readonly ProjectionExpr[]): boolean => a.length === b.length && a.every((x, i) => x.name === b[i]!.name && x.expr.equals(b[i]!.expr));
/** How often the most frequent set repeats: sets that are equal still make groups of their own. */
function maxOrdinal(sets: readonly (readonly boolean[])[]): number {
  const seen = new Map<string, number>();
  let max = 0;
  for (const s of sets) { const k = s.join(), n = seen.get(k) ?? 0; seen.set(k, n + 1); max = Math.max(max, n); }
  return max;
}

export class PhysicalGroupBy {
  readonly exprs: readonly ProjectionExpr[];
  /** Typed nulls that stand for the expressions a grouping set leaves out. */
  readonly nulls: readonly ProjectionExpr[];
  /** One entry per grouping set, with `true` for each expression that it leaves out. */
  readonly sets: readonly (readonly boolean[])[];
  readonly hasGroupingSet: boolean;
  constructor(exprs: readonly ProjectionExpr[], nulls: readonly ProjectionExpr[], sets: readonly (readonly boolean[])[], hasGroupingSet: boolean) { this.exprs = exprs; this.nulls = nulls; this.sets = sets; this.hasGroupingSet = hasGroupingSet; }
  /** A plain GROUP BY. Without expressions, all rows are one group. */
  static of(exprs: readonly ProjectionExpr[]): PhysicalGroupBy { return new PhysicalGroupBy(exprs, [], exprs.length === 0 ? [] : [exprs.map(() => false)], false); }
  /** There is exactly one group, even without input. */
  get isGlobal(): boolean { return this.exprs.length === 0 && !this.hasGroupingSet; }
  get inputs(): PhysicalExpr[] { return this.exprs.map((e) => e.expr); }
  /** The group columns of the output, including the one that tells grouping sets apart. */
  outputs(): Column[] {
    const out = this.exprs.map((e, i) => new Column(e.name, i));
    if (this.hasGroupingSet) out.push(new Column(GROUPING_ID, this.exprs.length));
    return out;
  }
  fields(input: Schema): Field[] {
    const out = this.exprs.map(({ expr, name }, i) => { const f = expr.field(input); return new Field(name, f.type, f.nullable || this.sets.some((s) => s[i]), f.metadata); });
    if (this.hasGroupingSet) out.push(new Field(GROUPING_ID, this.idType, false));
    return out;
  }
  private get idType(): DataType { return groupingIdType(this.exprs.length, maxOrdinal(this.sets)); }
  /** Grouping of rows that have already been grouped this way once. */
  asFinal(): PhysicalGroupBy { return PhysicalGroupBy.of(this.outputs().map((expr) => ({ expr, name: expr.name }))); }
  /** The value of the grouping id column for each set: which columns are left out, the first one being the highest bit, and above that which repetition it is. */
  setIds(): bigint[] {
    const n = this.exprs.length, max = maxOrdinal(this.sets), bits = n + (max === 0 ? 0 : 32 - Math.clz32(max)), seen = new Map<string, number>();
    if (n > 64) throw notImpl('Grouping sets with more than 64 columns are not supported');
    if (bits > 64) throw notImpl(`Grouping sets with ${n} columns and a maximum duplicate ordinal of ${max} require ${bits} bits, which exceeds 64`);
    return this.sets.map((s) => {
      const k = s.join(), ordinal = seen.get(k) ?? 0;
      seen.set(k, ordinal + 1);
      return s.reduce((id, out) => (id << 1n) | (out ? 1n : 0n), 0n) | (BigInt(ordinal) << BigInt(n));
    });
  }
  equals(o: PhysicalGroupBy): boolean {
    return this === o || (sameExprs(this.exprs, o.exprs) && this.sameNulls(o) && this.sameSets(o) && this.hasGroupingSet === o.hasGroupingSet);
  }
  sameNulls(o: PhysicalGroupBy): boolean { return sameExprs(this.nulls, o.nulls); }
  sameSets(o: PhysicalGroupBy): boolean { return this.sets.length === o.sets.length && this.sets.every((s, i) => s.join() === o.sets[i]!.join()); }
  /** As shown in plans, with `text` giving the expressions. */
  texts(text: (e: PhysicalExpr) => string): string[] {
    const one = ({ expr, name }: ProjectionExpr): string => { const t = text(expr); return t === name ? t : `${t} as ${name}`; };
    return this.hasGroupingSet ? this.sets.map((s) => `(${s.map((out, i) => one(out ? this.nulls[i]! : this.exprs[i]!)).join(', ')})`) : this.exprs.map(one);
  }
}
