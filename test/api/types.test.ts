import { type Expr, col, interval, lit, when } from '../../src/api/expr.ts';
import type { Decimal, Interval } from '../../src/arrow/datatype.ts';
type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
const same = <A, B>(_: Equal<A, B>): void => {};
declare const n: Expr<number>, nn: Expr<number | null>, s: Expr<string>, d: Expr<Date>, u: Expr, b: Expr<boolean>, o: Expr<{ a: number; b: string | null }>, m: Expr<Map<string, number>>, p: Expr<Decimal>;
export function check(): void {
  const wide: Expr<number | null> = n; void wide;
  const wide2: Expr<number | string | null> = nn; void wide2;
  const any: Expr = s; void any;
  const back: Expr<string> = u; void back;
  // @ts-expect-error a text is no number
  const no: Expr<number> = s; void no;
  // @ts-expect-error may be null
  const no2: Expr<number> = nn; void no2;
  const r1 = n.gt(1); same<typeof r1, Expr<boolean>>(true);
  const r2 = nn.gt(1); same<typeof r2, Expr<boolean | null>>(true);
  const r3 = n.gt(nn); same<typeof r3, Expr<boolean | null>>(true);
  n.eq(p); n.eq(u); u.eq(n); u.eq('x'); s.eq('x'); s.eq(p); d.gt('2024-01-01'); d.gt(new Date()); p.gt(10); p.eq('1.50'); p.lt(n);
  // @ts-expect-error a text is no number
  n.eq(s);
  // @ts-expect-error a number is no text
  s.gt(10);
  // @ts-expect-error a text is no number
  p.eq(s);
  // @ts-expect-error a text is no number
  n.gt('abc');
  // @ts-expect-error use isNull()
  n.eq(null);
  // @ts-expect-error a date is no number
  n.eq(d);
  const r4 = n.add(1); same<typeof r4, Expr<number>>(true);
  const r5 = n.mul(nn); same<typeof r5, Expr<number | null>>(true);
  const r6 = p.mul(2); same<typeof r6, Expr<Decimal | number>>(true);
  const r61 = p.add(p); same<typeof r61, Expr<Decimal>>(true);
  const r62 = d.sub(d); same<typeof r62, Expr<Interval>>(true);
  const r63 = d.add(d.sub(d)); same<typeof r63, Expr<Date>>(true);
  // @ts-expect-error a text cannot be multiplied
  s.mul(2);
  // @ts-expect-error a text has no other sign
  s.neg();
  // @ts-expect-error a number is no condition
  n.not();
  // @ts-expect-error a number is no condition
  n.and(b);
  // @ts-expect-error a number is no text
  n.like('a%');
  const r7 = d.add(interval('1 day')); same<typeof r7, Expr<Date>>(true);
  const r8 = u.add(1); same<typeof r8, Expr>(true);
  // @ts-expect-error a text is no span of time
  d.add('1 day');
  b.and(n.gt(1)).or(true).and(u);
  // @ts-expect-error a number is no condition
  b.and(n);
  const r9 = o.field('b'); same<typeof r9, Expr<string | null>>(true);
  const r90 = o.field('a'); same<typeof r90, Expr<number>>(true);
  // @ts-expect-error no such member
  o.field('c');
  const r10 = m.field('x'); same<typeof r10, Expr<number | null>>(true);
  const r11 = when(n.gt(1), 'a').when(b, 'b').otherwise(null); same<typeof r11, Expr<string | null>>(true);
  const r12 = lit([1, 2]); same<typeof r12, Expr<number[]>>(true);
  n.in([1, 2, nn]); s.in(['a']);
  // @ts-expect-error a text is no number
  n.in(['a']);
  void col('x').add(1).gt(2);
}
