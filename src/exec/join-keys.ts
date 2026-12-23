/* Comparing the join keys of two sorted inputs. */
import { cmpNum, cmpRaw, cmpStr } from '../arrow/compare.ts';
import { valueType } from '../arrow/datatype.ts';
import { type Raw, type Vector, storageOf } from '../arrow/vector.ts';
import type { SortOptions } from '../physical/order.ts';

/** Says how row `l` of one input compares with row `r` of the other: below 0, 0 or above 0. */
export type KeyOrder = (l: number, r: number) => number;

/** Orders two columns of keys. Unless nulls match, a null on the left comes before one on the right. -0.0 equals 0.0. */
function columnOrder(l: Vector, r: Vector, { descending, nullsFirst }: SortOptions, nullsMatch: boolean): KeyOrder {
  const a = l.plain(), b = r.plain(), s = storageOf(a.type), sign = descending ? -1 : 1;
  const order: KeyOrder = ((): KeyOrder => {
    switch (s) {
      case 'null': return () => 0;
      case 'str': { const x = a.data as readonly string[], y = b.data as readonly string[]; return (i, j) => { const p = x[i]!, q = y[j]!; return p === q ? 0 : sign * cmpStr(p, q); }; }
      case 'bin': case 'interval': case 'list': case 'struct': case 'union': case 'code': { const t = valueType(a.type), inside = nullsFirst !== descending ? -1 : 1; return (i, j) => sign * cmpRaw(t, a.get(i), b.get(j), inside); }
      default: {
        const x = a.data as ArrayLike<number>, y = b.data as ArrayLike<number>;
        // Wide columns may hold numbers on one side and bigints on the other, which `<` and `>` can compare.
        return descending ? (i, j) => { const p = x[i]!, q = y[j]!; return p > q ? -1 : p < q ? 1 : p === q ? 0 : other(q, p); } : (i, j) => { const p = x[i]!, q = y[j]!; return p < q ? -1 : p > q ? 1 : p === q ? 0 : other(p, q); };
      }
    }
  })();
  const av = a.nullCount > 0 || s === 'null' ? a.validBytes() : null, bv = b.nullCount > 0 || s === 'null' ? b.validBytes() : null;
  if (av === null && bv === null) return order;
  const first = nullsFirst ? -1 : 1, both = nullsMatch ? 0 : -1;
  return (i, j) => {
    const p = av === null || av[i] === 1, q = bv === null || bv[j] === 1;
    return p ? (q ? order(i, j) : -first) : q ? first : both;
  };
}
/** Two values of which none is smaller: NaN, or a number and a bigint of the same size. */
function other(a: Raw, b: Raw): number { return typeof a === 'number' && typeof b === 'number' ? cmpNum(a, b) : 0; }

export function keyOrder(l: readonly Vector[], r: readonly Vector[], options: readonly SortOptions[], nullsMatch: boolean): KeyOrder {
  const orders = l.map((c, i) => columnOrder(c, r[i]!, options[i]!, nullsMatch));
  if (orders.length === 1) return orders[0]!;
  if (orders.length === 2) { const [f, g] = orders as [KeyOrder, KeyOrder]; return (i, j) => { const c = f(i, j); return c !== 0 ? c : g(i, j); }; }
  return (i, j) => { for (const f of orders) { const c = f(i, j); if (c !== 0) return c; } return 0; };
}
