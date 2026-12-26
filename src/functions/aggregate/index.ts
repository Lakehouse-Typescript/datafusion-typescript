import { DataType as D } from '../../arrow/datatype.ts';
import { sig, signature } from '../signature.ts';
import type { Accumulator, AggregateArgs, AggregateFunction } from '../types.ts';
import { notImpl } from '../../util/errors.ts';
import { approxDistinct } from './approx.ts';
import { bitAnd, bitOr, bitXor, boolAnd, boolOr } from './bits.ts';
import { arrayAgg, median, mode, nthValue, percentileCont, stringAgg } from './collect.ts';
import { anyValue, argMax, argMin, firstValue, lastValue } from './first_last.ts';
import { createSlidingMinMax, max, min } from './minmax.ts';
import { avg, count, sum } from './numeric.ts';
import { doc } from './state.ts';
import { statistics } from './stats.ts';
import { approxMedian, approxPercentileCont, approxPercentileContWithWeight } from './tdigest.ts';

/** GROUPING is replaced while planning grouping sets; it never runs. */
const grouping: AggregateFunction = {
  name: 'grouping',
  signature: signature(sig.variadicAny),
  returnType: () => D.Int32,
  create() { throw notImpl('physical plan is not yet implemented for GROUPING aggregate function'); },
  ignoresDistinct: true,
  doc: doc('General', 'Returns 1 if the data is aggregated across the specified column, or 0 if it is not aggregated in the result set.', 'grouping(expression)'),
};

export const aggregateFunctions: readonly AggregateFunction[] = [
  count, sum, avg, min, max, argMin, argMax, median, mode, percentileCont, arrayAgg, stringAgg, firstValue, lastValue, anyValue, nthValue,
  bitAnd, bitOr, bitXor, boolAnd, boolOr, ...statistics, approxDistinct, approxMedian, approxPercentileCont, approxPercentileContWithWeight, grouping,
];

/**
 * An accumulator for window frames whose start moves, which needs `retract`. Null when the function has none, so that
 * each frame must be computed from scratch.
 */
export function createSliding(f: AggregateFunction, args: AggregateArgs): Accumulator | null {
  if (f === min || f === max) return createSlidingMinMax(f.name as 'min' | 'max', args);
  const acc = f.create(args);
  return acc.retract === undefined ? null : acc;
}
