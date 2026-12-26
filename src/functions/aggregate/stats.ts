/* Variance, covariance, correlation and linear regression (Welford's method). Ported from Apache DataFusion (Apache-2.0). */
import { DataType as D, Field } from '../../arrow/datatype.ts';
import { Scalar, Vector } from '../../arrow/vector.ts';
import { sig, signature } from '../signature.ts';
import type { Accumulator, AggregateFunction } from '../types.ts';
import { ObjectBytes, allValid, counts, doc, doubles, fit, noDistinct } from './state.ts';

const NONE: Float64Array = new Float64Array(0);
const column = (v: Vector): Float64Array => v.plain().data as Float64Array;
/** A Float64 column of `f(i)`, null where that is undefined. */
function results(n: number, f: (i: number) => number | undefined): Vector {
  const out = new Float64Array(n);
  let valid: Uint8Array | null = null;
  for (let i = 0; i < n; i++) {
    const r = f(i);
    if (r === undefined) { valid ??= new Uint8Array(n).fill(1); valid[i] = 0; } else out[i] = r;
  }
  return new Vector(D.Float64, n, out, valid);
}

class Variance implements Accumulator {
  /** 1 divides by n - 1, 0 by n. */
  private readonly less: 0 | 1;
  private readonly root: boolean;
  private n = NONE;
  private mean = NONE;
  private m2 = NONE;
  constructor(less: 0 | 1, root: boolean) { this.less = less; this.root = root; }
  private resize(n: number): void { this.n = fit(this.n, n); this.mean = fit(this.mean, n); this.m2 = fit(this.m2, n); }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups);
    const d = column(args[0]!), valid = allValid(args), { n, mean, m2 } = this;
    for (let i = 0; i < d.length; i++) {
      if (valid !== null && valid[i] === 0) continue;
      const g = groups[i]!, x = d[i]!, k = n[g]! + 1, m = mean[g]!, d1 = x - m, next = d1 / k + m;
      n[g] = k; mean[g] = next; m2[g]! += d1 * (x - next);
    }
  }
  retract(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups);
    const d = column(args[0]!), valid = allValid(args), { n, mean, m2 } = this;
    for (let i = 0; i < d.length; i++) {
      if (valid !== null && valid[i] === 0) continue;
      const g = groups[i]!, x = d[i]!, k = n[g]! - 1, m = mean[g]!, d1 = m - x, next = d1 / k + m;
      if (k <= 0) { n[g] = 0; mean[g] = 0; m2[g] = 0; } else { n[g] = k; mean[g] = next; m2[g]! -= d1 * (next - x); }
    }
  }
  evaluate(numGroups: number): Vector {
    this.resize(numGroups);
    return results(numGroups, (i) => {
      const k = this.n[i]! - this.less;
      // Exactly zero for one value, whatever retracting others has left behind. DataFusion does so only without groups.
      if (k === 1 && this.less === 0 && numGroups === 1) return 0;
      return k <= 0 ? undefined : this.root ? Math.sqrt(this.m2[i]! / k) : this.m2[i]! / k;
    });
  }
  state(numGroups: number): Vector[] { this.resize(numGroups); return [counts(this.n, numGroups), doubles(this.mean, numGroups), doubles(this.m2, numGroups)]; }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups);
    const [n2, mean2, m22] = state.map(column), { n, mean, m2 } = this;
    for (let i = 0; i < n2!.length; i++) {
      const g = groups[i]!, a = n[g]!, b = n2![i]!, k = a + b, d = mean[g]! - mean2![i]!;
      if (b === 0) continue;
      mean[g] = (mean[g]! * a) / k + (mean2![i]! * b) / k;
      m2[g]! += m22![i]! + (d * d * a * b) / k;
      n[g] = k;
    }
  }
  byteSize(): number { return this.n.byteLength * 3; }
}

const NAMES = ['n', 'mx', 'my', 'sxx', 'syy', 'sxy'] as const;
/** What a covariance needs of them. */
const COVARIANCE = ['n', 'mx', 'my', 'sxy'] as const;
/** Means and co-moments of pairs. */
class Pairs implements Accumulator {
  private readonly result: PairResult;
  /** Position of x among the arguments: regr_* functions are called as f(y, x). */
  private readonly x: 0 | 1;
  n = NONE; mx = NONE; my = NONE; sxx = NONE; syy = NONE; sxy = NONE;
  private readonly kept: readonly (typeof NAMES)[number][];
  /** DataFusion has an object for all groups only for correlations, for the others one for each. */
  private readonly single: boolean;
  private readonly bytes = new ObjectBytes();
  constructor(result: PairResult, x: 0 | 1, kept: readonly (typeof NAMES)[number][], single: boolean) { this.result = result; this.x = x; this.kept = kept; this.single = single; }
  private resize(n: number): void { if (n > this.n.length) for (const k of NAMES) this[k] = fit(this[k], n); }
  update(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups);
    this.bytes.note(groups.length, numGroups);
    const xs = column(args[this.x]!), ys = column(args[1 - this.x]!), valid = allValid(args), { n, mx, my, sxx, syy, sxy } = this;
    for (let i = 0; i < xs.length; i++) {
      if (valid !== null && valid[i] === 0) continue;
      const g = groups[i]!, x = xs[i]!, y = ys[i]!, k = n[g]! + 1, dx = x - mx[g]!, dy = y - my[g]!;
      n[g] = k; mx[g]! += dx / k; my[g]! += dy / k;
      const ry = y - my[g]!;
      sxx[g]! += dx * (x - mx[g]!); syy[g]! += dy * ry; sxy[g]! += dx * ry;
    }
  }
  retract(args: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups);
    const xs = column(args[this.x]!), ys = column(args[1 - this.x]!), valid = allValid(args), { n, mx, my, sxx, syy, sxy } = this;
    for (let i = 0; i < xs.length; i++) {
      if (valid !== null && valid[i] === 0) continue;
      const g = groups[i]!, x = xs[i]!, y = ys[i]!, k = n[g]! - 1, dx = x - mx[g]!, dy = y - my[g]!;
      if (k <= 0) { for (const a of NAMES) this[a][g] = 0; continue; }
      n[g] = k; mx[g]! -= dx / k; my[g]! -= dy / k;
      const ry = y - my[g]!;
      sxx[g]! -= dx * (x - mx[g]!); syy[g]! -= dy * ry; sxy[g]! -= dx * ry;
    }
  }
  evaluate(numGroups: number): Vector {
    this.resize(numGroups);
    if (this.result === null) return counts(this.n, numGroups);
    const { n, mx, my, sxx, syy, sxy, result: f } = this;
    return results(numGroups, (i) => f(n[i]!, mx[i]!, my[i]!, sxx[i]!, syy[i]!, sxy[i]!));
  }
  state(numGroups: number): Vector[] { this.resize(numGroups); return [counts(this.n, numGroups), ...this.kept.slice(1).map((k) => doubles(this[k], numGroups))]; }
  merge(state: readonly Vector[], groups: Int32Array, numGroups: number): void {
    this.resize(numGroups);
    this.bytes.note(groups.length, numGroups);
    const none = new Float64Array(state[0]!.length), [bn, bmx, bmy, bxx, byy, bxy] = NAMES.map((k) => { const at = this.kept.indexOf(k); return at < 0 ? none : column(state[at]!); }), { n, mx, my, sxx, syy, sxy } = this;
    for (let i = 0; i < bn!.length; i++) {
      const g = groups[i]!, a = n[g]!, b = bn![i]!, k = a + b, dx = bmx![i]! - mx[g]!, dy = bmy![i]! - my[g]!;
      if (b === 0) continue;
      n[g] = k; mx[g]! += (dx * b) / k; my[g]! += (dy * b) / k;
      sxx[g]! += bxx![i]! + (dx * dx * a * b) / k; syy[g]! += byy![i]! + (dy * dy * a * b) / k; sxy[g]! += bxy![i]! + (dx * dy * a * b) / k;
    }
  }
  byteSize(): number { return this.single ? this.n.length * 48 : this.bytes.of(this.kept.length * 8 + 16); }
}
/** The result from the count, the means and the sums of squares and products; null returns the count itself. */
type PairResult = ((n: number, mx: number, my: number, sxx: number, syy: number, sxy: number) => number | undefined) | null;

const one = (name: string, aliases: string[], less: 0 | 1, root: boolean, section: 'General' | 'Statistical', text: string): AggregateFunction => ({
  name, aliases,
  signature: signature(sig.exact(D.Float64)),
  returnType: () => D.Float64,
  create(a) { if (root) noDistinct(a, 'stddev_pop'); return new Variance(less, root); },
  rejectsDistinct: root,
  stateTypes: () => [D.UInt64, D.Float64, D.Float64],
  doc: doc(section, text, `${name}(expression)`),
});
const pair = (name: string, aliases: string[], x: 0 | 1, result: PairResult, text: string, kept: readonly (typeof NAMES)[number][] = NAMES): AggregateFunction => ({
  name, aliases,
  signature: signature(sig.exact(D.Float64, D.Float64), 'immutable', name === 'corr' ? ['y', 'x'] : undefined),
  returnType: () => (result === null ? D.UInt64 : D.Float64),
  ...(result === null ? { returnField: () => new Field(name, D.UInt64, false), emptyValue: () => Scalar.uint64(0) } : {}),
  create(a) { noDistinct(a, name); return new Pairs(result, x, kept, name === 'corr'); },
  rejectsDistinct: true,
  stateTypes: () => kept.map((k) => (k === 'n' ? D.UInt64 : D.Float64)),
  doc: doc('Statistical', text, x === 1 ? `${name}(expression_y, expression_x)` : `${name}(expression1, expression2)`),
});

const slope = (n: number, sxx: number, sxy: number): number | undefined => (n <= 1 || sxx === 0 ? undefined : sxy / n / (sxx / n));
export const statistics: readonly AggregateFunction[] = [
  one('var', ['var_sample', 'var_samp', 'variance'], 1, false, 'General', 'Returns the statistical sample variance of a set of numbers.'),
  one('var_pop', ['var_population'], 0, false, 'General', 'Returns the statistical population variance of a set of numbers.'),
  one('stddev', ['stddev_samp'], 1, true, 'Statistical', 'Returns the standard deviation of a set of numbers.'),
  one('stddev_pop', [], 0, true, 'Statistical', 'Returns the population standard deviation of a set of numbers.'),
  pair('covar_samp', ['covar'], 0, (n, _mx, _my, _sxx, _syy, sxy) => (n <= 1 ? undefined : sxy / (n - 1)), 'Returns the sample covariance of a set of number pairs.', COVARIANCE),
  pair('covar_pop', [], 0, (n, _mx, _my, _sxx, _syy, sxy) => (n === 0 ? undefined : sxy / n), 'Returns the population covariance of a set of number pairs.', COVARIANCE),
  pair('corr', [], 0, (n, mx, my, sxx, syy, sxy) => {
    if (mx !== mx && my !== my) return NaN;
    if (n < 2 || mx !== mx || my !== my) return undefined;
    const sx = Math.sqrt(sxx / n), sy = Math.sqrt(syy / n);
    return sx === 0 || sy === 0 ? undefined : sxy / n / sx / sy;
  }, 'Returns the coefficient of correlation between two numeric values.'),
  pair('regr_slope', [], 1, (n, _mx, _my, sxx, _syy, sxy) => slope(n, sxx, sxy),
    'Returns the slope of the linear regression line for non-null pairs in aggregate columns. Given input column Y and X: regr_slope(Y, X) returns the slope (k in Y = k*X + b) using minimal RSS fitting.'),
  pair('regr_intercept', [], 1, (n, mx, my, sxx, _syy, sxy) => { const k = slope(n, sxx, sxy); return k === undefined ? undefined : my - k * mx; },
    'Computes the y-intercept of the linear regression line. For the equation (y = kx + b), this function returns b.'),
  pair('regr_count', [], 1, null, 'Counts the number of non-null paired data points.'),
  pair('regr_r2', [], 1, (n, _mx, _my, sxx, syy, sxy) => {
    if (n <= 1 || sxx === 0 || syy === 0) return undefined;
    const c = sxy / n;
    return (c * c) / ((sxx / n) * (syy / n));
  }, 'Computes the square of the correlation coefficient between the independent and dependent variables.'),
  pair('regr_avgx', [], 1, (n, mx) => (n === 0 ? undefined : mx), 'Computes the average of the independent variable (input) expression_x for the non-null paired data points.'),
  pair('regr_avgy', [], 1, (n, _mx, my) => (n === 0 ? undefined : my), 'Computes the average of the dependent variable (output) expression_y for the non-null paired data points.'),
  pair('regr_sxx', [], 1, (n, _mx, _my, sxx) => (n === 0 ? undefined : sxx), 'Computes the sum of squares of the independent variable.'),
  pair('regr_syy', [], 1, (n, _mx, _my, _sxx, syy) => (n === 0 ? undefined : syy), 'Computes the sum of squares of the dependent variable.'),
  pair('regr_sxy', [], 1, (n, _mx, _my, _sxx, _syy, sxy) => (n === 0 ? undefined : sxy), 'Computes the sum of products of paired data points.'),
];
