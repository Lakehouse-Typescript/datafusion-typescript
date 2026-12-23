import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as double from '../../src/util/libm.ts';
import * as single from '../../src/util/libm32.ts';
import { floatToDecimal, powi } from '../../src/util/num.ts';

type Name = Exclude<keyof typeof double & keyof typeof single, 'R' | 'reduce'>;

/** 20,000 pairs of numbers between `lo` and `hi`. */
function sample(lo: number, hi: number): Float64Array {
  let s = 1;
  const next = (): number => (s = (Math.imul(s, 1664525) + 1013904223) >>> 0) / 2 ** 32;
  return Float64Array.from({ length: 40000 }, () => lo + (next() + next() / 2 ** 32) * (hi - lo));
}
function digest(x: Float64Array): string {
  let h = 0x811c9dc5;
  for (const w of new Uint32Array(x.buffer)) h = Math.imul(h ^ w, 0x1000193) >>> 0;
  return h.toString(16);
}

/** Range of the arguments, then digests of what the C library returns for doubles and for single precision. */
const DIGESTS: Record<Exclude<Name, 'atanh'>, [number, number, string, string]> = {
  exp: [-745, 710, 'b84f6016', '1ae5721a'],
  log: [0, 3, '4cdb5154', 'd557be16'],
  log2: [0, 3, 'bb16dfd9', 'bec0abbd'],
  log10: [0, 1000, '15b15150', 'e64bc41'],
  log1p: [-1, 3, 'a350a7f8', 'd882c389'],
  expm1: [-40, 40, '553bcf86', 'c9b7b773'],
  sinh: [-30, 30, '16943ec2', 'bdca90ce'],
  cosh: [-30, 30, '7871a709', '552922e3'],
  tanh: [-3, 3, '24b54a81', '43a3344f'],
  asinh: [-9, 9, 'e0fcc41d', '19ee17ab'],
  acosh: [1, 9, '9bdb52dc', 'fe31bfc6'],
  pow: [0, 60, 'e62d0fdd', 'eee39009'],
  hypot: [-9, 9, '842196b0', '116075ec'],
  // For doubles, and for asin in single precision too, the closest results instead of the library's.
  cbrt: [-1000, 1000, 'de021cca', 'b55c79d2'],
  sin: [-80, 80, '733ec5c8', '1c183336'],
  cos: [-25, 25, 'e9b0bc0b', 'b0037714'],
  tan: [-200, 200, 'f07f31de', 'f85ce5e8'],
  asin: [-1, 1, '5407e764', 'fcc9fc2a'],
  acos: [-1, 1, '60a68f8', '8d3b48de'],
  atan: [-9, 9, '63e42f8b', '9f0e9469'],
  atan2: [-9, 9, 'ba740b18', 'e120f138'],
};
for (const [name, [lo, hi, wide, narrow]] of Object.entries(DIGESTS) as [Exclude<Name, 'atanh'>, [number, number, string, string]][]) {
  test(`${name} gives the expected bits`, () => {
    const x = sample(lo, hi), y = x.map(Math.fround), run = (f: (a: number, b: number) => number, v: Float64Array): string => digest(new Float64Array(20000).map((_, i) => f(v[2 * i]!, v[2 * i + 1]!)));
    assert.deepEqual([run(double[name], x), run(single[name], y)], [wide, narrow]);
  });
}

test('special values', () => {
  const cases: [Name, readonly number[], number, number][] = [
    ['exp', [-745.1], 5e-324, 0], ['exp', [-708.3], 2.450295530965988e-308, 0], ['exp', [709.78], 1.7928227943945155e308, Infinity], ['exp', [710], Infinity, Infinity], ['exp', [NaN], NaN, NaN],
    ['log', [0], -Infinity, -Infinity], ['log', [-0], -Infinity, -Infinity], ['log', [-1], NaN, NaN], ['log', [Infinity], Infinity, Infinity], ['log', [1], 0, 0], ['log', [5e-324], -744.4400719213812, -Infinity],
    ['log2', [8], 3, 3], ['log2', [1e-310], -1029.7977094150824, -Infinity], ['log10', [1000], 3, 3], ['log10', [0.001], -3, -3], ['log10', [NaN], NaN, NaN],
    ['log1p', [-1], -Infinity, -Infinity], ['log1p', [-0], -0, -0], ['log1p', [-2], NaN, NaN], ['log1p', [Infinity], Infinity, Infinity],
    ['expm1', [-50], -1, -1], ['expm1', [-0], -0, -0], ['expm1', [88.722], 3.3999695177907273e38, 3.399969934178151e38], ['expm1', [Infinity], Infinity, Infinity], ['expm1', [NaN], NaN, NaN],
    ['sinh', [710], 1.1169973830808557e308, Infinity], ['sinh', [-Infinity], -Infinity, -Infinity], ['cosh', [-710], 1.1169973830808557e308, Infinity], ['cosh', [0], 1, 1], ['tanh', [-0], -0, -0], ['tanh', [-30], -1, -1], ['tanh', [NaN], NaN, NaN],
    ['asinh', [1e300], 691.4686750787736, Infinity], ['asinh', [-0], -0, -0], ['acosh', [0.5], NaN, NaN], ['acosh', [1], 0, 0], ['atanh', [1], Infinity, Infinity], ['atanh', [-1], -Infinity, -Infinity], ['atanh', [2], NaN, NaN],
    ['cbrt', [5e-324], 1.7031839360032603e-108, 0], ['cbrt', [1e300], 1e100, Infinity], ['cbrt', [-0], -0, -0], ['cbrt', [-27], -3, -3], ['cbrt', [-Infinity], -Infinity, -Infinity],
    ['sin', [1e22], -0.8522008497671888, -0.734081506729126], ['sin', [Math.PI], 1.2246467991473532e-16, -8.742277657347586e-8], ['sin', [-0], -0, -0], ['sin', [Infinity], NaN, NaN],
    ['cos', [1e300], -0.5753861119575491, NaN], ['cos', [Math.PI / 2], 6.123233995736766e-17, -4.371138828673793e-8], ['cos', [0], 1, 1], ['cos', [NaN], NaN, NaN],
    ['tan', [Math.PI / 2], 16331239353195370, -22877334], ['tan', [-0], -0, -0], ['tan', [-Infinity], NaN, NaN],
    ['asin', [1], 1.5707963267948966, 1.5707963705062866], ['asin', [-0], -0, -0], ['asin', [1.5], NaN, NaN], ['acos', [-1], 3.141592653589793, 3.1415927410125732], ['acos', [1], 0, 0], ['acos', [-2], NaN, NaN],
    ['atan', [-Infinity], -1.5707963267948966, -1.5707963705062866], ['atan', [-0], -0, -0], ['atan2', [-0, -1], -3.141592653589793, -3.1415927410125732], ['atan2', [1, -1e-300], 1.5707963267948966, 1.5707963705062866], ['atan2', [0, 0], 0, 0], ['atan2', [NaN, 1], NaN, NaN],
    ['pow', [1, NaN], 1, 1], ['pow', [NaN, 0], 1, 1], ['pow', [-1, Infinity], 1, 1], ['pow', [-3, 3], -27, -27], ['pow', [-8, 1 / 3], NaN, NaN], ['pow', [0, -1], Infinity, Infinity], ['pow', [-0, 3], -0, -0],
    ['pow', [10, 308], 1e308, Infinity], ['pow', [0.9, 7000], 4.985e-321, 0], ['pow', [5e-324, 0.5], 2.2227587494850775e-162, 0], ['pow', [2, Infinity], Infinity, Infinity],
    ['hypot', [1e200, 1e200], 1.414213562373095e200, Infinity], ['hypot', [1e-200, 3e-200], 3.1622776601683794e-200, 0], ['hypot', [NaN, -Infinity], Infinity, Infinity], ['hypot', [NaN, 1], NaN, NaN],
  ];
  for (const [name, args, wide, narrow] of cases) {
    const call = (f: (a: number, b: number) => number, v: readonly number[]): number => f(v[0]!, v[1]!);
    assert.deepEqual([call(double[name], args), call(single[name], args.map(Math.fround))], [wide, narrow], `${name}(${args.join(', ')})`);
  }
});

test('atanh uses the formula of Rust', () => {
  assert.deepEqual([double.atanh(-0.9999999999999999), double.atanh(1e-5), single.atanh(Math.fround(0.1))], [-18.36840028483855, 0.000010000000000333334, 0.10033535212278366]);
});

test('whole powers as in Rust', () => {
  assert.deepEqual([powi(10, 22), powi(10, 33), powi(10, -3), powi(3, 0), powi(2, -1074)], [1e22, 1.0000000000000001e33, 0.001, 1, 0]);
  assert.deepEqual([floatToDecimal(3.7071285879133553, 38, 37), floatToDecimal(25, 5, -1), floatToDecimal(1.005, 10, 2), floatToDecimal(NaN, 5, 2)], [37071285879133557990439798349523582976n, 3, 100, null]);
});
