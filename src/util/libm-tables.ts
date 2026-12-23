/* Constants for `libm.ts`, most of them computed when the module loads, with whole numbers that stand for multiples of 2 ** -BITS. */

const BITS = 160n, ONE = 1n << BITS;
const times = (a: bigint, b: bigint): bigint => (a * b) >> BITS;
/** A positive or negative double, whose lowest bit is not below 2 ** -BITS. */
const fixed = (x: number): bigint => BigInt(x * 2 ** 80) << (BITS - 80n);
const double = (v: bigint): number => Number(v) * 2 ** -Number(BITS);
/** The closest double and the closest to what it lacks. */
const split = (v: bigint): [number, number] => { const h = BigInt(Number(v)); return [double(h), double(v - h)]; };
/** Sum of x ** n / n over odd n, with alternating signs for the arc tangent and without for the hyperbolic one. */
function arc(x: bigint, sign: 1n | -1n, one = ONE): bigint {
  const sq = (x * x * sign) / one;
  let sum = 0n;
  for (let t = x, n = 1n; t !== 0n; t = (t * sq) / one, n += 2n) sum += t / n;
  return sum;
}
/** Pi in multiples of 1 / `one`. */
const pi = (one: bigint): bigint => 16n * arc(one / 5n, -1n, one) - 4n * arc(one / 239n, -1n, one);
const LN2 = 2n * arc(ONE / 3n, 1n);

/** 2 ** (i / 128) as `head * (1 + tail)`. */
export function expTable(): { tail: Float64Array; head: Float64Array } {
  const x = LN2 >> 7n, tail = new Float64Array(128), head = new Float64Array(128);
  let step = 0n;
  for (let t = ONE, n = 1n; t !== 0n; t = times(t, x) / n++) step += t;
  for (let i = 0, v = ONE; i < 128; i++, v = times(v, step)) { const h = BigInt(Number(v)); head[i] = double(h); tail[i] = double(((v - h) << BITS) / h); }
  return { tail, head };
}

/** Logarithms of 1 / c. `head` has `digits` bits after the point, `tail` is what it lacks. */
export function logTable(c: Float64Array, digits: number, base2 = false): { head: Float64Array; tail: Float64Array } {
  const head = new Float64Array(c.length), tail = new Float64Array(c.length), unit = 1n << (BITS - BigInt(digits)), sum = { last: ONE, ln: 0n };
  c.forEach((x, i) => {
    const v = fixed(x);
    // From the quotient of neighbours, which is close to 1.
    sum.ln -= 2n * arc(((v - sum.last) << BITS) / (v + sum.last), 1n);
    sum.last = v;
    const y = base2 ? (sum.ln << BITS) / LN2 : sum.ln, h = ((y < 0n ? y - unit / 2n : y + unit / 2n) / unit) * unit;
    head[i] = double(h);
    // The last bits are errors of the sum.
    tail[i] = double((y - h + 0x8000n) & ~0xffffn);
  });
  return { head, tail };
}
const list = (s: string): Float64Array => Float64Array.from(s.trim().split(/\s+/), Number);
/** Numbers near the inverses of the middles of 128 parts of [0.6875, 1.375), whose logarithms are almost whole multiples of 2 ** -43. */
export const LOG_INVERSES = list(`
1.4504249240398293 1.442253508327276 1.4341736174350004 1.426183816329995 1.4182825527052965 1.4104682921759335 1.4027396147468003 1.3950954438932313
1.3875338232485754 1.3800539211058593 1.3726542695419708 1.3653332798446802 1.358090204587874 1.3509234892132138 1.3438320840699889 1.3368146974742003
1.329870114677736 1.322997339161106 1.316195352741367 1.3094628125672239 1.3027990455471041 1.2962024229438942 1.2896726275815547 1.2832080305745537
1.276807885983376 1.2704714060687552 1.2641976054949482 1.257985357514882 1.2518337750655457 1.2457421919097305 1.2397094966625508 1.2337348463589233
1.2278176973028803 1.2219570190618474 1.2161519732977757 1.2104018095009725 1.204705805718973 1.1990631185441964 1.1934733004462308 1.1879350812847385
1.1824481322833125 1.1770114976921955 1.1716248121809465 1.1662869231674715 1.1609977486762766 1.1557563220795803 1.1505619105480347 1.1454138888505974
1.140311877374656 1.1352550225747513 1.1302429094831266 1.1252747693068048 1.1203501571039876 1.1154683327680124 1.1106291463292157 1.1058315813301596
1.1010752177696026 1.0963597137952512 1.0916844827550398 1.0870487291277784 1.082452357388312 1.0778948225025884 1.0733751731601076 1.068893585073351
1.0644491706655506 1.0600414846328305 1.0556701316181605 1.051334750556926 1.0470347288442157 1.0427699229652954 1.0385395013738175 1.034343418940345
1.0301811073173315 1.026052043621297 1.0219561082336197 1.0178926505784922 1.0138614436244586 1.0098620186501341 1.0058938559734134 1.00195696235014
0.9961089923088509 0.9884170338185201 0.9808429191005297 0.9733840169987446 0.9660377568876556 0.9588014945307369 0.9516728569073111 0.9446494635965822
0.9377288993026223 0.9309091073790681 0.924187681612722 0.9175626765599192 0.9110320403624034 0.9045935839762024 0.8982456375922825 0.8919860966782501
0.8858131121185129 0.879725075760676 0.8737201372634685 0.8677966405782273 0.8619528050060739 0.8561872354420692 0.8504983927816893 0.8448844572790304
0.8393442741575965 0.8338762249349438 0.8284789320557778 0.8231510800065832 0.8178913903778707 0.8126984007245374 0.8075710029460227 0.8025078881160415
0.7975077379364331 0.792569604966373 0.7876923641254114 0.7828746724940998 0.7781155388790811 0.7734139557869777 0.7687687179914933 0.7641790698041854
0.7596438763692399 0.7551621951078668 0.7507331780216866 0.7463557196361751 0.7420289364869653 0.7377521537065876 0.7335242966002608 0.729344777457841`);
/** The same for 64 parts and logarithms to the base 2. */
export const LOG2_INVERSES = list(`
1.4463276106642393 1.4301675812282968 1.4143648676229383 1.3989068970611538 1.3837838957784339 1.368983882697786 1.3544972916324536 1.3403139676437443
1.3264249304188642 1.3128203652112156 1.299492412370217 1.28643198385998 1.2736319291846832 1.2610838968062879 1.248780314313572 1.2367150450059063
1.2248804968401878 1.2132702353497795 1.2018780785715362 1.190697765061355 1.1797235410550593 1.1689498986205256 1.158371137408455 1.1479820146386086
1.1377775576851088 1.127753150630225 1.1179037012282074 1.1082251967632821 1.098712461056607 1.0893619091634283 1.0801689912316736 1.071129489697672
1.0622406576750423 1.0534977607927976 1.044897877982342 1.0364370289499079 1.0281122132034575 1.0199202450036955 1.0118577522306755 1.003921649236766
0.9922480467550775 0.9770993366178549 0.9624059787315814 0.9481480598286369 0.9343065931261065 0.9208633936884979 0.9078013641840602 0.8951048181512927
0.882758574260473 0.8707481902241709 0.8590602881746972 0.8476822044336688 0.8366013284053287 0.8258064913621258 0.8152865101579193 0.8050314363208223
0.7950310492640542 0.7852760432487271 0.7757575660314712 0.7664670566588946 0.7573965608078645 0.7485380168514022 0.7398844213755009 0.7314286113178112`);
/** Inverses with few digits for 128 parts from 0.70573 on, so that products with them are exact in `pow`. */
export const POW_INVERSES = Float64Array.from({ length: 128 }, (_, i) => {
  const bits = 0x3fe69555 + (i + 0.5) * 0x2000, e = bits >= 0x3ff00000 ? 1 : 0.5, middle = e * (1 + (bits % 0x100000) / 0x100000);
  return middle < 1 ? Math.round(128 / middle) / 128 : Math.round(256 / middle) / 256;
});

/** Sines of the multiples of pi / 64, also as a sum `front + back` where `front` has 24 bits. */
export function sineTable(): { head: Float64Array; tail: Float64Array; front: Float64Array; back: Float64Array } {
  const x = pi(ONE) >> 6n, size = 160, head = new Float64Array(size), tail = new Float64Array(size);
  const series = (first: bigint, k: bigint): bigint => { let s = 0n; for (let t = first, n = k; t !== 0n; t = -times(times(t, x), x) / (n * (n + 1n)), n += 2n) s += t; return s; };
  const s1 = series(x, 2n), c1 = series(ONE, 1n), sines = [0n];
  for (let i = 0, s = 0n, c = ONE; i < 32; i++) { [s, c] = [times(s, c1) + times(c, s1), times(c, c1) - times(s, s1)]; sines.push(i === 31 ? ONE : s); }
  for (let i = 0; i < size; i++) { const j = i % 64, v = sines[j <= 32 ? j : 64 - j]!; [head[i], tail[i]] = split((i >> 6) % 2 === 1 ? -v : v); }
  const front = head.map(Math.fround);
  return { head, tail, front, back: head.map((h, i) => h - front[i]! + tail[i]!) };
}
/** Arc tangents of i / 64. */
export function atanTable(): { head: Float64Array; tail: Float64Array } {
  const head = new Float64Array(65), tail = new Float64Array(65);
  for (let i = 0n, v = 0n; i <= 64n; i++, v += arc((ONE * 64n) / (4096n + i * (i - 1n)), -1n)) [head[Number(i)], tail[Number(i)]] = split(v);
  return { head, tail };
}

let circle = 0n;
/** Writes x = n * pi / 64 + r to `out`, as r, what r lacks, and n modulo 128. For any finite x. */
export function reduceExactly(x: number, out: Float64Array): void {
  const bits = 1200n;
  if (circle === 0n) circle = pi(1n << bits) >> 6n;
  let e = 0;
  while (!Number.isInteger(x)) { x *= 2; e++; }
  const v = (BigInt(x) << bits) >> BigInt(e), n = (2n * v + (v < 0n ? -circle : circle)) / (2n * circle), r = (v - n * circle) >> (bits - BITS), h = BigInt(Number(r));
  out[0] = double(h);
  out[1] = double(r - h);
  out[2] = Number(n & 127n);
}
