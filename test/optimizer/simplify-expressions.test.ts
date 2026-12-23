import { testRule } from '../support/optimize.ts';

const T = `CREATE TABLE t (i INT, n BIGINT NOT NULL, m BIGINT NOT NULL, f DOUBLE, nf DOUBLE NOT NULL, d DECIMAL(10,2), nd DECIMAL(10,0) NOT NULL, s VARCHAR, ns VARCHAR NOT NULL, b BOOLEAN,
  c BOOLEAN, nb BOOLEAN NOT NULL, ts TIMESTAMP, tm TIMESTAMP(3), tz TIMESTAMPTZ, dt DATE)`;
const Z = `CREATE TABLE z AS SELECT arrow_cast(x, 'Timestamp(ns, "Europe/Berlin")') AS b, arrow_cast(x, 'Timestamp(ns, "Asia/Kolkata")') AS k, arrow_cast(x, 'Timestamp(s)') AS sec,
  arrow_cast(1.5, 'Float32') AS f32, arrow_cast('a', 'Dictionary(Int32, Utf8)') AS dict, arrow_cast(1, 'UInt8') AS u8 FROM x`;
/** Tests lines `expression => what becomes of it`, with columns of `table`. Lines with `#` are headings. */
const testExprs = (setup: readonly string[], table: string, lines: string): void => testRule('simplify_expressions', setup, lines.split('\n').filter((l) => l !== '' && !l.startsWith('#')).map((l) => {
  const at = l.indexOf(' => '), to = l.slice(at + 4);
  return `SELECT ${l.slice(0, at)} AS x FROM ${table}\n  ${/^(!|\(same\)$)/.test(to) ? to : `Projection: ${to} AS x\n    TableScan: ${table}`}`;
}).join('\n\n'));

testExprs([T], 't', String.raw`
# Constants
1 + 2 * 3 => Int64(7)
upper('a') || lower('B') => Utf8("Ab")
1 / 0 => (same)
CASE WHEN n > 0 THEN 1 / 0 ELSE 2 END => (same)
now() IS NULL => Boolean(false)
random() < 2 => random() < Float64(2)
i + (1 + 2) => CAST(t.i AS Int64) + Int64(3)
abs(-1) + n => Int64(1) + t.n
regexp_replace('aaa', '((a{50}){50}){50}', 'x') => Utf8("aaa")
'aaa' ~ '((a{50}){50}){50}' => (same)
arrow_cast(1, 'Int8') = CAST(i AS TINYINT) => Int8(1) = CAST(t.i AS Int8)
nvl2(NULL, 1, n) => t.n
CAST(NULL AS INT) + i => Int32(NULL)
named_struct('a', 1)['a'] + n => Int64(1) + t.n
CAST(struct(1, 2) AS STRUCT<x INT, y INT>) => CAST(Struct({c0:1,c1:2}) AS Struct("x": Int32, "y": Int32))
-(-(9223372036854775807)) => Int64(9223372036854775807)

# Order of operands
1 < i => t.i > Int32(1)
1 IS DISTINCT FROM i => t.i IS DISTINCT FROM Int32(1)
i = n => (same)
n = i => (same)
s < 'a' AND 'b' > s => t.s < Utf8View("a") AND Utf8View("b") > t.s
1 + i > n => (same)
3 - i => (same)
'a' LIKE s => Utf8View("a") LIKE t.s

# Null operands
i > NULL => Boolean(NULL)
NULL * n => Int64(NULL)
NULL AND b => Boolean(NULL) AND t.b
NULL AND NULL => Boolean(NULL)
b OR NULL => t.b OR Boolean(NULL)
NULL IS DISTINCT FROM i => Int32(NULL) IS DISTINCT FROM t.i
NULL || s => Utf8View(NULL)

# = and != with Booleans
b = true => t.b
true = b => t.b
b = false => NOT t.b
b != true => NOT t.b
b != false => t.b
false != nb => t.nb
b = NULL => Boolean(NULL)
i = i => t.i IS NOT NULL OR Boolean(NULL)
n = n => Boolean(true)
b = b => t.b IS NOT NULL OR Boolean(NULL)
random() = random() => (same)
i != i => (same)

# OR
true OR b => Boolean(true)
false OR b => t.b
b OR true => Boolean(true)
b OR false => t.b
nb OR NOT nb => Boolean(true)
NOT nb OR nb => Boolean(true)
b OR NOT b => (same)
b OR (c OR b) => t.c OR t.b
(b OR c) OR b => t.b OR t.c
b OR (b AND c) => t.b
(b AND c) OR c => t.c
i = 1 OR (s = 'a' OR 1 = i) => t.s = Utf8View("a") OR t.i = Int32(1)
(b AND c) OR (b AND nb) => t.b AND (t.c OR t.nb)
(b AND c AND i > 1) OR (nb AND c AND b) => t.c AND t.b AND (t.i > Int32(1) OR t.nb)
(b AND c) OR (c AND b AND nb) => t.c AND t.b
(random() < 1 AND b) OR (random() < 1 AND c) => random() < Float64(1) AND t.b OR random() < Float64(1) AND t.c

# AND
true AND b => t.b
false AND b => Boolean(false)
b AND true => t.b
b AND false => Boolean(false)
nb AND NOT nb => Boolean(false)
b AND NOT b => (same)
b AND (c AND b) => t.c AND t.b
(b AND c) AND b => t.b AND t.c
b AND (b OR c) => t.b
(b OR c) AND c => t.c
i >= 5 AND i <= 5 => t.i = Int32(5)
i >= n AND i <= n => CAST(t.i AS Int64) = t.n
i <= 5 AND i >= 5 => t.i <= Int32(5) AND t.i >= Int32(5)
i = 1 AND i != 2 => t.i = Int32(1)
i != 2 AND i = 1 => t.i = Int32(1)
i = 1 AND i != 1 => t.i = Int32(1) AND t.i != Int32(1)
f = 0.0 AND f != -0.0 => (same)

# Arithmetic
i * 1 => CAST(t.i AS Int64)
1 * i => CAST(t.i AS Int64)
i * CAST(1 AS BIGINT) => CAST(t.i AS Int64)
d * 1.0 => CAST(t.d AS Float64)
n * 0 => Int64(0)
i * 0 => (same)
0 * n => Int64(0)
nf * 0 => t.nf * Float64(0)
f * 1 => t.f
i / 1 => CAST(t.i AS Int64)
d / 1 => CAST(t.d AS Decimal128(14, 6))
0 / n => (same)
i % 1 => (same)
n % 1 => Int64(0)
nd % 1 => Decimal128(0,10,0)
nf % 1 => t.nf % Float64(1)
- (- i) => t.i
-(-(- i)) => (- t.i)
n + 0 => (same)

# Bits
n & 0 => Int64(0)
0 & n => Int64(0)
i & 0 => (same)
i & i => t.i
i & (n & i) => t.n & CAST(t.i AS Int64)
(i & n) & i => CAST(t.i AS Int64) & t.n
n & (n | m) => t.n
i & (i | n) => (same)
(m | n) & n => t.n
n | 0 => t.n
i | 0 => CAST(t.i AS Int64)
0 | i => CAST(t.i AS Int64)
i | (n | i) => t.n | CAST(t.i AS Int64)
n | (n & m) => t.n
i | (n & i) => (same)
n ^ 0 => t.n
i ^ 0 => (same)
0 ^ n => t.n
n ^ n => Int64(0)
i ^ i => (same)
n ^ (m ^ n) => t.m
(n ^ m) ^ n => t.m
(n ^ m ^ n) ^ n => t.m BIT_XOR t.n
n >> 0 => t.n
i << 0 => CAST(t.i AS Int64)
0 << i => (same)

# NOT
NOT (i > 1) => t.i <= Int32(1)
NOT (i <= 1) => t.i > Int32(1)
NOT (i = 1 AND s != 'a') => t.i != Int32(1) OR t.s = Utf8View("a")
NOT (b OR NOT c) => NOT t.b AND t.c
NOT (NOT b) => t.b
NOT (i IS DISTINCT FROM 1) => t.i IS NOT DISTINCT FROM Int32(1)
NOT (i BETWEEN 1 AND 3) => t.i < Int32(1) OR t.i > Int32(3)
NOT (i NOT BETWEEN 1 AND 3) => t.i >= Int32(1) AND t.i <= Int32(3)
NOT (i IN (1, 2)) => t.i NOT IN ([Int32(1), Int32(2)])
NOT (i NOT IN (1, 2)) => t.i IN ([Int32(1), Int32(2)])
NOT (s LIKE 'a%') => t.s NOT LIKE Utf8View("a%")
NOT (s ILIKE 'a%') => t.s NOT ILIKE Utf8View("a%")
NOT (s ~ 'a.c') => t.s !~ Utf8View("a.c")
NOT (s !~* 'a.c') => t.s ~* Utf8View("a.c")
NOT (b IS NULL) => t.b IS NOT NULL
NOT (b IS TRUE) => (same)
NOT (i IS NOT NULL) => t.i IS NULL
NOT b => (same)
NOT (i + 1 = 2) => CAST(t.i AS Int64) + Int64(1) != Int64(2)

# IS
n IS NULL => Boolean(false)
n IS NOT NULL => Boolean(true)
i IS NULL => (same)
(n > 1) IS UNKNOWN => Boolean(false)
(i > 1) IS NOT UNKNOWN => t.i > Int32(1) IS NOT UNKNOWN
(n > 1) IS NOT UNKNOWN => Boolean(true)
nb IS TRUE => (same)

# CASE
CASE WHEN true THEN i ELSE n END => CAST(t.i AS Int64)
CASE WHEN false THEN i ELSE n END => t.n
CASE WHEN false THEN i END => Int32(NULL)
CASE WHEN b THEN 1 WHEN true THEN 2 WHEN c THEN 3 END => CASE WHEN t.b THEN Int64(1) ELSE Int64(2) END
CASE WHEN false THEN 1 WHEN b THEN 2 WHEN false THEN 3 ELSE 4 END => CASE WHEN t.b THEN Int64(2) ELSE Int64(4) END
CASE WHEN i > 0 THEN 1 WHEN b THEN 2 ELSE 3 END = 1 => CASE WHEN t.i > Int32(0) THEN Boolean(true) WHEN t.b THEN Boolean(false) ELSE Boolean(false) END
CASE WHEN i > 0 THEN 'a' WHEN b THEN 'b' END != 'a' => CASE WHEN t.i > Int32(0) THEN Boolean(false) WHEN t.b THEN Boolean(true) END
CASE i WHEN 0 THEN 'a' ELSE 'b' END = 'a' => (same)
CASE WHEN b THEN true ELSE false END => t.b IS NOT DISTINCT FROM Boolean(true)
CASE WHEN nb THEN true ELSE false END => t.nb
CASE WHEN nb THEN false ELSE true END => NOT t.nb
CASE WHEN b THEN c ELSE nb END => t.b IS NOT DISTINCT FROM Boolean(true) AND t.c OR t.b IS DISTINCT FROM Boolean(true) AND t.nb
CASE WHEN nb THEN c END => t.nb AND t.c OR NOT t.nb AND Boolean(NULL)
CASE WHEN b THEN true WHEN c THEN false ELSE nb END => t.b IS NOT DISTINCT FROM Boolean(true) OR t.b IS DISTINCT FROM Boolean(true) AND t.c IS DISTINCT FROM Boolean(true) AND t.nb
CASE WHEN b THEN true WHEN c THEN nb WHEN nb THEN c ELSE nb END => (same)
CASE WHEN b THEN true WHEN c THEN false WHEN nb THEN true ELSE false END => t.b IS NOT DISTINCT FROM Boolean(true) OR t.nb AND t.b IS DISTINCT FROM Boolean(true) AND t.c IS DISTINCT FROM Boolean(true)
CASE WHEN b THEN true WHEN c THEN false WHEN nb THEN true WHEN b IS NULL THEN true ELSE false END => (same)
CASE WHEN b THEN true WHEN c THEN true WHEN nb THEN true ELSE false END => t.b IS NOT DISTINCT FROM Boolean(true) OR t.c IS NOT DISTINCT FROM Boolean(true) OR t.nb
CASE WHEN b THEN true WHEN c THEN true WHEN nb THEN true END => t.b IS NOT DISTINCT FROM Boolean(true) OR t.c IS NOT DISTINCT FROM Boolean(true) OR t.nb OR Boolean(NULL)
CASE WHEN b THEN true WHEN c THEN true WHEN nb THEN true ELSE c END => (same)
CASE WHEN i > 0 THEN true ELSE false END => CASE WHEN t.i > Int32(0) THEN Boolean(true) ELSE Boolean(false) END

# Functions
coalesce(NULL, i, NULL) => CASE WHEN t.i IS NOT NULL THEN t.i ELSE Int32(NULL) END
coalesce(n, i) => t.n
coalesce(i) => t.i
nullif(i, 1) => (same)
nvl(i, 0) => CASE WHEN CAST(t.i AS Int64) IS NOT NULL THEN CAST(t.i AS Int64) ELSE Int64(0) END
concat('a', 'b', s, NULL, 'c', 'd') => concat(Utf8View("ab"), t.s, Utf8View("cd"))
concat('', s, '') => concat(t.s)
concat(s, s) => (same)
concat_ws(',', 'a', 'b', s, NULL, '', 'c') => concat_ws(Utf8View(","), Utf8View("a,b"), t.s, Utf8View(",c"))
concat_ws('', s, 'a', NULL, 'b') => concat(t.s, Utf8View("ab"))
concat_ws(NULL, s, 'a') => Utf8View(NULL)
concat_ws(s, 'a', NULL, 'b') => concat_ws(t.s, Utf8View("a"), Utf8View("b"))
starts_with(s, 'a%_\\') => t.s LIKE Utf8View("a\%\_\\\\%")
starts_with(s, ns) => (same)
ends_with(s, 'a') => (same)
regexp_like(s, 'a.c') => t.s ~ Utf8View("a.c")
regexp_like(s, 'a.c', 'i') => t.s ~* Utf8View("a.c")
regexp_like(s, 'a.c', 'g') => (same)
regexp_like(s, 'a.c', 's') => (same)
regexp_like(s, ns) => t.s ~ t.ns
array_has(make_array(1, 2, 3), i) => t.i IN ([Int32(1), Int32(2), Int32(3)])
array_has(make_array(1, 2, 3, 4), n) => t.n IN ([Int64(1), Int64(2), Int64(3), Int64(4)])
array_has(make_array(n), i) => CAST(t.i AS Int64) = t.n
array_has(make_array(1, NULL), i) => array_has(List([1, ]), CAST(t.i AS Int64))
array_has(NULL, i) => Boolean(NULL)
power(i, 0) => (same)
power(i, 1) => CAST(t.i AS Float64)
power(i, 2) => (same)
log(2, power(2, i)) => (same)
log(1.0, i) => (same)
log(i, i) => (same)
arrow_cast(i, 'Int32') => t.i
arrow_cast(i, 'Int64') => CAST(t.i AS Int64)
arrow_try_cast(s, 'Int64') => TRY_CAST(t.s AS Int64)

# BETWEEN
i BETWEEN 1 AND 10 => t.i >= Int32(1) AND t.i <= Int32(10)
i NOT BETWEEN 1 AND 10 => t.i < Int32(1) OR t.i > Int32(10)
n BETWEEN i AND i => t.n = CAST(t.i AS Int64)

# LIKE
s LIKE '%' => CASE t.s IS NOT NULL WHEN Boolean(true) THEN Boolean(true) END
ns LIKE '%' => Boolean(true)
s NOT LIKE '%' => CASE t.s IS NOT NULL WHEN Boolean(true) THEN Boolean(false) END
ns NOT ILIKE '%' => Boolean(false)
s LIKE NULL => Boolean(NULL)
s LIKE 'abc' => t.s = Utf8View("abc")
s NOT LIKE 'abc' => t.s != Utf8View("abc")
s ILIKE 'abc' => t.s ILIKE Utf8View("abc")
s LIKE 'a%%%b%%' => t.s LIKE Utf8View("a%b%")
s LIKE 'a\\%%%b' => t.s LIKE Utf8View("a\\%%%b")
s LIKE 'a_c' => t.s LIKE Utf8View("a_c")
s LIKE '' => t.s = Utf8View("")
s SIMILAR TO 'abc' => t.s SIMILAR TO Utf8View("abc")

# Regular expressions
s ~ '' => CASE t.s IS NOT NULL WHEN Boolean(true) THEN Boolean(true) END
s !~ '' => CASE t.s IS NOT NULL WHEN Boolean(true) THEN Boolean(false) END
ns ~ '' => Boolean(true)
s ~ 'foo' => t.s LIKE Utf8View("%foo%")
s !~ 'foo' => t.s NOT LIKE Utf8View("%foo%")
s ~* 'foo' => t.s ILIKE Utf8View("%foo%")
s !~* 'foo' => t.s NOT ILIKE Utf8View("%foo%")
s ~ '^foo' => t.s LIKE Utf8View("foo%")
s ~ 'foo$' => t.s LIKE Utf8View("%foo")
s ~ '^foo$' => t.s = Utf8View("foo")
s ~* '^foo$' => t.s ILIKE Utf8View("foo")
s !~ '^foo$' => t.s != Utf8View("foo")
s ~ '^$' => t.s = Utf8View("")
s ~ '.*' => t.s IS NOT NULL OR Boolean(NULL)
s ~ '^.*$' => t.s ~ Utf8View("^.*$")
s ~ '.+' => t.s ~ Utf8View(".+")
s ~ 'f.o' => t.s ~ Utf8View("f.o")
s ~ '^(foo|bar)$' => t.s = Utf8View("foo") OR t.s = Utf8View("bar")
s !~ '^(foo|bar)$' => t.s != Utf8View("foo") AND t.s != Utf8View("bar")
s ~ '^(foo)$' => t.s = Utf8View("foo")
s ~ '^(a|b|c|d|e)$' => t.s ~ Utf8View("^(a|b|c|d|e)$")
s ~ 'foo|bar' => t.s LIKE Utf8View("%foo%") OR t.s LIKE Utf8View("%bar%")
s ~* 'foo|bar' => t.s ILIKE Utf8View("%foo%") OR t.s ILIKE Utf8View("%bar%")
s ~ 'a|b|c|d' => t.s ~ Utf8View("a|b|c|d")
s ~ 'foo%|b_r' => t.s ~ Utf8View("foo%|b_r")
s ~ '[abc]' => t.s ~ Utf8View("[abc]")
s ~ '\\d+' => t.s ~ Utf8View("\\d+")
s ~ '(' => ! Error during planning: Regular expression did not compile: regex parse error:
s ~ ns => (same)
s ~ NULL => Boolean(NULL)
s ~ '[a]' => t.s LIKE Utf8View("%a%")
s ~ '[^a]' => t.s ~ Utf8View("[^a]")
s ~ '[a-a]b' => t.s LIKE Utf8View("%ab%")
s ~ 'a{1}' => t.s LIKE Utf8View("%a%")
s ~ 'a{2}' => t.s ~ Utf8View("a{2}")
s ~ '(?:a)' => t.s LIKE Utf8View("%a%")
s ~ '(a)' => t.s ~ Utf8View("(a)")
s ~ '(?i)a' => t.s ~ Utf8View("(?i)a")
s ~ '(?i)1' => t.s LIKE Utf8View("%1%")
s ~* '1' => t.s ILIKE Utf8View("%1%")
s ~ '\Aa\z' => t.s = Utf8View("a")
s ~ 'a||b' => t.s LIKE Utf8View("%a%") OR CASE t.s IS NOT NULL WHEN Boolean(true) THEN Boolean(true) END OR t.s LIKE Utf8View("%b%")
s ~ 'a|a' => t.s LIKE Utf8View("%a%")
s ~ 'ab|ac' => t.s LIKE Utf8View("%ab%") OR t.s LIKE Utf8View("%ac%")
s ~ 'aa|bb|cc|dd' => t.s LIKE Utf8View("%aa%") OR t.s LIKE Utf8View("%bb%") OR t.s LIKE Utf8View("%cc%") OR t.s LIKE Utf8View("%dd%")
s ~ 'aa|bb|cc|dd|ee' => t.s ~ Utf8View("aa|bb|cc|dd|ee")
s ~ '^aa|bb|cc$|^dd$' => t.s LIKE Utf8View("aa%") OR t.s LIKE Utf8View("%bb%") OR t.s LIKE Utf8View("%cc") OR t.s = Utf8View("dd")
s ~ '^(aa|bb|cc|dd|ee)$' => t.s IN ([Utf8View("aa"), Utf8View("bb"), Utf8View("cc"), Utf8View("dd"), Utf8View("ee")])
s ~* '^(aa|bb)$' => t.s ~* Utf8View("^(aa|bb)$")
s ~ '^(?:aa|bb)$' => t.s ~ Utf8View("^(?:aa|bb)$")
s ~ '^(aa|b.)$' => t.s ~ Utf8View("^(aa|b.)$")
s ~ 'a_' => t.s ~ Utf8View("a_")
s ~ '\.' => t.s LIKE Utf8View("%.%")
s ~ '(?:^$)+' => t.s = Utf8View("")
s ~ '^^a' => t.s ~ Utf8View("^^a")
s !~ '.*' => t.s IS NULL AND Boolean(NULL)
s !~ 'aa|bb' => t.s NOT LIKE Utf8View("%aa%") AND t.s NOT LIKE Utf8View("%bb%")
s !~ '^(foo|bar|baz|x|y)$' => t.s NOT IN ([Utf8View("foo"), Utf8View("bar"), Utf8View("baz"), Utf8View("x"), Utf8View("y")])

# IN lists
i IN (1) => t.i = Int32(1)
i NOT IN (1) => t.i != Int32(1)
i IN (1, 2) => t.i IN ([Int32(1), Int32(2)])
s IN ('a', 'b') => t.s = Utf8View("a") OR t.s = Utf8View("b")
s NOT IN ('a', 'b', 'c') => t.s != Utf8View("a") AND t.s != Utf8View("b") AND t.s != Utf8View("c")
s IN ('a', 'b', 'c', 'd') => t.s IN ([Utf8View("a"), Utf8View("b"), Utf8View("c"), Utf8View("d")])
i + 1 IN (1, 2) => (same)
upper(s) IN ('a') => upper(t.s) = Utf8View("a")
f IN (1.5, 2.5) => (same)
b IN (true, false) => t.b = Boolean(true) OR t.b = Boolean(false)
i IN (n, 1) => (same)
s IN (ns, 'a') => t.s = t.ns OR t.s = Utf8View("a")
NULL IN (1, 2) => Boolean(NULL)
i = 1 OR i = 2 => t.i IN ([Int32(1), Int32(2)])
i = 1 OR 2 = i OR i = 3 OR i = 1 OR i = 5 => t.i IN ([Int32(1), Int32(2), Int32(3), Int32(5)])
i IN (1, 2, 3, 4) OR i IN (3, 4, 5, 6) => t.i IN ([Int32(1), Int32(2), Int32(3), Int32(4), Int32(5), Int32(6)])
i IN (1, 2, 3, 4, 5) AND i IN (3, 4, 5, 6) => t.i IN ([Int32(3), Int32(4), Int32(5)])
i IN (1, 2) AND i IN (3, 4) => t.i IS NULL AND Boolean(NULL)
n IN (1, 2) AND n IN (3, 4) => Boolean(false)
i NOT IN (1, 2) AND i NOT IN (2, 3, 4) => t.i NOT IN ([Int32(1), Int32(2), Int32(3), Int32(4)])
i NOT IN (1, 2) OR i NOT IN (2, 3, 4) => t.i != Int32(2)
i NOT IN (1, 2) OR i NOT IN (3, 4) => t.i IS NOT NULL OR Boolean(NULL)
n NOT IN (1, 2) OR n NOT IN (3, 4) => Boolean(true)
i IN (1, 2, 3, 4) AND i NOT IN (2, 4) => t.i IN ([Int32(1), Int32(3)])
i NOT IN (2, 4) AND i IN (1, 2, 3, 4) => t.i IN ([Int32(1), Int32(3)])
i IN (1, 2) AND i NOT IN (1, 2, 3) => t.i IS NULL AND Boolean(NULL)
f IN (0.0, 1, 2) AND f IN (-0.0, 3, 1) => t.f IN ([Float64(0), Float64(1), Float64(2)]) AND t.f IN ([Float64(-0), Float64(3), Float64(1)])
i IN (1, NULL, 2, 3) AND i IN (1, 2, 5, 4) => t.i IN ([Int32(1), Int32(NULL), Int32(2), Int32(3)]) AND t.i IN ([Int32(1), Int32(2), Int32(5), Int32(4)])
i = 1 OR n = 1 => t.i = Int32(1) OR t.n = Int64(1)

# Casts in comparisons
CAST(i AS BIGINT) = 5 => t.i = Int32(5)
CAST(i AS BIGINT) > 2147483648 => (same)
CAST(i AS BIGINT) != 3000000000 => (same)
5 = CAST(i AS BIGINT) => t.i = Int32(5)
CAST(n AS INT) = 5 => CAST(t.n AS Int32) = Int32(5)
CAST(n AS SMALLINT) < 5 => CAST(t.n AS Int16) < Int16(5)
CAST(i AS DOUBLE) > 5.5 => (same)
CAST(i AS DOUBLE) = 5.0 => (same)
CAST(i AS DECIMAL(12,2)) = 5.00 => t.i = Int32(5)
CAST(i AS DECIMAL(12,2)) = 5.50 => CAST(t.i AS Decimal128(12, 2)) = Decimal128(5.50,12,2)
CAST(i AS DECIMAL(12,2)) < 5.50 => CAST(t.i AS Decimal128(12, 2)) < Decimal128(5.50,12,2)
TRY_CAST(i AS BIGINT) >= 7 => t.i >= Int32(7)
CAST(i AS BIGINT) IS NOT DISTINCT FROM 7 => t.i IS NOT DISTINCT FROM Int32(7)
CAST(i AS BIGINT) + 1 = 7 => (same)
CAST(i AS VARCHAR) = '12' => t.i = Int32(12)
CAST(i AS VARCHAR) = '012' => CAST(t.i AS Utf8View) = Utf8View("012")
CAST(i AS VARCHAR) != '-5' => t.i != Int32(-5)
CAST(i AS VARCHAR) < '12' => CAST(t.i AS Utf8View) < Utf8View("12")
CAST(i AS VARCHAR) IN ('1', '2') => CAST(t.i AS Utf8View) IN ([Utf8View("1"), Utf8View("2")])
CAST(i AS BIGINT) IN (1, 2) => t.i IN ([Int32(1), Int32(2)])
CAST(i AS BIGINT) IN (1, 3000000000) => (same)
CAST(i AS BIGINT) NOT IN (1, NULL) => t.i NOT IN ([Int32(1), Int32(NULL)])
CAST(d AS DECIMAL(20,4)) = 1.2300 => t.d = Decimal128(1.23,10,2)
CAST(d AS DECIMAL(20,4)) = 1.2345 => CAST(t.d AS Decimal128(20, 4)) = Decimal128(1.2345,20,4)
CAST(s AS VARCHAR) = 'a' => t.s = Utf8View("a")
CAST(ts AS TIMESTAMP(3)) = TIMESTAMP '2024-01-01T00:00:00' => t.ts >= TimestampNanosecond(1704067200000000000, None) AND t.ts < TimestampNanosecond(1704067200001000000, None)
CAST(ts AS TIMESTAMP(3)) < TIMESTAMP '2024-01-01T00:00:00' => t.ts < TimestampNanosecond(1704067200000000000, None)
CAST(tm AS TIMESTAMP) = TIMESTAMP '2024-01-01T00:00:00.001' => t.tm = TimestampMillisecond(1704067200001, None)
CAST(tm AS TIMESTAMP) = TIMESTAMP '2024-01-01T00:00:00.0015' => CAST(t.tm AS Timestamp(ns)) = TimestampNanosecond(1704067200001500000, None)
CAST(ts AS DATE) = DATE '2024-01-01' => CAST(t.ts AS Date32) = Date32("2024-01-01")
CAST(ts AS DATE) != DATE '2024-01-01' => CAST(t.ts AS Date32) != Date32("2024-01-01")
CAST(ts AS DATE) <= DATE '2024-01-01' => CAST(t.ts AS Date32) <= Date32("2024-01-01")
CAST(ts AS DATE) IN (DATE '2024-01-01') => CAST(t.ts AS Date32) = Date32("2024-01-01")
CAST(dt AS TIMESTAMP) >= TIMESTAMP '2024-01-01T00:00:00' => CAST(t.dt AS Timestamp(ns)) >= TimestampNanosecond(1704067200000000000, None)
CAST(dt AS TIMESTAMP) >= TIMESTAMP '2024-01-01T12:00:00' => CAST(t.dt AS Timestamp(ns)) >= TimestampNanosecond(1704110400000000000, None)
dt = '2024-01-01' => t.dt = Date32("2024-01-01")
ts > '2024-01-01' => t.ts > TimestampNanosecond(1704067200000000000, None)

# Ranges behind functions
floor(f) = 5.0 => t.f >= Float64(5) AND t.f < Float64(6)
floor(f) != 5.0 => t.f < Float64(5) OR t.f >= Float64(6)
floor(f) > 5.0 => t.f >= Float64(6)
floor(f) <= 5.0 => t.f < Float64(6)
floor(f) >= 5.0 => t.f >= Float64(5)
floor(f) < 5.0 => t.f < Float64(5)
floor(f) IS NOT DISTINCT FROM 5.0 => t.f IS NOT NULL AND t.f >= Float64(5) AND t.f < Float64(6)
floor(f) IS DISTINCT FROM 5.0 => t.f < Float64(5) OR t.f >= Float64(6) OR t.f IS NULL
5.0 > floor(f) => t.f < Float64(5)
floor(f) = 5.5 => (same)
floor(f) = 1e300 => (same)
floor(d) = 5 => t.d >= Decimal128(5.00,10,2) AND t.d < Decimal128(6.00,10,2)
floor(d) = 100000000 => floor(t.d) = Decimal128(100000000,9,0)
floor(f) = n => (same)
floor(f) IN (1.0, 2.0) => t.f >= Float64(1) AND t.f < Float64(2) OR t.f >= Float64(2) AND t.f < Float64(3)
floor(f) NOT IN (1.0, 2.0) => (t.f < Float64(1) OR t.f >= Float64(2)) AND (t.f < Float64(2) OR t.f >= Float64(3))
floor(f) IN (1.0, 2.0, 3.0, 4.0) => (same)
date_part('year', dt) = 2024 => t.dt >= Date32("2024-01-01") AND t.dt < Date32("2025-01-01")
date_part('year', ts) != 2024 => t.ts < TimestampNanosecond(1704067200000000000, None) OR t.ts >= TimestampNanosecond(1735689600000000000, None)
extract(year FROM tm) >= 2024 => t.tm >= TimestampMillisecond(1704067200000, None)
extract(year FROM tz) = 2024 => t.tz >= TimestampNanosecond(1704067200000000000, None) AND t.tz < TimestampNanosecond(1735689600000000000, None)
date_part('year', dt) IN (2023, 2024) => t.dt >= Date32("2023-01-01") AND t.dt < Date32("2024-01-01") OR t.dt >= Date32("2024-01-01") AND t.dt < Date32("2025-01-01")
date_part('month', dt) = 1 => date_part(Utf8("month"), t.dt) = Int32(1)
date_part('year', dt) = 300000 => date_part(Utf8("year"), t.dt) = Int32(300000)
date_trunc('year', ts) = '2024-01-01' => t.ts >= TimestampNanosecond(1704067200000000000, None) AND t.ts < TimestampNanosecond(1735689600000000000, None)
date_trunc('quarter', ts) = '2024-04-01' => t.ts >= TimestampNanosecond(1711929600000000000, None) AND t.ts < TimestampNanosecond(1719792000000000000, None)
date_trunc('month', ts) != '2024-02-01' => t.ts < TimestampNanosecond(1706745600000000000, None) OR t.ts >= TimestampNanosecond(1709251200000000000, None)
date_trunc('week', ts) >= '2024-01-01' => t.ts >= TimestampNanosecond(1704067200000000000, None)
date_trunc('week', ts) = '2024-01-02' => date_trunc(Utf8("week"), t.ts) = TimestampNanosecond(1704153600000000000, None)
date_trunc('day', ts) = '2024-02-28' => t.ts >= TimestampNanosecond(1709078400000000000, None) AND t.ts < TimestampNanosecond(1709164800000000000, None)
date_trunc('hour', ts) < '2024-01-01T10:00:00' => t.ts < TimestampNanosecond(1704103200000000000, None)
date_trunc('minute', tm) = '2024-01-01T10:10:00' => t.tm >= TimestampMillisecond(1704103800000, None) AND t.tm < TimestampMillisecond(1704103860000, None)
date_trunc('second', ts) = '2024-01-01T10:10:10' => t.ts >= TimestampNanosecond(1704103810000000000, None) AND t.ts < TimestampNanosecond(1704103811000000000, None)
date_trunc('millisecond', ts) = '2024-01-01T10:10:10.5' => t.ts >= TimestampNanosecond(1704103810500000000, None) AND t.ts < TimestampNanosecond(1704103810501000000, None)
date_trunc('microsecond', ts) = '2024-01-01T10:10:10.5' => t.ts >= TimestampNanosecond(1704103810500000000, None) AND t.ts < TimestampNanosecond(1704103810500001000, None)
date_trunc('day', ts) = '2024-02-28T01:00:00' => date_trunc(Utf8("day"), t.ts) = TimestampNanosecond(1709082000000000000, None)
date_trunc(s, ts) = '2024-02-28' => date_trunc(t.s, t.ts) = TimestampNanosecond(1709078400000000000, None)
date_trunc('day', dt) = '2024-02-28' => t.dt >= Date32("2024-02-28") AND t.dt < Date32("2024-02-29")
date_trunc('day', tz) = '2024-02-28' => t.tz >= TimestampNanosecond(1709078400000000000, None) AND t.tz < TimestampNanosecond(1709164800000000000, None)
date_trunc('hour', tz) = '2024-02-28' => t.tz >= TimestampNanosecond(1709078400000000000, None) AND t.tz < TimestampNanosecond(1709082000000000000, None)
`);

// Types that need functions to make them.
testExprs(['CREATE TABLE x (x TIMESTAMP)', Z], 'z', `
date_trunc('hour', b) = '2024-03-30T23:00:00Z' => z.b >= TimestampNanosecond(1711839600000000000, Some("Europe/Berlin")) AND z.b < TimestampNanosecond(1711843200000000000, Some("Europe/Berlin"))
date_trunc('hour', k) = '2024-03-30T23:30:00Z' => z.k >= TimestampNanosecond(1711841400000000000, Some("Asia/Kolkata")) AND z.k < TimestampNanosecond(1711845000000000000, Some("Asia/Kolkata"))
date_trunc('day', b) = '2024-03-30T23:00:00Z' => date_trunc(Utf8("day"), z.b) = TimestampNanosecond(1711839600000000000, Some("Europe/Berlin"))
date_part('year', b) = 2024 => z.b >= TimestampNanosecond(1704063600000000000, Some("Europe/Berlin")) AND z.b < TimestampNanosecond(1735686000000000000, Some("Europe/Berlin"))
date_part('year', k) > 2024 => z.k >= TimestampNanosecond(1735669800000000000, Some("Asia/Kolkata"))
date_trunc('day', sec) = '2024-02-28' => z.sec >= TimestampSecond(1709078400, None) AND z.sec < TimestampSecond(1709164800, None)
date_trunc('minute', sec) IN ('2024-02-28', '2024-02-29') => z.sec >= TimestampSecond(1709078400, None) AND z.sec < TimestampSecond(1709078460, None) OR z.sec >= TimestampSecond(1709164800, None) AND z.sec < TimestampSecond(1709164860, None)
date_part('year', sec) IS DISTINCT FROM 2024 => z.sec < TimestampSecond(1704067200, None) OR z.sec >= TimestampSecond(1735689600, None) OR z.sec IS NULL
floor(f32) = 3 => z.f32 >= Float32(3) AND z.f32 < Float32(4)
floor(f32) = 16777216 => floor(z.f32) = Float32(16777216)
CAST(sec AS TIMESTAMP) = '2024-02-28T00:00:01' => z.sec = TimestampSecond(1709078401, None)
dict = 'a' => z.dict = Dictionary(Int32, Utf8("a"))
arrow_cast(dict, 'Utf8') IN ('a', 'b') => z.dict = Dictionary(Int32, Utf8("a")) OR z.dict = Dictionary(Int32, Utf8("b"))
CAST(u8 AS INT) = 255 => z.u8 = UInt8(255)
CAST(u8 AS INT) = -1 => CAST(z.u8 AS Int32) = Int32(-1)
CAST(u8 AS INT) < 256 => CAST(z.u8 AS Int32) < Int32(256)
CAST(u8 AS INT) IN (1, 2, 3, 4) => z.u8 IN ([UInt8(1), UInt8(2), UInt8(3), UInt8(4)])
`);

testRule('simplify_expressions', [T, 'CREATE TABLE u (x INT, y INT)'], `
VALUES (1 + 1, 'a' || 'b'), (3, NULL)
  Values: (Int64(2) AS Int64(1) + Int64(1), Utf8("ab") AS Utf8("a") || Utf8("b")), (Int64(3), Utf8(NULL))

SELECT 1 + 1, i + 0 * 1, n * 1 FROM t
  Projection: Int64(2) AS Int64(1) + Int64(1), CAST(t.i AS Int64) + Int64(0) AS t.i + Int64(0) * Int64(1), t.n AS t.n * Int64(1)
    TableScan: t

SELECT i FROM t WHERE i = 1 AND true
  Projection: t.i
    Filter: t.i = Int32(1)
      TableScan: t

SELECT i FROM t WHERE 1 < i AND NOT (n = 2 OR false) ORDER BY i + (1 + 1), 'a' LIMIT 1 + 1
  Limit: skip=0, fetch=2
    Sort: CAST(t.i AS Int64) + Int64(2) AS t.i + Int64(1) + Int64(1) ASC NULLS LAST, Utf8("a") ASC NULLS LAST
      Projection: t.i
        Filter: t.i > Int32(1) AND t.n != Int64(2)
          TableScan: t

SELECT sum(n + 1) OVER (PARTITION BY 1 + 1, i ORDER BY n + 0 ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t
  Projection: sum(t.n + Int64(1)) PARTITION BY [Int64(1) + Int64(1), t.i] ORDER BY [t.n + Int64(0) ASC NULLS LAST] ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
    WindowAggr: windowExpr=[[sum(t.n + Int64(1)) PARTITION BY [Int64(2), t.i] ORDER BY [t.n + Int64(0) ASC NULLS LAST] ROWS BETWEEN 1 PRECEDING AND CURRENT ROW AS sum(t.n + Int64(1)) PARTITION BY [Int64(1) + Int64(1), t.i] ORDER BY [t.n + Int64(0) ASC NULLS LAST] ROWS BETWEEN 1 PRECEDING AND CURRENT ROW]]
      TableScan: t

SELECT sum(n + 1), sum(n + 2), sum(3 + n) FROM t
  Projection: sum(t.n + Int64(1)), sum(t.n + Int64(2)), sum(Int64(3) + t.n)
    Projection: sum(t.n) + Int64(1) * CAST(count(t.n) AS Int64) AS sum(t.n + Int64(1)), sum(t.n) + Int64(2) * CAST(count(t.n) AS Int64) AS sum(t.n + Int64(2)), sum(t.n) + Int64(3) * CAST(count(t.n) AS Int64) AS sum(Int64(3) + t.n)
      Aggregate: groupBy=[[]], aggr=[[sum(t.n), count(t.n)]]
        TableScan: t

SELECT i, sum(n + 1) AS a, sum(n) AS b, sum(n + 2) AS c FROM t GROUP BY i
  Projection: t.i, sum(t.n + Int64(1)) AS a, sum(t.n) AS b, sum(t.n + Int64(2)) AS c
    Projection: t.i, sum(t.n) + Int64(1) * CAST(count(t.n) AS Int64) AS sum(t.n + Int64(1)), sum(t.n), sum(t.n) + Int64(2) * CAST(count(t.n) AS Int64) AS sum(t.n + Int64(2))
      Aggregate: groupBy=[[t.i]], aggr=[[sum(t.n), count(t.n)]]
        TableScan: t

SELECT sum(n + 1), sum(m + 1) FROM t
  (same)

SELECT sum(f + 1), sum(f + 2.5) FROM t
  Projection: sum(t.f + Int64(1)), sum(t.f + Float64(2.5))
    Aggregate: groupBy=[[]], aggr=[[sum(t.f + Float64(1)) AS sum(t.f + Int64(1)), sum(t.f + Float64(2.5))]]
      TableScan: t

SELECT sum(i + 1), sum(i + 2) FROM t
  Projection: sum(t.i + Int64(1)), sum(t.i + Int64(2))
    Projection: sum(t.i) + Int64(1) * CAST(count(t.i) AS Int64) AS sum(t.i + Int64(1)), sum(t.i) + Int64(2) * CAST(count(t.i) AS Int64) AS sum(t.i + Int64(2))
      Aggregate: groupBy=[[]], aggr=[[sum(CAST(t.i AS Int64)), count(CAST(t.i AS Int64))]]
        TableScan: t

SELECT sum(d + 1), sum(d + 2) FROM t
  Projection: sum(t.d + Int64(1)), sum(t.d + Int64(2))
    Aggregate: groupBy=[[]], aggr=[[sum(t.d + Decimal128(1,20,0)) AS sum(t.d + Int64(1)), sum(t.d + Decimal128(2,20,0)) AS sum(t.d + Int64(2))]]
      TableScan: t

SELECT sum(n - 1), sum(n - 2) FROM t
  (same)

SELECT sum(n * 2), sum(n * 3) FROM t
  (same)

SELECT avg(n + 1), avg(n + 2) FROM t
  (same)

SELECT sum(DISTINCT n + 1), sum(DISTINCT n + 2) FROM t
  (same)

SELECT sum(n + 1) FILTER (WHERE b), sum(n + 2) FILTER (WHERE b) FROM t
  (same)

SELECT sum(n + 1) FILTER (WHERE b), sum(n + 2), sum(n + 3) FROM t
  Projection: sum(t.n + Int64(1)) FILTER (WHERE t.b), sum(t.n + Int64(2)), sum(t.n + Int64(3))
    Projection: sum(t.n + Int64(1)) FILTER (WHERE t.b), sum(t.n) + Int64(2) * CAST(count(t.n) AS Int64) AS sum(t.n + Int64(2)), sum(t.n) + Int64(3) * CAST(count(t.n) AS Int64) AS sum(t.n + Int64(3))
      Aggregate: groupBy=[[]], aggr=[[sum(t.n + Int64(1)) FILTER (WHERE t.b), sum(t.n), count(t.n)]]
        TableScan: t

SELECT sum(random() + 1), sum(random() + 2) FROM t
  Projection: sum(random() + Int64(1)), sum(random() + Int64(2))
    Aggregate: groupBy=[[]], aggr=[[sum(random() + Float64(1)) AS sum(random() + Int64(1)), sum(random() + Float64(2)) AS sum(random() + Int64(2))]]
      TableScan: t

SELECT sum(n + NULL), sum(n + 2) FROM t
  Projection: sum(t.n + NULL), sum(t.n + Int64(2))
    Aggregate: groupBy=[[]], aggr=[[sum(Int64(NULL)) AS sum(t.n + NULL), sum(t.n + Int64(2))]]
      TableScan: t

SELECT i, s, sum(n + 1), sum(n + 2) FROM t GROUP BY GROUPING SETS ((i, s), (i), ())
  Projection: t.i, t.s, sum(t.n + Int64(1)), sum(t.n + Int64(2))
    Projection: t.i, t.s, __grouping_id, sum(t.n) + Int64(1) * CAST(count(t.n) AS Int64) AS sum(t.n + Int64(1)), sum(t.n) + Int64(2) * CAST(count(t.n) AS Int64) AS sum(t.n + Int64(2))
      Aggregate: groupBy=[[GROUPING SETS ((t.i, t.s), (t.i), ())]], aggr=[[sum(t.n), count(t.n)]]
        TableScan: t

SELECT i + 1, sum(n + 1), sum(n + 2) FROM t GROUP BY i + 1 HAVING sum(n + 2) > 1 + 1
  Projection: t.i + Int64(1), sum(t.n + Int64(1)), sum(t.n + Int64(2))
    Filter: sum(t.n + Int64(2)) > Int64(2)
      Projection: t.i + Int64(1), sum(t.n) + Int64(1) * CAST(count(t.n) AS Int64) AS sum(t.n + Int64(1)), sum(t.n) + Int64(2) * CAST(count(t.n) AS Int64) AS sum(t.n + Int64(2))
        Aggregate: groupBy=[[CAST(t.i AS Int64) + Int64(1)]], aggr=[[sum(t.n), count(t.n)]]
          TableScan: t

SELECT count(1 + 1), count(*), count(n), count(i) FROM t
  Projection: count(Int64(1) + Int64(1)), count(Int64(1)) AS count(*), count(t.n), count(t.i)
    Aggregate: groupBy=[[]], aggr=[[count(Int64(2)) AS count(Int64(1) + Int64(1)), count(Int64(1)), count(t.n), count(t.i)]]
      TableScan: t

SELECT max(CASE WHEN true THEN i END), min(i * 1) FROM t GROUP BY 1 = 1, n
  Projection: max(CASE WHEN Boolean(true) THEN t.i END), min(t.i * Int64(1))
    Aggregate: groupBy=[[Boolean(true) AS Int64(1) = Int64(1), t.n]], aggr=[[max(t.i) AS max(CASE WHEN Boolean(true) THEN t.i END), min(CAST(t.i AS Int64)) AS min(t.i * Int64(1))]]
      TableScan: t

SELECT percentile_cont(0) WITHIN GROUP (ORDER BY f), percentile_cont(1) WITHIN GROUP (ORDER BY f), percentile_cont(0.5) WITHIN GROUP (ORDER BY f) FROM t
  Projection: percentile_cont(Int64(0)) WITHIN GROUP [t.f ASC NULLS LAST], percentile_cont(Int64(1)) WITHIN GROUP [t.f ASC NULLS LAST], percentile_cont(Float64(0.5)) WITHIN GROUP [t.f ASC NULLS LAST]
    Aggregate: groupBy=[[]], aggr=[[min(t.f) AS percentile_cont(Int64(0)) WITHIN GROUP [t.f ASC NULLS LAST], max(t.f) AS percentile_cont(Int64(1)) WITHIN GROUP [t.f ASC NULLS LAST], percentile_cont(t.f, Float64(0.5)) ORDER BY [t.f ASC NULLS LAST]]]
      TableScan: t

SELECT percentile_cont(0) WITHIN GROUP (ORDER BY f DESC), percentile_cont(1) WITHIN GROUP (ORDER BY i DESC) FROM t
  Projection: percentile_cont(Int64(0)) WITHIN GROUP [t.f DESC NULLS FIRST], percentile_cont(Int64(1)) WITHIN GROUP [t.i DESC NULLS FIRST]
    Aggregate: groupBy=[[]], aggr=[[max(t.f) AS percentile_cont(Int64(0)) WITHIN GROUP [t.f DESC NULLS FIRST], min(CAST(t.i AS Float64)) AS percentile_cont(Int64(1)) WITHIN GROUP [t.i DESC NULLS FIRST]]]
      TableScan: t

SELECT percentile_cont(0.0) WITHIN GROUP (ORDER BY i) FROM t GROUP BY s
  Projection: percentile_cont(Float64(0)) WITHIN GROUP [t.i ASC NULLS LAST]
    Aggregate: groupBy=[[t.s]], aggr=[[min(CAST(t.i AS Float64)) AS percentile_cont(Float64(0)) WITHIN GROUP [t.i ASC NULLS LAST]]]
      TableScan: t

SELECT i FROM t GROUP BY GROUPING SETS ((i, n * 1), (1 + 1))
  Projection: t.i
    Aggregate: groupBy=[[GROUPING SETS ((t.i, t.n AS t.n * Int64(1)), (Int64(2) AS Int64(1) + Int64(1)))]], aggr=[[]]
      TableScan: t

SELECT unnest(make_array(1 + 1, 2)) FROM t
  Projection: __unnest_placeholder(make_array(Int64(1) + Int64(1),Int64(2)),depth=1) AS UNNEST(make_array(Int64(1) + Int64(1),Int64(2)))
    Unnest: lists[__unnest_placeholder(make_array(Int64(1) + Int64(1),Int64(2)))|depth=1] structs[]
      Projection: List([2, 2]) AS __unnest_placeholder(make_array(Int64(1) + Int64(1),Int64(2)))
        TableScan: t

SELECT * FROM t WHERE i = 1 OR 1 / 0 = 1
  Projection: t.i, t.n, t.m, t.f, t.nf, t.d, t.nd, t.s, t.ns, t.b, t.c, t.nb, t.ts, t.tm, t.tz, t.dt
    Filter: t.i = Int32(1) OR Int64(1) / Int64(0) = Int64(1)
      TableScan: t

SELECT t.i FROM t JOIN u ON t.i = u.x AND 5 < u.y AND 1 = 1
  Projection: t.i
    Inner Join:  Filter: t.i = u.x AND u.y > Int32(5)
      TableScan: t
      TableScan: u

SELECT t.i FROM t LEFT JOIN u ON 1 + 1 = u.x AND u.y = u.y
  Projection: t.i
    Left Join:  Filter: u.x = Int32(2) AND (u.y IS NOT NULL OR Boolean(NULL))
      TableScan: t
      TableScan: u

SELECT i IN (SELECT x FROM u WHERE 1 = 1 AND x > 1 + 1) FROM t
  Projection: t.i IN (<subquery>)
    Subquery:
      Projection: u.x
        Filter: u.x > Int32(2)
          TableScan: u
    TableScan: t

SELECT i FROM t WHERE i IN ((SELECT x FROM u))
  (same)
`);
