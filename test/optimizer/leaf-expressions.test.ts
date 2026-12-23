import { testRule } from '../support/optimize.ts';

const TABLES = [
  'CREATE TABLE s (id BIGINT, x BIGINT, st STRUCT<p BIGINT, q STRUCT<r BIGINT, t VARCHAR>>)',
  'CREATE TABLE s2 (id BIGINT, st STRUCT<p BIGINT, q BIGINT>)',
  'CREATE TABLE s3 (id BIGINT, x BIGINT, st STRUCT<p BIGINT, q STRUCT<r BIGINT, t VARCHAR>>)',
];

testRule('extract_leaf_expressions', TABLES, `
SELECT id FROM s WHERE st['p'] > 1
  Projection: s.id
    Projection: s.id, s.x, s.st
      Filter: __datafusion_extracted_1 > Int64(1)
        Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
          TableScan: s

SELECT id, st['p'] FROM s WHERE st['p'] > 1
  Projection: s.id, get_field(s.st, Utf8("p"))
    Projection: s.id, s.x, s.st
      Filter: __datafusion_extracted_1 > Int64(1)
        Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
          TableScan: s

SELECT * FROM s WHERE st['p'] > 1
  Projection: s.id, s.x, s.st
    Projection: s.id, s.x, s.st
      Filter: __datafusion_extracted_1 > Int64(1)
        Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
          TableScan: s

SELECT id FROM s WHERE st['p'] > 1 AND st['p'] < x
  Projection: s.id
    Projection: s.id, s.x, s.st
      Filter: __datafusion_extracted_1 > Int64(1) AND __datafusion_extracted_1 < s.x
        Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
          TableScan: s

SELECT id FROM s WHERE st['q']['r'] > 1
  Projection: s.id
    Projection: s.id, s.x, s.st
      Filter: __datafusion_extracted_1 > Int64(1)
        Projection: get_field(s.st, Utf8("q"), Utf8("r")) AS __datafusion_extracted_1, s.id, s.x, s.st
          TableScan: s

SELECT id FROM s ORDER BY st['p']
  Projection: s.id
    Projection: s.id, s.st
      Sort: __datafusion_extracted_1 ASC NULLS LAST
        Projection: s.id, s.st, get_field(s.st, Utf8("p")) AS __datafusion_extracted_1
          TableScan: s

SELECT id FROM s ORDER BY st['p'], st['q']['r'] DESC LIMIT 3
  Projection: s.id
    Projection: s.id, s.st
      Sort: __datafusion_extracted_1 ASC NULLS LAST, __datafusion_extracted_2 DESC NULLS FIRST, fetch=3
        Projection: s.id, s.st, get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, get_field(s.st, Utf8("q"), Utf8("r")) AS __datafusion_extracted_2
          TableScan: s

SELECT st['p'], count(*) FROM s GROUP BY st['p']
  Projection: s.st[p], count(Int64(1)) AS count(*)
    Projection: __datafusion_extracted_1 AS s.st[p], count(Int64(1))
      Aggregate: groupBy=[[__datafusion_extracted_1]], aggr=[[count(Int64(1))]]
        Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
          TableScan: s

SELECT x, sum(st['p']), max(st['p']) FROM s GROUP BY x
  Projection: s.x, sum(s.st[p]), max(s.st[p])
    Projection: s.x, sum(__datafusion_extracted_1) AS sum(s.st[p]), max(__datafusion_extracted_1) AS max(s.st[p])
      Aggregate: groupBy=[[s.x]], aggr=[[sum(__datafusion_extracted_1), max(__datafusion_extracted_1)]]
        Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
          TableScan: s

SELECT s.id FROM s JOIN s2 ON s.st['p'] = s2.st['p']
  Projection: s.id
    Projection: s.id, s.x, s.st, s2.id, s2.st
      Inner Join: __datafusion_extracted_1 = __datafusion_extracted_2
        Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
          TableScan: s
        Projection: get_field(s2.st, Utf8("p")) AS __datafusion_extracted_2, s2.id, s2.st
          TableScan: s2

SELECT s.id FROM s JOIN s2 ON s.id = s2.id AND s.st['p'] > s2.st['q']
  Projection: s.id
    Projection: s.id, s.x, s.st, s2.id, s2.st
      Inner Join: s.id = s2.id Filter: __datafusion_extracted_1 > __datafusion_extracted_2
        Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
          TableScan: s
        Projection: get_field(s2.st, Utf8("q")) AS __datafusion_extracted_2, s2.id, s2.st
          TableScan: s2

SELECT * FROM s LEFT JOIN s2 ON s.st['p'] = s2.id
  Projection: s.id, s.x, s.st, s2.id, s2.st
    Projection: s.id, s.x, s.st, s2.id, s2.st
      Left Join: __datafusion_extracted_1 = s2.id
        Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
          TableScan: s
        TableScan: s2

SELECT id FROM (SELECT id, st, random() AS r FROM s) WHERE st['p'] > r
  (same)

SELECT id FROM s WHERE x > 1
  (same)

SELECT id FROM s WHERE st['p'] > (SELECT max(st['p']) FROM s2)
  Projection: s.id
    Projection: s.id, s.x, s.st
      Filter: __datafusion_extracted_1 > (<subquery>)
        Subquery:
          Projection: max(s2.st[p])
            Projection: max(__datafusion_extracted_2) AS max(s2.st[p])
              Aggregate: groupBy=[[]], aggr=[[max(__datafusion_extracted_2)]]
                Projection: get_field(s2.st, Utf8("p")) AS __datafusion_extracted_2, s2.id, s2.st
                  TableScan: s2
        Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
          TableScan: s

SELECT id FROM s WHERE st IS NOT NULL
  (same)

SELECT st['p'] FROM s
  (same)

SELECT id FROM s WHERE get_field(st, 'q', 'r') = 1
  Projection: s.id
    Projection: s.id, s.x, s.st
      Filter: __datafusion_extracted_1 = Int64(1)
        Projection: get_field(s.st, Utf8("q"), Utf8("r")) AS __datafusion_extracted_1, s.id, s.x, s.st
          TableScan: s

SELECT id FROM (SELECT id, st AS z FROM s) WHERE z['p'] > 1
  Projection: s.id
    Projection: s.id, s.st AS z
      Projection: s.id, s.x, s.st
        Filter: __datafusion_extracted_1 > Int64(1)
          Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
            TableScan: s

SELECT id FROM s s4 WHERE s4.st['p'] > 1
  Projection: s4.id
    SubqueryAlias: s4
      Projection: s.id, s.x, s.st
        Filter: __datafusion_extracted_1 > Int64(1)
          Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
            TableScan: s
`);

testRule('push_down_leaf_projections', TABLES, `
SELECT id FROM s WHERE st['p'] > 1
  (same)

SELECT st['p'] FROM s WHERE x > 1
  Projection: __datafusion_extracted_1 AS s.st[p]
    Filter: s.x > Int64(1)
      Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
        TableScan: s

SELECT st['p'], st['p'] + 1, id FROM s WHERE x > 1
  Projection: __datafusion_extracted_1 AS s.st[p], __datafusion_extracted_1 + Int64(1) AS s.st[p] + Int64(1), s.id
    Filter: s.x > Int64(1)
      Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
        TableScan: s

SELECT st['p'] + x AS z FROM s ORDER BY id
  (same)

SELECT st['p'] FROM s LIMIT 3
  Projection: __datafusion_extracted_1 AS s.st[p]
    Limit: skip=0, fetch=3
      Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
        TableScan: s, fetch=3

SELECT st['p'] AS id FROM s WHERE x > 1
  Projection: __datafusion_extracted_1 AS id
    Filter: s.x > Int64(1)
      Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
        TableScan: s

SELECT st['p'] FROM (SELECT * FROM s ORDER BY id LIMIT 4) WHERE x > 1
  Projection: __datafusion_extracted_1 AS s.st[p]
    Filter: s.x > Int64(1)
      Sort: s.id ASC NULLS LAST, fetch=4
        Projection: s.id, s.x, s.st, get_field(s.st, Utf8("p")) AS __datafusion_extracted_1
          TableScan: s

SELECT a.st['p'], b.st['q'] FROM s a JOIN s2 b ON a.id = b.id
  Projection: __datafusion_extracted_1 AS a.st[p], __datafusion_extracted_2 AS b.st[q]
    Inner Join: a.id = b.id
      SubqueryAlias: a
        Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
          TableScan: s
      SubqueryAlias: b
        Projection: get_field(s2.st, Utf8("q")) AS __datafusion_extracted_2, s2.id, s2.st
          TableScan: s2

SELECT a.st['p'] + b.st['q'] FROM s a JOIN s2 b ON a.id = b.id
  Projection: __datafusion_extracted_1 + __datafusion_extracted_2 AS a.st[p] + b.st[q]
    Inner Join: a.id = b.id
      SubqueryAlias: a
        Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
          TableScan: s
      SubqueryAlias: b
        Projection: get_field(s2.st, Utf8("q")) AS __datafusion_extracted_2, s2.id, s2.st
          TableScan: s2

SELECT s.st['p'] FROM s LEFT JOIN s2 ON s.id = s2.id
  Projection: __datafusion_extracted_1 AS s.st[p]
    Left Join: s.id = s2.id
      Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
        TableScan: s
      TableScan: s2

SELECT st['p'] FROM (SELECT id, st FROM s UNION ALL SELECT id, st FROM s3) WHERE id > 1
  Projection: __datafusion_extracted_1 AS st[p]
    Union
      Projection: __datafusion_extracted_1, s.st, s.id
        Projection: s.id, s.st, __datafusion_extracted_1
          Filter: s.id > Int64(1)
            Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
              TableScan: s
      Projection: __datafusion_extracted_1, s3.st, s3.id
        Projection: s3.id, s3.st, __datafusion_extracted_1
          Filter: s3.id > Int64(1)
            Projection: get_field(s3.st, Utf8("p")) AS __datafusion_extracted_1, s3.id, s3.x, s3.st
              TableScan: s3

SELECT st['p'], id FROM (SELECT id, st FROM s UNION ALL SELECT x, st FROM s3)
  Projection: __datafusion_extracted_1 AS st[p], id
    Union
      Projection: __datafusion_extracted_1, s.st, s.id
        Projection: s.id, s.st, get_field(s.st, Utf8("p")) AS __datafusion_extracted_1
          TableScan: s
      Projection: __datafusion_extracted_1, s3.st, id
        Projection: s3.x AS id, s3.st, get_field(s3.st, Utf8("p")) AS __datafusion_extracted_1
          TableScan: s3

SELECT z['p'] FROM (SELECT id, st AS z FROM s) t WHERE id > 1
  Projection: __datafusion_extracted_1 AS t.z[p]
    SubqueryAlias: t
      Projection: s.id, s.st AS z, __datafusion_extracted_1
        Filter: s.id > Int64(1)
          Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
            TableScan: s

SELECT st['p'] FROM (SELECT DISTINCT st FROM s)
  (same)

SELECT st['p'], n FROM (SELECT st, count(*) AS n FROM s GROUP BY st)
  (same)

SELECT st['p'], n FROM (SELECT st, sum(x) OVER (ORDER BY id) AS n FROM s)
  (same)

SELECT id FROM s WHERE st['p'] > 1 AND st['q']['r'] < 3 ORDER BY st['q']['t']
  Projection: s.id
    Projection: s.id, s.st
      Sort: __datafusion_extracted_1 ASC NULLS LAST
        Projection: s.id, s.st, __datafusion_extracted_1
          Projection: s.id, s.x, s.st, __datafusion_extracted_1
            Filter: __datafusion_extracted_2 > Int64(1) AND __datafusion_extracted_3 < Int64(3)
              Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_2, get_field(s.st, Utf8("q"), Utf8("r")) AS __datafusion_extracted_3, s.id, s.x, s.st, get_field(s.st, Utf8("q"), Utf8("t")) AS __datafusion_extracted_1
                TableScan: s

SELECT x FROM (SELECT x, st['p'] AS p FROM s WHERE st['p'] > 1) WHERE p < 9
  Projection: s.x
    Filter: p < Int64(9)
      Projection: s.x, __datafusion_extracted_2 AS p
        Projection: s.id, s.x, s.st, __datafusion_extracted_2
          Filter: __datafusion_extracted_1 > Int64(1)
            Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st, get_field(s.st, Utf8("p")) AS __datafusion_extracted_2
              TableScan: s

SELECT -id AS id, st['p'] FROM s WHERE x > 1
  Projection: (- s.id) AS id, __datafusion_extracted_1 AS s.st[p]
    Filter: s.x > Int64(1)
      Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st
        TableScan: s

SELECT z['p'], z['q'] FROM (SELECT CASE WHEN x > 1 THEN st END AS z, id FROM s) WHERE id > 1
  (same)

SELECT z['p'] FROM (SELECT CASE WHEN random() > 0.5 THEN st END AS z, id FROM s) WHERE id > 1
  (same)

SELECT u['p'] FROM (SELECT unnest(make_array(st)) AS u, x FROM s) WHERE x > 1
  (same)

SELECT st['p'] FROM s JOIN (SELECT id AS i FROM s2) ON id = i WHERE st['p'] > 1
  Projection: __datafusion_extracted_2 AS s.st[p]
    Inner Join: s.id = i
      Projection: s.id, s.x, s.st, __datafusion_extracted_2
        Filter: __datafusion_extracted_1 > Int64(1)
          Projection: get_field(s.st, Utf8("p")) AS __datafusion_extracted_1, s.id, s.x, s.st, get_field(s.st, Utf8("p")) AS __datafusion_extracted_2
            TableScan: s
      Projection: s2.id AS i
        TableScan: s2

SELECT DISTINCT st['p'] FROM s WHERE st['q']['r'] > 1
  Aggregate: groupBy=[[s.st[p]]], aggr=[[]]
    Projection: __datafusion_extracted_2 AS s.st[p]
      Projection: s.id, s.x, s.st, __datafusion_extracted_2
        Filter: __datafusion_extracted_1 > Int64(1)
          Projection: get_field(s.st, Utf8("q"), Utf8("r")) AS __datafusion_extracted_1, s.id, s.x, s.st, get_field(s.st, Utf8("p")) AS __datafusion_extracted_2
            TableScan: s
`);

testRule('push_down_leaf_projections', [...TABLES, 'SET datafusion.optimizer.enable_leaf_expression_pushdown = false'], `
SELECT st['p'] FROM s WHERE x > 1
  (same)
`);

testRule('extract_leaf_expressions', [...TABLES, 'SET datafusion.optimizer.enable_leaf_expression_pushdown = false'], `
SELECT id FROM s WHERE st['p'] > 1
  (same)
`);
