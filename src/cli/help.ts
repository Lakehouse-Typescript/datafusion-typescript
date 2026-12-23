/* Syntax that `\h` prints. */
const text = (what: string, syntax: string): string => `${what}\n\n${syntax}`;
export const SYNTAX: Readonly<Record<string, string>> = {
  'COPY': text('Writes rows to files', `COPY { table_name | ( query ) } TO 'path'
    [ STORED AS { PARQUET | CSV | JSON | ARROW } ]
    [ PARTITIONED BY ( column_name [, ...] ) ]
    [ OPTIONS ( name value [, ...] ) ]`),
  'CREATE EXTERNAL TABLE': text('Makes files a table', `CREATE [ UNBOUNDED ] EXTERNAL TABLE [ IF NOT EXISTS ] table_name
    [ ( column_name data_type [ NOT NULL ] [, ...] ) ]
    STORED AS { PARQUET | CSV | JSON | ARROW | AVRO }
    [ PARTITIONED BY ( column_name [, ...] ) ]
    [ WITH ORDER ( expression [ ASC | DESC ] [ NULLS { FIRST | LAST } ] [, ...] ) ]
    [ OPTIONS ( name value [, ...] ) ]
    LOCATION 'path'`),
  'CREATE TABLE': text('Defines a table in memory', `CREATE [ OR REPLACE ] TABLE [ IF NOT EXISTS ] table_name ( column_name data_type [ NOT NULL ] [ DEFAULT expression ] [, ...] )`),
  'CREATE TABLE AS': text('Keeps the result of a query as a table in memory', `CREATE [ OR REPLACE ] TABLE [ IF NOT EXISTS ] table_name [ ( column_name [ data_type ] [, ...] ) ] AS query`),
  'CREATE VIEW': text('Gives a query a name', `CREATE [ OR REPLACE ] VIEW view_name [ ( column_name [, ...] ) ] AS query`),
  'DELETE': text('Removes rows from a table', `DELETE FROM table_name [ WHERE condition ]`),
  'DESCRIBE': text('Shows the columns of a table or query', `DESCRIBE { table_name | query }`),
  'DROP TABLE': text('Removes a table', `DROP TABLE [ IF EXISTS ] table_name`),
  'DROP VIEW': text('Removes a view', `DROP VIEW [ IF EXISTS ] view_name`),
  'EXPLAIN': text('Shows how a statement runs', `EXPLAIN [ ANALYZE ] [ VERBOSE ] [ FORMAT { INDENT | TREE | PGJSON | GRAPHVIZ } ] statement`),
  'INSERT': text('Adds rows to a table', `INSERT { INTO | OVERWRITE } table_name [ ( column_name [, ...] ) ] { VALUES ( expression [, ...] ) [, ...] | query }`),
  'SELECT': text('Reads rows from tables', `[ WITH [ RECURSIVE ] name [ ( column_name [, ...] ) ] AS ( query ) [, ...] ]
SELECT [ ALL | DISTINCT [ ON ( expression [, ...] ) ] ]
    { * [ EXCLUDE ( column_name [, ...] ) ] [ REPLACE ( expression AS column_name [, ...] ) ] | expression [ [ AS ] name ] } [, ...]
    [ FROM from_item [, ...] ]
    [ WHERE condition ]
    [ GROUP BY { ALL | grouping_element [, ...] } ]
    [ HAVING condition ]
    [ WINDOW name AS ( window_definition ) [, ...] ]
    [ QUALIFY condition ]
    [ { UNION [ BY NAME ] | INTERSECT | EXCEPT } [ ALL | DISTINCT ] query ]
    [ ORDER BY { ALL | expression [, ...] } [ ASC | DESC ] [ NULLS { FIRST | LAST } ] ]
    [ LIMIT count ] [ OFFSET start ]

from_item is one of
    table_name [ [ AS ] alias [ ( column_name [, ...] ) ] ]
    [ LATERAL ] ( query ) [ [ AS ] alias [ ( column_name [, ...] ) ] ]
    function_name ( [ argument [, ...] ] ) [ [ AS ] alias ]
    from_item { [ INNER ] | { LEFT | RIGHT | FULL } [ OUTER ] | { LEFT | RIGHT } { SEMI | ANTI } | CROSS | NATURAL } JOIN from_item [ ON condition | USING ( column_name [, ...] ) ]

grouping_element is one of
    expression
    ROLLUP ( expression [, ...] )
    CUBE ( expression [, ...] )
    GROUPING SETS ( ( [ expression [, ...] ] ) [, ...] )`),
  'SET': text('Changes a setting', `SET name = value`),
  'SHOW': text('Shows settings, tables, columns or functions', `SHOW { name | ALL | TABLES | COLUMNS FROM table_name | FUNCTIONS [ LIKE 'pattern' ] }`),
  'UPDATE': text('Changes rows of a table', `UPDATE table_name SET column_name = expression [, ...] [ WHERE condition ]`),
};
