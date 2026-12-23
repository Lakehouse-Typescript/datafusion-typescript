// Ported from sqlparser-rs (Apache-2.0).
import { configErr } from '../util/errors.ts';

/** Syntax a dialect may switch on. */
export type DialectFlag =
  | 'lambda' | 'backslashEscape' | 'numericPrefix' | 'numericUnderscore' | 'emptyInList' | 'notnull' | 'bangNot' | 'orderByAll'
  | 'groupByExpr' | 'groupByWith' | 'struct' | 'mapLiteral' | 'dictionary' | 'trailingComma' | 'projectionTrailingComma' | 'pipe' | 'exprNamedArg' | 'eqNamedArg'
  | 'assignNamedArg' | 'colonNamedArg' | 'filter' | 'nullTreatmentArg' | 'starExcept' | 'starExclude' | 'starReplace' | 'starRename' | 'starIlike' | 'fromFirst'
  | 'emptyProjection' | 'limitComma' | 'limitBy' | 'joinsNeedParens' | 'valuesTable' | 'parensTable' | 'intervalOptions' | 'intervalQualifier' | 'arrayBrackets' | 'mapAngle'
  | 'tryConvert' | 'longType' | 'unicodeString' | 'escapeString' | 'cteWithoutAs' | 'explainOptions' | 'trimComma' | 'extractComma' | 'nestedComments'
  | 'multiAlias' | 'shift' | 'intDiv' | 'topBeforeDistinct' | 'factorial' | 'pgExp' | 'prewhere' | 'geometric';

export interface Dialect {
  readonly name: string;
  readonly quotes: string;
  readonly start: RegExp;
  readonly part: RegExp;
  readonly flags: ReadonlySet<DialectFlag>;
}
const LETTER = /[\p{Alphabetic}_]/u, ASCII = /[A-Za-z_]/, ASCII_PART = /[A-Za-z0-9_]/;
const mk = (name: string, quotes: string, start: RegExp, part: RegExp, flags: string): Dialect =>
  ({ name, quotes, start, part, flags: new Set(flags.split(' ') as DialectFlag[]) });

const generic = mk('generic', '"`', /[\p{Alphabetic}_#@]/u, /[\p{Alphabetic}0-9@$#_]/u,
  'groupByExpr groupByWith struct mapLiteral dictionary projectionTrailingComma pipe assignNamedArg filter nullTreatmentArg starExcept starExclude starReplace starRename starIlike fromFirst emptyProjection limitComma limitBy valuesTable parensTable intervalOptions arrayBrackets tryConvert unicodeString escapeString cteWithoutAs explainOptions trimComma extractComma nestedComments multiAlias shift intDiv prewhere');
const databricks = mk('databricks', '`', ASCII, ASCII_PART,
  'lambda backslashEscape numericPrefix bangNot groupByExpr groupByWith struct pipe filter starExcept starReplace fromFirst valuesTable intervalQualifier mapAngle cteWithoutAs nestedComments multiAlias');
const spark = mk('spark', '`', ASCII, ASCII_PART,
  'lambda bangNot groupByExpr groupByWith struct pipe filter starExcept valuesTable intervalQualifier mapAngle longType cteWithoutAs nestedComments multiAlias');
const postgresql = mk('postgresql', '"', /[\p{Alphabetic}_\u0080-\u{10ffff}]/u, /[\p{Alphabetic}0-9$_\u0080-\u{10ffff}]/u,
  'numericUnderscore notnull groupByExpr exprNamedArg colonNamedArg filter emptyProjection joinsNeedParens intervalOptions arrayBrackets unicodeString escapeString explainOptions trimComma nestedComments shift factorial pgExp geometric');
const all: readonly Dialect[] = [
  generic, databricks, spark, postgresql,
  mk('mysql', '`', /[A-Za-z_$@\u0080-\uffff]/u, /[A-Za-z0-9_$@\u0080-\uffff]/u, 'backslashEscape numericPrefix groupByWith limitComma joinsNeedParens intervalQualifier shift'),
  mk('hive', '"`', /[A-Za-z0-9$]/, /[A-Za-z0-9_$]/, 'numericPrefix bangNot groupByWith filter intervalQualifier mapAngle'),
  mk('sqlite', '"`[', /[A-Za-z_$]/, /[A-Za-z0-9_$]/, 'numericUnderscore emptyInList notnull filter limitComma trimComma'),
  mk('snowflake', '"', ASCII, /[A-Za-z0-9_$]/, 'lambda backslashEscape groupByExpr dictionary projectionTrailingComma nullTreatmentArg starExclude starReplace starRename starIlike joinsNeedParens valuesTable parensTable trimComma extractComma'),
  mk('redshift', '"', /[\p{Alphabetic}_#]/u, /[\p{Alphabetic}0-9$_#]/u, 'backslashEscape nullTreatmentArg starExclude joinsNeedParens arrayBrackets escapeString topBeforeDistinct shift geometric'),
  mk('mssql', '"[', /[\p{Alphabetic}_#@]/u, /[\p{Alphabetic}0-9@$#_]/u, 'exprNamedArg colonNamedArg tryConvert nestedComments'),
  mk('clickhouse', '"`', ASCII, ASCII_PART, 'lambda backslashEscape numericUnderscore orderByAll groupByExpr groupByWith dictionary starExcept starReplace fromFirst limitComma limitBy intervalQualifier trimComma nestedComments prewhere'),
  mk('bigquery', '`', /[A-Za-z_@]/, ASCII_PART, 'backslashEscape groupByExpr struct projectionTrailingComma pipe nullTreatmentArg starExcept starReplace fromFirst intervalQualifier trimComma'),
  mk('ansi', '"`', /[A-Za-z]/, ASCII_PART, 'intervalQualifier nestedComments'),
  mk('duckdb', '"`', LETTER, /[\p{Alphabetic}0-9$_]/u, 'lambda numericUnderscore notnull orderByAll groupByExpr mapLiteral dictionary trailingComma projectionTrailingComma eqNamedArg assignNamedArg filter starExclude starReplace fromFirst arrayBrackets explainOptions trimComma shift intDiv'),
  mk('oracle', '"', /[\p{Alphabetic}]/u, /[\p{Alphabetic}0-9_$#@]/u, 'groupByExpr nullTreatmentArg'),
  mk('teradata', '"', LETTER, /[\p{Alphabetic}0-9_$#]/u, 'groupByExpr nullTreatmentArg intervalQualifier topBeforeDistinct'),
];
const byName = new Map(all.map((d) => [d.name, d]));
byName.set('postgres', postgresql); byName.set('sparksql', spark);

export const GENERIC = generic;
/** Finds a dialect by name, ignoring case. */
export const dialectOf = (name: string): Dialect | undefined => byName.get(name.toLowerCase());

const SETTINGS_NAMES = ['generic', 'mysql', 'postgresql', 'hive', 'sqlite', 'snowflake', 'redshift', 'mssql', 'clickhouse', 'bigquery', 'ansi', 'duckdb', 'databricks', 'spark'];
/** Usual name of a dialect in `datafusion.sql_parser.dialect`. */
export function dialectSetting(s: string): string {
  const d = dialectOf(s)?.name;
  if (d === undefined || !SETTINGS_NAMES.includes(d)) throw configErr(`Invalid Dialect: ${s}. Expected one of: Generic, MySQL, PostgreSQL, Hive, SQLite, Snowflake, Redshift, MsSQL, ClickHouse, BigQuery, Ansi, DuckDB, Databricks and Spark.`);
  return d;
}
