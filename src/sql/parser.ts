// Ported from sqlparser-rs and Apache DataFusion's SQL parser (both Apache-2.0).
import { DataFusionError, notImpl, planErr, sqlErr } from '../util/errors.ts';
import type {
  Access, Assignment, ColumnDef, ColumnOption, Cte, FrameBound, FrameSpec, FunctionArg, FunctionCall, FunctionParam, Ident, Join, JoinConstraint, JoinKind,
  MergeAction, MergeClause, ObjectName, OptionList, OrderKey, PipeOp, Query, Select, SelectItem, SetExpr, SetQuantifier, SqlExpr, SqlType, SqlValue,
  Statement, StructField, TableAlias, TableConstraint, TableFactor, TableSample, TableWithJoins, WildcardAdditions, WindowSpec,
} from './ast.ts';
import { type Dialect, type DialectFlag, GENERIC } from './dialect.ts';
import { lambdaSyntax, locateLambdaPart } from './lambda-debug.ts';
import { type Token, tokenize, tokenText } from './lexer.ts';

const set = (s: string): ReadonlySet<string> => new Set(s.split(' '));
const TABLE_ALIAS_RESERVED = set('WITH EXPLAIN ANALYZE SELECT WHERE GROUP SORT HAVING ORDER PIVOT UNPIVOT TOP LATERAL VIEW LIMIT OFFSET FETCH UNION EXCEPT INTERSECT MINUS ON JOIN INNER CROSS FULL LEFT RIGHT NATURAL USING CLUSTER DISTRIBUTE GLOBAL ANTI SEMI RETURNING OUTPUT ASOF MATCH_CONDITION OUTER SET QUALIFY WINDOW END FOR PARTITION ARRAY PREWHERE SETTINGS FORMAT START CONNECT MATCH_RECOGNIZE SAMPLE TABLESAMPLE FROM OPEN');
const COLUMN_ALIAS_RESERVED = set('WITH EXPLAIN ANALYZE SELECT WHERE GROUP SORT HAVING ORDER TOP LATERAL VIEW LIMIT OFFSET FETCH UNION EXCEPT EXCLUDE INTERSECT MINUS CLUSTER DISTRIBUTE RETURNING VALUES FROM INTO END');
/** Words that never start a plain identifier expression. */
const IDENT_RESERVED = set('EXISTS INTERVAL STRUCT TRIM');
const UNITS = set('YEAR YEARS MONTH MONTHS WEEK WEEKS DAY DAYS HOUR HOURS MINUTE MINUTES SECOND SECONDS CENTURY DECADE DOW DOY EPOCH ISODOW ISOYEAR JULIAN MICROSECOND MICROSECONDS MILLENIUM MILLENNIUM MILLISECOND MILLISECONDS NANOSECOND NANOSECONDS QUARTER TIMEZONE TIMEZONE_HOUR TIMEZONE_MINUTE');
const DATE_FIELDS = new Set([...UNITS, 'DAYOFWEEK', 'DAYOFYEAR', 'DATE', 'DATETIME', 'ISOWEEK', 'TIME', 'TIMEZONE_ABBR', 'TIMEZONE_REGION']);
const COMPARABLE = set('> < >= <= = != ~ ~* !~ !~* ~~ ~~* !~~ !~~*');
const PLAIN_TYPES = set('BOOLEAN BOOL FLOAT REAL FLOAT4 FLOAT32 FLOAT64 FLOAT8 TINYINT INT2 SMALLINT MEDIUMINT INT INT4 INT8 INT16 INT32 INT64 INT128 INT256 INTEGER BIGINT HUGEINT UBIGINT UHUGEINT USMALLINT UTINYINT UINT8 UINT16 UINT32 UINT64 UINT128 UINT256 VARCHAR NVARCHAR CLOB BINARY VARBINARY BLOB TINYBLOB MEDIUMBLOB LONGBLOB BYTES VARBIT UUID DATE DATE32 DATETIME DATETIME64 TIMESTAMPTZ TIMESTAMP_NTZ TIMETZ JSON JSONB REGCLASS STRING FIXEDSTRING TEXT TINYTEXT MEDIUMTEXT LONGTEXT BYTEA NUMERIC DECIMAL DEC BIGNUMERIC BIGDECIMAL TSVECTOR TSQUERY TRIGGER');
/** Types that take part in `TYPE 'text'` literals. */
const TYPED_LITERAL = new Set([...PLAIN_TYPES, 'DOUBLE', 'CHARACTER', 'CHAR', 'BIT', 'TIMESTAMP', 'TIME', 'SIGNED', 'UNSIGNED']);
const STRINGS = set('string dqString national escaped unicode hex bytes raw dollar placeholder');
const VOLATILITY = set('IMMUTABLE STABLE VOLATILE');

const PREC = { colons: 50, atTz: 41, mul: 40, plus: 30, xor: 24, amp: 23, caret: 22, pipe: 21, other: 21, between: 20, eq: 20, like: 19, is: 17, not: 15, and: 10, or: 5 } as const;
const OP_PREC: Record<string, number> = {
  '=': PREC.eq, '==': PREC.eq, '<': PREC.eq, '<=': PREC.eq, '!=': PREC.eq, '<>': PREC.eq, '>': PREC.eq, '>=': PREC.eq, ':=': PREC.eq, '~': PREC.eq, '~*': PREC.eq, '!~': PREC.eq, '!~*': PREC.eq,
  '~~': PREC.eq, '~~*': PREC.eq, '!~~': PREC.eq, '!~~*': PREC.eq, '<=>': PREC.eq, '|': PREC.pipe, '&&': PREC.pipe, '?|': PREC.pipe, '^': PREC.caret, '#': PREC.caret, '>>': PREC.caret, '<<': PREC.caret,
  '&': PREC.amp, '+': PREC.plus, '-': PREC.plus, '*': PREC.mul, '/': PREC.mul, '//': PREC.mul, '%': PREC.mul, '||': PREC.mul, '::': PREC.colons, '^@': PREC.colons, '!': PREC.colons, '[': PREC.colons,
  '->': PREC.other, '->>': PREC.other, '#>': PREC.other, '#>>': PREC.other, '@>': PREC.other, '<@': PREC.other, '#-': PREC.other, '@?': PREC.other, '@@': PREC.other, '?': PREC.other, '?&': PREC.other, '@': PREC.other,
};
/** Operators of PostgreSQL that are read but not supported. */
const UNARY: Readonly<Record<string, string>> = { '#': 'Hash', '@': 'PGAbs', '@@': 'DoubleAt', '!!': 'PGPrefixFactorial', '|/': 'PGSquareRoot', '||/': 'PGCubeRoot' };
const KW_PREC: Record<string, number> = {
  OR: PREC.or, AND: PREC.and, XOR: PREC.xor, IS: PREC.is, IN: PREC.between, BETWEEN: PREC.between, OVERLAPS: PREC.between, LIKE: PREC.like, ILIKE: PREC.like, RLIKE: PREC.like, REGEXP: PREC.like,
  SIMILAR: PREC.like, MEMBER: PREC.like, OPERATOR: PREC.between, DIV: PREC.mul,
};
const NO_ADDITIONS: WildcardAdditions = { ilike: null, exclude: null, except: null, replace: null, rename: null };
const EMPTY_SELECT: Select = { k: 'select', distinct: 'none', top: false, items: [], into: null, from: [], where: null, groupBy: [], groupByModifiers: [], having: null, windows: [], qualify: null, distributeBy: [], unsupported: [], fromOnly: false };
const bodyOnly = (body: SetExpr): Query => ({ k: 'fullQuery', recursive: false, ctes: [], body, orderBy: null, limit: null, offset: null, limitBy: [], fetch: null, pipes: [], unsupported: [] });
const isQuery = (s: TableFactor): boolean => s.k === 'nested';

/** Parses SQL statements into the syntax tree. */
export class Parser {
  private readonly tokens: readonly Token[];
  private readonly sql: string;
  private readonly dialect: Dialect;
  private readonly eof: Token;
  private pos = 0;
  private depth: number;
  private lambdaDepth = 0;
  private readonly limit: number;
  /** Why no expression starts at a token, and why the word there is not the start of its own syntax, such as CASE. */
  private readonly failed = new Map<number, unknown>();
  private readonly failedWords = new Map<number, unknown>();
  /** What tokens are that they do not show, for the text of statements. */
  private readonly marks = new Map<Token, Mark>();
  constructor(sql: string, dialect: Dialect = GENERIC, recursionLimit = 50) {
    this.sql = sql; this.dialect = dialect; this.limit = recursionLimit; this.depth = recursionLimit;
    this.tokens = tokenize(sql, dialect);
    this.eof = { kind: 'eof', value: '', kw: '', quote: null, line: 0, col: 0, start: sql.length, end: sql.length };
  }

  // ---- token access ----
  private has(f: DialectFlag): boolean { return this.dialect.flags.has(f); }
  private peek(n = 0): Token { return this.tokens[this.pos + n] ?? this.eof; }
  private next(): Token { return this.tokens[this.pos++] ?? this.eof; }
  private isOp(op: string, n = 0): boolean { const t = this.peek(n); return t.kind === 'op' && t.value === op; }
  private isKw(kw: string, n = 0): boolean { return this.peek(n).kw === kw; }
  private op(op: string): boolean { if (!this.isOp(op)) return false; this.pos++; return true; }
  private kw(kw: string): boolean { if (this.peek().kw !== kw) return false; this.pos++; return true; }
  private kws(...ws: string[]): boolean { for (let i = 0; i < ws.length; i++) if (this.peek(i).kw !== ws[i]) return false; this.pos += ws.length; return true; }
  private oneOf(...ws: string[]): string | null { const w = this.peek().kw; if (w === '' || !ws.includes(w)) return null; this.pos++; return w; }
  private fail(expected: string, t: Token = this.peek()): never {
    throw sqlErr(`Expected: ${expected}, found: ${tokenText(t)}${t.line === 0 ? '' : ` at Line: ${t.line}, Column: ${t.col}`}`);
  }
  private noInfix(token: string, t: Token): never { throw sqlErr(`No infix parser for token ${token} at Line: ${t.line}, Column: ${t.col}`); }
  private unsupportedUnary(t: Token): void { const o = UNARY[t.value]; if (o !== undefined && (this.dialect.name === 'postgresql' || (t.value === '@@' && this.has('geometric')))) throw notImpl(`Unsupported SQL unary operator ${o}`); }
  private expectOp(op: string): void { if (!this.op(op)) this.fail(op); }
  private expectOneOf(...ws: string[]): string { return this.oneOf(...ws) ?? this.fail(`one of ${ws.join(' or ')}`); }
  private expectKw(...ws: string[]): void { for (const w of ws) if (!this.kw(w)) this.fail(w); }
  private attempt<T>(f: () => T): T | null {
    const p = this.pos, d = this.depth;
    try { return f(); } catch (e) { if (e instanceof DataFusionError && !e.message.includes('RecursionLimit')) { this.pos = p; this.depth = d; return null; } throw e; }
  }
  private room(): void { if (this.depth === 0) throw new DataFusionError('SQL_PARSE', `RecursionLimitExceeded (current limit: ${this.limit})`); }
  private nest<T>(f: () => T): T {
    this.room();
    this.depth--;
    try { return f(); } finally { this.depth++; }
  }
  private commaList<T>(f: () => T, trailing = this.has('trailingComma'), reserved = COLUMN_ALIAS_RESERVED): T[] {
    const out = [f()];
    while (this.op(',')) {
      if (trailing) { const t = this.peek(); if (t.kind === 'eof' || (t.kind === 'op' && ')]};'.includes(t.value)) || (t.kw !== '' && reserved.has(t.kw))) break; }
      out.push(f());
    }
    return out;
  }
  private commaList0<T>(f: () => T, close: string): T[] { return this.isOp(close) ? [] : this.commaList(f); }
  private parens<T>(f: () => T): T { this.expectOp('('); const r = f(); this.expectOp(')'); return r; }
  private textFrom(start: number): string { return normalizedText(this.tokens.slice(start, this.pos), this.marks); }
  private rest(start: number): Statement { while (this.peek().kind !== 'eof' && !this.isOp(';')) this.pos++; return { k: 'other', text: this.textFrom(start) }; }

  private ident(): Ident {
    const t = this.next();
    this.marks.set(t, 'name');
    if (t.kind === 'word') return { value: t.value, quote: t.quote };
    if (t.kind === 'string') return { value: t.value, quote: "'" };
    if (t.kind === 'dqString') return { value: t.value, quote: '"' };
    return this.fail('identifier', t);
  }
  private objectName(): ObjectName {
    const out = [this.ident()];
    while (this.op('.')) out.push(this.ident());
    return out;
  }
  private identList(): Ident[] { return this.parens(() => this.commaList(() => this.ident())); }
  private alias(reserved: ReadonlySet<string>): Ident | null {
    const as = this.kw('AS'), t = this.peek();
    this.marks.set(t, !as && reserved === COLUMN_ALIAS_RESERVED ? 'as' : 'name');
    if (t.kind === 'word' && (as || t.kw === '' || !reserved.has(t.kw))) { this.pos++; return { value: t.value, quote: t.quote }; }
    if (t.kind === 'string' || t.kind === 'dqString') { this.pos++; return { value: t.value, quote: t.kind === 'string' ? "'" : '"' }; }
    if (as) this.fail('an identifier after AS', t);
    this.marks.delete(t);
    return null;
  }
  private tableAlias(): TableAlias | null {
    const name = this.alias(TABLE_ALIAS_RESERVED);
    if (name === null) return null;
    let columns: Ident[] = [];
    this.marks.set(this.peek(), 'columns');
    if (this.op('(')) { columns = this.commaList(() => { const c = this.ident(); if (this.peek().kind === 'word') this.dataType(); return c; }); this.expectOp(')'); }
    return { name, columns };
  }
  private literalString(): string {
    const t = this.next();
    if (t.kind === 'string' || t.kind === 'dqString' || t.kind === 'escaped' || t.kind === 'unicode' || t.kind === 'national') return t.value;
    return this.fail('literal string', t);
  }
  private uint(): number { const t = this.next(); if (t.kind === 'number' && /^\d+$/.test(t.value)) return Number(t.value); return this.fail('literal int', t); }

  // ---- statements ----
  /** Every statement in the text. */
  statements(): Statement[] {
    const out: Statement[] = [];
    let needDelimiter = false;
    for (;;) {
      while (this.op(';')) needDelimiter = false;
      if (this.peek().kind === 'eof') return out;
      if (needDelimiter) this.fail('end of statement');
      out.push(this.statement());
      needDelimiter = true;
    }
  }
  /** One expression and nothing after it. */
  singleExpr(): { expr: SqlExpr; alias: Ident | null } {
    const expr = this.expr(), alias = this.alias(COLUMN_ALIAS_RESERVED);
    if (this.peek().kind !== 'eof') this.fail('end of expression');
    return { expr, alias };
  }
  /** One data type and nothing after it. */
  singleType(): SqlType { const t = this.dataType(); if (this.peek().kind !== 'eof') this.fail('end of type'); return t; }

  statement(): Statement { return this.nest(() => this.statementInner()); }
  private statementInner(): Statement {
    const start = this.pos, t = this.next();
    if (t.kind === 'op' && t.value === '(') { this.pos--; return { k: 'query', query: this.query() }; }
    switch (t.kw) {
      case 'SELECT': case 'WITH': case 'VALUES': case 'FROM': case 'TABLE': {
        if (t.kw === 'TABLE' && this.peek().kind !== 'word') break;
        this.pos--;
        const query = this.query();
        // `WITH ... INSERT` is a statement of its own.
        return { k: 'query', query };
      }
      case 'CREATE': return this.create(start);
      case 'COPY': return this.isKw('INTO') ? this.rest(start) : this.copy();
      case 'EXPLAIN': return this.explain();
      case 'DESCRIBE': case 'DESC': return this.describe();
      case 'RESET': return this.reset();
      case 'SET': return this.set(start);
      case 'SHOW': return this.show(start);
      case 'DROP': return this.drop(start);
      case 'INSERT': return this.insert(false);
      case 'REPLACE': if (this.isKw('INTO') || this.peek().kind === 'word') return this.insert(true); break;
      case 'UPDATE': return this.update();
      case 'DELETE': return this.delete();
      case 'MERGE': return this.merge();
      case 'TRUNCATE': {
        this.kw('TABLE'); this.kws('IF', 'EXISTS');
        let unsupported: string | null = null;
        const names = this.commaList(() => { if (this.kw('ONLY')) unsupported = 'ONLY'; return this.objectName(); });
        if (this.kw('PARTITION')) { this.balanced(); unsupported ??= 'PARTITION'; }
        if (this.kws('RESTART', 'IDENTITY') || this.kws('CONTINUE', 'IDENTITY')) unsupported ??= 'RESTART/CONTINUE IDENTITY';
        if (this.oneOf('CASCADE', 'RESTRICT') !== null) unsupported ??= 'CASCADE/RESTRICT';
        if (this.kws('ON', 'CLUSTER')) { this.next(); unsupported ??= 'ON CLUSTER'; }
        return { k: 'truncate', names, unsupported };
      }
      case 'PREPARE': {
        const name = this.ident(), types = this.isOp('(') ? this.parens(() => this.commaList(() => this.dataType())) : [];
        this.expectKw('AS');
        return { k: 'prepare', name, types, statement: this.statement() };
      }
      case 'EXECUTE': case 'EXEC': return this.execute();
      case 'DEALLOCATE': this.kw('PREPARE'); return { k: 'deallocate', name: this.ident() };
      case 'BEGIN': if (!this.kw('TRANSACTION')) this.kw('WORK'); return { k: 'begin', modes: this.transactionModes() };
      case 'START': this.expectKw('TRANSACTION'); return { k: 'begin', modes: this.transactionModes() };
      case 'COMMIT': case 'END': return this.commit('commit');
      case 'ROLLBACK': return this.commit('rollback');
      case 'USE': case 'ANALYZE': case 'GRANT': case 'REVOKE': case 'ALTER': case 'CALL': case 'KILL': case 'MSCK': case 'SAVEPOINT': case 'RELEASE': case 'DECLARE': case 'FETCH': case 'CLOSE':
      case 'CACHE': case 'UNCACHE': case 'ATTACH': case 'DETACH': case 'PRAGMA': case 'INSTALL': case 'LOAD': case 'OPTIMIZE': case 'COMMENT': case 'LOCK': case 'UNLOCK': case 'FLUSH': case 'LISTEN': case 'NOTIFY':
      case 'UNLOAD': case 'VACUUM': case 'ASSERT': case 'DISCARD': case 'DENY': case 'IF': case 'WHILE': case 'RAISE': case 'PRINT': case 'RETURN': case 'EXPORT': case 'LIST': case 'REMOVE': case 'RENAME':
        return this.rest(start);
    }
    return this.fail('an SQL statement', t);
  }

  private transactionModes(): string[] {
    const out: string[] = [];
    while (this.peek().kind === 'word') {
      if (this.kws('READ', 'ONLY')) out.push('READ ONLY');
      else if (this.kws('READ', 'WRITE')) out.push('READ WRITE');
      else if (this.kws('ISOLATION', 'LEVEL')) {
        const l = this.kws('READ', 'UNCOMMITTED') ? 'READ UNCOMMITTED' : this.kws('READ', 'COMMITTED') ? 'READ COMMITTED' : this.kws('REPEATABLE', 'READ') ? 'REPEATABLE READ' : this.kw('SERIALIZABLE') ? 'SERIALIZABLE' : this.kw('SNAPSHOT') ? 'SNAPSHOT' : this.fail('isolation level');
        out.push(`ISOLATION LEVEL ${l}`);
      } else this.fail('transaction mode');
      if (!this.op(',') && this.peek().kind !== 'word') break;
    }
    return out;
  }
  private commit(k: 'commit' | 'rollback'): Statement {
    if (!this.kw('TRANSACTION')) this.kw('WORK');
    let chain = false, savepoint = false;
    if (this.kw('AND')) { chain = !this.kw('NO'); this.expectKw('CHAIN'); }
    if (k === 'rollback' && this.kw('TO')) { this.kw('SAVEPOINT'); this.ident(); savepoint = true; }
    return { k, chain, savepoint };
  }
  private explain(): Statement {
    if (this.has('explainOptions') && this.isOp('(') && !['SELECT', 'WITH', 'VALUES', 'TABLE', 'INSERT', 'UPDATE', 'DELETE', 'MERGE'].includes(this.peek(1).kw) && !this.isOp('(', 1)) {
      const options = this.parens(() => this.commaList((): readonly [string, string | null] => {
        const name = this.ident().value, t = this.peek();
        if (t.kind === 'op' && (t.value === ',' || t.value === ')')) return [name, null];
        this.pos++;
        return [name, t.value];
      }));
      return { k: 'explain', analyze: false, verbose: false, format: null, options, statement: this.statement() };
    }
    const analyze = this.kw('ANALYZE'), verbose = this.kw('VERBOSE');
    let format: string | null = null;
    if (this.kw('FORMAT')) {
      const t = this.next();
      if (t.kind !== 'word' && t.kind !== 'string' && t.kind !== 'dqString') this.fail('an explain format such as TREE', t);
      format = t.value;
    }
    return { k: 'explain', analyze, verbose, format, options: [], statement: this.statement() };
  }
  private describe(): Statement {
    if (['SELECT', 'WITH', 'VALUES', 'FROM'].includes(this.peek().kw) || this.isOp('(')) return { k: 'describeQuery', query: this.query() };
    if (['CREATE', 'INSERT', 'UPDATE', 'DELETE', 'DROP', 'MERGE', 'COPY', 'ALTER', 'SHOW'].includes(this.peek().kw) && this.peek(1).kind === 'word') throw notImpl('Describing statements other than SELECT not supported');
    if (this.peek(1).kind === 'word') { if (!this.kw('EXTENDED')) this.kw('FORMATTED'); this.kw('TABLE'); }
    return { k: 'describe', table: this.objectName() };
  }
  private reset(): Statement {
    const parts: string[] = [];
    let need = true;
    for (;;) {
      const t = this.peek();
      if (t.kind === 'word' || t.kind === 'string' || t.kind === 'dqString' || t.kind === 'escaped') { this.pos++; parts.push(t.value); need = false; }
      else if (this.isOp('.')) { this.pos++; if (need || parts.length === 0) this.fail('configuration parameter', t); need = true; }
      else if (t.kind === 'eof' || this.isOp(';')) break;
      else this.fail('configuration parameter', t);
    }
    if (parts.length === 0 || need) this.fail('configuration parameter');
    return { k: 'reset', name: parts.join('.') };
  }
  private set(start: number): Statement {
    const scope = this.oneOf('SESSION', 'LOCAL', 'GLOBAL');
    if (this.kw('ROLE') || this.isKw('NAMES') || (this.isKw('TRANSACTION') || this.isKw('CHARACTERISTICS')) || this.isKw('AUTHORIZATION')) return this.rest(start);
    let name: ObjectName;
    if (this.kws('TIME', 'ZONE')) {
      name = [{ value: 'timezone', quote: null }];
      if (!this.op('=')) this.kw('TO');
      return { k: 'set', name, scope, values: this.commaList(() => this.expr()) };
    }
    if (this.isOp('(')) return this.rest(start);
    name = this.objectName();
    if (!this.op('=') && !this.kw('TO')) this.fail('equals sign or TO');
    const values = this.commaList(() => this.expr());
    return { k: 'set', name, scope, values };
  }
  private show(start: number): Statement {
    const extended = this.kw('EXTENDED'), full = this.kw('FULL');
    const filterRest = (): boolean => { const p = this.pos; while (this.peek().kind !== 'eof' && !this.isOp(';')) this.pos++; return this.pos > p; };
    if (this.oneOf('COLUMNS', 'FIELDS') !== null) {
      if (this.oneOf('FROM', 'IN') === null) this.fail('one of FROM or IN');
      let table = this.objectName();
      if (this.oneOf('FROM', 'IN') !== null) table = [...this.objectName(), ...table];
      return { k: 'showColumns', extended, full, table, rest: filterRest() };
    }
    if (this.kw('TABLES')) return { k: 'showTables', extended, full, rest: filterRest() };
    if (this.kw('FUNCTIONS')) {
      const like = this.kw('LIKE') ? this.literalString() : null;
      return { k: 'showFunctions', like, rest: filterRest() };
    }
    if (extended || full) throw sqlErr('EXTENDED/FULL are not supported with this type of SHOW query');
    if (this.kw('CREATE')) {
      const object = this.oneOf('TABLE', 'TRIGGER', 'FUNCTION', 'PROCEDURE', 'EVENT', 'VIEW') ?? this.fail('one of TABLE or TRIGGER or FUNCTION or PROCEDURE or EVENT or VIEW');
      return { k: 'showCreate', object, name: this.objectName() };
    }
    if (['VIEWS', 'MATERIALIZED', 'DATABASES', 'SCHEMAS', 'CATALOGS', 'VARIABLES', 'STATUS', 'COLLATION', 'CHARSET'].includes(this.peek().kw) && !this.isOp('.', 1)) return this.rest(start);
    const names: Ident[] = [];
    for (;;) {
      const t = this.peek();
      if (t.kind === 'eof' || this.isOp(';')) break;
      this.pos++;
      if (t.kind === 'word') names.push({ value: t.value, quote: t.quote });
    }
    return { k: 'showVariable', names };
  }
  private execute(): Statement {
    const immediate = this.dialect.name !== 'generic' && this.kw('IMMEDIATE');
    const name = immediate || this.isOp('(') ? null : this.objectName();
    let params: SqlExpr[] = [], using = false;
    if (this.op('(')) { params = this.commaList0(() => this.expr(), ')'); this.expectOp(')'); }
    else if (this.peek().kind !== 'eof' && !this.isOp(';') && !this.isKw('USING')) params = this.commaList(() => this.expr());
    if (this.kw('USING')) { using = true; this.commaList(() => { this.expr(); this.alias(COLUMN_ALIAS_RESERVED); }); }
    return { k: 'execute', name, params, using, immediate };
  }
  private drop(start: number): Statement {
    this.kw('TEMPORARY');
    const materialized = this.kw('MATERIALIZED');
    const w = this.peek().kw;
    if (w === 'FUNCTION') {
      this.pos++;
      const ifExists = this.kws('IF', 'EXISTS');
      const names = this.commaList(() => { const n = this.objectName(); if (this.op('(')) { while (!this.op(')')) this.pos++; } return n; });
      this.oneOf('CASCADE', 'RESTRICT');
      return { k: 'dropFunction', names, ifExists };
    }
    const object = w === 'TABLE' ? 'TABLE' : w === 'VIEW' && !materialized ? 'VIEW' : w === 'SCHEMA' ? 'SCHEMA' : w === 'DATABASE' || w === 'CATALOG' ? 'DATABASE' : 'OTHER';
    if (object === 'OTHER') {
      if (!['VIEW', 'INDEX', 'ROLE', 'SEQUENCE', 'STAGE', 'TYPE', 'USER', 'STREAM', 'PROCEDURE', 'SECRET', 'POLICY', 'CONNECTOR', 'DOMAIN', 'TRIGGER', 'EXTENSION', 'OPERATOR'].includes(w)) this.fail('CONNECTOR, DATABASE, EXTENSION, FUNCTION, INDEX, OPERATOR, POLICY, PROCEDURE, ROLE, SCHEMA, SECRET, SEQUENCE, STAGE, TABLE, TRIGGER, TYPE, VIEW, MATERIALIZED VIEW or USER after DROP');
      return this.rest(start);
    }
    this.pos++;
    const ifExists = this.kws('IF', 'EXISTS'), names = this.commaList(() => this.objectName());
    const cascade = this.kw('CASCADE'), restrict = this.kw('RESTRICT');
    this.kw('PURGE');
    if (cascade && restrict) throw sqlErr('Cannot specify both CASCADE and RESTRICT in DROP');
    return { k: 'drop', object, what: w, names, ifExists, cascade };
  }

  // ---- CREATE ----
  private create(start: number): Statement {
    let orReplace = false, unbounded = false;
    const p = this.pos;
    if (this.kws('OR', 'REPLACE')) orReplace = true;
    if (this.isKw('UNBOUNDED') && this.isKw('EXTERNAL', 1)) { this.pos++; unbounded = true; }
    if (this.kw('EXTERNAL')) {
      if (this.kw('CATALOG')) {
        if (unbounded) throw sqlErr('UNBOUNDED is not supported for CREATE EXTERNAL CATALOG');
        return this.createExternalCatalog(orReplace);
      }
      return this.createExternalTable(unbounded, orReplace);
    }
    this.pos = p;
    orReplace = this.kws('OR', 'REPLACE');
    const orAlter = this.kws('OR', 'ALTER');
    if (!this.kw('LOCAL')) this.kw('GLOBAL');
    const transient = this.kw('TRANSIENT');
    const temporary = this.oneOf('TEMP', 'TEMPORARY') !== null;
    for (const w of ['UNLOGGED', 'MULTISET', 'VOLATILE']) if (this.isKw(w) && this.isKw('TABLE', 1)) throw notImpl(`${w} tables not supported`);
    if (this.kw('TABLE')) return this.createTable(orReplace, temporary, transient);
    if (this.isKw('MATERIALIZED') || this.isKw('VIEW') || this.kws('SECURE', 'VIEW')) {
      const materialized = this.kw('MATERIALIZED');
      this.expectKw('VIEW');
      const ifNotExists = this.kws('IF', 'NOT', 'EXISTS'), name = this.objectName();
      const ifAfter = this.kws('IF', 'NOT', 'EXISTS');
      let columnOptions = false, unsupported: string | null = materialized ? 'Materialized views not supported' : null;
      const columns = this.isOp('(') ? this.parens(() => this.commaList(() => {
        const c = this.ident();
        while (!this.isOp(',') && !this.isOp(')')) { columnOptions = true; this.pos++; }
        return c;
      })) : [];
      if (this.isKw('WITH') && this.isOp('(', 1)) { this.pos += 1; this.balanced(); unsupported ??= 'Options not supported'; }
      if (this.kw('COMMENT')) { this.op('='); this.literalString(); }
      if (this.kws('CLUSTER', 'BY')) { this.balanced(); unsupported ??= 'Cluster by not supported'; }
      this.expectKw('AS');
      const query = this.query();
      if (this.kws('WITH', 'NO', 'SCHEMA', 'BINDING')) unsupported ??= 'With no schema binding not supported';
      return { k: 'createView', name, columns, columnOptions, query, orReplace, temporary, ifNotExists: ifNotExists || ifAfter, unsupported, text: this.textFrom(start) };
    }
    if (this.kw('FUNCTION')) return this.createFunction(orReplace, temporary);
    if (orReplace || orAlter) this.fail('[EXTERNAL] TABLE or [MATERIALIZED] VIEW or FUNCTION after CREATE OR REPLACE');
    if (this.kw('SCHEMA')) {
      const ifNotExists = this.kws('IF', 'NOT', 'EXISTS');
      if (this.kw('AUTHORIZATION')) return this.rest(start);
      return { k: 'createSchema', name: this.objectName(), ifNotExists };
    }
    if (this.oneOf('DATABASE', 'CATALOG') !== null) { const ifNotExists = this.kws('IF', 'NOT', 'EXISTS'); return { k: 'createCatalog', name: this.objectName(), ifNotExists }; }
    const unique = this.kw('UNIQUE');
    if (this.kw('INDEX')) {
      this.kw('CONCURRENTLY');
      const ifNotExists = this.kws('IF', 'NOT', 'EXISTS');
      const name = ifNotExists || !this.isKw('ON') ? this.objectName() : null;
      this.expectKw('ON');
      const table = this.objectName(), using = this.kw('USING') ? this.ident().value : null;
      const columns = this.parens(() => this.commaList(() => this.orderKey()));
      return { k: 'createIndex', name, table, using, columns, unique, ifNotExists };
    }
    if (unique) this.fail('INDEX');
    if (['ROLE', 'SEQUENCE', 'TYPE', 'TRIGGER', 'EXTENSION', 'USER', 'SECRET', 'POLICY', 'PROCEDURE', 'STAGE', 'DOMAIN', 'MACRO', 'SERVER', 'CONNECTOR', 'VIRTUAL', 'OPERATOR'].includes(this.peek().kw)) return this.rest(start);
    return this.fail('an object type after CREATE');
  }
  private balanced(): void {
    this.expectOp('(');
    for (let d = 1; d > 0;) { const t = this.next(); if (t.kind === 'eof') this.fail(')', t); if (t.kind === 'op') d += t.value === '(' ? 1 : t.value === ')' ? -1 : 0; }
  }
  private createTable(orReplace: boolean, temporary: boolean, transient: boolean): Statement {
    const ifNotExists = this.kws('IF', 'NOT', 'EXISTS'), name = this.objectName();
    let columns: ColumnDef[] = [], constraints: TableConstraint[] = [], query: Query | null = null, unsupported: string | null = transient ? 'Transient tables not supported' : null, like: ObjectName | null = null;
    if (this.kw('LIKE')) like = this.objectName();
    else if (this.isOp('(') && !(this.isKw('SELECT', 1) || this.isKw('WITH', 1) || this.isKw('VALUES', 1))) [columns, constraints] = this.columns();
    for (;;) {
      if (this.kw('WITHOUT')) { this.expectKw('ROWID'); unsupported ??= 'Without rowid not supported'; }
      else if (this.kws('PARTITIONED', 'BY')) { this.balanced(); unsupported ??= 'Hive distribution not supported'; }
      else if (this.isKw('WITH') && this.isOp('(', 1)) { this.pos++; this.balanced(); unsupported ??= 'Table properties not supported'; }
      else if (this.kws('STORED', 'AS')) { this.ident(); unsupported ??= 'Hive formats not supported'; }
      else if (this.kw('LOCATION')) { this.literalString(); unsupported ??= 'Location not supported'; }
      else if (this.kw('ENGINE')) { this.op('='); this.ident(); if (this.isOp('(')) this.balanced(); unsupported ??= 'Engine not supported'; }
      else if (this.kw('COMMENT')) { this.op('='); this.literalString(); unsupported ??= 'Comment not supported'; }
      else if (this.kws('ON', 'COMMIT')) { this.next(); this.next(); unsupported ??= 'On commit not supported'; }
      else if (this.kw('CLONE')) { this.objectName(); unsupported ??= 'Clone not supported'; }
      else break;
    }
    const as = this.kw('AS');
    if (as || this.isKw('SELECT') || (this.isOp('(') && columns.length === 0)) query = this.query();
    if (query === null && like === null && columns.length === 0 && constraints.length === 0 && this.peek().kind !== 'eof' && !this.isOp(';')) this.fail('end of statement');
    if (this.isKw('WITH') && (this.isKw('DATA', 1) || this.isKw('NO', 1))) throw notImpl('WITH [NO] DATA not supported');
    return { k: 'createTable', name, columns, constraints, query, orReplace, ifNotExists, temporary, unsupported, like };
  }
  private columns(): [ColumnDef[], TableConstraint[]] {
    const columns: ColumnDef[] = [], constraints: TableConstraint[] = [];
    if (!this.op('(') || this.op(')')) return [columns, constraints];
    for (;;) {
      const c = this.tableConstraint();
      if (c !== null) constraints.push(c);
      else if (this.peek().kind === 'word') columns.push(this.columnDef());
      else this.fail('column name or constraint definition');
      const comma = this.op(',');
      if (this.op(')')) return [columns, constraints];
      if (!comma) this.fail("',' or ')' after column definition");
    }
  }
  private columnDef(): ColumnDef {
    const name = this.ident();
    const type = this.dialect.name === 'sqlite' && (this.isOp(',') || this.isOp(')')) ? null : this.dataType();
    const options: ColumnOption[] = [];
    for (;;) {
      if (this.kw('CONSTRAINT')) {
        this.ident();
        const o = this.columnOption();
        if (o === null) this.fail('constraint details after CONSTRAINT <name>');
        options.push(o!);
      } else { const o = this.columnOption(); if (o === null) break; options.push(o); }
    }
    return { name, type, options };
  }
  private columnOption(): ColumnOption | null {
    if (this.kws('NOT', 'NULL')) return { k: 'notNull' };
    if (this.kw('NULL')) return { k: 'null' };
    if (this.kw('DEFAULT')) return { k: 'default', expr: this.expr() };
    if (this.kws('PRIMARY', 'KEY')) { this.characteristics(); return { k: 'primaryKey' }; }
    if (this.kw('UNIQUE')) { this.characteristics(); return { k: 'unique' }; }
    if (this.kw('COMMENT')) { this.literalString(); return { k: 'other', what: 'COMMENT' }; }
    if (this.kws('CHARACTER', 'SET')) { this.objectName(); return { k: 'other', what: 'CHARACTER SET' }; }
    if (this.kw('COLLATE')) { this.objectName(); return { k: 'other', what: 'COLLATE' }; }
    if (this.kw('CHECK')) { this.parens(() => this.expr()); return { k: 'other', what: 'Check constraints are not currently supported' }; }
    if (this.kw('REFERENCES')) { this.references(); return { k: 'other', what: 'Foreign key constraints are not currently supported' }; }
    if (this.kw('GENERATED')) {
      if (!this.kw('ALWAYS')) this.expectKw('BY', 'DEFAULT');
      this.expectKw('AS');
      if (!this.kw('IDENTITY')) { this.parens(() => this.expr()); this.oneOf('STORED', 'VIRTUAL'); }
      return { k: 'other', what: 'GENERATED' };
    }
    if (this.oneOf('AUTO_INCREMENT', 'AUTOINCREMENT') !== null) return { k: 'other', what: 'AUTO_INCREMENT' };
    if (this.oneOf('ASC', 'DESC') !== null) return { k: 'other', what: 'ASC/DESC' };
    return null;
  }
  private references(): void {
    this.objectName();
    if (this.isOp('(')) this.identList();
    while (this.kw('ON')) { this.next(); if (!this.kws('SET', 'NULL') && !this.kws('SET', 'DEFAULT') && !this.kws('NO', 'ACTION')) this.next(); }
    this.characteristics();
  }
  private characteristics(): void {
    for (;;) { if (this.kws('NOT', 'DEFERRABLE') || this.kw('DEFERRABLE') || this.kws('INITIALLY', 'DEFERRED') || this.kws('INITIALLY', 'IMMEDIATE') || this.kws('NOT', 'ENFORCED') || this.kw('ENFORCED')) continue; return; }
  }
  private tableConstraint(): TableConstraint | null {
    const p = this.pos;
    if (this.kw('CONSTRAINT')) this.ident();
    if (this.kw('UNIQUE')) { if (!this.kw('INDEX')) this.kw('KEY'); if (!this.isOp('(')) this.ident(); const columns = this.identList(); this.characteristics(); return { k: 'unique', columns }; }
    if (this.kws('PRIMARY', 'KEY')) { if (!this.isOp('(')) this.ident(); const columns = this.identList(); this.characteristics(); return { k: 'primaryKey', columns }; }
    if (this.kws('FOREIGN', 'KEY')) { if (!this.isOp('(')) this.ident(); this.identList(); this.expectKw('REFERENCES'); this.references(); return { k: 'other', what: 'Foreign key constraints are not currently supported' }; }
    if (this.isKw('CHECK') && this.isOp('(', 1)) { this.pos++; this.parens(() => this.expr()); return { k: 'other', what: 'Check constraints are not currently supported' }; }
    if (this.isKw('EXCLUDE') && (this.isKw('USING', 1) || this.isOp('(', 1))) throw planErr('Exclude constraints are not currently supported');
    if (this.pos > p) this.fail('UNIQUE, PRIMARY KEY, FOREIGN KEY, or CHECK');
    return null;
  }
  private once(v: unknown, name: string): void { if (v !== null) throw sqlErr(`${name} specified more than once`); }
  private fileFormat(): string { const t = this.next(); return t.kind === 'word' ? t.value.toUpperCase() : this.fail('one of ARROW, PARQUET, NDJSON, or CSV', t); }
  private valueOptions(): OptionList {
    const out: (readonly [string, SqlValue])[] = [];
    this.expectOp('(');
    for (;;) {
      const t = this.next();
      let key: string;
      if (t.kind === 'word') { key = t.value; while (this.op('.')) { const n = this.next(); if (n.kind !== 'word') this.fail('key name', n); key += '.' + n.value; } }
      else if (t.kind === 'string' || t.kind === 'dqString' || t.kind === 'escaped') key = t.value;
      else return this.fail('key name', t);
      const v = this.next();
      if (v.kind === 'word') out.push([key, v.quote === '"' ? { k: 'dqString', text: v.value } : { k: 'string', text: v.value }]);
      else if (v.kind === 'string' || v.kind === 'dqString' || v.kind === 'escaped') out.push([key, { k: v.kind, text: v.value }]);
      else if (v.kind === 'number') out.push([key, { k: 'number', text: v.value, long: false }]);
      else this.fail('string or numeric value', v);
      const comma = this.op(',');
      if (this.op(')')) return out;
      if (!comma) this.fail("',' or ')' after option definition");
    }
  }
  private partitions(): string[] {
    const out: string[] = [];
    if (!this.op('(') || this.op(')')) return out;
    for (;;) {
      if (this.peek().kind !== 'word') this.fail('partition name');
      out.push(identText(this.ident()));
      const comma = this.op(',');
      if (this.op(')')) return out;
      if (!comma) this.fail("',' or ')' after partition definition");
    }
  }
  private createExternalCatalog(orReplace: boolean): Statement {
    const ifNotExists = this.kws('IF', 'NOT', 'EXISTS');
    if (ifNotExists && orReplace) throw sqlErr("'IF NOT EXISTS' cannot coexist with 'REPLACE'");
    const name = this.objectName();
    let type: string | null = null, location: string | null = null, options: OptionList | null = null;
    for (;;) {
      if (this.kw('STORED')) { this.expectKw('AS'); this.once(type, 'STORED AS'); type = this.fileFormat(); }
      else if (this.kw('LOCATION')) { this.once(location, 'LOCATION'); location = this.literalString(); }
      else if (this.kw('OPTIONS')) { this.once(options, 'OPTIONS'); options = this.valueOptions(); }
      else if (this.peek().kind === 'eof' || this.isOp(';')) break;
      else this.fail('end of statement or ;');
    }
    if (type === null) throw sqlErr('Missing STORED AS clause in CREATE EXTERNAL CATALOG statement');
    return { k: 'createExternalCatalog', name, type, location, ifNotExists, orReplace, options: options ?? [] };
  }
  private createExternalTable(unbounded: boolean, orReplace: boolean): Statement {
    const temporary = this.oneOf('TEMP', 'TEMPORARY') !== null;
    this.expectKw('TABLE');
    const ifNotExists = this.kws('IF', 'NOT', 'EXISTS');
    if (ifNotExists && orReplace) throw sqlErr("'IF NOT EXISTS' cannot coexist with 'REPLACE'");
    const name = this.objectName(), [columns, constraints] = this.columns();
    let fileType: string | null = null, locations: string[] | null = null, partitionColumns: string[] | null = null, options: OptionList | null = null;
    const orders: OrderKey[][] = [], keyTexts: string[] = [], orderKey = (): OrderKey => { const at = this.pos, k = this.orderKey(); keyTexts.push(this.textFrom(at)); return k; };
    for (;;) {
      if (this.kw('STORED')) { this.expectKw('AS'); this.once(fileType, 'STORED AS'); fileType = this.fileFormat(); }
      else if (this.kw('LOCATION')) {
        this.once(locations, 'LOCATION');
        if (!this.op('(')) locations = [this.literalString()];
        else for (locations = []; ;) { locations.push(this.literalString()); const comma = this.op(','); if (this.op(')')) break; if (!comma) this.fail("',' or ')' after location definition"); }
      } else if (this.kw('WITH')) {
        if (this.kw('ORDER')) orders.push(this.parens(() => this.commaList(orderKey, false)));
        else { this.expectKw('HEADER', 'ROW'); throw sqlErr("WITH HEADER ROW clause is no longer in use. Please use the OPTIONS clause with 'format.has_header' set appropriately, e.g., OPTIONS ('format.has_header' 'true')"); }
      } else if (this.kw('DELIMITER')) throw sqlErr("DELIMITER clause is no longer in use. Please use the OPTIONS clause with 'format.delimiter' set appropriately, e.g., OPTIONS ('format.delimiter' ',')");
      else if (this.kw('COMPRESSION')) { this.expectKw('TYPE'); throw sqlErr("COMPRESSION TYPE clause is no longer in use. Please use the OPTIONS clause with 'format.compression' set appropriately, e.g., OPTIONS ('format.compression' 'gzip')"); }
      else if (this.kw('PARTITIONED')) {
        this.expectKw('BY'); this.once(partitionColumns, 'PARTITIONED BY');
        if (this.isOp(',', 2) || this.isOp(')', 2)) partitionColumns = this.partitions();
        else { const [cols, cons] = this.columns(); partitionColumns = cols.map((c) => identText(c.name)); columns.push(...cols); if (cons.length > 0) throw sqlErr('Constraints on Partition Columns are not supported'); }
      } else if (this.kw('OPTIONS')) { this.once(options, 'OPTIONS'); options = this.valueOptions(); }
      else if (this.peek().kind === 'eof' || this.isOp(';')) break;
      else this.fail('end of statement or ;');
    }
    if (fileType === null) throw sqlErr('Missing STORED AS clause in CREATE EXTERNAL TABLE statement');
    if (locations === null) throw sqlErr('Missing LOCATION clause in CREATE EXTERNAL TABLE statement');
    const places = locations.map((l) => `'${l.replaceAll("'", "''")}'`);
    const text = `CREATE ${orReplace ? 'OR REPLACE ' : ''}EXTERNAL TABLE ${ifNotExists ? 'IF NOT EXISTS ' : ''}${nameText(name)} STORED AS ${fileType} ${keyTexts.length === 0 ? '' : `WITH ORDER (${keyTexts.join(', ')}) `}LOCATION ${places.length === 1 ? places[0] : `(${places.join(', ')})`}`;
    return { k: 'createExternalTable', name, columns, fileType, locations, partitionColumns: partitionColumns ?? [], orders, ifNotExists, orReplace, temporary, unbounded, options: options ?? [], constraints, text };
  }
  private createFunction(orReplace: boolean, temporary: boolean): Statement {
    const name = this.objectName();
    this.expectOp('(');
    const args = this.isOp(')') ? [] : this.commaList((): FunctionParam => {
      const mode = this.oneOf('IN', 'OUT', 'INOUT');
      let argName: Ident | null = null, type = this.dataType();
      if (type.k === 'custom' && type.name.length === 1 && !this.isOp(',') && !this.isOp(')') && !this.isKw('DEFAULT') && !this.isOp('=')) { argName = type.name[0]!; type = this.dataType(); }
      return { name: argName, type, mode, default: this.kw('DEFAULT') || this.op('=') ? this.expr() : null };
    });
    this.expectOp(')');
    let returns: SqlType | null = null, returnsTable = false, language: Ident | null = null, behavior: string | null = null, body: SqlExpr | null = null;
    for (;;) {
      if (this.kw('RETURNS')) { if (this.kw('TABLE')) { this.balanced(); returnsTable = true; } else { this.kw('SETOF'); returns = this.dataType(); } }
      else if (this.kw('AS')) body = this.functionBody();
      else if (this.kw('LANGUAGE')) language = this.ident();
      else if (VOLATILITY.has(this.peek().kw)) behavior = this.next().kw;
      else if (this.kws('CALLED', 'ON', 'NULL', 'INPUT') || this.kws('RETURNS', 'NULL', 'ON', 'NULL', 'INPUT') || this.kw('STRICT')) continue;
      else if (this.kws('PARALLEL', 'UNSAFE') || this.kws('PARALLEL', 'RESTRICTED') || this.kws('PARALLEL', 'SAFE')) continue;
      else if (this.kw('RETURN')) body = this.isKw('SELECT') ? { k: 'subquery', query: this.query() } : this.expr();
      else break;
    }
    return { k: 'createFunction', name, orReplace, temporary, args, returns, returnsTable, language, behavior: behavior as 'IMMUTABLE' | 'STABLE' | 'VOLATILE' | null, body };
  }
  private functionBody(): SqlExpr {
    const t = this.peek();
    if (t.kind === 'dollar') { this.pos++; return { k: 'value', value: { k: 'dollar', text: t.value } }; }
    return { k: 'value', value: { k: 'string', text: this.literalString() } };
  }
  private copy(): Statement {
    const source = this.isOp('(') ? this.parens(() => this.query()) : this.objectName();
    let fileType: string | null = null, target: string | null = null, partitionedBy: string[] | null = null, options: OptionList | null = null;
    for (;;) {
      if (this.kw('STORED')) { this.expectKw('AS'); this.once(fileType, 'STORED AS'); fileType = this.fileFormat(); }
      else if (this.kw('TO')) { this.once(target, 'TO'); target = this.literalString(); }
      else if (this.kw('WITH')) { this.expectKw('HEADER', 'ROW'); throw sqlErr("WITH HEADER ROW clause is no longer in use. Please use the OPTIONS clause with 'format.has_header' set appropriately, e.g., OPTIONS ('format.has_header' 'true')"); }
      else if (this.kw('PARTITIONED')) { this.expectKw('BY'); this.once(partitionedBy, 'PARTITIONED BY'); partitionedBy = this.partitions(); }
      else if (this.kw('OPTIONS')) { this.once(options, 'OPTIONS'); options = this.valueOptions(); }
      else if (this.peek().kind === 'eof' || this.isOp(';')) break;
      else this.fail('end of statement or ;');
    }
    if (target === null) throw sqlErr('Missing TO clause in COPY statement');
    return { k: 'copy', source, target, partitionedBy: partitionedBy ?? [], fileType, options: options ?? [] };
  }

  // ---- DML ----
  private insert(replace: boolean): Statement {
    let orReplace = replace, unsupported: string | null = null;
    if (this.kw('OR')) { const w = this.oneOf('REPLACE', 'ROLLBACK', 'ABORT', 'FAIL', 'IGNORE'); if (w === 'REPLACE') orReplace = true; else unsupported = 'Inserts with or clauses not supported'; }
    if (this.kw('IGNORE')) unsupported ??= 'Insert-ignore clause not supported';
    const overwrite = this.kw('OVERWRITE');
    this.kw('INTO');
    this.kw('TABLE');
    const table = this.objectName();
    if (this.kws('DEFAULT', 'VALUES')) return { k: 'insert', table, columns: [], source: null, overwrite, orReplace, defaultValues: true, unsupported };
    if (!this.isOp('(') && !['SELECT', 'VALUES', 'WITH', 'FROM', 'TABLE', 'PARTITION', 'OUTPUT'].includes(this.peek().kw) && (this.isKw('AS') || this.peek().kind === 'word')) { this.kw('AS'); this.ident(); unsupported ??= 'Inserts with an alias not supported'; }
    let columns: ObjectName[] = [];
    if (this.isOp('(') && !(this.isOp('(', 1) || ['SELECT', 'VALUES', 'WITH', 'FROM'].includes(this.peek(1).kw))) columns = this.parens(() => this.commaList(() => this.objectName()));
    if (this.kw('PARTITION')) { this.balanced(); unsupported ??= 'Partitioned inserts not yet supported'; }
    const source = this.query();
    if (this.kw('ON')) {
      if (this.kw('CONFLICT')) {
        if (this.isOp('(')) this.identList();
        else if (this.kws('ON', 'CONSTRAINT')) this.objectName();
        this.expectKw('DO');
        if (!this.kw('NOTHING')) { this.expectKw('UPDATE', 'SET'); this.assignments(); if (this.kw('WHERE')) this.expr(); }
      } else { this.expectKw('DUPLICATE', 'KEY', 'UPDATE'); this.assignments(); }
      unsupported ??= 'Insert-on clause not supported';
    }
    if (this.kw('RETURNING')) { this.commaList(() => this.selectItem()); unsupported ??= 'Insert-returning clause not supported'; }
    return { k: 'insert', table, columns, source, overwrite, orReplace, defaultValues: false, unsupported };
  }
  private assignments(): Assignment[] {
    return this.commaList((): Assignment => {
      if (this.isOp('(')) { const target = this.parens(() => this.commaList(() => this.objectName())); this.expectOp('='); return { target, tuple: true, value: this.expr() }; }
      const target = this.objectName(); this.expectOp('=');
      return { target, tuple: false, value: this.expr() };
    });
  }
  private update(): Statement {
    const table = this.tableAndJoins();
    let from: TableWithJoins[] = this.kw('FROM') ? this.fromList() : [], unsupported: string | null = null;
    this.expectKw('SET');
    const assignments = this.assignments();
    if (from.length === 0 && this.kw('FROM')) from = this.fromList();
    const where = this.kw('WHERE') ? this.expr() : null;
    if (this.kw('RETURNING')) { this.commaList(() => this.selectItem()); unsupported = 'Update-returning clause not yet supported'; }
    if (this.kws('ORDER', 'BY')) { this.commaList(() => this.orderKey()); unsupported ??= 'Update-order-by clause not supported'; }
    if (this.kw('LIMIT')) { this.expr(); unsupported ??= 'Update-limit clause not supported'; }
    return { k: 'update', table, assignments, from, where, unsupported };
  }
  private delete(): Statement {
    let tables: ObjectName[] = [], unsupported: string | null = null;
    if (!this.kw('FROM') && this.dialect.name !== 'generic') { tables = this.commaList(() => this.objectName()); this.expectKw('FROM'); }
    const from = this.commaList(() => this.tableAndJoins());
    if (this.kw('USING')) { this.commaList(() => this.tableAndJoins()); unsupported = 'Using clause not supported'; }
    const where = this.kw('WHERE') ? this.expr() : null;
    if (this.kw('RETURNING')) { this.commaList(() => this.selectItem()); unsupported ??= 'Delete-returning clause not yet supported'; }
    if (this.kws('ORDER', 'BY')) { this.commaList(() => this.orderKey()); unsupported ??= 'Delete-order-by clause not yet supported'; }
    const limit = this.kw('LIMIT') ? (this.kw('ALL') ? null : this.expr()) : null;
    return { k: 'delete', tables, from, where, limit, unsupported };
  }
  private merge(): Statement {
    this.kw('INTO');
    const into = this.tableFactor();
    this.expectKw('USING');
    const source = this.tableFactor();
    this.expectKw('ON');
    const on = this.expr(), clauses: MergeClause[] = [];
    let unsupported: string | null = null;
    while (this.kw('WHEN')) {
      const not = this.kw('NOT');
      this.expectKw('MATCHED');
      let when: MergeClause['when'] = not ? 'NOT MATCHED' : 'MATCHED';
      if (not && this.kws('BY', 'SOURCE')) when = 'NOT MATCHED BY SOURCE';
      else if (not && this.kws('BY', 'TARGET')) when = 'NOT MATCHED BY TARGET';
      const predicate = this.kw('AND') ? this.expr() : null;
      this.expectKw('THEN');
      let action: MergeAction;
      const t = this.peek(), source_ = !not || when === 'NOT MATCHED BY SOURCE';
      const wrong = (w: string): never => { throw sqlErr(`${w} is not allowed in a ${when} merge clause at Line: ${t.line}, Column: ${t.col}`); };
      if (this.kws('DO', 'NOTHING')) throw notImpl('MERGE WHEN ... THEN DO NOTHING action is not supported');
      if (this.kw('UPDATE')) {
        if (!source_) wrong('UPDATE');
        this.expectKw('SET');
        if (this.op('*')) throw notImpl('MERGE UPDATE SET * is not supported');
        action = { k: 'update', assignments: this.assignments() };
        if (this.kw('WHERE')) throw notImpl('MERGE UPDATE WHERE predicates are not supported');
        if (this.kws('DELETE', 'WHERE')) throw notImpl('MERGE UPDATE DELETE WHERE predicates are not supported');
      } else if (this.kw('DELETE')) { if (!source_) wrong('DELETE'); action = { k: 'delete' }; }
      else if (this.kw('INSERT')) {
        if (source_) wrong('INSERT');
        if (this.op('*')) throw notImpl('MERGE INSERT * is not supported');
        const columns = this.isOp('(') ? this.parens(() => this.commaList(() => this.objectName())) : [];
        if (this.kw('ROW')) throw notImpl('MERGE INSERT ROW is not supported');
        this.expectKw('VALUES');
        const rows = this.commaList(() => this.parens(() => this.commaList(() => this.expr())));
        if (this.kw('WHERE')) throw notImpl('MERGE INSERT WHERE predicates are not supported');
        if (rows.length !== 1) throw planErr('MERGE INSERT must have exactly one row of values');
        action = { k: 'insert', columns, values: rows[0]! };
      } else throw sqlErr(`expected UPDATE, DELETE, INSERT or DO NOTHING in merge clause${t.line === 0 ? '' : ` at Line: ${t.line}, Column: ${t.col}`}`);
      clauses.push({ when, predicate, action });
    }
    if (this.kw('RETURNING') || this.kw('OUTPUT')) { this.commaList(() => this.selectItem()); unsupported = 'MERGE OUTPUT clause is not supported'; }
    return { k: 'merge', into, source, on, clauses, unsupported };
  }

  // ---- queries ----
  query(): Query { return this.nest(() => this.queryInner()); }
  private queryInner(): Query {
    let recursive = false, ctes: Cte[] = [];
    if (this.kw('WITH')) { recursive = this.kw('RECURSIVE'); ctes = this.commaList(() => this.cte()); }
    const dml = this.kw('INSERT') ? this.insert(false) : this.kw('UPDATE') ? this.update() : this.kw('DELETE') ? this.delete() : this.kw('MERGE') ? this.merge() : null;
    if (dml !== null) return { ...bodyOnly({ k: 'dml', statement: dml }), recursive, ctes };
    const body = this.setExpr(0), unsupported: string[] = [];
    let orderBy: Query['orderBy'] = null;
    if (this.kws('ORDER', 'BY')) {
      if (this.has('orderByAll') && this.kw('ALL')) { const [asc, nullsFirst] = this.orderOptions(); orderBy = { all: true, asc, nullsFirst }; }
      else orderBy = this.commaList(() => this.orderKey());
    }
    let [limit, offset, limitBy] = this.limitClause(), fetch: Query['fetch'] = null;
    if (this.kw('FETCH')) {
      if (this.oneOf('FIRST', 'NEXT') === null) this.fail('one of FIRST or NEXT');
      let quantity: SqlExpr | null = null, percent = false;
      if (this.oneOf('ROW', 'ROWS') === null) { quantity = { k: 'value', value: this.value() }; percent = this.kw('PERCENT'); if (this.oneOf('ROW', 'ROWS') === null) this.fail('one of ROW or ROWS'); }
      const withTies = !this.kw('ONLY');
      if (withTies && !this.kws('WITH', 'TIES')) this.fail('one of ONLY or WITH TIES');
      fetch = { quantity, percent, withTies };
    }
    while (this.kw('FOR')) { while (this.peek().kind === 'word') this.pos++; unsupported.push('FOR'); }
    if (limit === null && offset === null) [limit, offset, limitBy] = this.limitClause();
    const pipes = this.has('pipe') ? this.pipes() : [];
    return { k: 'fullQuery', recursive, ctes, body, orderBy, limit, offset, limitBy, fetch, pipes, unsupported };
  }
  private limitClause(): [SqlExpr | null, SqlExpr | null, SqlExpr[]] {
    const offsetValue = (): SqlExpr => { const e = this.expr(); this.oneOf('ROW', 'ROWS'); return e; };
    let offset = this.kw('OFFSET') ? offsetValue() : null, limit: SqlExpr | null = null, limitBy: SqlExpr[] = [];
    if (this.kw('LIMIT')) {
      if (!this.kw('ALL')) {
        limit = this.expr();
        if (this.has('limitComma') && offset === null && this.op(',')) return [this.expr(), limit, []];
        if (this.has('limitBy') && this.kw('BY')) limitBy = this.commaList(() => this.expr());
      }
      if (offset === null && this.kw('OFFSET')) offset = offsetValue();
    }
    return [limit, offset, limitBy];
  }
  private cte(): Cte {
    const name = this.ident();
    let columns: Ident[] = [], materialized: boolean | null = null;
    if (this.has('cteWithoutAs') && !this.isKw('AS')) {
      const query = this.attempt(() => this.parens(() => this.query()));
      if (query !== null) return { name, columns, query, materialized };
    }
    if (!this.kw('AS')) {
      if (this.isOp('(')) columns = this.identList();
      if (!this.kw('AS') && !this.has('cteWithoutAs')) this.fail('AS');
    }
    if (this.dialect.name === 'postgresql') { if (this.kw('MATERIALIZED')) materialized = true; else if (this.kws('NOT', 'MATERIALIZED')) materialized = false; }
    return { name, columns, query: this.parens(() => this.query()), materialized };
  }
  private setExpr(precedence: number): SetExpr {
    let left: SetExpr;
    if (this.isKw('SELECT') || (this.isKw('FROM') && this.has('fromFirst'))) left = this.select();
    else if (this.op('(')) { const query = this.query(); this.expectOp(')'); left = { k: 'query', query }; }
    else if (this.oneOf('VALUES', 'VALUE') !== null) left = this.values();
    else if (this.kw('TABLE')) left = { k: 'tableRef', name: this.objectName() };
    else this.fail('SELECT, VALUES, or a subquery in the query body');
    for (;;) {
      const w = this.peek().kw, p = w === 'UNION' || w === 'EXCEPT' || w === 'MINUS' ? 10 : w === 'INTERSECT' ? 20 : 0;
      if (p === 0 || p <= precedence) return left;
      this.pos++;
      left = { k: 'setOp', op: w as 'UNION', quantifier: this.setQuantifier(), left, right: this.setExpr(p) };
    }
  }
  private setQuantifier(): SetQuantifier {
    if (this.kws('DISTINCT', 'BY', 'NAME')) return 'distinctByName';
    if (this.kws('BY', 'NAME')) return 'byName';
    if (this.kw('ALL')) return this.kws('BY', 'NAME') ? 'allByName' : 'all';
    return this.kw('DISTINCT') ? 'distinct' : 'none';
  }
  private values(): SetExpr {
    let explicitRow = false;
    const rows = this.commaList(() => { if (this.kw('ROW')) explicitRow = true; return this.parens(() => this.commaList(() => this.expr())); });
    return { k: 'values', rows, explicitRow };
  }
  private select(): Select {
    let from: TableWithJoins[] | null = null;
    const unsupported: string[] = [];
    if (this.kw('FROM')) {
      from = this.fromList();
      if (!this.isKw('SELECT')) return { ...EMPTY_SELECT, from, fromOnly: true };
    }
    this.expectKw('SELECT');
    const start = this.peek();
    let distinct: Select['distinct'] = 'none', top = false;
    const at = `at Line: ${start.line}, Column: ${start.col}`;
    if (this.has('topBeforeDistinct') && this.kw('TOP')) { this.top(); top = true; }
    if (this.kw('ALL')) { if (this.isKw('DISTINCT')) throw sqlErr(`Cannot specify ALL then DISTINCT ${at}`); }
    else if (this.kw('DISTINCT')) {
      if (this.isKw('ALL')) throw sqlErr(`Cannot specify DISTINCT then ALL ${at}`);
      distinct = 'distinct';
      if (this.kw('ON')) distinct = this.parens(() => (this.isOp(')') ? [] : this.commaList(() => this.expr())));
    }
    if (!top && this.kw('TOP')) { this.top(); top = true; }
    const items = this.has('emptyProjection') && this.isKw('FROM') ? [] : this.commaList(() => this.selectItem(), this.has('projectionTrailingComma'));
    const into = this.kw('INTO') ? (this.oneOf('TEMP', 'TEMPORARY', 'UNLOGGED'), this.kw('TABLE'), this.objectName()) : null;
    if (into !== null && this.isOp(',')) throw notImpl('SELECT INTO only supports a single table name target');
    if (from === null) from = this.kw('FROM') ? this.fromList() : [];
    while (this.kws('LATERAL', 'VIEW')) { this.kw('OUTER'); this.expr(); this.objectName(); if (this.kw('AS')) this.commaList(() => this.ident()); unsupported.push('LATERAL VIEWS'); }
    if (this.has('prewhere') && this.kw('PREWHERE')) { this.expr(); unsupported.push('PREWHERE'); }
    const where = this.kw('WHERE') ? this.expr() : null;
    let groupBy: Select['groupBy'] = [];
    const groupByModifiers: string[] = [];
    if (this.kws('GROUP', 'BY')) {
      groupBy = this.kw('ALL') ? 'all' : this.commaList(() => this.groupByExpr());
      while (this.has('groupByWith') && this.kw('WITH')) groupByModifiers.push(this.oneOf('ROLLUP', 'CUBE', 'TOTALS') ?? this.fail('one of ROLLUP or CUBE or TOTALS'));
      if (this.isKw('GROUPING') && this.isKw('SETS', 1)) { this.pos += 2; this.balanced(); groupByModifiers.push('GROUPING SETS'); }
    }
    if (this.kws('CLUSTER', 'BY')) { this.commaList(() => this.expr()); unsupported.push('CLUSTER BY'); }
    const distributeBy = this.kws('DISTRIBUTE', 'BY') ? this.commaList(() => this.expr()) : [];
    if (this.kws('SORT', 'BY')) { this.commaList(() => this.orderKey()); unsupported.push('SORT BY'); }
    const having = this.kw('HAVING') ? this.expr() : null;
    let windows: Select['windows'] = [], qualify: SqlExpr | null = null;
    const named = (): Select['windows'] => this.commaList(() => { const name = this.ident(); this.expectKw('AS'); return { name, spec: this.op('(') ? this.windowSpec() : this.ident() }; });
    if (this.kw('WINDOW')) { windows = named(); if (this.kw('QUALIFY')) qualify = this.expr(); }
    else if (this.kw('QUALIFY')) { qualify = this.expr(); if (this.kw('WINDOW')) windows = named(); }
    return { k: 'select', distinct, top, items, into, from, where, groupBy, groupByModifiers, having, windows, qualify, distributeBy, unsupported, fromOnly: false };
  }
  private top(): void { if (this.isOp('(')) this.parens(() => this.expr()); else this.uint(); this.kw('PERCENT'); this.kws('WITH', 'TIES'); }
  private tupleOrOne(): SqlExpr[] {
    if (this.op('(')) { const r = this.op(')') ? [] : this.commaList(() => this.expr()); if (r.length > 0) this.expectOp(')'); return r; }
    return [this.expr()];
  }
  private groupByExpr(): SqlExpr {
    if (this.has('groupByExpr')) {
      const kind = this.kws('GROUPING', 'SETS') ? 'GROUPING SETS' : this.isOp('(', 1) ? (this.oneOf('CUBE', 'ROLLUP') as 'CUBE' | 'ROLLUP' | null) : null;
      if (kind !== null) return { k: 'groupingSets', kind, sets: this.parens(() => this.commaList(() => this.tupleOrOne())) };
      if (this.isOp('(') && this.isOp(')', 1)) { this.pos += 2; return { k: 'tuple', items: [] }; }
    }
    return this.expr();
  }
  private selectItem(): SelectItem {
    const wild = this.wildcard();
    if (wild !== null) return wild;
    const t = this.peek(), expr = this.expr();
    if (expr.k === 'ident' && expr.id.quote === null && t.kw === 'FROM') { const n = this.peek(); throw sqlErr(`Expected an expression, found: ${t.value}${n.line === 0 ? '' : ` at Line: ${n.line}, Column: ${n.col}`}`); }
    if (this.has('multiAlias') && this.isKw('AS') && this.isOp('(', 1)) { this.pos++; return { k: 'expr', expr, alias: null, aliases: this.identList() }; }
    return { k: 'expr', expr, alias: this.alias(COLUMN_ALIAS_RESERVED) };
  }
  private wildcard(): SelectItem | null {
    if (this.op('*')) return { k: 'wildcard', options: this.wildcardOptions() };
    if (this.peek().kind !== 'word' && this.peek().kind !== 'string') return null;
    let n = 1;
    while (this.isOp('.', n)) {
      if (this.isOp('*', n + 1)) {
        const name: Ident[] = [];
        for (let i = 0; i < n; i += 2) { name.push(this.ident()); this.pos++; }
        this.pos++;
        return { k: 'qualifiedWildcard', name, options: this.wildcardOptions() };
      }
      if (this.peek(n + 1).kind !== 'word' && this.peek(n + 1).kind !== 'string') return null;
      n += 2;
    }
    return null;
  }
  private wildcardOptions(): WildcardAdditions {
    let ilike: string | null = null, exclude: Ident[] | null = null, except: Ident[] | null = null, replace: WildcardAdditions['replace'] = null, rename: WildcardAdditions['rename'] = null;
    if (this.has('starIlike') && this.kw('ILIKE')) { const t = this.next(); if (t.kind !== 'string') this.fail('ilike pattern', t); ilike = t.value; }
    if (ilike === null && this.has('starExclude') && this.kw('EXCLUDE')) exclude = this.isOp('(') ? this.identList() : [this.ident()];
    if (this.has('starExcept') && this.isKw('EXCEPT') && this.isOp('(', 1) && !['SELECT', 'WITH', 'VALUES'].includes(this.peek(2).kw) && !this.isOp('(', 2)) { this.pos++; except = this.identList(); }
    if (this.has('starReplace') && this.kw('REPLACE')) {
      const item = (): { expr: SqlExpr; name: Ident } => { const expr = this.expr(); this.kw('AS'); return { expr, name: this.ident() }; };
      replace = this.isOp('(') ? this.parens(() => this.commaList(item)) : [item()];
    }
    if (this.has('starRename') && this.kw('RENAME')) {
      const item = (): { from: Ident; to: Ident } => { const from = this.ident(); this.expectKw('AS'); return { from, to: this.ident() }; };
      rename = this.isOp('(') ? this.parens(() => this.commaList(item)) : [item()];
    }
    return ilike === null && exclude === null && except === null && replace === null && rename === null ? NO_ADDITIONS : { ilike, exclude, except, replace, rename };
  }

  // ---- FROM ----
  private fromList(): TableWithJoins[] { return this.commaList(() => this.tableAndJoins()); }
  private tableAndJoins(): TableWithJoins { return { relation: this.tableFactor(), joins: this.joins() }; }
  private joins(): Join[] {
    const joins: Join[] = [];
    for (;;) {
      this.kw('GLOBAL');
      const t = this.peek().kw, none: JoinConstraint = { k: 'none' };
      const add = (kind: JoinKind, relation: TableFactor, constraint: JoinConstraint = none, what = '', match: SqlExpr | null = null): void => { joins.push({ relation, kind, constraint, match, what }); };
      if (t === 'CROSS') {
        this.pos++;
        if (this.kw('APPLY')) add('unsupported', this.tableFactor(), none, 'CrossApply');
        else if (this.kw('JOIN')) add('cross', this.tableFactor());
        else this.fail('JOIN or APPLY after CROSS');
        continue;
      }
      if (t === 'OUTER' && this.isKw('APPLY', 1)) { this.pos += 2; add('unsupported', this.tableFactor(), none, 'OuterApply'); continue; }
      if (t === 'ASOF') {
        this.pos++; this.expectKw('JOIN');
        const relation = this.tableFactor();
        this.expectKw('MATCH_CONDITION');
        const match = this.parens(() => this.expr());
        add('asof', relation, this.joinConstraint(false), '', match);
        continue;
      }
      if (this.dialect.name === 'generic' || this.dialect.name === 'clickhouse') {
        const inner = this.kws('INNER', 'ARRAY', 'JOIN'), left = !inner && this.kws('LEFT', 'ARRAY', 'JOIN');
        if (inner || left || this.kws('ARRAY', 'JOIN')) { add('unsupported', this.tableFactor(), none, inner ? 'InnerArrayJoin' : left ? 'LeftArrayJoin' : 'ArrayJoin'); continue; }
      }
      const natural = this.kw('NATURAL'), w = this.peek().kw;
      let kind: JoinKind;
      if (w === 'INNER' || w === 'JOIN') { this.kw('INNER'); this.expectKw('JOIN'); kind = 'inner'; }
      else if (w === 'LEFT' || w === 'RIGHT') {
        this.pos++;
        const l = w === 'LEFT', j = this.oneOf('OUTER', 'SEMI', 'ANTI', 'JOIN');
        if (j === null) throw sqlErr(`expected OUTER, SEMI, ANTI or JOIN after ${w}`);
        if (j !== 'JOIN') this.expectKw('JOIN');
        kind = j === 'SEMI' ? (l ? 'leftSemi' : 'rightSemi') : j === 'ANTI' ? (l ? 'leftAnti' : 'rightAnti') : l ? 'left' : 'right';
      } else if (w === 'ANTI' || w === 'SEMI') { this.pos++; this.expectKw('JOIN'); add('unsupported', this.tableFactor(), this.joinConstraint(natural), w === 'ANTI' ? 'Anti' : 'Semi'); continue; }
      else if (w === 'FULL') { this.pos++; this.kw('OUTER'); this.expectKw('JOIN'); kind = 'full'; }
      else if (w === 'OUTER') this.fail('LEFT, RIGHT, or FULL');
      else if (natural) this.fail('a join type after NATURAL');
      else return joins;
      let relation = this.tableFactor();
      if (this.has('joinsNeedParens') && !natural && ['INNER', 'JOIN', 'LEFT', 'RIGHT', 'FULL'].includes(this.peek().kw)) relation = { k: 'nested', table: { relation, joins: this.joins() }, alias: null };
      add(kind, relation, this.joinConstraint(natural));
    }
  }
  private joinConstraint(natural: boolean): JoinConstraint {
    if (natural) return { k: 'natural' };
    if (this.kw('ON')) return { k: 'on', expr: this.expr() };
    if (this.kw('USING')) return { k: 'using', columns: this.parens(() => this.commaList(() => this.objectName())) };
    return { k: 'none' };
  }
  private derived(lateral: boolean): TableFactor { const query = this.query(); this.expectOp(')'); return { k: 'derived', lateral, query, alias: this.tableAlias() }; }
  private ordinality(): boolean { return this.kws('WITH', 'ORDINALITY'); }
  private tableFactor(): TableFactor { return this.nest(() => this.tableFactorInner()); }
  private tableFactorInner(): TableFactor {
    if (this.kw('LATERAL')) {
      if (this.op('(')) return this.derived(true);
      if (this.isKw('UNNEST') && this.isOp('(', 1)) this.dialect; // UNNEST is an ordinary function here
      const name = this.objectName();
      this.expectOp('(');
      const args = this.callArgs();
      return { k: 'function', lateral: true, name, args, ordinality: this.ordinality(), alias: this.tableAlias() };
    }
    if (this.isKw('TABLE') && this.isOp('(', 1)) { this.pos++; this.parens(() => this.expr()); this.tableAlias(); return { k: 'unsupported', what: 'TableFunction' }; }
    if (this.op('(')) {
      const sub = this.attempt(() => this.derived(false));
      if (sub !== null) return this.pivots(sub);
      const table = this.tableAndJoins();
      if (table.joins.length > 0 || isQuery(table.relation)) { this.expectOp(')'); return { k: 'nested', table, alias: this.tableAlias() }; }
      if (!this.has('parensTable')) this.fail('joined table');
      this.expectOp(')');
      const alias = this.tableAlias(), r = table.relation;
      if (alias === null || r.k === 'unsupported') return r;
      if (r.alias !== null) throw sqlErr(`duplicate alias ${identText(r.alias.name)}`);
      return { ...r, alias };
    }
    if (this.has('valuesTable') && this.isKw('VALUES') && this.isOp('(', 1)) { this.pos++; return { k: 'derived', lateral: false, query: bodyOnly(this.values()), alias: this.tableAlias() }; }
    if (['bigquery', 'postgresql', 'generic'].includes(this.dialect.name) && this.kw('UNNEST')) {
      const exprs = this.parens(() => this.commaList(() => this.expr())), ordinality = this.ordinality(), alias = this.tableAlias();
      const offset = this.kws('WITH', 'OFFSET'), offsetAlias = offset ? this.alias(COLUMN_ALIAS_RESERVED) : null;
      return { k: 'unnest', exprs, ordinality, offset, offsetAlias, alias };
    }
    const name = this.objectName();
    let partitioned = false;
    if (this.dialect.name === 'generic' && this.isKw('PARTITION') && this.isOp('(', 1)) { this.pos++; this.identList(); partitioned = true; }
    const args = this.op('(') ? this.callArgs() : null, ordinality = this.ordinality();
    const alias = this.tableAlias();
    if (this.isKw('WITH') && this.isOp('(', 1)) { this.pos++; this.balanced(); }
    const sample = this.oneOf('TABLESAMPLE', 'SAMPLE') === null ? null : this.tableSample();
    return this.pivots({ k: 'table', name, alias, args, ordinality, sample, partitioned });
  }
  private callArgs(): FunctionArg[] { const args = this.commaList0(() => this.functionArg(), ')'); this.expectOp(')'); return args; }
  private pivots(t: TableFactor): TableFactor {
    let what = '';
    while (['PIVOT', 'UNPIVOT', 'MATCH_RECOGNIZE'].includes(this.peek().kw) && (this.isOp('(', 1) || this.isKw('NULLS', 2))) {
      what = this.next().kw;
      if (!this.isOp('(')) { this.next(); this.next(); }
      this.balanced(); this.tableAlias();
    }
    return what === '' ? t : { k: 'unsupported', what: what === 'PIVOT' ? 'Pivot' : what === 'UNPIVOT' ? 'Unpivot' : 'MatchRecognize' };
  }
  private tableSample(): TableSample {
    const method = this.oneOf('BERNOULLI', 'ROW', 'SYSTEM', 'BLOCK'), paren = this.op('(');
    let quantity: SqlExpr | null = null, unit: TableSample['unit'] = null, bucket: TableSample['bucket'] = null, seed: SqlValue | null = null;
    if (paren && this.kw('BUCKET')) { const b = this.uint(); this.expectKw('OUT', 'OF'); bucket = [b, this.uint()]; if (this.kw('ON')) this.expr(); }
    else { quantity = this.expr(); unit = this.oneOf('ROWS', 'PERCENT') as TableSample['unit']; }
    if (paren) this.expectOp(')');
    if (this.oneOf('REPEATABLE', 'SEED') !== null) seed = this.parens(() => this.value());
    const offset = this.kw('OFFSET');
    if (offset) this.expr();
    return { method, quantity, unit, bucket, seed, offset };
  }

  // ---- pipe operators ----
  private pipes(): PipeOp[] {
    const out: PipeOp[] = [];
    while (this.op('|>')) {
      const start = this.pos, w = this.peek().kw;
      switch (w) {
        case 'SELECT': case 'EXTEND': this.pos++; out.push({ k: w === 'SELECT' ? 'select' : 'extend', items: this.commaList(() => this.selectItem()) }); break;
        case 'WHERE': this.pos++; out.push({ k: 'where', expr: this.expr() }); break;
        case 'LIMIT': { this.pos++; const limit = this.expr(); out.push({ k: 'limit', limit, offset: this.kw('OFFSET') ? this.expr() : null }); break; }
        case 'AS': this.pos++; out.push({ k: 'as', alias: this.ident() }); break;
        case 'ORDER': this.pos++; this.expectKw('BY'); out.push({ k: 'orderBy', keys: this.commaList(() => this.orderKey()) }); break;
        case 'AGGREGATE': {
          this.pos++;
          const item = (): { expr: SqlExpr; alias: Ident | null; order: OrderKey | null } => {
            const expr = this.expr(), alias = this.alias(COLUMN_ALIAS_RESERVED), [asc, nullsFirst] = this.orderOptions();
            return { expr, alias, order: asc === null && nullsFirst === null ? null : { expr, asc, nullsFirst, fill: false } };
          };
          const aggregates = this.isKw('GROUP') ? [] : this.commaList(item);
          const groupBy = this.kws('GROUP', 'BY') ? this.commaList(item) : [];
          out.push({ k: 'aggregate', aggregates: aggregates.map((a) => ({ k: 'expr', expr: a.expr, alias: a.alias })), groupBy });
          break;
        }
        case 'UNION': case 'INTERSECT': case 'EXCEPT': {
          this.pos++;
          const quantifier = this.setQuantifier();
          if (w !== 'UNION' && quantifier !== 'distinct' && quantifier !== 'distinctByName') throw sqlErr(`${w} pipe operator requires DISTINCT modifier`);
          out.push({ k: 'setOp', op: w, quantifier, queries: this.commaList(() => this.parens(() => this.query())) });
          break;
        }
        case 'JOIN': case 'INNER': case 'LEFT': case 'RIGHT': case 'FULL': case 'CROSS': {
          const joins = this.joins();
          if (joins.length !== 1) throw sqlErr('Join pipe operator must have a single join');
          out.push({ k: 'join', join: joins[0]! }); break;
        }
        case 'SET': case 'DROP': case 'TABLESAMPLE': case 'RENAME': case 'CALL': case 'PIVOT': case 'UNPIVOT':
          while (this.peek().kind !== 'eof' && !this.isOp('|>') && !this.isOp(';')) this.pos++;
          out.push({ k: 'unsupported', what: this.textFrom(start) }); break;
        default: this.fail('one of SELECT or EXTEND or SET or DROP or AS or WHERE or LIMIT or AGGREGATE or ORDER or TABLESAMPLE or RENAME or UNION or INTERSECT or EXCEPT or CALL or PIVOT or UNPIVOT or JOIN or INNER or LEFT or RIGHT or FULL or CROSS');
      }
    }
    return out;
  }

  // ---- expressions ----
  private orderOptions(): [boolean | null, boolean | null] {
    const asc = this.kw('ASC') ? true : this.kw('DESC') ? false : null;
    return [asc, this.kws('NULLS', 'FIRST') ? true : this.kws('NULLS', 'LAST') ? false : null];
  }
  private orderKey(): OrderKey {
    const expr = this.expr();
    if (this.dialect.name === 'postgresql' && this.kw('USING')) throw notImpl(`ORDER BY USING is not supported: ${tokenText(this.next())}`);
    const [asc, nullsFirst] = this.orderOptions(), fill = this.kws('WITH', 'FILL');
    return { expr, asc, nullsFirst, fill };
  }
  expr(): SqlExpr { return this.subexpr(0); }
  private subexpr(precedence: number): SqlExpr { return this.nest(() => this.subexprInner(precedence)); }
  private subexprInner(precedence: number): SqlExpr {
    let e = this.compound(this.prefix(), []);
    if (this.kw('COLLATE')) { this.objectName(); e = { k: 'unsupported', what: 'Collate' }; }
    for (;;) {
      const p = this.precedence();
      if (p <= precedence) return e;
      e = this.infix(e, p);
    }
  }
  private precedence(): number {
    const t = this.peek();
    if (t.kind === 'op') {
      if (t.value === ':') { const n = this.peek(1); return n.kind === 'string' || n.kind === 'number' ? 0 : PREC.other; }
      if (t.value === '.') return 0;
      return OP_PREC[t.value] ?? 0;
    }
    if (t.kw === '') return 0;
    if (t.kw === 'NOT') {
      const n = this.peek(1).kw;
      return n === 'IN' || n === 'BETWEEN' ? PREC.between : ['LIKE', 'ILIKE', 'RLIKE', 'REGEXP', 'SIMILAR'].includes(n) ? PREC.like : n === 'NULL' ? PREC.is : 0;
    }
    if (t.kw === 'NOTNULL') return this.has('notnull') ? PREC.is : 0;
    if (t.kw === 'AT') return this.isKw('TIME', 1) && this.isKw('ZONE', 2) ? PREC.atTz : 0;
    return Object.hasOwn(KW_PREC, t.kw) ? KW_PREC[t.kw]! : 0;
  }
  private infix(left: SqlExpr, p: number): SqlExpr {
    const t = this.next();
    let op: string | null = null;
    if (t.kind === 'op') {
      switch (t.value) {
        case '::': return { k: 'cast', kind: '::', expr: left, type: this.dataType(), format: false };
        case '!': if (!this.has('factorial')) this.noInfix('ExclamationMark', t); return { k: 'postfix', op: '!', expr: left };
        case ':': return this.jsonAccess(left);
        case '==': op = '='; break;
        case '<>': op = '!='; break;
        case '^': op = this.has('pgExp') ? 'POWER' : 'BIT_XOR'; break;
        case '<<': case '>>': if (!this.has('shift')) this.noInfix(t.value === '<<' ? 'ShiftLeft' : 'ShiftRight', t); op = t.value; break;
        case '#': if (!this.has('geometric')) this.noInfix('Sharp', t); op = '#'; break;
        case '@': if (!this.has('geometric')) this.noInfix('AtSign', t); op = 'At'; break;
        case '^@': if (!['generic', 'postgresql'].includes(this.dialect.name)) this.noInfix('CaretAt', t); op = 'PGStartsWith'; break;
        case '&&': if (this.dialect.name === 'mysql') { op = 'AND'; break; } if (this.dialect.name !== 'generic' && !this.has('geometric')) this.noInfix('Overlap', t); op = 'PGOverlap'; break;
        default: op = t.value;
      }
    } else switch (t.kw) {
      case 'AND': case 'OR': case 'XOR': case 'OVERLAPS': op = t.kw; break;
      case 'DIV': if (!['mysql', 'spark'].includes(this.dialect.name)) this.noInfix(`Word(Word { value: \\"${t.value}\\", quote_style: None, keyword: DIV })`, t); op = 'DIV'; break;
      case 'OPERATOR': {
        this.expectOp('(');
        const parts: string[] = [];
        while (!this.op(')')) { const n = this.next(); if (n.kind === 'eof') this.fail(')', n); parts.push(n.value); }
        op = `OPERATOR(${parts.join('')})`; break;
      }
      case 'IS': return this.isExpr(left, p);
      case 'AT': this.expectKw('TIME', 'ZONE'); return { k: 'atTimeZone', expr: left, zone: this.subexpr(p) };
      case 'NOTNULL': return { k: 'is', expr: left, what: 'NULL', negated: true };
      case 'MEMBER': this.expectKw('OF'); this.parens(() => this.expr()); return { k: 'unsupported', what: 'MemberOf' };
      default: {
        this.pos--;
        const negated = this.kw('NOT');
        if (negated && this.kw('NULL')) return { k: 'is', expr: left, what: 'NULL', negated: true };
        if (this.kw('IN')) return this.inExpr(left, negated);
        if (this.kw('BETWEEN')) { const low = this.subexpr(PREC.between); this.expectKw('AND'); return { k: 'between', expr: left, negated, low, high: this.subexpr(PREC.between) }; }
        const w = this.oneOf('LIKE', 'ILIKE', 'RLIKE', 'REGEXP');
        if (w === null && !this.kws('SIMILAR', 'TO')) this.fail('IN or BETWEEN after NOT');
        const kind = w === null ? 'SIMILAR' : w === 'REGEXP' ? 'RLIKE' : w as 'LIKE', any = (w === 'LIKE' || w === 'ILIKE') && this.kw('ANY');
        const pattern = this.subexpr(PREC.like);
        let escape: string | null = null;
        if (kind !== 'RLIKE' && this.kw('ESCAPE')) { const v = this.next(); if (v.kind !== 'string') this.fail('a string', v); escape = v.value; }
        return { k: 'like', kind, any, negated, expr: left, pattern, escape };
      }
    }
    const q = this.isOp('(', 1) ? this.oneOf('ANY', 'ALL', 'SOME') : null;
    if (q !== null) {
      this.expectOp('(');
      let right: SqlExpr;
      if (this.isKw('SELECT') || this.isKw('WITH')) { this.pos--; right = this.subexpr(p); } else { right = this.subexpr(p); this.expectOp(')'); }
      if (!COMPARABLE.has(op)) throw sqlErr(`Expected one of [=, >, <, =>, =<, !=, ~, ~*, !~, !~*, ~~, ~~*, !~~, !~~*] as comparison operator, found: ${op} at Line: ${t.line}, Column: ${t.col}`);
      return { k: 'anyAll', left, op, right, quantifier: q === 'ALL' ? 'ALL' : 'ANY' };
    }
    return { k: 'binary', left, op, right: this.subexpr(p) };
  }
  /** `value:path.to[0]`. The path is kept as one JSON-path string. */
  private jsonAccess(left: SqlExpr): SqlExpr {
    const chain: Access[] = [];
    const name = (): void => {
      const t = this.next();
      if (t.kind !== 'word' && t.kind !== 'dqString') this.fail('variant object key name', t);
      chain.push({ k: 'dot', expr: { k: 'ident', id: { value: t.value, quote: t.kind === 'dqString' ? '"' : t.quote } } });
    };
    const bracket = (): void => { chain.push({ k: 'index', index: this.expr() }); this.expectOp(']'); };
    if (this.op('[')) bracket(); else name();
    for (;;) { if (this.op('.')) name(); else if (this.op('[')) bracket(); else return { k: 'jsonAccess', value: left, path: chain }; }
  }
  private isExpr(left: SqlExpr, p: number): SqlExpr {
    const negated = this.kw('NOT'), w = this.oneOf('NULL', 'TRUE', 'FALSE', 'UNKNOWN');
    if (w !== null) return { k: 'is', expr: left, what: w as 'NULL', negated };
    if (this.kws('DISTINCT', 'FROM')) return { k: 'distinctFrom', left, right: this.subexpr(p), negated };
    if (this.kw('JSON')) { this.oneOf('VALUE', 'SCALAR', 'ARRAY', 'OBJECT'); return { k: 'unsupported', what: 'IsJson' }; }
    this.oneOf('NFC', 'NFD', 'NFKC', 'NFKD');
    if (this.kw('NORMALIZED')) return { k: 'unsupported', what: 'IsNormalized' };
    return this.fail('[NOT] NULL | TRUE | FALSE | DISTINCT | [NOT] JSON [VALUE | SCALAR | ARRAY | OBJECT] [WITH | WITHOUT UNIQUE [KEYS]] | [form] NORMALIZED FROM after IS');
  }
  private inExpr(expr: SqlExpr, negated: boolean): SqlExpr {
    if (this.kw('UNNEST')) return { k: 'inUnnest', expr, negated, array: this.parens(() => this.expr()) };
    this.expectOp('(');
    const query = this.startsQuery() ? this.attempt(() => this.query()) : null;
    if (query !== null) { this.expectOp(')'); return { k: 'inSubquery', expr, query, negated }; }
    const list = this.has('emptyInList') ? this.commaList0(() => this.expr(), ')') : this.commaList(() => this.expr());
    this.expectOp(')');
    return { k: 'inList', expr, list, negated };
  }
  private startsQuery(): boolean {
    for (let n = 0; ; n++) { if (this.isOp('(', n)) continue; return ['SELECT', 'WITH', 'VALUES', 'FROM', 'TABLE'].includes(this.peek(n).kw); }
  }
  private isSubquery(): boolean { return this.isKw('SELECT') || this.isKw('WITH'); }

  private typedLiteral(t: Token): SqlExpr | null {
    if (!TYPED_LITERAL.has(t.kw)) return null;
    const n = this.peek(1);
    // `DATE '2020-01-01'`; a longer type name needs a closer look.
    if (!STRINGS.has(n.kind) && !(n.kind === 'op' && n.value === '(') && !['PRECISION', 'WITH', 'WITHOUT', 'VARYING', 'UNSIGNED', 'SIGNED', 'INTEGER'].includes(n.kw)) return null;
    return this.attempt((): SqlExpr => { const type = this.dataType(); if (!STRINGS.has(this.peek().kind)) this.fail('a value'); return { k: 'typed', type, value: this.value() }; });
  }
  private prefix(): SqlExpr {
    // The original tries a data type first, which takes one more level.
    this.room();
    // Every word can be read in two ways, so a failure must not be repeated by those that contain it: the time would double with each.
    const at = this.pos, known = this.failed.get(at);
    if (known !== undefined) throw known;
    try {
      const expr = this.prefixInner();
      if (this.lambdaDepth > 0 && (expr.k === 'ident' || expr.k === 'value')) locateLambdaPart(expr, this.tokens[at]!, this.sql);
      return expr;
    } catch (e) { this.failed.set(at, e); throw e; }
  }
  private prefixInner(): SqlExpr {
    const t = this.peek();
    if (t.kind === 'word') {
      if (t.kw !== '') {
        const typed = this.typedLiteral(t);
        if (typed !== null) return typed;
        this.pos++;
        const p = this.pos, d = this.depth, known = this.failedWords.get(p);
        try { if (known !== undefined) throw known; const e = this.reserved(t); if (e !== null) return e; }
        catch (err) {
          this.failedWords.set(p, err);
          if (!(err instanceof DataFusionError) || IDENT_RESERVED.has(t.kw)) throw err;
          this.pos = p; this.depth = d;
          const plain = this.attempt(() => this.unreserved(t));
          if (plain === null) throw err;
          return plain;
        }
      } else this.pos++;
      return this.unreserved(t);
    }
    if (t.kind !== 'op') {
      if (t.kind === 'eof') { this.pos++; this.fail('an expression', t); }
      return { k: 'value', value: this.value() };
    }
    this.pos++;
    switch (t.value) {
      case '[': { const items = this.commaList0(() => this.expr(), ']'); this.expectOp(']'); return { k: 'array', items }; }
      case '-': case '+': return { k: 'unary', op: t.value, expr: this.subexpr(PREC.mul) };
      case '~': return { k: 'unary', op: '~', expr: this.subexpr(PREC.plus) };
      case '!': if (this.has('bangNot')) return { k: 'unary', op: '!', expr: this.subexpr(PREC.not) }; break;
      case '(': {
        const whole = (): SqlExpr => { const query = this.query(); this.expectOp(')'); return { k: 'subquery', query }; };
        if (this.isSubquery()) return whole();
        if ((this.has('fromFirst') && this.isKw('FROM')) || (this.isOp('(') && this.startsQuery())) { const e = this.attempt(whole); if (e !== null) return e; }
        if (this.has('lambda')) {
          const l = this.attempt((): SqlExpr => {
            const start = this.pos, params = this.commaList(() => this.ident());
            this.expectOp(')'); this.expectOp('->');
            return this.lambda(params, start, true, false);
          });
          if (l !== null) return l;
        }
        const items = this.commaList(() => this.expr());
        this.expectOp(')');
        return items.length === 1 ? { k: 'nested', expr: items[0]! } : { k: 'tuple', items };
      }
      case '#': case '@@': case '!!': case '|/': case '||/': this.unsupportedUnary(t); break;
      case ':': case '@': { this.unsupportedUnary(t); const n = this.next(); if (n.kind === 'word' || n.kind === 'number') return { k: 'value', value: { k: 'placeholder', text: t.value + n.value } }; this.fail('placeholder', n); break; }
      case '{': {
        if (!this.has('dictionary')) break;
        const entries = this.commaList0(() => { const key = this.ident(); this.expectOp(':'); return { key, value: this.expr() }; }, '}');
        this.expectOp('}');
        return { k: 'dictionary', entries };
      }
    }
    return this.fail('an expression', t);
  }
  private value(): SqlValue {
    const t = this.next();
    if (t.kind === 'number') return { k: 'number', text: t.value.endsWith('L') ? t.value.slice(0, -1) : t.value, long: t.value.endsWith('L') };
    if (STRINGS.has(t.kind)) {
      let text = t.value;
      // Adjacent string literals are joined.
      if (t.kind === 'string') while (this.peek().kind === 'string' && this.dialect.name !== 'mssql' && this.peek().line > t.line) text += this.next().value;
      return { k: t.kind as 'string', text };
    }
    if (t.kw === 'TRUE') return { k: 'bool', value: true };
    if (t.kw === 'FALSE') return { k: 'bool', value: false };
    if (t.kw === 'NULL') return { k: 'null' };
    if (t.kind === 'op' && (t.value === ':' || t.value === '@')) { const n = this.next(); if (n.kind === 'word' || n.kind === 'number') return { k: 'placeholder', text: t.value + n.value }; }
    return this.fail('a value', t);
  }
  private call(name: string, args: SqlExpr[], bare = false): FunctionCall {
    return { k: 'function', name: [{ value: name, quote: null }], args: args.map((value) => ({ name: null, op: null, value })), parameters: null, bare, distinct: false, orderBy: [], limit: null, separator: null, clauses: [], withinGroup: [], filter: null, nullTreatment: null, nullTreatmentInside: false, over: null, subquery: null };
  }
  /** Expressions that start with a keyword; null when the word is an ordinary name. */
  private reserved(t: Token): SqlExpr | null {
    switch (t.kw) {
      case 'TRUE': return { k: 'value', value: { k: 'bool', value: true } };
      case 'FALSE': return { k: 'value', value: { k: 'bool', value: false } };
      case 'NULL': return { k: 'value', value: { k: 'null' } };
      case 'CURRENT_CATALOG': case 'CURRENT_USER': case 'SESSION_USER': case 'USER':
        return this.dialect.name === 'postgresql' || this.dialect.name === 'generic' ? this.call(t.value, [], true) : null;
      case 'CURRENT_TIMESTAMP': case 'CURRENT_TIME': case 'CURRENT_DATE': case 'LOCALTIME': case 'LOCALTIMESTAMP':
        return this.isOp('(') ? this.functionCall([{ value: t.value, quote: null }]) : this.call(t.value, [], true);
      case 'CASE': {
        const operand = this.isKw('WHEN') ? null : this.expr(), branches: { when: SqlExpr; then: SqlExpr }[] = [];
        this.expectKw('WHEN');
        do { const when = this.expr(); this.expectKw('THEN'); branches.push({ when, then: this.expr() }); } while (this.kw('WHEN'));
        const otherwise = this.kw('ELSE') ? this.expr() : null;
        this.expectKw('END');
        return { k: 'case', operand, branches, otherwise };
      }
      case 'CONVERT': case 'TRY_CONVERT': {
        if (t.kw === 'TRY_CONVERT' && !this.has('tryConvert')) return null;
        return this.parens((): SqlExpr => {
          const expr = this.expr();
          if (this.kw('USING')) { this.objectName(); return { k: 'unsupported', what: 'Convert' }; }
          this.expectOp(','); this.dataType(); void expr;
          return { k: 'unsupported', what: 'Convert' };
        });
      }
      case 'CAST': case 'TRY_CAST': case 'SAFE_CAST':
        return this.parens((): SqlExpr => { const expr = this.expr(); this.expectKw('AS'); const type = this.dataType(), format = this.kw('FORMAT'); if (format) this.value(); return { k: 'cast', kind: t.kw as 'CAST', expr, type, format }; });
      case 'EXISTS': return { k: 'exists', negated: false, query: this.parens(() => this.query()) };
      case 'EXTRACT':
        return this.parens((): SqlExpr => { const field = this.dateField(); if (!this.kw('FROM') && !(this.has('extractComma') && this.op(','))) throw sqlErr("Expected 'FROM' or ','"); return { k: 'extract', field, expr: this.expr() }; });
      case 'CEIL': case 'FLOOR':
        return this.parens((): SqlExpr => {
          const fn = t.kw === 'CEIL' ? 'ceil' : 'floor', expr = this.expr();
          if (this.kw('TO')) return { k: 'ceilFloor', fn, expr, scale: null, to: this.dateField() };
          if (this.op(',')) { const v = this.value(); if (v.k !== 'number') throw sqlErr('Scale field can only be of number type'); return { k: 'ceilFloor', fn, expr, scale: { k: 'value', value: v }, to: null }; }
          return { k: 'ceilFloor', fn, expr, scale: null, to: null };
        });
      case 'POSITION': {
        if (!this.isOp('(')) return null;
        return this.parens((): SqlExpr => { const expr = this.subexpr(PREC.between); this.expectKw('IN'); return { k: 'position', expr, in: this.expr() }; });
      }
      case 'SUBSTR': case 'SUBSTRING':
        return this.parens((): SqlExpr => {
          const expr = this.expr(), from = this.op(',') || this.kw('FROM') ? this.expr() : null;
          return { k: 'substring', expr, from, for: this.kw('FOR') || this.op(',') ? this.expr() : null };
        });
      case 'OVERLAY':
        return this.parens((): SqlExpr => {
          const expr = this.expr(); this.expectKw('PLACING');
          const what = this.expr(); this.expectKw('FROM');
          const from = this.expr();
          return { k: 'overlay', expr, what, from, for: this.kw('FOR') ? this.expr() : null };
        });
      case 'TRIM':
        return this.parens((): SqlExpr => {
          const where = this.oneOf('BOTH', 'LEADING', 'TRAILING') as 'BOTH' | null, expr = this.expr();
          if (this.kw('FROM')) return { k: 'trim', where, what: expr, expr: this.expr(), chars: [] };
          if (this.has('trimComma') && this.op(',')) return { k: 'trim', where: null, what: null, expr, chars: this.commaList(() => this.expr()) };
          return { k: 'trim', where, what: null, expr, chars: [] };
        });
      case 'INTERVAL': return this.interval();
      case 'ARRAY':
        if (this.op('[')) { const items = this.commaList0(() => this.expr(), ']'); this.expectOp(']'); return { k: 'array', items }; }
        if (this.isOp('(') && this.dialect.name !== 'databricks' && this.dialect.name !== 'clickhouse') return { ...this.call(t.value, []), subquery: this.parens(() => this.query()) };
        return null;
      case 'NOT':
        if (this.isKw('EXISTS') && this.isOp('(', 1)) { this.pos++; return { k: 'exists', negated: true, query: this.parens(() => this.query()) }; }
        return { k: 'unary', op: 'NOT', expr: this.subexpr(PREC.not) };
      case 'STRUCT':
        if (!this.has('struct')) return null;
        { const fields = this.isOp('<') ? this.structFields() : [];
          return { k: 'struct', fields, values: this.parens(() => this.commaList((): SqlExpr => { const expr = this.expr(); return this.kw('AS') ? { k: 'named', expr, name: this.ident() } : expr; })) }; }
      case 'MAP':
        if (!this.has('mapLiteral') || !this.isOp('{')) return null;
        { this.pos++; const entries = this.commaList0(() => { const key = this.subexpr(PREC.other); this.expectOp(':'); return { key, value: this.expr() }; }, '}'); this.expectOp('}'); return { k: 'map', entries }; }
      case 'LAMBDA':
        if (!this.has('lambda')) return null;
        {
          const many = this.isOp('('), start = this.pos + Number(many), params = many ? this.identList() : this.commaList(() => this.ident());
          this.expectOp(':');
          return this.lambda(params, start, many, true);
        }
    }
    return null;
  }
  private lambda(params: Ident[], start: number, many: boolean, keyword: boolean): SqlExpr {
    params.forEach((id, i) => locateLambdaPart(id, this.tokens[start + 2 * i]!, this.sql));
    this.lambdaDepth++;
    try {
      const expr = { k: 'lambda' as const, params, body: this.expr() };
      lambdaSyntax(expr, many, keyword);
      return expr;
    } finally { this.lambdaDepth--; }
  }
  private unreserved(t: Token): SqlExpr {
    const id: Ident = { value: t.value, quote: t.quote };
    this.marks.set(t, 'name');
    if (this.isOp('(')) return this.functionCall([id]);
    if (this.has('lambda') && this.op('->')) return this.lambda([id], this.pos - 2, false, false);
    return { k: 'ident', id };
  }
  private dateField(): string {
    const t = this.next();
    if (t.kind === 'word' && DATE_FIELDS.has(t.kw)) {
      if (t.kw === 'WEEK' && this.isOp('(')) { const day = this.parens(() => this.ident()); return `WEEK(${day.value})`; }
      return t.kw;
    }
    if ((t.kind === 'word' || t.kind === 'string') && (this.dialect.name === 'generic' || this.dialect.name === 'postgresql' || this.dialect.name === 'snowflake')) return t.kind === 'string' ? `'${t.value}'` : t.quote ? `${t.quote}${t.value}${t.quote === '[' ? ']' : t.quote}` : t.value;
    return this.fail('date/time field', t);
  }
  private interval(): SqlExpr { return this.nest(() => this.intervalInner()); }
  private intervalInner(): SqlExpr {
    const value = this.has('intervalQualifier') ? this.expr() : this.prefix();
    let leading: string | null = null, leadingPrecision: number | null = null, last: string | null = null, fraction: number | null = null;
    if (UNITS.has(this.peek().kw)) leading = this.dateField();
    else if (this.has('intervalQualifier')) { const t = this.peek(); throw sqlErr(`INTERVAL requires a unit after the literal value${t.line === 0 ? '' : ` at Line: ${t.line}, Column: ${t.col}`}`); }
    const precision = (): number | null => (this.isOp('(') ? this.parens(() => this.uint()) : null);
    if (leading === 'SECOND') { if (this.op('(')) { leadingPrecision = this.uint(); if (this.op(',')) fraction = this.uint(); this.expectOp(')'); } }
    else {
      leadingPrecision = precision();
      if (this.isKw('TO') && DATE_FIELDS.has(this.peek(1).kw)) { this.pos++; last = this.dateField(); if (last === 'SECOND') fraction = precision(); }
    }
    return { k: 'interval', value, leading, leadingPrecision, last, fraction };
  }
  /** Field access and subscripts after an expression. */
  private compound(root: SqlExpr, chain: Access[]): SqlExpr {
    for (;;) {
      if (this.isOp('.')) {
        if (this.isOp('*', 1)) break;
        this.pos++;
        const n = this.peek();
        if (n.kind === 'string') { this.pos++; chain.push({ k: 'dot', expr: { k: 'ident', id: { value: n.value, quote: "'" } } }); }
        else if (n.kind === 'word' && !this.isOp('(', 1)) { this.pos++; this.marks.set(n, 'name'); chain.push({ k: 'dot', expr: { k: 'ident', id: { value: n.value, quote: n.quote } } }); }
        else {
          const e = this.attempt(() => { const x = this.prefix(); if (x.k !== 'function' && x.k !== 'value' && x.k !== 'ident') this.fail('an identifier or value'); return x; });
          chain.push({ k: 'dot', expr: e ?? { k: 'ident', id: this.ident() } });
        }
      } else if (this.op('[')) chain.push(this.subscript());
      else break;
    }
    if (chain.length === 0) return root;
    // `a.b.c` and `a.b.f(x)` are names, not field accesses.
    if (root.k === 'ident' && chain.every((a, i) => a.k === 'dot' && (a.expr.k === 'ident' || (a.expr.k === 'function' && i === chain.length - 1)))) {
      const last = (chain[chain.length - 1] as { expr: SqlExpr }).expr;
      const parts = [root.id, ...chain.flatMap((a) => (a.k === 'dot' && a.expr.k === 'ident' ? [a.expr.id] : []))];
      return last.k === 'function' ? { ...last, name: [...parts, ...last.name] } : { k: 'compound', parts };
    }
    return { k: 'access', root, chain };
  }
  private subscript(): Access {
    const lower = this.op(':') ? null : this.subexpr(PREC.other);
    if (this.op(']')) return lower === null ? { k: 'slice', lower, upper: null, stride: null } : { k: 'index', index: lower };
    if (lower !== null) this.expectOp(':');
    if (this.op(']')) return { k: 'slice', lower, upper: null, stride: null };
    const upper = this.subexpr(PREC.other);
    if (this.op(']')) return { k: 'slice', lower, upper, stride: null };
    this.expectOp(':');
    if (this.op(']')) return { k: 'slice', lower, upper, stride: null };
    const stride = this.expr();
    this.expectOp(']');
    return { k: 'slice', lower, upper, stride };
  }

  // ---- functions and windows ----
  private argValue(): FunctionArg['value'] {
    const w = this.wildcard();
    if (w !== null && w.k !== 'expr') return w.k === 'wildcard' ? { k: 'wildcard' } : { k: 'qualifiedWildcard', name: w.name };
    return this.expr();
  }
  private argOp(): FunctionArg['op'] {
    if (this.isKw('VALUE') && !this.isOp(',', 1) && !this.isOp(')', 1)) { this.pos++; return 'VALUE'; }
    const t = this.peek();
    if (t.kind !== 'op') return null;
    const ok = t.value === '=>' ? this.dialect.name !== 'mssql' : t.value === '=' ? this.has('eqNamedArg') : t.value === ':=' ? this.has('assignNamedArg') : t.value === ':' && this.has('colonNamedArg');
    if (!ok) return null;
    this.pos++;
    return t.value as '=>';
  }
  private functionArg(): FunctionArg {
    const t = this.peek();
    if (t.kind === 'word' || t.kind === 'string') {
      const p = this.pos;
      this.pos++;
      const op = this.argOp();
      if (op !== null) return { name: { value: t.value, quote: t.kind === 'string' ? "'" : t.quote }, op, value: this.argValue() };
      this.pos = p;
    }
    const value = this.argValue();
    if ((this.dialect.name === 'generic' || this.dialect.name === 'postgresql') && this.isKw('AS')) { this.pos++; return { name: null, op: null, value, alias: this.ident() }; }
    return { name: null, op: null, value };
  }
  private nullTreatment(): FunctionCall['nullTreatment'] { return this.kws('IGNORE', 'NULLS') ? 'IGNORE NULLS' : this.kws('RESPECT', 'NULLS') ? 'RESPECT NULLS' : null; }
  private functionCall(name: ObjectName): FunctionCall {
    this.expectOp('(');
    let distinct = false, args: FunctionArg[] = [], parameters: FunctionArg[] | null = null, inside: FunctionCall['nullTreatment'] = null, orderBy: OrderKey[] = [], limit: SqlExpr | null = null, separator: SqlValue | null = null;
    const clauses: FunctionCall['clauses'][number][] = [];
    const list = (): void => {
      if (this.op(')')) return;
      if (!this.kw('ALL')) distinct = this.kw('DISTINCT');
      args = this.commaList(() => this.functionArg());
      if (this.kw('WHERE')) clauses.push({ name: 'WHERE', text: '', value: this.expr() });
      if (this.has('nullTreatmentArg')) inside = this.nullTreatment();
      if (this.kws('ORDER', 'BY')) orderBy = this.commaList(() => this.orderKey());
      if (this.kw('LIMIT')) limit = this.expr();
      if ((this.dialect.name === 'generic' || this.dialect.name === 'bigquery') && this.kw('HAVING')) clauses.push({ name: 'HAVING', text: `HAVING ${this.expectOneOf('MIN', 'MAX')} `, value: this.expr() });
      if ((this.dialect.name === 'generic' || this.dialect.name === 'mysql') && this.kw('SEPARATOR')) separator = this.value();
      if (this.kws('ON', 'OVERFLOW')) {
        let text = 'ON OVERFLOW ERROR';
        if (!this.kw('ERROR')) {
          this.expectKw('TRUNCATE');
          const filler = this.peek().kind === 'string' ? `'${this.next().value}' ` : '';
          text = `ON OVERFLOW TRUNCATE ${filler}${this.expectOneOf('WITH', 'WITHOUT')} COUNT`;
          this.expectKw('COUNT');
        }
        clauses.push({ name: 'ON OVERFLOW', text, value: null });
      }
      this.expectOp(')');
    };
    list();
    if ((this.dialect.name === 'generic' || this.dialect.name === 'clickhouse') && this.isOp('(')) { parameters = args; args = []; this.pos++; list(); }
    let withinGroup: OrderKey[] = [], filter: SqlExpr | null = null;
    if (this.kws('WITHIN', 'GROUP')) withinGroup = this.parens(() => { this.expectKw('ORDER', 'BY'); return this.commaList(() => this.orderKey()); });
    if (this.has('filter') && this.isKw('FILTER') && this.isOp('(', 1)) { this.pos += 2; this.expectKw('WHERE'); filter = this.expr(); this.expectOp(')'); }
    const nullTreatment = inside ?? this.nullTreatment();
    let over: WindowSpec | Ident | null = null;
    if (this.kw('OVER')) over = this.op('(') ? this.windowSpec() : this.ident();
    return { k: 'function', name, args, parameters, bare: false, distinct, orderBy, limit, separator, clauses, withinGroup, filter, nullTreatment, nullTreatmentInside: inside !== null, over, subquery: null };
  }
  private windowSpec(): WindowSpec {
    const t = this.peek();
    const name = t.kind === 'word' && !['PARTITION', 'ORDER', 'ROWS', 'RANGE', 'GROUPS'].includes(t.kw) ? this.ident() : null;
    const partitionBy = this.kws('PARTITION', 'BY') ? this.commaList(() => this.expr()) : [];
    const orderBy = this.kws('ORDER', 'BY') ? this.commaList(() => this.orderKey()) : [];
    let frame: FrameSpec | null = null;
    if (!this.op(')')) {
      const units = this.oneOf('ROWS', 'RANGE', 'GROUPS') as FrameSpec['units'] | null;
      if (units === null) this.fail('ROWS, RANGE, GROUPS');
      if (this.kw('BETWEEN')) { const start = this.frameBound(); this.expectKw('AND'); frame = { units: units!, start, end: this.frameBound() }; } else frame = { units: units!, start: this.frameBound(), end: null };
      this.expectOp(')');
    }
    return { name, partitionBy, orderBy, frame };
  }
  private frameBound(): FrameBound {
    if (this.kws('CURRENT', 'ROW')) return { k: 'current' };
    const value = this.kw('UNBOUNDED') ? null : this.peek().kind === 'string' ? this.interval() : this.expr();
    const w = this.oneOf('PRECEDING', 'FOLLOWING');
    if (w === null) this.fail('PRECEDING or FOLLOWING');
    return { k: w === 'PRECEDING' ? 'preceding' : 'following', value };
  }

  // ---- data types ----
  private pendingClose = 0;
  private closeAngle(): void {
    if (this.pendingClose > 0) { this.pendingClose--; return; }
    if (this.op('>>')) { this.pendingClose++; return; }
    this.expectOp('>');
  }
  private structFields(): StructField[] {
    this.expectOp('<');
    const fields: StructField[] = [];
    if (this.op('>')) return fields;
    do {
      const named = this.peek().kind === 'word' && (this.peek(1).kind === 'word' || this.isOp(':', 1)) && !(this.isKw('PRECISION', 1) || this.isKw('VARYING', 1) || this.isKw('UNSIGNED', 1));
      const name = named ? this.ident() : null;
      this.op(':');
      fields.push({ name, type: this.dataType() });
    } while (this.pendingClose === 0 && this.op(','));
    this.closeAngle();
    return fields;
  }
  dataType(): SqlType {
    const start = this.pos;
    let t = this.nest(() => this.baseType());
    if (t.k !== 'custom') for (const x of this.tokens.slice(start, this.pos)) if (!this.marks.has(x)) this.marks.set(x, 'type');
    if (this.pendingClose === 0 && this.has('arrayBrackets')) while (this.op('[')) { const size = this.peek().kind === 'number' ? this.uint() : null; this.expectOp(']'); t = { k: 'array', item: t, size }; }
    return t;
  }
  private baseType(): SqlType {
    const t = this.next();
    if (t.kind !== 'word') return this.fail('a data type name', t);
    const plain = (name: string, args: number[] = [], extra: Partial<{ unsigned: boolean; tz: 'none' | 'with' | 'without' | 'tz'; max: boolean }> = {}): SqlType => ({ k: 'plain', name, args, unsigned: extra.unsigned ?? false, tz: extra.tz ?? 'none', ...(extra.max ? { max: true } : {}) });
    const args = (): number[] => {
      if (!this.isOp('(')) return [];
      return this.parens(() => this.commaList(() => { const neg = this.op('-'); const v = this.uint(); return neg ? -v : v; }));
    };
    const zone = (): 'none' | 'with' | 'without' => (this.kw('WITH') ? (this.expectKw('TIME', 'ZONE'), 'with') : this.kw('WITHOUT') ? (this.expectKw('TIME', 'ZONE'), 'without') : 'none');
    switch (t.kw) {
      case '': break;
      case 'DOUBLE': { const name = this.kw('PRECISION') ? 'DOUBLE PRECISION' : 'DOUBLE', a = args(); return plain(name, a, { unsigned: this.kw('UNSIGNED') }); }
      case 'CHARACTER': case 'CHAR':
        if (this.kw('VARYING')) return plain(`${t.kw} VARYING`, this.charLength());
        if (this.kws('LARGE', 'OBJECT')) return plain(`${t.kw} LARGE OBJECT`, args());
        return plain(t.kw, this.charLength());
      case 'VARCHAR': case 'NVARCHAR': case 'VARBINARY': return plain(t.kw, this.charLength());
      case 'BIT': return plain(this.kw('VARYING') ? 'BIT VARYING' : 'BIT', args());
      case 'TIMESTAMP': { const a = args(); return plain('TIMESTAMP', a, { tz: zone() }); }
      case 'TIME': { const a = args(); return plain('TIME', a, { tz: zone() }); }
      case 'TIMESTAMPTZ': return plain('TIMESTAMP', args(), { tz: 'tz' });
      case 'TIMETZ': return plain('TIME', args(), { tz: 'tz' });
      case 'DATETIME64': { this.balanced(); return plain('DATETIME64'); }
      case 'SIGNED': case 'UNSIGNED': return plain(this.kw('INTEGER') ? `${t.kw} INTEGER` : t.kw);
      case 'INTERVAL': {
        let fields: string | null = null, precision: number | null = null;
        if (this.has('intervalOptions') && ['YEAR', 'MONTH', 'DAY', 'HOUR', 'MINUTE', 'SECOND'].includes(this.peek().kw)) { fields = this.next().kw; if (this.kw('TO')) fields += ` TO ${this.next().kw}`; }
        if (this.isOp('(')) precision = this.parens(() => this.uint());
        return { k: 'interval', fields, precision };
      }
      case 'ARRAY': {
        if (this.dialect.name === 'snowflake') return { k: 'custom', name: [{ value: 'ARRAY', quote: null }], args: [] };
        this.expectOp('<');
        const item = this.dataType();
        this.closeAngle();
        return { k: 'array', item, size: null };
      }
      case 'STRUCT':
        if (this.dialect.name === 'duckdb') return { k: 'struct', fields: this.parens(() => this.commaList((): StructField => ({ name: this.ident(), type: this.dataType() }))) };
        if (this.has('struct')) return { k: 'struct', fields: this.structFields() };
        break;
      case 'MAP':
        if (this.has('mapAngle')) { this.expectOp('<'); const key = this.dataType(); this.expectOp(','); const value = this.dataType(); this.closeAngle(); return { k: 'map', key, value }; }
        if (this.dialect.name === 'generic' || this.dialect.name === 'clickhouse') { this.expectOp('('); const key = this.dataType(); this.expectOp(','); const value = this.dataType(); this.expectOp(')'); return { k: 'map', key, value }; }
        break;
      case 'ENUM': case 'SET': case 'NESTED': case 'TUPLE': case 'NULLABLE': case 'LOWCARDINALITY': case 'UNION':
        if (this.isOp('(')) { this.balanced(); return plain(t.kw); }
        break;
      case 'LONG': if (this.has('longType')) return plain('BIGINT'); break;
      default:
        if (PLAIN_TYPES.has(t.kw)) {
          const a = args(), unsigned = this.kw('UNSIGNED');
          if (!unsigned && this.dialect.name === 'generic' && ['TINYINT', 'SMALLINT', 'MEDIUMINT', 'INT', 'INTEGER', 'BIGINT'].includes(t.kw)) this.kw('SIGNED');
          return plain(t.kw, a, { unsigned });
        }
    }
    const name: Ident[] = [{ value: t.value, quote: t.quote }];
    while (this.op('.')) name.push(this.ident());
    const mods = this.isOp('(') ? this.parens(() => this.commaList0(() => { const n = this.next(); if (n.kind !== 'word' && n.kind !== 'number' && n.kind !== 'string') this.fail('type modifiers', n); return n.value; }, ')')) : [];
    return { k: 'custom', name, args: mods };
  }
  private charLength(): number[] {
    if (!this.op('(')) return [];
    if (this.kw('MAX')) { this.expectOp(')'); return []; }
    const n = this.uint();
    this.oneOf('CHARACTERS', 'OCTETS');
    this.expectOp(')');
    return [n];
  }
}

export const identText = (i: Ident): string => (i.quote === null ? i.value : `${i.quote}${i.value.replaceAll(i.quote, i.quote + i.quote)}${i.quote === '[' ? ']' : i.quote}`);
export const nameText = (n: ObjectName): string => n.map(identText).join('.');

const WORDS = set('ALL AND ANY AS ASC BETWEEN BY CASE CAST CREATE CROSS CURRENT DESC DISTINCT ELSE END EXCEPT EXISTS EXTERNAL FALSE FETCH FILTER FIRST FOLLOWING FROM FULL GROUP HAVING ILIKE IN INNER INTERSECT INTERVAL INTO IS JOIN LAST LATERAL LEFT LIKE LIMIT LOCATION NATURAL NOT NULL NULLS OFFSET ON OPTIONS OR ORDER OUTER OVER PARTITION PARTITIONED PRECEDING QUALIFY RANGE RECURSIVE REPLACE RIGHT ROW ROWS SELECT SET STORED TABLE THEN TO TRUE UNBOUNDED UNION UNNEST USING VALUES VIEW WHEN WHERE WINDOW WITH TEMPORARY IF');
/** A name, even if it reads like a keyword; a name given without AS; the parenthesis of an alias's columns; a part of a type. */
type Mark = 'name' | 'as' | 'columns' | 'type';
/** Syntax that looks like a function, which sqlparser prints in capitals. */
const SPECIAL = set('SUBSTRING SUBSTR EXTRACT POSITION TRIM CEIL FLOOR OVERLAY STRUCT CAST TRY_CAST SAFE_CAST');
/** Whether an unquoted word that is no name is a keyword. Some are only next to certain others. */
function isKeyword(t: Token, prev: Token | undefined, next: Token | undefined, before: Token | undefined): boolean {
  if (WORDS.has(t.kw)) return true;
  switch (t.kw) {
    case 'IGNORE': case 'RESPECT': return next?.kw === 'NULLS';
    case 'AT': return next?.kw === 'TIME';
    case 'TIME': return prev?.kw === 'AT';
    case 'ZONE': return prev?.kw === 'TIME';
    case 'GROUPING': return next?.kw === 'SETS';
    case 'SETS': return prev?.kw === 'GROUPING';
    case 'ROLLUP': case 'CUBE': return next?.value === '(';
    case 'EXCLUDE': return prev?.value === '*';
    case 'FOR': return prev?.kind !== 'op' || prev.value === ')';
    case 'BOTH': case 'LEADING': case 'TRAILING': return before?.kw === 'TRIM';
    default: return (SPECIAL.has(t.kw) && next?.value === '(') || (DATE_FIELDS.has(t.kw) && (before?.kw === 'EXTRACT' || before?.kw === 'INTERVAL'));
  }
}
/** Source text with keywords in capitals and single spaces, close to how sqlparser prints statements. */
function normalizedText(tokens: readonly Token[], marks: ReadonlyMap<Token, Mark>): string {
  const isOp = (t: Token | undefined, ...ops: string[]): boolean => t !== undefined && t.kind === 'op' && ops.includes(t.value);
  const isName = (t: Token): boolean => marks.get(t) === 'name' || marks.get(t) === 'as', isType = (t: Token | undefined): boolean => t !== undefined && marks.get(t) === 'type';
  const keyword = (i: number): boolean => { const t = tokens[i]; return t !== undefined && t.kw !== '' && !isName(t) && (isType(t) || isKeyword(t, tokens[i - 1], tokens[i + 1], tokens[i - 2])); };
  /** Whether a sign belongs to the value after it. */
  const unary = (i: number): boolean => isOp(tokens[i], '-', '+') && (i === 0 || keyword(i - 1) || (tokens[i - 1]!.kind === 'op' && !isOp(tokens[i - 1], ')', ']', '}')));
  /** Whether a parenthesis follows the word before it without a space. */
  const call = (i: number): boolean => {
    const w = tokens[i - 1]!;
    if (w.kind !== 'word' || marks.get(tokens[i]!) === 'columns') return false;
    return !keyword(i - 1) || isType(w) || SPECIAL.has(w.kw) || w.kw === 'USING' || w.kw === 'UNNEST' || (['ANY', 'SOME', 'ALL'].includes(w.kw) && tokens[i - 2]?.kind === 'op');
  };
  return tokens.map((t, i) => {
    const prev = tokens[i - 1], bool = (t.kw === 'TRUE' || t.kw === 'FALSE') && !(prev?.kw === 'IS' || (prev?.kw === 'NOT' && tokens[i - 2]?.kw === 'IS'));
    const text = t.kind === 'string' ? `'${t.value.replaceAll("'", "''")}'` : bool ? t.kw.toLowerCase() : keyword(i) ? t.kw : tokenText(t);
    const tight = prev === undefined || isOp(t, ')', ',', '.', ']', '::', '}', ':') || (isOp(t, '[') && (prev.kind !== 'op' || isOp(prev, ')', ']')) && !keyword(i - 1)) || isOp(prev, '(', '.', '[', '::', '{') || unary(i - 1) || (isOp(t, '(') && call(i))
      || (isType(t) && isOp(t, '<', '>', '[')) || (isType(prev) && isOp(prev, '<'));
    return `${tight ? '' : ' '}${marks.get(t) === 'as' ? 'AS ' : ''}${text}`;
  }).join('');
}

/** Parses SQL text into statements. */
export const parseSql = (sql: string, dialect: Dialect = GENERIC, recursionLimit = 50): Statement[] => new Parser(sql, dialect, recursionLimit).statements();
