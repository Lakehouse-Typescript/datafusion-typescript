// The syntax tree follows sqlparser-rs (Apache-2.0), trimmed to what the planner uses.
export interface Ident { readonly value: string; readonly quote: string | null }
export type ObjectName = readonly Ident[];

export interface StructField { readonly name: Ident | null; readonly type: SqlType }
export type SqlType =
  | { readonly k: 'plain'; /** Keyword(s) in upper case, such as `DOUBLE PRECISION`. */ readonly name: string; readonly args: readonly number[]; readonly unsigned: boolean; readonly tz: 'none' | 'with' | 'without' | 'tz'; readonly max?: boolean }
  | { readonly k: 'array'; readonly item: SqlType; readonly size: number | null }
  | { readonly k: 'struct'; readonly fields: readonly StructField[] }
  | { readonly k: 'map'; readonly key: SqlType; readonly value: SqlType }
  | { readonly k: 'interval'; readonly fields: string | null; readonly precision: number | null }
  | { readonly k: 'custom'; readonly name: ObjectName; readonly args: readonly string[] };

export type SqlValue =
  | { readonly k: 'number'; readonly text: string; readonly long: boolean }
  | { readonly k: 'string' | 'dqString' | 'national' | 'escaped' | 'unicode' | 'hex' | 'bytes' | 'raw' | 'dollar' | 'placeholder'; readonly text: string }
  | { readonly k: 'bool'; readonly value: boolean }
  | { readonly k: 'null' };

export type Access = { readonly k: 'dot'; readonly expr: SqlExpr } | { readonly k: 'index'; readonly index: SqlExpr }
  | { readonly k: 'slice'; readonly lower: SqlExpr | null; readonly upper: SqlExpr | null; readonly stride: SqlExpr | null };

export interface FunctionArg {
  /** `name => value`. */
  readonly name: Ident | null;
  readonly op: '=>' | '=' | ':=' | ':' | 'VALUE' | null;
  readonly value: SqlExpr | { readonly k: 'wildcard' } | { readonly k: 'qualifiedWildcard'; readonly name: ObjectName };
  /** `value AS alias`. */
  readonly alias?: Ident;
}
export interface OrderKey { readonly expr: SqlExpr; readonly asc: boolean | null; readonly nullsFirst: boolean | null; readonly fill: boolean }
export type FrameBound = { readonly k: 'current' } | { readonly k: 'preceding' | 'following'; readonly value: SqlExpr | null };
export interface FrameSpec { readonly units: 'ROWS' | 'RANGE' | 'GROUPS'; readonly start: FrameBound; readonly end: FrameBound | null }
export interface WindowSpec { readonly name: Ident | null; readonly partitionBy: readonly SqlExpr[]; readonly orderBy: readonly OrderKey[]; readonly frame: FrameSpec | null }
export interface FunctionCall {
  readonly k: 'function';
  readonly name: ObjectName;
  readonly args: readonly FunctionArg[];
  /** `name(params)(args)`. */
  readonly parameters: readonly FunctionArg[] | null;
  /** Written without parentheses, as in `CURRENT_DATE`. */
  readonly bare: boolean;
  readonly distinct: boolean;
  readonly orderBy: readonly OrderKey[];
  readonly limit: SqlExpr | null;
  readonly separator: SqlValue | null;
  /** Argument clauses the planner rejects: their name, and what they say as `text` followed by `value`. */
  readonly clauses: readonly { readonly name: string; readonly text: string; readonly value: SqlExpr | null }[];
  readonly withinGroup: readonly OrderKey[];
  readonly filter: SqlExpr | null;
  readonly nullTreatment: 'IGNORE NULLS' | 'RESPECT NULLS' | null;
  /** The treatment stood inside the parentheses. */
  readonly nullTreatmentInside: boolean;
  readonly over: WindowSpec | Ident | null;
  /** `ARRAY(SELECT ...)`. */
  readonly subquery: Query | null;
}
export type SqlExpr =
  | { readonly k: 'ident'; readonly id: Ident }
  | { readonly k: 'compound'; readonly parts: readonly Ident[] }
  | { readonly k: 'access'; readonly root: SqlExpr; readonly chain: readonly Access[] }
  | { readonly k: 'value'; readonly value: SqlValue }
  | { readonly k: 'typed'; readonly type: SqlType; readonly value: SqlValue }
  | { readonly k: 'interval'; readonly value: SqlExpr; readonly leading: string | null; readonly leadingPrecision: number | null; readonly last: string | null; readonly fraction: number | null }
  | { readonly k: 'binary'; readonly left: SqlExpr; readonly op: string; readonly right: SqlExpr }
  | { readonly k: 'unary'; readonly op: '+' | '-' | 'NOT' | '!' | '~'; readonly expr: SqlExpr }
  | { readonly k: 'postfix'; readonly op: string; readonly expr: SqlExpr }
  | { readonly k: 'is'; readonly expr: SqlExpr; readonly what: 'NULL' | 'TRUE' | 'FALSE' | 'UNKNOWN'; readonly negated: boolean }
  | { readonly k: 'distinctFrom'; readonly left: SqlExpr; readonly right: SqlExpr; readonly negated: boolean }
  | { readonly k: 'like'; readonly kind: 'LIKE' | 'ILIKE' | 'SIMILAR' | 'RLIKE'; readonly any: boolean; readonly negated: boolean; readonly expr: SqlExpr; readonly pattern: SqlExpr; readonly escape: string | null }
  | { readonly k: 'between'; readonly expr: SqlExpr; readonly negated: boolean; readonly low: SqlExpr; readonly high: SqlExpr }
  | { readonly k: 'inList'; readonly expr: SqlExpr; readonly list: readonly SqlExpr[]; readonly negated: boolean }
  | { readonly k: 'inSubquery'; readonly expr: SqlExpr; readonly query: Query; readonly negated: boolean }
  | { readonly k: 'inUnnest'; readonly expr: SqlExpr; readonly array: SqlExpr; readonly negated: boolean }
  | { readonly k: 'anyAll'; readonly left: SqlExpr; readonly op: string; readonly right: SqlExpr; readonly quantifier: 'ANY' | 'ALL' }
  | { readonly k: 'exists'; readonly query: Query; readonly negated: boolean }
  | { readonly k: 'subquery'; readonly query: Query }
  | { readonly k: 'case'; readonly operand: SqlExpr | null; readonly branches: readonly { readonly when: SqlExpr; readonly then: SqlExpr }[]; readonly otherwise: SqlExpr | null }
  | { readonly k: 'cast'; readonly kind: 'CAST' | 'TRY_CAST' | 'SAFE_CAST' | '::'; readonly expr: SqlExpr; readonly type: SqlType; readonly format: boolean }
  | { readonly k: 'extract'; readonly field: string; readonly expr: SqlExpr }
  | { readonly k: 'atTimeZone'; readonly expr: SqlExpr; readonly zone: SqlExpr }
  | { readonly k: 'position'; readonly expr: SqlExpr; readonly in: SqlExpr }
  | { readonly k: 'substring'; readonly expr: SqlExpr; readonly from: SqlExpr | null; readonly for: SqlExpr | null }
  | { readonly k: 'trim'; readonly where: 'BOTH' | 'LEADING' | 'TRAILING' | null; readonly what: SqlExpr | null; readonly expr: SqlExpr; readonly chars: readonly SqlExpr[] }
  | { readonly k: 'overlay'; readonly expr: SqlExpr; readonly what: SqlExpr; readonly from: SqlExpr; readonly for: SqlExpr | null }
  | { readonly k: 'ceilFloor'; readonly fn: 'ceil' | 'floor'; readonly expr: SqlExpr; readonly scale: SqlExpr | null; readonly to: string | null }
  | { readonly k: 'nested'; readonly expr: SqlExpr }
  | { readonly k: 'tuple'; readonly items: readonly SqlExpr[] }
  | { readonly k: 'array'; readonly items: readonly SqlExpr[] }
  | { readonly k: 'struct'; readonly values: readonly SqlExpr[]; readonly fields: readonly StructField[] }
  | { readonly k: 'named'; readonly expr: SqlExpr; readonly name: Ident }
  | { readonly k: 'dictionary'; readonly entries: readonly { readonly key: Ident; readonly value: SqlExpr }[] }
  | { readonly k: 'map'; readonly entries: readonly { readonly key: SqlExpr; readonly value: SqlExpr }[] }
  | { readonly k: 'groupingSets'; readonly kind: 'ROLLUP' | 'CUBE' | 'GROUPING SETS'; readonly sets: readonly (readonly SqlExpr[])[] }
  | { readonly k: 'lambda'; readonly params: readonly Ident[]; readonly body: SqlExpr }
  | { readonly k: 'jsonAccess'; readonly value: SqlExpr; readonly path: readonly Access[] }
  | { readonly k: 'unsupported'; readonly what: string }
  | FunctionCall;

export interface WildcardAdditions {
  readonly ilike: string | null;
  readonly exclude: readonly Ident[] | null;
  readonly except: readonly Ident[] | null;
  readonly replace: readonly { readonly expr: SqlExpr; readonly name: Ident }[] | null;
  readonly rename: readonly { readonly from: Ident; readonly to: Ident }[] | null;
}
export type SelectItem =
  | { readonly k: 'expr'; readonly expr: SqlExpr; readonly alias: Ident | null; readonly aliases?: readonly Ident[] }
  | { readonly k: 'wildcard'; readonly options: WildcardAdditions }
  | { readonly k: 'qualifiedWildcard'; readonly name: ObjectName; readonly options: WildcardAdditions };

export interface TableAlias { readonly name: Ident; readonly columns: readonly Ident[] }
export interface TableSample { readonly method: string | null; readonly quantity: SqlExpr | null; readonly unit: 'ROWS' | 'PERCENT' | null; readonly bucket: readonly [number, number] | null; readonly seed: SqlValue | null; readonly offset: boolean }
export type TableFactor =
  | { readonly k: 'table'; readonly name: ObjectName; readonly alias: TableAlias | null; readonly args: readonly FunctionArg[] | null; readonly ordinality: boolean; readonly sample: TableSample | null; readonly partitioned?: boolean }
  | { readonly k: 'derived'; readonly lateral: boolean; readonly query: Query; readonly alias: TableAlias | null }
  | { readonly k: 'function'; readonly lateral: boolean; readonly name: ObjectName; readonly args: readonly FunctionArg[]; readonly ordinality: boolean; readonly alias: TableAlias | null }
  | { readonly k: 'unnest'; readonly exprs: readonly SqlExpr[]; readonly ordinality: boolean; readonly offset: boolean; readonly offsetAlias: Ident | null; readonly alias: TableAlias | null }
  | { readonly k: 'nested'; readonly table: TableWithJoins; readonly alias: TableAlias | null }
  | { readonly k: 'unsupported'; readonly what: string };
export type JoinConstraint = { readonly k: 'on'; readonly expr: SqlExpr } | { readonly k: 'using'; readonly columns: readonly ObjectName[] } | { readonly k: 'natural' } | { readonly k: 'none' };
export type JoinKind = 'inner' | 'left' | 'right' | 'full' | 'leftSemi' | 'rightSemi' | 'leftAnti' | 'rightAnti' | 'cross' | 'asof' | 'unsupported';
export interface Join { readonly relation: TableFactor; readonly kind: JoinKind; readonly constraint: JoinConstraint; readonly match: SqlExpr | null; readonly what: string }
export interface TableWithJoins { readonly relation: TableFactor; readonly joins: readonly Join[] }

export interface Select {
  readonly k: 'select';
  readonly distinct: 'none' | 'distinct' | readonly SqlExpr[];
  readonly top: boolean;
  readonly items: readonly SelectItem[];
  /** `SELECT ... INTO name`. */
  readonly into: ObjectName | null;
  readonly from: readonly TableWithJoins[];
  readonly where: SqlExpr | null;
  readonly groupBy: 'all' | readonly SqlExpr[];
  readonly groupByModifiers: readonly string[];
  readonly having: SqlExpr | null;
  readonly windows: readonly { readonly name: Ident; readonly spec: WindowSpec | Ident }[];
  readonly qualify: SqlExpr | null;
  readonly distributeBy: readonly SqlExpr[];
  /** Clauses that parse but cannot be planned. */
  readonly unsupported: readonly string[];
  /** `FROM t` with no SELECT. */
  readonly fromOnly: boolean;
}
export type SetQuantifier = 'all' | 'distinct' | 'byName' | 'allByName' | 'distinctByName' | 'none';
export type SetExpr =
  | Select
  | { readonly k: 'query'; readonly query: Query }
  | { readonly k: 'setOp'; readonly op: 'UNION' | 'INTERSECT' | 'EXCEPT' | 'MINUS'; readonly quantifier: SetQuantifier; readonly left: SetExpr; readonly right: SetExpr }
  | { readonly k: 'values'; readonly rows: readonly (readonly SqlExpr[])[]; readonly explicitRow: boolean }
  | { readonly k: 'dml'; readonly statement: Statement }
  | { readonly k: 'tableRef'; readonly name: ObjectName };
export interface Cte { readonly name: Ident; readonly columns: readonly Ident[]; readonly query: Query; readonly materialized: boolean | null }
export type PipeOp =
  | { readonly k: 'select' | 'extend'; readonly items: readonly SelectItem[] }
  | { readonly k: 'where'; readonly expr: SqlExpr }
  | { readonly k: 'orderBy'; readonly keys: readonly OrderKey[] }
  | { readonly k: 'limit'; readonly limit: SqlExpr; readonly offset: SqlExpr | null }
  | { readonly k: 'as'; readonly alias: Ident }
  | { readonly k: 'setOp'; readonly op: 'UNION' | 'INTERSECT' | 'EXCEPT'; readonly quantifier: SetQuantifier; readonly queries: readonly Query[] }
  | { readonly k: 'aggregate'; readonly aggregates: readonly SelectItem[]; readonly groupBy: readonly { readonly expr: SqlExpr; readonly alias: Ident | null; readonly order: OrderKey | null }[] }
  | { readonly k: 'join'; readonly join: Join }
  | { readonly k: 'unsupported'; readonly what: string };
export interface Query {
  readonly k: 'fullQuery';
  readonly recursive: boolean;
  readonly ctes: readonly Cte[];
  readonly body: SetExpr;
  readonly orderBy: readonly OrderKey[] | { readonly all: true; readonly asc: boolean | null; readonly nullsFirst: boolean | null } | null;
  readonly limit: SqlExpr | null;
  readonly offset: SqlExpr | null;
  readonly limitBy: readonly SqlExpr[];
  readonly fetch: { readonly quantity: SqlExpr | null; readonly percent: boolean; readonly withTies: boolean } | null;
  readonly pipes: readonly PipeOp[];
  /** Clauses that parse but cannot be planned. */
  readonly unsupported: readonly string[];
}

export type ColumnOption =
  | { readonly k: 'null' | 'notNull' | 'unique' | 'primaryKey' }
  | { readonly k: 'default'; readonly expr: SqlExpr }
  | { readonly k: 'other'; readonly what: string };
export interface ColumnDef { readonly name: Ident; readonly type: SqlType | null; readonly options: readonly ColumnOption[] }
export type TableConstraint =
  | { readonly k: 'unique' | 'primaryKey'; readonly columns: readonly Ident[] }
  | { readonly k: 'other'; readonly what: string };
export type OptionList = readonly (readonly [key: string, value: SqlValue])[];
export interface Assignment { readonly target: ObjectName | readonly ObjectName[]; readonly tuple: boolean; readonly value: SqlExpr }
export type MergeAction =
  | { readonly k: 'update'; readonly assignments: readonly Assignment[] }
  | { readonly k: 'delete' }
  | { readonly k: 'insert'; readonly columns: readonly ObjectName[]; readonly values: readonly SqlExpr[] | null };
export interface MergeClause { readonly when: 'MATCHED' | 'NOT MATCHED' | 'NOT MATCHED BY TARGET' | 'NOT MATCHED BY SOURCE'; readonly predicate: SqlExpr | null; readonly action: MergeAction }
export interface FunctionParam { readonly name: Ident | null; readonly type: SqlType; readonly default: SqlExpr | null; readonly mode: string | null }

/** A parsed SQL statement. */
export type Statement =
  | { readonly k: 'query'; readonly query: Query }
  | { readonly k: 'explain'; readonly analyze: boolean; readonly verbose: boolean; readonly format: string | null; readonly options: readonly (readonly [string, string | null])[]; readonly statement: Statement }
  | { readonly k: 'describe'; readonly table: ObjectName }
  | { readonly k: 'describeQuery'; readonly query: Query }
  | { readonly k: 'showVariable'; readonly names: readonly Ident[] }
  | { readonly k: 'set'; readonly name: ObjectName; readonly values: readonly SqlExpr[]; readonly scope: string | null }
  | { readonly k: 'reset'; readonly name: string }
  | { readonly k: 'showTables'; readonly extended: boolean; readonly full: boolean; readonly rest: boolean }
  | { readonly k: 'showColumns'; readonly extended: boolean; readonly full: boolean; readonly table: ObjectName; readonly rest: boolean }
  | { readonly k: 'showFunctions'; readonly like: string | null; readonly rest: boolean }
  | { readonly k: 'showCreate'; readonly object: string; readonly name: ObjectName }
  | { readonly k: 'createTable'; readonly name: ObjectName; readonly columns: readonly ColumnDef[]; readonly constraints: readonly TableConstraint[]; readonly query: Query | null; readonly orReplace: boolean; readonly ifNotExists: boolean; readonly temporary: boolean; readonly unsupported: string | null; readonly like: ObjectName | null }
  | { readonly k: 'createView'; readonly name: ObjectName; readonly columns: readonly Ident[]; readonly columnOptions: boolean; readonly query: Query; readonly orReplace: boolean; readonly temporary: boolean; readonly ifNotExists: boolean; readonly unsupported: string | null; readonly text: string }
  | { readonly k: 'createSchema'; readonly name: ObjectName; readonly ifNotExists: boolean }
  | { readonly k: 'createCatalog'; readonly name: ObjectName; readonly ifNotExists: boolean }
  | { readonly k: 'createExternalCatalog'; readonly name: ObjectName; readonly type: string; readonly location: string | null; readonly ifNotExists: boolean; readonly orReplace: boolean; readonly options: OptionList }
  | { readonly k: 'createExternalTable'; readonly name: ObjectName; readonly columns: readonly ColumnDef[]; readonly fileType: string; readonly locations: readonly string[]; readonly partitionColumns: readonly string[]; readonly orders: readonly (readonly OrderKey[])[]; readonly ifNotExists: boolean; readonly orReplace: boolean; readonly temporary: boolean; readonly unbounded: boolean; readonly options: OptionList; readonly constraints: readonly TableConstraint[]; readonly text: string }
  | { readonly k: 'createIndex'; readonly name: ObjectName | null; readonly table: ObjectName; readonly using: string | null; readonly columns: readonly OrderKey[]; readonly unique: boolean; readonly ifNotExists: boolean }
  | { readonly k: 'createFunction'; readonly name: ObjectName; readonly orReplace: boolean; readonly temporary: boolean; readonly args: readonly FunctionParam[]; readonly returns: SqlType | null; readonly returnsTable: boolean; readonly language: Ident | null; readonly behavior: 'IMMUTABLE' | 'STABLE' | 'VOLATILE' | null; readonly body: SqlExpr | null }
  | { readonly k: 'dropFunction'; readonly names: readonly ObjectName[]; readonly ifExists: boolean }
  | { readonly k: 'drop'; readonly object: 'TABLE' | 'VIEW' | 'SCHEMA' | 'DATABASE' | 'OTHER'; readonly what: string; readonly names: readonly ObjectName[]; readonly ifExists: boolean; readonly cascade: boolean }
  | { readonly k: 'prepare'; readonly name: Ident; readonly types: readonly SqlType[]; readonly statement: Statement }
  | { readonly k: 'execute'; readonly name: ObjectName | null; readonly params: readonly SqlExpr[]; readonly using: boolean; readonly immediate: boolean }
  | { readonly k: 'deallocate'; readonly name: Ident }
  | { readonly k: 'begin'; readonly modes: readonly string[] }
  | { readonly k: 'commit' | 'rollback'; readonly chain: boolean; readonly savepoint: boolean }
  | { readonly k: 'insert'; readonly table: ObjectName; readonly columns: readonly ObjectName[]; readonly source: Query | null; readonly overwrite: boolean; readonly orReplace: boolean; readonly defaultValues: boolean; readonly unsupported: string | null }
  | { readonly k: 'update'; readonly table: TableWithJoins; readonly assignments: readonly Assignment[]; readonly from: readonly TableWithJoins[]; readonly where: SqlExpr | null; readonly unsupported: string | null }
  | { readonly k: 'delete'; readonly tables: readonly ObjectName[]; readonly from: readonly TableWithJoins[]; readonly where: SqlExpr | null; readonly limit: SqlExpr | null; readonly unsupported: string | null }
  | { readonly k: 'merge'; readonly into: TableFactor; readonly source: TableFactor; readonly on: SqlExpr; readonly clauses: readonly MergeClause[]; readonly unsupported: string | null }
  | { readonly k: 'truncate'; readonly names: readonly ObjectName[]; readonly unsupported: string | null }
  | { readonly k: 'copy'; readonly source: ObjectName | Query; readonly target: string; readonly partitionedBy: readonly string[]; readonly fileType: string | null; readonly options: OptionList }
  | { readonly k: 'other'; readonly text: string };
