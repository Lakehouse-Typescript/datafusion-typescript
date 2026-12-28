// Ported from Apache DataFusion's sql/src (Apache-2.0).
import { Schema } from '../arrow/datatype.ts';
import { isList, typeToString } from '../arrow/datatype.ts';
import { typeUnionResolution } from '../arrow/coercion.ts';
import { WorkTable } from '../catalog/worktable.ts';
import { AliasExpr, ColumnExpr, type AggregateExpr, type Expr, type SortKey, UnnestExpr, WildcardExpr, type WildcardOptions, type WindowExpr, SubqueryPlan, andAll, conjuncts, exprEquals, exprKey, isVolatile, mapDown, mapUp, some, walk } from '../logical/expr.ts';
import { aggregate, alias, asofOn, asofUsing, coercePlan, columnAt, crossJoin, distinctOn, filter, inferPlaceholders, intersectOrExcept, joinOn, joinUsing, normalize, normalizeSorts, normalizeWith, project, recursive, scan, sort, union, usingColumns, windowPlan } from '../logical/builder.ts';
import { Aggregate, Ddl, Distinct, DistinctOn, EmptyRelation, Filter, Limit, MaterializedCte, MaterializedCteScan, Repartition, SubqueryAlias, SubqueryNode, Unnest, type JoinType, type LogicalPlan, type Recursion, type UnnestNulls, mapInputs, noWindowFunctions, planSome, valuesPlan } from '../logical/plan.ts';
import { DFSchema, TableRef } from '../logical/schema.ts';
import { fieldOf } from '../logical/types.ts';
import { internalErr, notImpl, planErr } from '../util/errors.ts';
import type { Cte, Ident, Join, ObjectName, OrderKey, PipeOp, Query, Select, SelectItem, SetExpr, SetQuantifier, SqlExpr, TableAlias, TableFactor, TableWithJoins, WildcardAdditions } from './ast.ts';
import { ExprPlanner, checkUnnest, outerRefs, sqlBrief } from './planner-expr.ts';
import { identText, nameText } from './parser.ts';
import type { Scope } from './scope.ts';

type Aliases = ReadonlyMap<string, Expr>;
type Clause = 'SELECT' | 'HAVING' | 'QUALIFY' | 'ORDER BY' | 'DISTINCT ON';
const NO_COLUMNS = DFSchema.empty();
let nextCte = 1;

export abstract class QueryPlanner extends ExprPlanner {
  // ---- queries ----
  query(q: Query, outer: Scope): LogicalPlan {
    const scope = outer.clone();
    if (q.fetch !== null) throw notImpl('FETCH clause is not supported yet');
    if (q.unsupported.length > 0) throw notImpl(`${q.unsupported[0]} is not supported`);
    const pending = this.ctes(q.ctes, q.recursive, scope);
    let p: LogicalPlan;
    if (q.body.k === 'select') {
      p = this.limit(this.select(q.body, q.orderBy, scope), q, scope);
      if (q.body.into !== null) p = new Ddl({ k: 'createMemoryTable', name: this.tableRef(q.body.into), input: p, constraints: [], ifNotExists: false, orReplace: false, temporary: false, defaults: {} });
    } else {
      p = this.setExpr(q.body, scope);
      p = this.orderBy(p, this.sortKeys(orderKeys(q.orderBy, p.schema.length), p.schema, scope, true));
      p = this.limit(p, q, scope);
    }
    for (const op of q.pipes) p = this.pipe(p, op, scope);
    if (pending.length > 0 && p.kind === 'ddl') throw notImpl('MATERIALIZED CTEs are not supported with SELECT INTO');
    return pending.reduceRight((body, c) => new MaterializedCte(c.id, c.name, c.plan, body), p);
  }
  private limit(p: LogicalPlan, l: { limit: SqlExpr | null; offset: SqlExpr | null; limitBy?: readonly SqlExpr[] }, scope: Scope): LogicalPlan {
    const plan = (e: SqlExpr | null): Expr | null => (e === null ? null : this.checked(e, NO_COLUMNS, scope));
    const skip = plan(l.offset), fetch = plan(l.limit);
    if (l.limitBy !== undefined && l.limitBy.length > 0) throw notImpl('LIMIT BY clause is not supported yet');
    return skip === null && fetch === null ? p : new Limit(p, skip, fetch);
  }
  protected orderBy(p: LogicalPlan, keys: readonly SortKey[]): LogicalPlan {
    if (keys.length === 0) return p;
    return p.kind === 'distinctOn' ? new DistinctOn(p.on, p.select, normalizeSorts(keys, p.input), p.input) : sort(p, keys);
  }
  private ctes(ctes: readonly Cte[], isRecursive: boolean, scope: Scope): { id: number; name: string; plan: LogicalPlan }[] {
    const pending: { id: number; name: string; plan: LogicalPlan }[] = [];
    for (const c of ctes) {
      const name = this.ident(c.name);
      if (scope.ctes.has(name)) throw planErr(`WITH query name ${JSON.stringify(name)} specified more than once`);
      const raw = isRecursive ? this.recursiveCte(name, c, scope) : this.query(c.query, scope);
      const plan = isRecursive ? alias(raw, name) : this.tableAlias(raw, { name: c.name, columns: c.columns });
      if (c.materialized === true && outerRefs(raw).length === 0) {
        const id = nextCte++;
        pending.push({ id, name, plan });
        scope.ctes.set(name, new MaterializedCteScan(id, name, plan.schema));
      } else scope.ctes.set(name, plan);
    }
    return pending;
  }
  private recursiveCte(name: string, c: Cte, scope: Scope): LogicalPlan {
    if (this.src.setting('datafusion.execution.enable_recursive_ctes') === 'false') throw notImpl('Recursive CTEs are not enabled');
    const b = c.query.body;
    if (b.k !== 'setOp' || b.op !== 'UNION') return this.columnAliases(this.query(c.query, scope), c.columns);
    const start = this.columnAliases(this.setExpr(b.left, scope), c.columns);
    const s = start.schema.toArrow(), source = new WorkTable(name, new Schema(s.fields.map((f) => f.withNullable(true)), s.metadata));
    scope.ctes.set(name, scan(new TableRef(name), source));
    const step = this.setExpr(b.right, scope);
    if (!planSome(step, (p) => p.kind === 'tableScan' && p.source === source)) { scope.ctes.delete(name); return this.setOp('UNION', b.quantifier, start, step); }
    return recursive(name, start, step, !(b.quantifier === 'all' || b.quantifier === 'allByName'));
  }
  protected setExpr(e: SetExpr, scope: Scope): LogicalPlan {
    switch (e.k) {
      case 'select': return this.select(e, null, scope);
      case 'query': return this.query(e.query, scope);
      case 'values': {
        const rows = e.rows.map((r) => r.map((v) => { const x = this.checked(v, NO_COLUMNS, scope); noWindowFunctions(x, 'VALUES'); return x; }));
        const like = scope.table !== null && scope.table.length > 0 ? scope.table : undefined;
        return valuesPlan(rows, typeUnionResolution, like);
      }
      case 'setOp': {
        // Chains lean to the left, so walk down that side without recursion.
        const chain: Extract<SetExpr, { k: 'setOp' }>[] = [];
        let x: SetExpr = e;
        while (x.k === 'setOp') { chain.push(x); x = x.left; }
        let left = this.setExpr(x, scope);
        for (let i = chain.length - 1; i >= 0; i--) {
          const { op, quantifier: q, right } = chain[i]!, byName = q === 'byName' || q === 'allByName' || q === 'distinctByName';
          if (left.schema.length > 1 && !byName) scope.left = left.schema;
          const r = this.setExpr(right, scope);
          scope.left = null;
          if (q !== 'byName' && q !== 'allByName' && left.schema.length !== r.schema.length) throw planErr(`${op} queries have different number of columns`);
          left = this.setOp(op, q, left, r);
        }
        return left;
      }
      case 'dml': throw notImpl('Query with a data-modifying statement not implemented yet');
      case 'tableRef': throw notImpl(`Query TABLE ${nameText(e.name)} not implemented yet`);
    }
  }
  private setOp(op: 'UNION' | 'INTERSECT' | 'EXCEPT' | 'MINUS', q: SetQuantifier, l: LogicalPlan, r: LogicalPlan): LogicalPlan {
    if (op === 'UNION') return union(l, r, !(q === 'all' || q === 'allByName'), q === 'byName' || q === 'allByName' || q === 'distinctByName');
    if (op === 'MINUS' || q === 'byName' || q === 'allByName' || q === 'distinctByName') throw notImpl(`${op} ${q === 'byName' ? 'BY NAME' : q === 'allByName' ? 'ALL BY NAME' : q === 'distinctByName' ? 'DISTINCT BY NAME' : q === 'none' ? '' : q.toUpperCase()} not implemented`);
    // DuckDB set operators resolve a common output type before matching rows.
    // For instance, the integer 1 matches '1' and is distinct from '01'.
    if (this.src.setting('datafusion.sql_parser.dialect')?.toLowerCase() === 'duckdb') {
      const shared = union(l, r, false).schema;
      l = coercePlan(l, shared);
      r = coercePlan(r, shared);
    }
    return intersectOrExcept(l, r, op === 'INTERSECT' ? 'LeftSemi' : 'LeftAnti', q === 'all');
  }
  private pipe(p: LogicalPlan, op: PipeOp, scope: Scope): LogicalPlan {
    switch (op.k) {
      case 'where': return this.where(op.expr, p, scope);
      case 'orderBy': return this.orderBy(p, this.sortKeys(op.keys, p.schema, scope, true));
      case 'limit': return this.limit(p, op, scope);
      case 'select': case 'extend': {
        const items = this.selectItems(p, op.items, scope);
        return this.projectChecked(p, op.k === 'extend' ? [new WildcardExpr(), ...items] : items, null);
      }
      case 'as': return this.tableAlias(p, { name: op.alias, columns: [] });
      case 'setOp': return op.queries.reduce<LogicalPlan>((l, q) => this.setOp(op.op, op.quantifier, l, this.query(q, scope)), p);
      case 'aggregate': {
        const plan = (e: SqlExpr, name: Ident | null): Expr => { const x = this.checked(e, p.schema, scope); return name === null || x.outName === name.value ? x : x.alias(name.value); };
        const aggs = op.aggregates.map((i) => { if (i.k !== 'expr') throw notImpl('`AGGREGATE *` pipe operator is not supported yet'); return plan(i.expr, i.alias); });
        return aggregate(p, op.groupBy.map((g) => plan(g.expr, g.alias)), aggs);
      }
      case 'join': return this.join(p, op.join, scope);
      case 'unsupported': throw notImpl(`\`${op.what}\` pipe operator is not supported yet`);
    }
  }

  // ---- relations ----
  /** Names a table and, when given, its columns. */
  tableAlias(p: LogicalPlan, a: TableAlias): LogicalPlan { return alias(this.columnAliases(p, a.columns), this.ident(a.name)); }
  columnAliases(p: LogicalPlan, names: readonly Ident[]): LogicalPlan {
    if (names.length === 0) return p;
    if (names.length !== p.schema.length) throw planErr(`Source table contains ${p.schema.length} columns but only ${names.length} names given as column alias`);
    return project(p, names.map((n, i) => new AliasExpr(columnAt(p.schema, i), this.ident(n))));
  }
  protected fromTables(from: readonly TableWithJoins[], scope: Scope): LogicalPlan {
    if (from.length === 0) return new EmptyRelation(true);
    let left = this.tableWithJoins(from[0]!, scope);
    if (from.length === 1) return left;
    const old = scope.swapFrom(left.schema);
    for (const t of from.slice(1)) { left = crossJoin(left, this.tableWithJoins(t, scope)); scope.from = left.schema; }
    scope.from = old;
    return left;
  }
  protected tableWithJoins(t: TableWithJoins, scope: Scope): LogicalPlan {
    let left = this.factor(t.relation, scope);
    const old = scope.from;
    for (const j of t.joins) { scope.from = scope.from === null ? left.schema : scope.from.merge(left.schema); left = this.join(left, j, scope); }
    scope.from = old;
    return left;
  }
  private factor(f: TableFactor, scope: Scope): LogicalPlan { return isLateral(f) ? this.lateral(f, scope) : this.relation(f, scope); }
  private lateral(f: TableFactor, scope: Scope): LogicalPlan {
    const from = scope.swapFrom(null) ?? NO_COLUMNS, outer = scope.outer.pop();
    scope.outer.push(outer === undefined ? from : from.merge(outer));
    let p: LogicalPlan;
    try { p = this.relation(f, scope); } finally {
      scope.outer.pop();
      if (outer !== undefined) scope.outer.push(outer);
      scope.from = from;
    }
    const refs = outerRefs(p);
    if (refs.length === 0) return p;
    return p.kind === 'subqueryAlias' ? new SubqueryAlias(new SubqueryNode(new SubqueryPlan(p.input, refs)), p.alias) : new SubqueryNode(new SubqueryPlan(p, refs));
  }
  protected relation(f: TableFactor, scope: Scope): LogicalPlan {
    const [raw, name] = this.bareRelation(f, scope);
    const p = this.src.setting('datafusion.sql_parser.enable_subquery_sort_elimination') === 'false' ? raw : dropSorts(raw);
    return name === null ? p : this.tableAlias(p, name);
  }
  private bareRelation(f: TableFactor, scope: Scope): [LogicalPlan, TableAlias | null] {
    switch (f.k) {
      case 'table': {
        if (f.sample !== null) throw notImpl('TABLESAMPLE is not supported');
        if (f.args !== null) {
          const name = identText(f.name[0]!);
          const args = f.args.map((a) => {
            if (a.name !== null || a.value.k === 'wildcard' || a.value.k === 'qualifiedWildcard') throw planErr(`Unsupported function argument type: ${a.name === null ? (a.value.k === 'qualifiedWildcard' ? `${nameText(a.value.name)}.*` : '*') : `${identText(a.name)} ${a.op} ${a.value.k === 'wildcard' || a.value.k === 'qualifiedWildcard' ? '*' : sqlBrief(a.value)}`}`);
            return this.expr(a.value, NO_COLUMNS, scope);
          });
          return [scan(new TableRef(`${name}()`), this.src.tableFunction(name, args)), f.alias];
        }
        const ref = this.tableRef(f.name), cte = scope.ctes.get(ref.toString());
        return [cte ?? scan(ref, this.src.table(ref)), f.alias];
      }
      case 'derived': return [this.query(f.query, scope), f.alias];
      case 'nested': return [this.tableWithJoins(f.table, scope), f.alias];
      case 'function': {
        const ref = this.tableRef(f.name), s = scope.outer[scope.outer.length - 1] ?? NO_COLUMNS;
        const args = f.args.map((a) => { if (a.value.k === 'wildcard' || a.value.k === 'qualifiedWildcard') throw planErr('Unsupported function argument: *'); return this.expr(a.value, s, scope); });
        return [scan(new TableRef(ref.table), this.src.tableFunction(ref.table, args)), f.alias];
      }
      case 'unnest': {
        if (f.offset || f.offsetAlias !== null) throw notImpl('UNNEST table factor with offset is not supported yet');
        if (f.ordinality) throw notImpl('UNNEST with ordinality is not supported yet');
        const es = f.exprs.map((e) => { const x = this.expr(e, NO_COLUMNS, scope); checkUnnest(x, NO_COLUMNS); return new UnnestExpr(x); });
        if (es.length === 0) throw planErr('UNNEST must have at least one argument');
        return [projectUnnest(new EmptyRelation(true), es), f.alias];
      }
      case 'unsupported': throw notImpl(`Unsupported ast node ${f.what} in create_relation`);
    }
  }
  protected join(left: LogicalPlan, j: Join, scope: Scope): LogicalPlan {
    if (isLateral(j.relation) && (j.kind === 'full' || j.kind === 'right' || j.kind === 'rightAnti' || j.kind === 'rightSemi')) throw notImpl('LATERAL syntax is not supported for FULL OUTER and RIGHT [OUTER | ANTI | SEMI] joins');
    const right = this.factor(j.relation, scope), c = j.constraint;
    if (j.kind === 'unsupported') throw notImpl(`Unsupported JOIN operator ${j.what}`);
    if (j.kind === 'cross') { if (c.k !== 'none') throw notImpl(`Unsupported JOIN operator ${j.what}`); return crossJoin(left, right); }
    const keys = (names: readonly ObjectName[], what: string): ColumnExpr[] => names.map((n) => { if (n.length !== 1) throw notImpl(`Invalid identifier in ${what} clause. Expected single identifier, got ${nameText(n)}`); return new ColumnExpr(null, this.ident(n[0]!)); });
    const on = (e: SqlExpr): Expr => { const x = this.checked(e, this.withKeys(left.schema.join(right.schema), left, right), scope); noWindowFunctions(x, 'JOIN ON'); return x; };
    if (j.kind === 'asof') {
      const match = this.checked(j.match!, left.schema.join(right.schema), scope);
      if (c.k === 'natural') throw planErr('NATURAL ASOF JOIN is not supported');
      return c.k === 'using' ? asofUsing(left, right, keys(c.columns, 'ASOF USING'), match) : asofOn(left, right, c.k === 'on' ? on(c.expr) : null, match);
    }
    const type = JOIN_TYPES[j.kind];
    switch (c.k) {
      case 'on': return joinOn(left, right, type, on(c.expr));
      case 'using': return joinUsing(left, right, type, keys(c.columns, 'USING'));
      case 'natural': {
        const names = new Set(left.schema.fields.map((f) => f.field.name)), shared = right.schema.fields.filter((f) => names.has(f.field.name)).map((f) => new ColumnExpr(null, f.field.name));
        return shared.length === 0 ? crossJoin(left, right) : joinUsing(left, right, type, shared);
      }
      case 'none': return joinOn(left, right, type, null);
    }
  }

  // ---- SELECT ----
  /** WHERE and GROUP BY do not know the names of the WINDOW clause: `max(x) OVER w` is an aggregate there. */
  private withoutWindows<T>(scope: Scope, f: () => T): T {
    const windows = scope.windows;
    scope.windows = null;
    try { return f(); } finally { scope.windows = windows; }
  }
  protected where(e: SqlExpr | null, p: LogicalPlan, scope: Scope): LogicalPlan {
    if (e === null) return p;
    const x = this.withoutWindows(scope, () => this.checked(e, this.withKeys(p.schema, p), scope));
    if (some(x, (y) => y.kind === 'aggregate')) throw planErr('Aggregate functions are not allowed in the WHERE clause. Consider using HAVING instead');
    noWindowFunctions(x, 'WHERE');
    const under = p.kind === 'window' || p.kind === 'projection' || p.kind === 'aggregate' || p.kind === 'unnest' || p.kind === 'join' || p.kind === 'asofJoin' ? p.inputs().map((i) => i.schema) : [];
    return new Filter(normalizeWith(x, [[p.schema], under, ...[...scope.outer].reverse().map((s) => [s])], usingColumns(p)), p);
  }
  selectItems(p: LogicalPlan, items: readonly SelectItem[], scope: Scope): Expr[] {
    this.withKeys(p.schema, p);
    const empty = p.kind === 'empty', out: Expr[] = [];
    let first: unknown = null;
    // Go on after an error so that later items cannot hide the first one behind side effects.
    for (const i of items) try { out.push(this.selectItem(p, i, empty, scope)); } catch (e) { first ??= e; }
    if (first !== null) throw first;
    return out;
  }
  private selectItem(p: LogicalPlan, item: SelectItem, empty: boolean, scope: Scope): Expr {
    const plan = (e: SqlExpr): Expr => normalizeWith(this.checked(e, p.schema, scope), [[p.schema]], usingColumns(p));
    if (item.k === 'expr') {
      if (item.aliases !== undefined && item.aliases.length > 0) throw notImpl('SELECT item with multiple aliases is not supported');
      const x = plan(item.expr);
      if (item.alias === null) {
        let input = item.expr;
        while (input.k === 'nested') input = input.expr;
        return input.k === 'ident' && x.kind === 'scalarFn' ? x.alias(this.ident(input.id)) : x;
      }
      const name = this.ident(item.alias);
      return x.kind === 'column' && x.name === name ? x : new AliasExpr(x, name);
    }
    const o = item.options;
    if (o.rename !== null) throw notImpl('wildcard * with RENAME not supported ');
    if (item.k === 'wildcard' && empty) throw planErr('SELECT * with no tables specified is not valid');
    return new WildcardExpr(item.k === 'wildcard' ? null : this.tableRef(item.name), this.wildcardOptions(o, plan));
  }
  private wildcardOptions(o: WildcardAdditions, plan: (e: SqlExpr) => Expr): WildcardOptions {
    const names = (l: readonly Ident[] | null): string[] => (l ?? []).map((i) => this.ident(i));
    return { ilike: o.ilike, exclude: names(o.exclude), except: names(o.except), replace: (o.replace ?? []).map((r) => ({ expr: plan(r.expr), name: this.ident(r.name) })), rename: [] };
  }
  private projectChecked(p: LogicalPlan, es: readonly Expr[], names: DFSchema | null): LogicalPlan {
    this.checkColumns(p.schema, es.filter((e) => e.kind !== 'wildcard'));
    return project(p, es, names);
  }
  protected select(sel: Select, order: Query['orderBy'], scope: Scope): LogicalPlan {
    if (sel.unsupported.length > 0) throw notImpl(sel.unsupported[0]!);
    if (sel.top) throw notImpl('TOP');
    const leftNames = scope.left;
    scope.left = null;
    const base = this.where(sel.where, this.fromTables(sel.from, scope), scope);
    const windows = sel.windows.map((w) => ({ name: this.ident(w.name), ident: w.name, spec: w.spec }));
    windows.forEach((w, i) => { if (windows.slice(0, i).some((x) => x.ident.value === w.ident.value && x.ident.quote === w.ident.quote)) throw planErr(`The window ${identText(w.ident)} is defined multiple times!`); });
    const outerWindows = scope.windows;
    scope.windows = windows;
    try { return this.selectOver(sel, order, base, leftNames, scope); } finally { scope.windows = outerWindows; }
  }
  private selectOver(sel: Select, order: Query['orderBy'], base: LogicalPlan, leftNames: DFSchema | null, scope: Scope): LogicalPlan {
    const projected = this.projectChecked(base, this.selectItems(base, sel.items, scope), leftNames);
    let select = [...projected.expressions()];
    const combined = this.withKeys(base.schema.merge(projected.schema), base);
    let keys = normalizeSorts(this.sortKeys(orderKeys(order, select.length), projected.schema, scope, true, base.schema), projected);
    // ORDER BY sees output aliases, but its aggregate arguments refer to input rows.
    if (usingColumns(base).length) keys = keys.map((k) => k.withExpr(mapDown(k.expr, (x) =>
      x.kind === 'aggregate' ? { stop: normalize(x, base) } : x)));
    const names = aliasesOf(select), norm = (e: Expr): Expr => inferPlaceholders(normalize(e, projected), combined);
    const isOn = typeof sel.distinct !== 'string', onSchema = isOn ? projected.schema.merge(base.schema) : combined;
    let on = typeof sel.distinct === 'string' ? [] : sel.distinct.map((e) => inferPlaceholders(normalize(byAlias(this.expr(e, onSchema, scope), names), projected), onSchema));
    // Conditions on `random() AS r` must see the value that was selected, so they run after the projection.
    const split = (e: SqlExpr | null, check: (x: Expr) => void): [Expr | null, Expr | null] => {
      if (e === null) return [null, null];
      const x = this.expr(e, combined, scope);
      check(x);
      const late: Expr[] = [], now: Expr[] = [];
      for (const c of conjuncts(x)) (some(c, (y) => y.kind === 'column' && y.relation === null && names.has(y.name) && isVolatile(names.get(y.name)!)) ? late : now).push(c);
      const l = andAll(late), n = andAll(now);
      return [n === null ? null : norm(resolveAliases(n, names)), l === null ? null : norm(l)];
    };
    const [having, lateHaving] = split(sel.having, (x) => noWindowFunctions(resolveAliases(x, names), 'HAVING'));
    let group: Expr[];
    if (sel.groupBy === 'all') group = select.filter((e) => !some(e, (x) => x.kind === 'aggregate'));
    else {
      const free = new Map(names);
      for (const f of base.schema.fields) free.delete(f.field.name);
      group = sel.groupBy.map((e) => {
        const x = byPosition(resolveAliases(this.withoutWindows(scope, () => this.expr(e, combined, scope)), free), select);
        noWindowFunctions(x, 'GROUP BY');
        const n = normalize(x, projected);
        this.checkColumns(base.schema, [n]);
        return inferPlaceholders(n, combined);
      });
    }
    let [qualify, lateQualify] = split(sel.qualify, () => {});
    const aggs = aggregatesIn([...select, ...(having === null ? [] : [having]), ...(qualify === null ? [] : [qualify]), ...keys.map((k) => k.expr), ...on]);
    let p = base, filterBy = having;
    if (group.length > 0 || aggs.length > 0) ({ plan: p, select, having: filterBy, qualify, keys, on } = groupBy(base, { select, having, qualify, keys, on }, group, aggs));
    else if (having !== null || lateHaving !== null) throw planErr(`HAVING clause references: ${having ?? lateHaving} must appear in the GROUP BY clause or be used in an aggregate function`);
    if (filterBy !== null) p = filter(p, filterBy);
    const wins = windowsIn([...select, ...(qualify === null ? [] : [qualify]), ...keys.map((k) => k.expr), ...on]);
    if (wins.length > 0) {
      const w = windowPlan(p, wins), f = rebaser(wins, w);
      p = w; select = select.map(f); keys = keys.map((k) => k.withExpr(f(k.expr))); on = on.map(f);
    }
    if (qualify !== null) {
      if (windowsIn([...select, qualify]).length === 0) throw planErr('QUALIFY clause requires window functions in the SELECT list or QUALIFY clause');
      const q = rebaser(wins.map((w) => resolveColumns(w, p)), p)(qualify);
      this.checkColumns(p.schema, [q]);
      p = filter(p, q);
    }
    if (lateQualify !== null && wins.length === 0 && windowsIn([lateQualify]).length === 0) throw planErr('QUALIFY clause requires window functions in the SELECT list or QUALIFY clause');
    if (!isOn) {
      p = projectUnnest(p, select);
      p = afterProjection(afterProjection(p, lateHaving, 'HAVING'), lateQualify, 'QUALIFY');
      if (sel.distinct === 'distinct') p = new Distinct(p);
    } else {
      if (lateHaving !== null || lateQualify !== null) throw planErr('HAVING and QUALIFY expressions that reference aliases of volatile expressions are not supported with DISTINCT ON. Use a subquery instead');
      if (aggs.length === 0 && group.length === 0 && wins.length === 0) {
        keys = keys.map((k) => k.withExpr(byAlias(k.expr, names)));
        p = distinctOn(base, on, projected.expressions(), null);
      } else {
        const final = aliasesOf(select);
        keys = keys.map((k) => k.withExpr(byAlias(k.expr, final)));
        const r = expandUnnest(p, [...select, ...on, ...keys.map((k) => k.expr)].map((e) => [e]));
        const only = (es: readonly Expr[], clause: string): Expr => { if (es.length !== 1) throw notImpl(`${clause} expressions that expand to multiple columns are not supported with DISTINCT ON`); return es[0]!; };
        const n = select.length, m = on.length;
        on = r.groups.slice(n, n + m).map((g) => only(g, 'DISTINCT ON'));
        keys = keys.map((k, i) => k.withExpr(only(r.groups[n + m + i]!, 'ORDER BY')));
        p = distinctOn(r.plan, on, r.groups.slice(0, n).flat(), null);
      }
    }
    if (sel.distributeBy.length > 0) p = new Repartition(p, { k: 'distributeBy', exprs: sel.distributeBy.map((e) => normalize(this.expr(e, combined, scope), p)) });
    return this.orderBy(p, keys);
  }
}

const JOIN_TYPES: Record<Exclude<Join['kind'], 'cross' | 'asof' | 'unsupported'>, JoinType> = { inner: 'Inner', left: 'Left', right: 'Right', full: 'Full', leftSemi: 'LeftSemi', rightSemi: 'RightSemi', leftAnti: 'LeftAnti', rightAnti: 'RightAnti' };
const isLateral = (f: TableFactor): boolean => f.k === 'unnest' || ((f.k === 'derived' || f.k === 'function') && f.lateral);

/** ORDER BY ALL is every output column by position. */
export function orderKeys(o: Query['orderBy'], columns: number): readonly OrderKey[] {
  if (o === null) return [];
  if (!('all' in o)) return o;
  return Array.from({ length: columns }, (_, i): OrderKey => ({ expr: { k: 'value', value: { k: 'number', text: String(i + 1), long: false } }, asc: o.asc, nullsFirst: o.nullsFirst, fill: false }));
}
/** The order of a subquery's rows means nothing unless a LIMIT above depends on it. */
function dropSorts(p: LogicalPlan): LogicalPlan {
  let limited = false;
  const go = (x: LogicalPlan): LogicalPlan => {
    if (x.kind === 'limit') limited = true;
    return mapInputs(x.kind === 'sort' && !limited ? x.input : x, go);
  };
  return go(p);
}
const aliasesOf = (es: readonly Expr[]): Aliases => new Map(es.flatMap((e) => (e.kind === 'alias' ? [[e.name, e.expr] as const] : [])));
const byAlias = (e: Expr, a: Aliases): Expr => (e.kind === 'column' && e.relation === null ? a.get(e.name) ?? e : e);
const resolveAliases = (e: Expr, a: Aliases): Expr => (a.size === 0 ? e : mapUp(e, (x) => byAlias(x, a)));
function byPosition(e: Expr, select: readonly Expr[]): Expr {
  if (e.kind !== 'literal' || e.value.type.kind !== 'Int64' || e.value.value === null) return e;
  const i = Number(e.value.value), s = select[i - 1];
  if (s === undefined) throw planErr(`Cannot find column with position ${e.value.value} in SELECT clause. Valid columns: 1 to ${select.length}`);
  return s.kind === 'alias' ? s.expr : s;
}
function found<K extends Expr['kind']>(es: readonly Expr[], kind: K): Extract<Expr, { kind: K }>[] {
  const out = new Map<string, Extract<Expr, { kind: K }>>();
  for (const e of es) walk(e, (x) => { if (x.kind !== kind) return true; const k = exprKey(x); if (!out.has(k)) out.set(k, x as Extract<Expr, { kind: K }>); return false; });
  return [...out.values()];
}
export const aggregatesIn = (es: readonly Expr[]): AggregateExpr[] => found(es, 'aggregate');
export const windowsIn = (es: readonly Expr[]): WindowExpr[] => found(es, 'window');

const resolveColumns = (e: Expr, p: LogicalPlan): Expr => mapUp(e, (x) => (x.kind === 'column' ? columnAt(p.schema, p.schema.indexOf(x.relation, x.name)) : x));
const asColumn = (e: Expr, p: LogicalPlan): ColumnExpr => (e.kind === 'column' ? columnAt(p.schema, p.schema.indexOf(e.relation, e.name)) : new ColumnExpr(null, e.outName));
/** Replaces expressions that a plan already computed by its columns. */
function rebaser(computed: readonly Expr[], p: LogicalPlan): (e: Expr) => Expr {
  const m = new Map(computed.map((e) => [exprKey(e), e]));
  return (e) => mapDown(e, (x) => { const c = m.get(exprKey(x)); return c === undefined ? x : { stop: asColumn(c, p) }; });
}
interface Parts { select: Expr[]; having: Expr | null; qualify: Expr | null; keys: SortKey[]; on: Expr[] }
function groupBy(input: LogicalPlan, parts: Parts, group: readonly Expr[], aggs: readonly Expr[]): Parts & { plan: LogicalPlan } {
  const plan = aggregate(input, group, aggs, true);
  const flat = plan.group.flatMap((e): readonly Expr[] => (e.kind === 'groupingSet' ? e.sets.flat() : [e]));
  const computed = [...flat, ...aggs].map((e) => resolveColumns(e, input)), columns = computed.map((e) => asColumn(e, input)), f = rebaser(computed, input);
  const check = (valid: readonly Expr[], es: readonly Expr[], clause: Clause): void => {
    const keys = new Set(valid.map(exprKey));
    for (const c of found(es, 'column')) if (!keys.has(exprKey(c))) throw planErr(`Column in ${clause} must be in GROUP BY or an aggregate function: While expanding wildcard, column "${c}" must appear in the GROUP BY clause or must be part of an aggregate function, currently only "${valid.join(', ')}" appears in the SELECT clause satisfies this requirement`);
  };
  const select = parts.select.map(f);
  check(columns, select, 'SELECT');
  const having = parts.having === null ? null : f(parts.having);
  if (having !== null) check(columns, [having], 'HAVING');
  const qualify = parts.qualify === null ? null : f(parts.qualify);
  if (qualify !== null) check(columns, [qualify], 'QUALIFY');
  const named = select.filter((e): e is AliasExpr => e.kind === 'alias');
  const keys = parts.keys.map((k) => {
    const e = f(k.expr), bare = e.kind === 'alias' ? e.expr : e, a = named.find((x) => exprEquals(x.expr, bare));
    return k.withExpr(a === undefined ? e : new ColumnExpr(null, a.name));
  });
  const all = [...columns, ...named.map((a) => new ColumnExpr(null, a.name))];
  check(all, keys.map((k) => k.expr), 'ORDER BY');
  const on = parts.on.map(f);
  check(all, on, 'DISTINCT ON');
  return { plan, select, having, qualify, keys, on };
}
function afterProjection(p: LogicalPlan, e: Expr | null, clause: string): LogicalPlan {
  if (e === null) return p;
  if (some(e, (x) => x.kind === 'aggregate' || x.kind === 'window')) throw planErr(`${clause} clauses that reference an alias of a volatile expression cannot also contain aggregate or window functions. Add the function to the SELECT list and reference it by alias, or use a subquery`);
  for (const c of found([e], 'column')) if (!p.schema.has(c.relation, c.name)) throw planErr(`${clause} clauses that reference an alias of a volatile expression can only reference columns from the SELECT list, but ${c} is not in the SELECT list. Use a subquery instead`);
  return filter(p, e);
}

// ---- unnest ----
const PLACEHOLDER = '__unnest_placeholder';
/** Expressions computed below an unnest, each name once. */
class Inner {
  readonly exprs: Expr[] = [];
  private readonly names = new Set<string>();
  push(e: Expr): string { if (!this.names.has(e.outName)) { this.names.add(e.outName); this.exprs.push(e); } return e.outName; }
}
type Unnested = Map<string, { column: ColumnExpr; lists: { output: ColumnExpr; depth: number }[] }>;
/** Splits one expression into what runs below the unnest (collected in `inner`) and what runs above it. */
function splitUnnest(e: Expr, s: DFSchema, inner: Inner, columns: Unnested): Expr[] {
  if (!some(e, (x) => x.kind === 'unnest')) {
    walk(e, (x) => { if (x.kind === 'column') inner.push(x); });
    const name = inner.push(e);
    return [e.kind === 'column' || e.kind === 'wildcard' ? e : new ColumnExpr(null, name)];
  }
  let whole: Expr[] | null = null;
  const go = (x: Expr, root: boolean): Expr => {
    if (x.kind !== 'unnest') {
      if (x.kind === 'column') { inner.push(x); return x; }
      const c = x.children();
      return c.length === 0 ? x : x.withChildren(c.map((y) => go(y, root && x.kind === 'alias')));
    }
    // unnest(unnest(x)) becomes one step of depth 2, unless another function stands between them.
    let depth = 1, arg = x.expr;
    while (arg.kind === 'unnest' && fieldOf(arg, s).type.kind !== 'Struct') { depth++; arg = arg.expr; }
    if (some(arg, (y) => y.kind === 'unnest')) return x.withChildren([go(x.expr, false)]);
    const name = `${PLACEHOLDER}(${arg.outName})`, column = new ColumnExpr(null, name), t = fieldOf(arg, s).type;
    inner.push(arg.alias(name));
    if (t.kind === 'Struct') {
      if (!root || depth !== 1) throw internalErr('Assertion failed: struct_allowed: unnest on struct can only be applied at the root level of select expression');
      columns.set(name, { column, lists: [] });
      const out = t.fields.map((f) => new ColumnExpr(null, `${name}.${f.name}`));
      if (out.length !== 1) whole = out;
      return out[0] ?? x;
    }
    if (!isList(t)) throw internalErr(`unnest on non-list or struct type is not supported: ${typeToString(t)}`);
    const output = new ColumnExpr(null, `${name.slice(0, -1)},depth=${depth})`), at = columns.get(name) ?? { column, lists: [] };
    if (!at.lists.some((l) => l.depth === depth)) at.lists.push({ output, depth });
    columns.set(name, at);
    return output.alias(x.outName);
  };
  const out = go(e, true);
  return whole ?? [out];
}
function unnestNode(p: LogicalPlan, inner: readonly Expr[], columns: Unnested, nulls: UnnestNulls): LogicalPlan {
  const recursions = [...columns.values()].flatMap((c) => c.lists.map((l): Recursion => ({ input: c.column, output: l.output, depth: l.depth })));
  return new Unnest(project(p, inner), [...columns.values()].map((c) => c.column), { nulls, recursions });
}
/** Turns `unnest(...)` inside expressions into Unnest nodes below them. */
export function expandUnnest(input: LogicalPlan, exprs: readonly (readonly Expr[])[]): { plan: LogicalPlan; groups: (readonly Expr[])[] } {
  let plan = unnestGroups(input), groups = [...exprs];
  if (!groups.some((g) => g.some((e) => some(e, (x) => x.kind === 'unnest')))) return { plan, groups };
  for (;;) {
    const inner = new Inner(), columns: Unnested = new Map();
    const next = groups.map((g) => g.flatMap((e) => {
      const out = splitUnnest(e, plan.schema, inner, columns), u = e.kind === 'alias' ? e.expr : e;
      if (u.kind !== 'unnest') return out;
      const t = fieldOf(u.expr, plan.schema).type;
      return t.kind === 'Struct' ? out.map((x, i) => x.alias(`${u.expr.outName}.${t.fields[i]!.name}`)) : out;
    }));
    if (columns.size === 0) return { plan, groups };
    let outer = false, plain = false;
    for (const e of groups.flat()) walk(e, (x) => { if (x.kind === 'unnest') { if (x.outer) outer = true; else plain = true; } });
    if (outer && plain) throw planErr('Cannot mix `unnest(...)` with `unnest_outer(...)` in the same SELECT — the unnest operator carries a single null-handling mode. Split the query so each unnest projection uses one mode.');
    plan = unnestNode(plan, inner.exprs, columns, outer ? 'expandEmpty' : 'drop');
    groups = next;
  }
}
export function projectUnnest(p: LogicalPlan, es: readonly Expr[]): LogicalPlan {
  const r = expandUnnest(p, es.map((e) => [e]));
  return project(r.plan, r.groups.flat());
}
/** The same for GROUP BY expressions. */
function unnestGroups(p: LogicalPlan): LogicalPlan {
  if (p.kind === 'filter') { const i = unnestGroups(p.input); return i === p.input ? p : new Filter(p.predicate, i); }
  if (!(p instanceof Aggregate) || !p.group.some((e) => some(e, (x) => x.kind === 'unnest'))) return p;
  const used = found(p.aggs, 'column');
  let plan = p.input, group = p.group;
  for (;;) {
    const inner = new Inner(), columns: Unnested = new Map();
    for (const c of used) inner.push(c);
    const next = group.flatMap((e) => splitUnnest(e, plan.schema, inner, columns));
    if (columns.size === 0) break;
    plan = unnestNode(plan, inner.exprs, columns, 'drop');
    group = next;
  }
  return aggregate(plan, group, p.aggs, true);
}
