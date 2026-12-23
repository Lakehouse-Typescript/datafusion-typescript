// Ported from Apache DataFusion's expr/logical_plan/display.rs (Apache-2.0).
/* Logical plans for other programs: GraphViz and the JSON that PostgreSQL tools can draw. */
import { typeToString } from '../arrow/datatype.ts';
import { type LogicalPlan, subqueriesOf } from './plan.ts';

/** Queries nested in expressions come before the inputs. */
const below = (p: LogicalPlan): readonly LogicalPlan[] => [...subqueriesOf(p).map((q) => q.plan), ...p.inputs()];
const quoted = (s: string): string => `"${s.replaceAll('"', '_')}"`;
export function graphvizPlan(p: LogicalPlan): string {
  let id = 0, out = '\n// Begin DataFusion GraphViz Plan,\n// display it online here: https://dreampuf.github.io/GraphvizOnline\n\ndigraph {\n';
  const visit = (n: LogicalPlan, parent: number | null, detailed: boolean): void => {
    const me = ++id, schema = detailed ? `\\nSchema: [${n.schema.fields.map(({ field: f }) => `${f.name}:${typeToString(f.type)}${f.nullable ? ';N' : ''}`).join(', ')}]` : '';
    out += `    ${me}[shape=box label=${quoted(n.label() + schema)}]\n`;
    if (parent !== null) out += `    ${parent} -> ${me} [arrowhead=none, arrowtail=normal, dir=back]\n`;
    for (const c of below(n)) visit(c, me, detailed);
  };
  for (const title of ['LogicalPlan', 'Detailed LogicalPlan']) {
    out += `  subgraph cluster_${++id}\n  {\n    graph[label="${title}"]\n`;
    visit(p, null, title !== 'LogicalPlan');
    out += '  }\n';
  }
  return `${out}}\n// End DataFusion GraphViz Plan\n`;
}
const list = (xs: readonly unknown[]): string => xs.join(', '), texts = (xs: readonly unknown[]): string[] => xs.map(String);
/** What a node says about itself, `Node Type` first. */
function describe(p: LogicalPlan): Record<string, unknown> {
  const node = (type: string, more: Record<string, unknown> = {}): Record<string, unknown> => ({ 'Node Type': type, ...more });
  switch (p.kind) {
    case 'empty': return node('EmptyRelation');
    case 'recursive': return node('RecursiveQuery', { 'Is Distinct': p.distinct });
    case 'values': return node('Values', { Values: `${list(p.rows.slice(0, 5).map((r) => `(${list(r)})`))}${p.rows.length > 5 ? '...' : ''}` });
    case 'tableScan': {
      const { table: t, source, filters, fetch, skip } = p, r = source.supportsFilters?.(filters) ?? filters.map(() => 'unsupported' as const);
      const out = node('TableScan', { 'Relation Name': t.table, ...(t.schema === null ? {} : { Schema: t.schema }), ...(t.catalog === null ? {} : { Catalog: t.catalog }) });
      for (const [k, name] of [['exact', 'Full Filters'], ['inexact', 'Partial Filters'], ['unsupported', 'Unsupported Filters']] as const) { const fs = filters.filter((_, i) => r[i] === k); if (fs.length > 0) out[name] = list(fs); }
      return { ...out, ...(fetch === null ? {} : { Fetch: fetch }), ...(skip === null ? {} : { Skip: skip }) };
    }
    case 'projection': return node('Projection', { Expressions: texts(p.exprs) });
    case 'dml': return node('Dml', { Operation: /op=\[([^\]]*)\]/.exec(p.label())![1], 'Table Name': p.table.table });
    case 'copy': return node('CopyTo', { 'Output URL': p.url, 'File Type': p.format, Options: list(Object.entries(p.options).map(([k, v]) => `${k}=${v}`)) });
    case 'ddl': return node('Ddl', { Operation: p.label() });
    case 'filter': return node('Filter', { Condition: String(p.predicate) });
    case 'window': return node('WindowAggr', { Expressions: list(p.exprs) });
    case 'aggregate': return node('Aggregate', { 'Group By': list(p.group), Aggregates: list(p.aggs) });
    case 'sort': return node('Sort', { 'Sort Key': list(p.keys), ...(p.fetch === null ? {} : { Fetch: p.fetch }) });
    case 'join': return node(`${p.type} Join`, { 'Join Constraint': p.using ? 'Using' : 'On', 'Join Keys': list(p.on.map(([l, r]) => `${l} = ${r}`)), Filter: p.filter === null ? '' : ` Filter: ${p.filter}` });
    case 'asofJoin': return node('AsOf Join', { 'Join Constraint': p.using ? 'Using' : 'On', 'Join Keys': list(p.on.map(([l, r]) => `${l} = ${r}`)), 'Match Condition': `${p.match.left} ${p.match.op} ${p.match.right}` });
    case 'repartition': {
      const s = p.scheme, of = (name: string, more: Record<string, unknown>): Record<string, unknown> => node('Repartition', { 'Partitioning Scheme': name, ...more });
      switch (s.k) {
        case 'roundRobin': return of('RoundRobinBatch', { 'Partition Count': s.n });
        case 'hash': return of('Hash', { 'Partition Count': s.n, 'Partitioning Key': texts(s.exprs) });
        case 'distributeBy': return of('DistributeBy', { 'Partitioning Key': texts(s.exprs) });
        case 'range': return of('Range', { 'Partition Count': s.points.length + 1, 'Partitioning Key': texts(s.keys), 'Split Points': s.points.map((x) => `(${list(x.map((v) => v.value))})`) });
      }
      break;
    }
    case 'limit': return node('Limit', { ...(p.skip === null ? {} : { Skip: String(p.skip) }), ...(p.fetch === null ? {} : { Fetch: String(p.fetch) }) });
    case 'subquery': return node('Subquery');
    case 'subqueryAlias': return node('Subquery', { Alias: p.alias.table });
    case 'statement': return node('Statement', { Statement: p.label() });
    case 'distinct': return node('DistinctAll');
    case 'distinctOn': return node('DistinctOn', { On: list(p.on), Select: list(p.select), ...(p.keys === null ? {} : { Sort: list(p.keys) }) });
    case 'explain': return node('Explain');
    case 'analyze': return node('Analyze');
    case 'union': return node('Union');
    case 'materializedCte': return node('MaterializedCte', { Name: p.name });
    case 'materializedCteScan': return node('MaterializedCteScan', { Name: p.name });
    case 'show': {
      const w = p.what;
      switch (w.k) {
        case 'describe': return node('Describe');
        case 'tables': return node('ShowTables');
        case 'columns': return w.detail === 'describe' ? node('DescribeTable', { 'Relation Name': w.table.table }) : node('ShowColumns', { 'Relation Name': w.table.table, Detail: w.detail === 'full' ? 'Full' : 'Basic' });
        case 'createTable': return node('ShowCreateTable', { 'Relation Name': w.table.table });
        case 'variables': return node('ShowVariables', { Verbose: w.verbose, ...(w.name === null ? {} : { Variable: w.name }) });
        case 'functions': return node('ShowFunctions', w.filter === null ? {} : { Filter: w.filter });
      }
      break;
    }
    case 'unnest': { const names = p.input.schema.qualifiedNames(); return node('Unnest', { ListColumn: list(p.lists.map((l) => `${names[l.index]}|depth=${l.depth}`)), StructColumn: list(p.structs.map((i) => names[i])) }); }
  }
  return node(p.kind);
}
export function pgJsonPlan(p: LogicalPlan): string {
  const go = (n: LogicalPlan): object => ({ ...describe(n), Plans: below(n).map(go), Output: n.schema.fields.map((f) => f.field.name) });
  return JSON.stringify([{ Plan: go(p) }], null, 2);
}
