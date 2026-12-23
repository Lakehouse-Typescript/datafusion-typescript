// Ported from Apache DataFusion's expr/expr.rs (Apache-2.0).
/* Expressions the way people write them, without types or casts. Tree-shaped plans show them. */
import type { Expr } from './expr.ts';
import { scalarText } from './expr.ts';

const list = (es: readonly Expr[]): string => es.map(sqlDisplay).join(', ');
const IS = { isNull: 'IS NULL', isNotNull: 'IS NOT NULL', isUnknown: 'IS UNKNOWN', isNotUnknown: 'IS NOT UNKNOWN', isTrue: 'IS TRUE', isFalse: 'IS FALSE', isNotTrue: 'IS NOT TRUE', isNotFalse: 'IS NOT FALSE' } as const;

export function sqlDisplay(e: Expr): string {
  switch (e.kind) {
    case 'literal': return scalarText(e.value);
    case 'alias': return e.name;
    case 'between': return `${sqlDisplay(e.expr)} ${e.negated ? 'NOT ' : ''}BETWEEN ${sqlDisplay(e.low)} AND ${sqlDisplay(e.high)}`;
    case 'binary': return `${sqlDisplay(e.left)} ${e.op} ${sqlDisplay(e.right)}`;
    case 'case': return `CASE ${e.operand ? `${sqlDisplay(e.operand)} ` : ''}${e.branches.map(([w, t]) => `WHEN ${sqlDisplay(w)} THEN ${sqlDisplay(t)} `).join('')}${e.otherwise ? `ELSE ${sqlDisplay(e.otherwise)} ` : ''}END`;
    case 'cast': return sqlDisplay(e.expr);
    case 'inList': return `${sqlDisplay(e.expr)}${e.negated ? ' NOT' : ''} IN ${list(e.list)}`;
    case 'groupingSet': return e.type === 'GROUPING SETS' ? `GROUPING SETS (${e.sets.map((s) => `(${list(s)})`).join('')})` : `ROLLUP (${list(e.sets[0]!)})`;
    case 'unary': return e.op === 'not' ? `NOT ${sqlDisplay(e.expr)}` : e.op === 'negative' ? `(- ${sqlDisplay(e.expr)})` : `${sqlDisplay(e.expr)} ${IS[e.op]}`;
    case 'like': return `${sqlDisplay(e.expr)} ${e.negated ? 'NOT ' : ''}${e.similar ? 'SIMILAR TO' : e.caseInsensitive ? 'ILIKE' : 'LIKE'} ${sqlDisplay(e.pattern)}${e.escape === null ? '' : ` CHAR '${e.escape}'`}`;
    case 'unnest': return `${e.outer ? 'UNNEST_OUTER' : 'UNNEST'}(${sqlDisplay(e.expr)})`;
    case 'lambda': return `(${e.params.join(', ')}) -> ${e.body.outName}`;
    case 'aggregate': return `${e.func.name}(${e.distinct ? 'DISTINCT ' : ''}${list(e.args)})${e.nullTreatment ? ` ${e.nullTreatment}` : ''}${e.filter ? ` FILTER (WHERE ${e.filter})` : ''}${e.orderBy.length > 0 ? ` ORDER BY [${e.orderBy.join(', ')}]` : ''}`;
    default: return e.toString();
  }
}
