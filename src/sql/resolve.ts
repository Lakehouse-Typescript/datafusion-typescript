import type { Ident, ObjectName, Query, Statement } from './ast.ts';

const TABLE_FIELDS: Partial<Record<Statement['k'], string>> = { describe: 'table', showColumns: 'table', showCreate: 'name', insert: 'table', truncate: 'names', createIndex: 'table', copy: 'source' };
interface Scope { readonly name: string; readonly outer: Scope | null }

/** Every table a statement may read or change, so that they can be looked up before planning. Names of CTEs are left out where they hide a table. */
export function tableNames(s: Statement, fold: (i: Ident) => string): ObjectName[] {
  const out: ObjectName[] = [], todo: [node: unknown, scope: Scope | null][] = [[s, null]];
  const hidden = (n: ObjectName, scope: Scope | null): boolean => {
    if (scope === null || n.length !== 1) return false;
    const name = fold(n[0]!);
    for (let at: Scope | null = scope; at !== null; at = at.outer) if (at.name === name) return true;
    return false;
  };
  const add = (n: unknown, scope: Scope | null): void => { if (Array.isArray(n) && n.length > 0) for (const x of (Array.isArray(n[0]) ? n : [n]) as ObjectName[]) if (!hidden(x, scope)) out.push(x); };
  for (let next = todo.pop(); next !== undefined; next = todo.pop()) {
    const [x, scope] = next, push = (v: unknown, at: Scope | null): void => { if (v !== null && typeof v === 'object') todo.push([v, at]); };
    if (Array.isArray(x)) { for (const y of x) push(y, scope); continue; }
    const n = x as { readonly k?: string; readonly name?: unknown; readonly args?: unknown };
    if (n.k === 'fullQuery' && (x as Query).ctes.length > 0) {
      const { ctes, recursive, ...rest } = x as Query;
      let inner = scope;
      // A CTE that is not recursive may read a table of its own name.
      for (const c of ctes) { if (!recursive) push(c.query, inner); inner = { name: fold(c.name), outer: inner }; }
      if (recursive) for (const c of ctes) push(c.query, inner);
      for (const v of Object.values(rest)) push(v, inner);
      continue;
    }
    if (n.k === 'table' && n.args === null) add(n.name, scope);
    const f = TABLE_FIELDS[n.k as Statement['k']];
    if (f !== undefined) add((x as Record<string, unknown>)[f], scope);
    for (const v of Object.values(x as object)) push(v, scope);
  }
  return out;
}
