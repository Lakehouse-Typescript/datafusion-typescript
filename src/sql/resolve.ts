import type { ObjectName, Statement } from './ast.ts';

const TABLE_FIELDS: Partial<Record<Statement['k'], string>> = { describe: 'table', showColumns: 'table', showCreate: 'name', insert: 'table', truncate: 'names', createIndex: 'table', copy: 'source' };
/** Every table a statement may read or change, so that they can be looked up before planning. CTE names are included. */
export function tableNames(s: Statement): ObjectName[] {
  const out: ObjectName[] = [];
  const add = (n: unknown): void => { if (Array.isArray(n) && n.length > 0) (Array.isArray(n[0]) ? n : [n]).forEach((x) => out.push(x as ObjectName)); };
  const todo: unknown[] = [s];
  while (todo.length > 0) {
    const x = todo.pop();
    if (Array.isArray(x)) { for (const y of x) if (y !== null && typeof y === 'object') todo.push(y); continue; }
    const n = x as { readonly k?: string; readonly name?: unknown; readonly args?: unknown };
    if (n.k === 'table' && n.args === null) add(n.name);
    const f = TABLE_FIELDS[n.k as Statement['k']];
    if (f !== undefined) add((x as Record<string, unknown>)[f]);
    for (const v of Object.values(x as object)) if (v !== null && typeof v === 'object') todo.push(v);
  }
  return out;
}
