/* Reads sqllogictest files as Apache DataFusion writes them. */
import { globSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

export interface SltRecord {
  readonly file: string;
  readonly line: number;
  readonly kind: 'statement' | 'query' | 'control' | 'system';
  readonly sql: string;
  /** Column types of a query, such as `IIT`. */
  readonly types: string;
  readonly sort: 'nosort' | 'rowsort' | 'valuesort';
  readonly label: string;
  /** Regular expression a failure must match; '' accepts any. Null when success is expected. */
  readonly error: string | null;
  /** Whole message expected, from a `----` block. */
  readonly errorText: string | null;
  readonly count: number | null;
  readonly results: readonly string[];
  /** Whether `results` has one value per line, not one row. */
  readonly valuewise: boolean;
  readonly connection: string;
  /** For `control`: the words of the line. */
  readonly words: readonly string[];
}

export function parseSlt(file: string, text: string = readFileSync(file, 'utf8')): SltRecord[] {
  const lines = text.split('\n'), out: SltRecord[] = [];
  let i = 0, skip = false, connection = 'default', valuewise = false;
  const base = { types: '', sort: 'nosort' as const, label: '', error: null, errorText: null, count: null, results: [], valuewise: false, words: [] };
  const sqlLines = (): string => { const s: string[] = i < lines.length ? [lines[i++]!] : []; while (i < lines.length && lines[i]!.trim() !== '' && lines[i] !== '----') s.push(lines[i++]!); return s.join('\n'); };
  /** Message lines after `----`, up to two blank lines. */
  const errorBlock = (): string | null => {
    if (lines[i] !== '----') return null;
    i++;
    const s: string[] = [];
    while (i < lines.length && !(lines[i]!.trim() === '' && (lines[i + 1] ?? '').trim() === '')) s.push(lines[i++]!);
    return s.join('\n').trim();
  };
  while (i < lines.length) {
    const line = i + 1, raw = lines[i++]!, t = raw.trim();
    if (t === '' || t.startsWith('#')) { const m = /^# configMatrix:\s*(.*)$/.exec(t); if (m) out.push({ ...base, file, line, kind: 'control', sql: '', connection, words: ['configMatrix', m[1]!] }); continue; }
    const words = t.split(/\s+/), w = words[0]!;
    const add = (r: Partial<SltRecord> & { kind: SltRecord['kind']; sql: string }): void => { if (!skip) out.push({ ...base, valuewise, file, line, connection, ...r }); skip = false; connection = 'default'; };
    if (w === 'halt') break;
    else if (w === 'skipif') { if (words[1] === 'Datafusion' || words[1] === 'datafusion') skip = true; }
    else if (w === 'onlyif') { if (words[1]?.toLowerCase() !== 'datafusion') skip = true; }
    else if (w === 'connection') connection = words[1]!;
    else if (w === 'include') {
      for (const f of globSync(join(dirname(file), words[1]!)).sort()) out.push(...parseSlt(f));
    } else if (w === 'statement') {
      if (words[1] === 'error') {
        const error = t.slice(t.indexOf('error') + 5).trim(), sql = sqlLines(), errorText = errorBlock();
        add({ kind: 'statement', sql, error, errorText });
      } else { const count = words[1] === 'count' ? Number(words[2]) : null, sql = sqlLines(); if (lines[i] === '----') errorBlock(); add({ kind: 'statement', sql, count }); }
    } else if (w === 'query') {
      if (words[1] === 'error') { const error = t.slice(t.indexOf('error') + 5).trim(), sql = sqlLines(); add({ kind: 'query', sql, error, errorText: errorBlock() }); continue; }
      const sql = sqlLines(), results: string[] = [];
      if (lines[i] === '----') { i++; while (i < lines.length && lines[i] !== '') results.push(lines[i++]!); }
      const sort = words.slice(2).find((x) => x === 'rowsort' || x === 'valuesort') as 'rowsort' | undefined;
      add({ kind: 'query', sql, types: words[1] ?? '', sort: sort ?? 'nosort', label: words.slice(2).filter((x) => !/sort$/.test(x)).join(' '), results });
    } else if (w === 'system') { const sql = sqlLines(); add({ kind: 'system', sql }); }
    else if (['control', 'hash-threshold', 'subtest', 'let', 'sleep', 'retry'].includes(w)) {
      if (words[1] === 'resultmode') valuewise = words[2] === 'valuewise';
      out.push({ ...base, file, line, kind: 'control', sql: '', connection, words });
    }
    else throw new Error(`${file}:${line}: unknown record ${t}`);
  }
  return out;
}
