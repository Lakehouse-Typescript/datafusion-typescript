/* The prompt in a terminal. */
import { appendFileSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { type Interface, createInterface } from 'node:readline';
import type { Shell } from './shell.ts';

const HISTORY = join(homedir(), '.datafusion_ts_history');
const KEPT = 1000;
const WORDS = 'ALL ANALYZE AND AS ASC BETWEEN BY CASE CAST COPY CREATE CROSS DELETE DESC DESCRIBE DISTINCT DROP ELSE END EXCEPT EXISTS EXPLAIN EXTERNAL FROM FULL GROUP HAVING IN INNER INSERT INTERSECT INTO IS JOIN LEFT LIKE LIMIT LOCATION NOT NULL OFFSET ON OPTIONS OR ORDER OVER PARTITION PARTITIONED QUALIFY RIGHT SELECT SET SHOW STORED TABLE TABLES THEN UNION UPDATE USING VALUES VIEW WHEN WHERE WINDOW WITH'.split(' ');

function savedHistory(): string[] { try { return readFileSync(HISTORY, 'utf8').split('\n').filter((l) => l !== '').slice(-KEPT).reverse(); } catch { return []; } }
/** File names that a path which was begun can become. */
function files(begun: string): string[] {
  const at = begun.lastIndexOf('/') + 1, dir = begun.slice(0, at), start = begun.slice(at);
  try { return readdirSync(dir === '' ? '.' : dir, { withFileTypes: true }).filter((e) => e.name.startsWith(start) && (start !== '' || !e.name.startsWith('.'))).map((e) => `${dir}${e.name}${e.isDirectory() ? '/' : "'"}`); } catch { return []; }
}
async function completions(shell: Shell, line: string): Promise<[string[], string]> {
  const path = /'([^']*)$/.exec(line), quotes = line.split("'").length - 1;
  if (path !== null && quotes % 2 === 1) return [files(path[1]!), path[1]!];
  const word = /[\w.]*$/.exec(line)![0];
  if (word === '') return [[], ''];
  const tables = await shell.ctx.tableNames().catch((): string[] => []), upper = word.toUpperCase();
  return [[...tables.filter((t) => t.startsWith(word)), ...WORDS.filter((w) => w.startsWith(upper)).map((w) => (word === upper ? w : w.toLowerCase()))], word];
}

/** Reads lines from a terminal until `\q` or Ctrl-D. Ctrl-C stops the running query, or clears what was typed. */
export function prompt(shell: Shell): Promise<void> {
  let history: string[] = savedHistory(), typed: string[] = [];
  const rl: Interface = createInterface({ input: process.stdin, output: process.stdout, terminal: true, prompt: '> ', history: [...history], historySize: KEPT, completer: (line: string, done: (e: Error | null, r: [string[], string]) => void) => { completions(shell, line).then((r) => { done(null, r); }, () => { done(null, [[], line]); }); } });
  rl.on('history', (h: string[]) => { history = h; });
  const ask = (): void => { rl.setPrompt(shell.waiting ? '. ' : '> '); rl.prompt(); };
  /** Makes one entry of the lines of a statement. */
  const remember = (): void => {
    const one = typed.map((l) => l.trim()).filter((l) => l !== '').join(' ');
    if (typed.length > 1 && !typed.some((l) => l.includes('--'))) { let n = typed.filter((l) => l.trim() !== '').length; while (n-- > 0 && history.length > 0 && typed.includes(history[0]!)) history.shift(); history.unshift(one); }
    typed = [];
    if (one !== '') try { appendFileSync(HISTORY, `${one}\n`, { mode: 0o600 }); } catch { /* a history that cannot be kept is no reason to stop */ }
  };
  return new Promise((resolve) => {
    let last: Promise<void> = Promise.resolve();
    rl.on('line', (line) => {
      last = last.then(async () => {
        if (shell.done) return;
        typed.push(line);
        await shell.line(line);
        if (!shell.waiting) remember();
        if (shell.done) rl.close(); else ask();
      });
    });
    rl.on('SIGINT', () => { process.stdout.write('^C\n'); if (shell.cancel()) return; shell.forget(); typed = []; rl.write(null, { ctrl: true, name: 'e' }); rl.write(null, { ctrl: true, name: 'u' }); ask(); });
    rl.on('close', () => {
      if (!shell.done) process.stdout.write('\\q\n');
      shell.done = true;
      shell.cancel();
      const kept = savedHistory();
      try { if (kept.length === KEPT) writeFileSync(HISTORY, `${kept.reverse().join('\n')}\n`, { mode: 0o600 }); } catch { /* see above */ }
      void last.then(resolve);
    });
    ask();
  });
}
