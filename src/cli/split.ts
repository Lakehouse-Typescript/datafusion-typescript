/* Cuts text into statements. */
/** Where the text ends: whether inside a string or comment, and the ends of its statements. */
function scan(text: string): { readonly ends: readonly number[]; readonly open: boolean } {
  const ends: number[] = [];
  let i = 0;
  while (i < text.length) {
    const c = text[i]!, two = text.slice(i, i + 2);
    if (c === ';') { ends.push(++i); continue; }
    let stop: number;
    if (c === "'" || c === '"' || c === '`') stop = text.indexOf(c, i + 1) + 1;
    else if (two === '--') { stop = text.indexOf('\n', i); if (stop < 0) stop = text.length; }
    else if (two === '/*') {
      let depth = 1, k = i + 2;
      while (depth > 0) {
        const from = text.indexOf('/*', k), to = text.indexOf('*/', k);
        if (to < 0) break;
        if (from >= 0 && from < to) { depth++; k = from + 2; } else { depth--; k = to + 2; }
      }
      stop = depth === 0 ? k : 0;
    } else {
      const tag = c === '$' ? /^\$(?:[A-Za-z_]\w*)?\$/.exec(text.slice(i, i + 64))?.[0] : undefined;
      if (tag === undefined) { i++; continue; }
      const end = text.indexOf(tag, i + tag.length);
      stop = end < 0 ? 0 : end + tag.length;
    }
    if (stop === 0) return { ends, open: true };
    i = stop;
  }
  return { ends, open: false };
}
const blank = (sql: string): boolean => /^\s*;?\s*$/.test(sql.replace(/^(\s|--[^\n]*(\n|$)|\/\*[^]*?\*\/)+/, ''));
/** The statements in a text. Semicolons in strings and comments do not count. */
export function statements(text: string): string[] {
  const { ends } = scan(text), all = [...ends, text.length].map((e, i) => text.slice(i === 0 ? 0 : ends[i - 1], e));
  return all.filter((s) => !blank(s)).map((s) => s.trim());
}
/** Whether the text ends with a semicolon after its last statement, so that it can run. */
export function complete(text: string): boolean {
  const { ends, open } = scan(text), last = ends.at(-1);
  return !open && last !== undefined && blank(text.slice(last));
}
