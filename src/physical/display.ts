// Ported from Apache DataFusion's physical-plan/display.rs and render_tree.rs (Apache-2.0).
/* The forms in which EXPLAIN shows a physical plan. */
import { type Schema, typeToString } from '../arrow/datatype.ts';
import type { ExecutionPlan, TaskContext } from './plan.ts';
import { type MetricCategory, type MetricLevel, MetricSet } from './metrics.ts';
import { type StatisticsOf, statisticsOf, statisticsText } from './statistics.ts';

export interface MetricChoice {
  readonly context: TaskContext;
  /** One value per name, or one per partition as well. */
  readonly full: boolean;
  readonly levels?: readonly MetricLevel[];
  readonly categories?: readonly MetricCategory[] | null;
  readonly names?: readonly string[] | null;
}
export interface PlanTextOptions {
  readonly verbose?: boolean;
  readonly metrics?: MetricChoice | null;
  readonly statistics?: boolean | StatisticsOf;
  readonly schema?: boolean;
}
/** Operators for which it is worth knowing whether some partitions get more rows than others. */
const showsSkew = (p: ExecutionPlan): boolean => /^(Aggregate|Repartition|HashJoin|(Bounded)?WindowAgg)Exec$/.test(p.name) || (p.name === 'DataSourceExec' && p.display('default').includes('file_type=parquet'));
function chosen(p: ExecutionPlan, c: MetricChoice): MetricSet | null {
  const recorded = c.context.recordedFor(p), m = recorded !== null && showsSkew(p) ? recorded.withRowsSkew() : recorded;
  if (m === null) return null;
  const l = m.levels(c.levels ?? ['summary', 'dev']);
  return (c.full ? l.withoutIdle() : l.aggregated().withoutIdle().forDisplay()).categories(c.categories ?? null).named(c.names ?? null);
}
const metricsText = (p: ExecutionPlan, c: MetricChoice): string => `metrics=[${chosen(p, c) ?? ''}]`;
const statsText = (p: ExecutionPlan, of: true | StatisticsOf): string => `statistics=[${statisticsText((of === true ? statisticsOf : of)(p))}]`;
export const schemaText = (s: Schema): string => `[${s.fields.map((f) => `${f.name}:${typeToString(f.type)}${f.nullable ? ';N' : ''}`).join(', ')}]`;
function line(p: ExecutionPlan, o: PlanTextOptions): string {
  let s = p.display(o.verbose === true ? 'verbose' : 'default');
  if (o.metrics) s += `, ${metricsText(p, o.metrics)}`;
  if (o.statistics) s += `, ${statsText(p, o.statistics)}`;
  if (o.schema === true) s += `, schema=${schemaText(p.schema)}`;
  return s;
}
/** One line per operator, indented by depth. */
export function indentText(p: ExecutionPlan, o: PlanTextOptions = {}, depth = 0): string { return `${'  '.repeat(depth)}${line(p, o)}\n${p.children.map((c) => indentText(c, o, depth + 1)).join('')}`; }

const quoted = (s: string): string => `"${s.replaceAll('"', '_')}"`;
export function graphvizText(p: ExecutionPlan, o: PlanTextOptions = {}): string {
  let id = 0, out = '\n// Begin DataFusion GraphViz Plan,\n// display it online here: https://dreampuf.github.io/GraphvizOnline\n\ndigraph {\n';
  const visit = (n: ExecutionPlan, parent: number | null): void => {
    const me = ++id, tip = [o.metrics ? metricsText(n, o.metrics) : '', o.statistics ? statsText(n, o.statistics) : ''].filter((s) => s !== '').join(', ');
    out += `    ${me}[shape=box label=${quoted(n.display('default'))}, tooltip=${quoted(tip)}]\n`;
    if (parent !== null) out += `    ${parent} -> ${me} [arrowhead=none, arrowtail=normal, dir=back]\n`;
    for (const c of n.children) visit(c, me);
  };
  visit(p, null);
  return `${out}}\n// End DataFusion GraphViz Plan\n`;
}
export interface Summary { readonly rows: number | null; readonly duration: string | null }
/** The plan as JSON that PostgreSQL tools can draw. */
export function pgJsonText(p: ExecutionPlan, o: PlanTextOptions & { readonly summary?: Summary } = {}): string {
  const node = (n: ExecutionPlan): object => {
    const out: Record<string, unknown> = { 'Node Type': n.name, Details: n.display('default').replaceAll('\n', ' ').trim() }, extras: [string, unknown][] = [];
    if (o.schema === true || o.verbose === true) out['Output'] = n.schema.names();
    for (const m of (o.metrics ? chosen(n, o.metrics) : null)?.all ?? []) {
      if (m.kind === 'rows') out['Actual Rows'] = m.value;
      else if (m.kind === 'time') out['Actual Total Time'] = m.value / 1e6;
      else { const v = m.kind === 'subset' ? m.value / 1e6 : m.kind === 'pruning' || m.kind === 'ratio' || m.kind === 'start' || m.kind === 'end' ? m.text : m.value, at = extras.findIndex(([k]) => k === m.name); if (at < 0) extras.push([m.name, v]); else extras[at] = [m.name, v]; }
    }
    if (extras.length > 0) out['Extras'] = Object.fromEntries(extras);
    out['Plans'] = n.children.map(node);
    return out;
  };
  const root: Record<string, unknown> = { Plan: node(p) };
  if (o.summary?.rows != null) root['Total Rows'] = o.summary.rows;
  if (o.summary?.duration != null) root['Duration'] = o.summary.duration;
  return JSON.stringify([root], null, 2);
}

const WIDTH = 29, HALF = 14, MAX_LINES = 30;
interface Box { readonly name: string; readonly extra: ReadonlyMap<string, string>; readonly children: number }
/** The plan as boxes joined by lines. `maxWidth` 0 means no limit. */
export function treeText(plan: ExecutionPlan, maxWidth = 240): string {
  const size = (p: ExecutionPlan): [number, number] => p.children.map(size).reduce<[number, number]>(([w, h], [cw, ch], i) => [i === 0 ? cw : w + cw, Math.max(h, ch + 1)], [1, 1]);
  const [width, height] = size(plan), grid = new Map<string, Box>();
  const place = (p: ExecutionPlan, x: number, y: number): number => {
    const extra = new Map<string, string>(), text = p.display('tree');
    if (text !== '') for (const l of text.replace(/\n$/, '').split('\n')) { const i = l.indexOf('='); if (i < 0) extra.set(l, ''); else extra.set(l.slice(0, i), l.slice(i + 1)); }
    grid.set(`${x},${y}`, { name: p.name, extra, children: p.children.length });
    return p.children.length === 0 ? 1 : p.children.reduce((w, c) => w + place(c, x + w, y + 1), 0);
  };
  place(plan, 0, 0);
  const has = (x: number, y: number): boolean => x < width && y < height && grid.has(`${x},${y}`), cut = (x: number): boolean => maxWidth > 0 && x * WIDTH >= maxWidth;
  const adjacent = (x: number, y: number): boolean => { for (let i = x; i < width; i++) if (has(i, y)) return true; return false; };
  /** Whether a line to a child further right passes column `x`. */
  const passes = (x: number, y: number): boolean => {
    let found = 0;
    for (let i = x; i >= 0; i--) {
      if (has(i, y + 1)) found++;
      const n = has(i, y) ? grid.get(`${i},${y}`)! : null;
      if (n !== null) return n.children > 1 && n.children > found;
    }
    return false;
  };
  const sp = (n: number): string => ' '.repeat(n), bar = (n: number): string => '─'.repeat(n);
  let out = '';
  for (let y = 0; y < height; y++) {
    for (let x = 0; x < width && !cut(x); x++) {
      if (has(x, y)) out += `┌${bar(HALF - 1)}${y === 0 ? '─' : '┴'}${bar(HALF - 1)}┐`;
      else if (adjacent(x, y)) out += sp(WIDTH);
    }
    out += '\n';
    const lines = Array.from({ length: width }, (_, x) => (has(x, y) ? boxLines(grid.get(`${x},${y}`)!.extra) : [])), rows = Math.max(...lines.map((l) => l.length)), half = Math.ceil(rows / 2);
    for (let r = 0; r <= rows; r++) {
      for (let x = 0; x < width && !cut(x); x++) {
        const near = adjacent(x, y);
        if (has(x, y)) {
          const n = grid.get(`${x},${y}`)!;
          out += `│${centre(r === 0 ? n.name : lines[x]![r - 1] ?? '', WIDTH - 2)}${r === half && n.children > 1 ? '├' : '│'}`;
        } else if (r === half) {
          const right = passes(x, y);
          if (has(x, y + 1)) out += bar(HALF) + (right ? `┬${bar(HALF)}` : `┐${near ? sp(HALF) : ''}`);
          else if (right) out += bar(WIDTH);
          else if (near) out += sp(WIDTH);
        } else if (r >= half) {
          if (has(x, y + 1)) out += `${sp(HALF)}│${near || passes(x, y) ? sp(HALF) : ''}`;
          else if (near || passes(x, y)) out += sp(WIDTH);
        } else if (near) out += sp(WIDTH);
      }
      out += '\n';
    }
    for (let x = 0; x <= width && !cut(x); x++) {
      if (has(x, y)) out += `└${bar(HALF - 1)}${has(x, y + 1) ? '┬' : '─'}${bar(HALF - 1)}┘`;
      else if (has(x, y + 1)) out += `${sp(HALF)}│${adjacent(x, y) || passes(x, y) ? sp(HALF) : ''}`;
      else if (adjacent(x, y) || passes(x, y)) out += sp(WIDTH);
    }
    out += '\n';
  }
  return out;
}
function centre(s: string, width: number): string {
  const c = [...s];
  if (c.length > width) return `${c.slice(0, width - 3).join('')}...`;
  const total = width - c.length, half = total >> 1;
  return ' '.repeat(half + (total & 1)) + s + ' '.repeat(half);
}
function boxLines(extra: ReadonlyMap<string, string>): string[] {
  if (extra.size === 0) return [];
  let out = ['-'.repeat(WIDTH - 9)], padding = false, wasInline = false;
  for (const [key, raw] of [...extra].sort(([a], [b]) => (a < b ? -1 : 1))) {
    const value = raw.trim(), inline = value !== '' && !value.includes('\n') && [...key].length + [...value].length + 2 < WIDTH - 7;
    const text = value === '' ? key : inline ? `${key}: ${value}` : `${key}:\n${value}`;
    if (padding && !(inline && wasInline)) out.push('');
    let parts = text.split('\n');
    if (parts.length > MAX_LINES) parts = [...parts.slice(0, MAX_LINES / 2), '...', ...parts.slice(parts.length - MAX_LINES / 2)];
    for (const p of parts) wrap(p, out);
    if (out.length > MAX_LINES) out = [...out.slice(0, MAX_LINES), '...'];
    padding = true;
    wasInline = inline;
  }
  return out;
}
function wrap(s: string, out: string[]): void {
  const c = [...s];
  let at = 0, start = 0, width = 0, split = 0;
  while (at < c.length) {
    if (width + 1 > WIDTH - 2) {
      if (start + 8 > split) split = at;
      out.push(c.slice(start, split).join(''));
      width = at - split;
      start = at = split;
    }
    if (!/[0-9A-Za-z_]/.test(c[at]!)) split = at;
    at++;
    width++;
  }
  if (c.length > start) out.push(c.slice(start).join(''));
}
