import { configErr } from '../util/errors.ts';
import type { ExplainFormat } from './plan.ts';

const FORMATS = new Set(['indent', 'tree', 'pgjson', 'graphviz']);
export function explainFormat(s: string): ExplainFormat {
  const f = s.toLowerCase();
  if (!FORMATS.has(f)) throw configErr(`Invalid explain format. Expected 'indent', 'tree', 'pgjson' or 'graphviz'. Got '${s}'`);
  return f as ExplainFormat;
}
export function metricLevel(s: string): 'summary' | 'dev' {
  const l = s.trim().toLowerCase();
  if (l !== 'summary' && l !== 'dev') throw configErr(`Invalid explain analyze level. Expected 'summary' or 'dev'. Got '${l}'`);
  return l;
}
export const METRIC_CATEGORIES = ['rows', 'bytes', 'timing', 'uncategorized'] as const;
export type MetricCategory = (typeof METRIC_CATEGORIES)[number];
/** Metric categories to show; null means all of them. */
export function metricCategories(s: string): readonly MetricCategory[] | null {
  const l = s.trim().toLowerCase();
  if (l === 'all') return null;
  if (l === 'none') return [];
  return [...new Set(l.split(',').map((p) => {
    const c = p.trim();
    if (!(METRIC_CATEGORIES as readonly string[]).includes(c)) throw configErr(`Invalid metric category '${c}'. Expected 'rows', 'bytes', 'timing', or 'uncategorized'.`);
    return c as MetricCategory;
  }))];
}
