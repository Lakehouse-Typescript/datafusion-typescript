/*
 * Random queries, answered here in several ways and by the real engine. They need a Python with `datafusion` 56 and `pyarrow`:
 *
 *   DATAFUSION_PYTHON=/path/to/python node --test test/fuzz/queries.test.ts
 *
 * SEEDS=5000-6000 chooses other queries, and WORLD=2 other rows for their tables. A failure names the seed and the query.
 */
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { python } from '../support/oracle.ts';
import { Gen } from './gen.ts';
import { Oracle, type Settings } from './oracle.ts';
import { Ours, examine } from './run.ts';
import { makeTables } from './tables.ts';

const [from = 0, to = 0] = (process.env.SEEDS ?? '1-150').split('-').map(Number);
test(`random queries ${from} to ${to}`, { skip: python === '' && 'set DATAFUSION_PYTHON to compare' }, async (t) => {
  const tables = makeTables(Number(process.env.WORLD ?? 1)), real = new Oracle(python, tables), engines = new Map<string, Ours>(), failures: string[] = [];
  const ours = (c: Settings): Ours => { const k = JSON.stringify(c), known = engines.get(k), o = known ?? new Ours(tables, c); if (known === undefined) engines.set(k, o); return o; };
  let rows = 0, errors = 0, varying = 0;
  try {
    for (let seed = from; seed <= to; seed++) {
      const q = new Gen(seed, tables).make(), { theirs, found, varies } = await examine(real, ours, q);
      if (varies) varying++; else if ('error' in theirs) errors++; else rows++;
      const wrong = found.filter((f) => f.kind !== 'float'); // sums of floats depend on the order of the partitions
      if (wrong.length > 0) failures.push(`seed ${seed}: ${wrong[0]!.kind} with settings ${wrong.map((f) => f.cfg)}\n${[...q.before, q.sql].join(';\n')}\n${wrong[0]!.detail}`);
    }
  } finally { real.close(); }
  t.diagnostic(`${rows} queries with rows and ${errors} with errors compared; the real engine itself is not certain about ${varying}`);
  assert.equal(failures.join('\n\n'), '');
});
