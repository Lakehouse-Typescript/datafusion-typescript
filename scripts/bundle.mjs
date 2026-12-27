import { build } from 'esbuild';

// Build the public entries together so a RecordBatch or memory pool shared
// across subpaths keeps its identity. The pool resolves worker.js beside it.
await build({
  entryPoints: [
    'src/index.ts', 'src/arrow/index.ts', 'src/engine.ts', 'src/files.ts',
    'src/error-catalog.ts',
    'src/cli/main.ts', 'src/exec/parallel/pool.ts', 'src/exec/parallel/worker.ts',
  ],
  outbase: 'src',
  outdir: 'dist',
  chunkNames: 'exec/parallel/chunk-[hash]',
  bundle: true,
  splitting: true,
  format: 'esm',
  platform: 'node',
  target: 'node22',
});
