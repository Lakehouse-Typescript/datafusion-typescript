/* Compiles wasm/kernels.ts into src/util/wasm-code.ts. Run with `npm run wasm`. */
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const root = join(import.meta.dirname, '..'), dir = mkdtempSync(join(tmpdir(), 'wasm-')), out = join(dir, 'kernels.wasm');
try {
  execFileSync(process.execPath, [join(root, 'node_modules/assemblyscript/bin/asc.js'), 'wasm/kernels.ts', '-O3', '--enable', 'simd', '--enable', 'bulk-memory', '--runtime', 'stub', '--importMemory', '--noAssert', '-o', out], { cwd: root, stdio: 'inherit' });
  const code = `/* Made from wasm/kernels.ts by scripts/wasm.ts. */\nexport const WASM = '${readFileSync(out).toString('base64')}';\n`;
  if (process.argv[2] === '--print') process.stdout.write(code); else writeFileSync(join(root, 'src/util/wasm-code.ts'), code);
} finally { rmSync(dir, { recursive: true, force: true }); }
