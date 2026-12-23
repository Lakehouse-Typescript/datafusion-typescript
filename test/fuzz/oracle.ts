/* Talks to a Python process that has the real Apache DataFusion. */
import { type ChildProcess, spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { DataType, Schema } from '../../src/arrow/datatype.ts';
import type { RecordBatch } from '../../src/arrow/batch.ts';
import { IpcStreamReader, IpcWriter, decodeSchemaMessage } from '../../src/datasource/ipc.ts';

export type Settings = Readonly<Record<string, string | number | boolean>>;
export type Answer = { readonly schema: Schema; readonly batches: RecordBatch[] } | { readonly error: string };
export interface TableData { readonly name: string; readonly schema: Schema; readonly partitions: readonly (readonly RecordBatch[])[] }

export function ipcBytes(schema: Schema, batches: readonly RecordBatch[]): Uint8Array {
  const w = new IpcWriter(schema, { format: 'stream' });
  return Buffer.concat([...batches.map((b) => w.encode(b)), w.finish()]);
}
export async function readIpc(bytes: Uint8Array): Promise<{ schema: Schema; batches: RecordBatch[] }> {
  const r = await IpcStreamReader.open((async function* () { yield bytes; })()), batches: RecordBatch[] = [];
  for await (const b of r.batches()) batches.push(b);
  return { schema: r.schema, batches };
}

export class Oracle {
  private child: ChildProcess | null = null;
  private readonly python: string;
  private readonly tables: TableData[];
  private readonly timeout: number;
  private buffer: Buffer[] = [];
  private have = 0;
  private wake: (() => void) | null = null;
  private dead: string | null = null;
  private statements: readonly string[] = [];
  constructor(python: string, tables: readonly TableData[], timeout = 8_000) { this.python = python; this.tables = [...tables]; this.timeout = timeout; }

  private start(): ChildProcess {
    const c = spawn(this.python, ['-I', fileURLToPath(new URL('./oracle.py', import.meta.url))], { stdio: ['pipe', 'pipe', 'ignore'] });
    this.buffer = []; this.have = 0; this.dead = null; this.child = c;
    c.stdout!.on('data', (b: Buffer) => { if (this.child !== c) return; this.buffer.push(b); this.have += b.length; this.wake?.(); });
    c.on('exit', (code, signal) => { if (this.child !== c) return; this.dead ??= `process ended (${signal ?? code})`; this.wake?.(); });
    c.stdin!.on('error', () => {});
    return c;
  }
  private async need(n: number): Promise<Buffer> {
    while (this.have < n) { if (this.dead !== null) throw new Error(this.dead); await new Promise<void>((r) => { this.wake = r; }); this.wake = null; }
    const all = this.buffer.length === 1 ? this.buffer[0]! : Buffer.concat(this.buffer), out = all.subarray(0, n);
    this.buffer = [all.subarray(n)]; this.have -= n;
    return out;
  }
  private async line(): Promise<string> {
    for (;;) {
      if (this.buffer.length > 1) this.buffer = [Buffer.concat(this.buffer)];
      const i = this.buffer[0]?.indexOf(10) ?? -1;
      if (i >= 0) return (await this.need(i + 1)).toString('utf8');
      if (this.dead !== null) throw new Error(this.dead);
      await new Promise<void>((r) => { this.wake = r; }); this.wake = null;
    }
  }
  private async ask(request: object, ...bodies: Uint8Array[]): Promise<{ head: { error?: string; type?: string }; bodies: Buffer[] }> {
    const c = this.child!, timer = setTimeout(() => { this.dead = 'timeout'; c.kill('SIGKILL'); this.wake?.(); }, this.timeout);
    try {
      c.stdin!.write(`${JSON.stringify(request)}\n`);
      for (const b of bodies) c.stdin!.write(b);
      const head = JSON.parse(await this.line()) as { error?: string; type?: string; sizes: number[] }, parts: Buffer[] = [];
      for (const n of head.sizes ?? []) parts.push(Buffer.from(await this.need(n)));
      return { head, bodies: parts };
    } finally { clearTimeout(timer); }
  }
  private async ready(): Promise<void> {
    if (this.child !== null && this.dead === null) return;
    this.start();
    for (const t of this.tables) {
      const parts = t.partitions.map((p) => ipcBytes(t.schema, p)), r = await this.ask({ op: 'table', name: t.name, sizes: parts.map((p) => p.length) }, ...parts);
      if (r.head.error !== undefined) throw new Error(`table ${t.name}: ${r.head.error}`);
    }
    if (this.statements.length > 0) await this.ask({ op: 'setup', sql: this.statements });
  }
  /** Statements that every session runs first, such as those that make external tables. */
  async setup(statements: readonly string[]): Promise<void> { this.statements = statements; if (this.child !== null && this.dead === null) await this.ask({ op: 'setup', sql: statements }); }
  /** Writes a table to a file with pyarrow. */
  async write(name: string, columns: readonly string[], path: string, format: 'parquet' | 'arrow' | 'stream', options: object): Promise<void> {
    await this.ready();
    const { head } = await this.ask({ op: 'write', name, columns, path, format, options });
    if (head.error !== undefined) throw new Error(head.error);
  }
  /** The schema and the statistics of a Parquet file as pyarrow reads them. */
  async describe(path: string): Promise<unknown> {
    await this.ready();
    const { head, bodies } = await this.ask({ op: 'describe', path });
    return head.error ?? JSON.parse(bodies[0]!.toString('utf8'));
  }
  /** Runs a query. Statements in `before` run first. The error of a process that died starts with `!!`. */
  async query(sql: string, cfg: Settings, before: readonly string[] = []): Promise<Answer> {
    await this.ready();
    try {
      const { head, bodies } = await this.ask({ op: 'query', sql, cfg, before });
      if (head.error !== undefined) return { error: (head.type === 'PanicException' ? '!!panic: ' : '') + head.error };
      return { schema: decodeSchemaMessage(bodies[0]!), batches: (await readIpc(bodies[1]!)).batches };
    } catch (e) {
      if (this.dead === null) return { error: `!!unreadable: ${String(e)}` };
      return { error: `!!${this.dead}` };
    }
  }
  /** Forgets views, prepared statements and settings. */
  async reset(): Promise<void> { if (this.child !== null && this.dead === null) await this.ask({ op: 'reset' }); }
  close(): void { const c = this.child; this.child = null; this.dead = 'closed'; c?.kill('SIGKILL'); }
}
