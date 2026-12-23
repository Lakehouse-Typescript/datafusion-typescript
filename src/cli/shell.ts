/* Runs the statements and commands of the command line. */
import { readFileSync } from 'node:fs';
import { type SessionContext, DataFusionError } from '../index.ts';
import { MemorySink, MemorySource, type ByteSource } from '../datasource/source.ts';
import type { FileInfo, FileStore } from '../datasource/store.ts';
import { Engine } from '../session/engine.ts';
import type { Statement } from '../sql/ast.ts';
import { execErr } from '../util/errors.ts';
import { OUTPUT_FORMATS, type OutputFormat, outputFormat } from './args.ts';
import { SYNTAX } from './help.ts';
import { printer } from './print.ts';
import { complete, statements } from './split.ts';

export interface Output { write(text: string | Uint8Array): Promise<void>; error(text: string): Promise<void> }
export interface ShellOptions { readonly format: OutputFormat; readonly quiet: boolean; readonly maxRows: number | null; /** Reads standard input as a table, or null when it holds the statements. */ readonly stdin: (() => Promise<Uint8Array>) | null }

const COMMANDS: readonly (readonly [string, string])[] = [
  ['\\d', 'list tables'], ['\\d name', 'describe table'], ['\\q', 'quit'], ['\\?', 'help'], ['\\i filename', 'reads input from the specified filename'], ['\\h', 'statement list'], ['\\h name', 'syntax of a statement or function'],
  ['\\quiet (true|false)?', 'print or set quiet mode'], ['\\pset [NAME [VALUE]]', 'set table output option\n(format)'],
];
const STDIN = new Set(['/dev/stdin', '/dev/fd/0', '/proc/self/fd/0']);
const YES: Readonly<Record<string, boolean>> = { true: true, t: true, yes: true, y: true, on: true, false: false, f: false, no: false, n: false, off: false };
const quoted = (s: string): string => `'${s.replaceAll("'", "''")}'`;

/** Standard input as the only file of a store. It is read once and kept. */
class StdinStore implements FileStore {
  private readonly read: () => Promise<Uint8Array>;
  private bytes: Promise<Uint8Array> | null = null;
  constructor(read: () => Promise<Uint8Array>) { this.read = read; }
  private all(): Promise<Uint8Array> { return (this.bytes ??= this.read()); }
  async info(path: string): Promise<FileInfo> { return { path, size: (await this.all()).length, modified: 0 }; }
  async list(): Promise<FileInfo[]> { return []; }
  async open(): Promise<ByteSource> { return new MemorySource(await this.all()); }
  create(): MemorySink { throw execErr('Standard input cannot be written to'); }
}

export class Shell {
  readonly ctx: SessionContext;
  private readonly engine: Engine;
  private readonly out: Output;
  private readonly maxRows: number | null;
  private readonly stdin: ShellOptions['stdin'];
  private format: OutputFormat;
  private quiet: boolean;
  private pending = '';
  private running: AbortController | null = null;
  /** Whether `\q` was read. */
  done = false;
  /** Whether a statement or command failed. */
  failed = false;
  constructor(ctx: SessionContext, out: Output, options: ShellOptions) {
    this.ctx = ctx; this.engine = new Engine(ctx.state); this.out = out; this.format = options.format; this.quiet = options.quiet; this.maxRows = options.maxRows; this.stdin = options.stdin;
    if (options.stdin !== null) ctx.registerStore('stdin://', new StdinStore(options.stdin));
  }
  /** Stops the statement that is running. Returns whether there was one. */
  cancel(): boolean { const { running } = this; running?.abort(new DataFusionError('CANCELLED', 'The query was cancelled')); return running !== null; }
  /** Whether a statement was begun and not ended yet. */
  get waiting(): boolean { return this.pending !== ''; }
  /** Forgets the statement that was begun. */
  forget(): void { this.pending = ''; }

  /** Runs all statements in a text. The first error ends it. */
  async execute(sql: string): Promise<void> { for (const s of this.ctx.state.parse(sql)) await this.statement(s); }
  private async statement(s: Statement): Promise<void> {
    const { engine, ctx } = this, start = performance.now(), abort = (this.running = new AbortController());
    try {
      const plan = await engine.sql(s.k === 'createExternalTable' ? this.fromStdin(s) : s), physical = await engine.physical(plan), all = plan.kind === 'explain' || plan.kind === 'analyze' || s.k === 'showVariable' ? null : this.maxRows;
      const endless = physical.isUnbounded, format = this.format === 'automatic' && endless ? 'csv' : this.format, table = format === 'automatic' || format === 'table';
      if (endless && (table || physical.properties.emission === 'final')) {
        throw new DataFusionError('PLAN', table ? 'The rows of this query never end, so they cannot be printed as a table. Choose another format, such as csv' : 'The given query can generate a valid result only once the source finishes, but the source is unbounded');
      }
      const print = printer(format, physical.schema, ctx.state.config, all, (t) => this.out.write(t));
      let rows = 0;
      for await (const b of engine.stream(physical, { signal: abort.signal })) { rows += b.numRows; await print.add(b); }
      await print.end();
      if (!this.quiet) await this.out.write(`${rows} row(s) fetched. ${table && all !== null && all < rows ? `(First ${all} displayed. Use --maxrows to adjust)` : ''}\nElapsed ${((performance.now() - start) / 1000).toFixed(3)} seconds.\n\n`);
    } finally { this.running = null; }
  }
  private fromStdin(s: Statement & { readonly k: 'createExternalTable' }): Statement {
    if (!s.locations.some((l) => STDIN.has(l))) return s;
    if (this.stdin === null) throw execErr("Standard input holds the statements, so it cannot be a table too. Give the statements with '-c' or '-f'");
    const ending = s.fileType.toLowerCase();
    return { ...s, locations: s.locations.map((l) => (STDIN.has(l) ? `stdin:///stdin.${ending}` : l)) };
  }
  /** Runs statements of a text one by one. Errors are printed, and the next statement runs. */
  private async each(sql: string): Promise<void> { for (const s of statements(sql)) await this.attempt(() => this.execute(s)); }
  private async attempt(f: () => Promise<void>): Promise<void> { try { await f(); } catch (e) { this.failed = true; await this.out.error(`${errorText(e)}\n`); } }

  /** Takes one line of input. Statements run when their semicolon has come, commands at once. */
  async line(text: string): Promise<void> {
    if (this.pending === '' && text.startsWith('\\')) { await this.attempt(() => this.command(text)); return; }
    this.pending += `${text}\n`;
    if (text.includes(';') && complete(this.pending)) { const sql = this.pending; this.pending = ''; await this.each(sql); } else if (statements(this.pending).length === 0 && !this.pending.includes('/*')) this.pending = '';
  }
  /** Runs what is left when the input ends. */
  async end(): Promise<void> { const sql = this.pending; this.pending = ''; await this.each(sql); }
  /** Runs a file with statements and commands. */
  async file(path: string): Promise<void> {
    let text: string;
    try { text = path === '-' || STDIN.has(path) ? readFileSync(0, 'utf8') : readFileSync(path, 'utf8'); } catch (e) { throw execErr(`Error opening ${JSON.stringify(path)} ${(e as Error).message}`); }
    const before = this.pending;
    this.pending = '';
    for (const l of text.split(/\r?\n/)) { if (l.startsWith('#!')) continue; await this.line(l); if (this.done) break; }
    await this.end();
    this.pending = before;
  }

  private async say(text: string): Promise<void> { await this.out.write(`${text}\n`); }
  private async rows(columns: Readonly<Record<string, readonly string[]>>): Promise<void> { await this.say(await this.ctx.fromColumns(columns).toText(1000)); }
  private async command(line: string): Promise<void> {
    const [name, ...rest] = line.slice(1).trim().split(/\s+/), arg = rest.length === 0 ? null : rest.join(' ');
    switch (name) {
      case 'q': if (arg === null) { this.done = true; return; } break;
      case 'd': return this.execute(arg === null ? 'SHOW TABLES' : `SHOW COLUMNS FROM ${arg}`);
      case '?': if (arg === null) return this.rows({ Command: COMMANDS.map(([c]) => c), Description: COMMANDS.map(([, d]) => d) }); break;
      case 'i': if (arg === null) throw execErr('Required filename argument is missing'); return this.file(arg);
      case 'h': return arg === null ? this.rows({ Statement: Object.keys(SYNTAX) }) : this.help(arg);
      case 'quiet': {
        const to = arg === null ? this.quiet : YES[arg];
        if (to === undefined) break;
        this.quiet = to;
        return this.say(`Quiet mode ${arg === null ? 'is' : 'set to'} ${to}`);
      }
      case 'pset': {
        if (arg === null) return this.say(`Output format is ${this.format}.`);
        if (rest[0] !== 'format' || rest.length !== 2) break;
        const to = outputFormat(rest[1]!);
        if (to === null) throw execErr(`${JSON.stringify(rest[1])} is not a valid format type [possible values: ${OUTPUT_FORMATS.join(', ')}]`);
        this.format = to;
        return this.say(`Output format is ${to}.`);
      }
      default:
    }
    await this.out.error(`'${line.trim()}' is not a valid command, you can use '\\?' to see all commands\n`);
  }
  private async help(what: string): Promise<void> {
    const text = SYNTAX[what.toUpperCase()];
    if (text !== undefined) return this.say(text);
    const found = await this.ctx.sql<{ description: string | null; syntax_example: string | null }>(`SHOW FUNCTIONS LIKE ${quoted(what.toLowerCase().replaceAll(/[%_]/g, '\\$&'))}`).toRows(), f = found[0];
    if (f === undefined) throw execErr(`${what} is not a supported function`);
    return this.say([f.syntax_example, f.description].filter((x) => x !== null && x !== '').join('\n\n') || what);
  }
}
/** An error for people to read. Those the engine did not expect come with the place they are from. */
export const errorText = (e: unknown): string => (e instanceof DataFusionError ? e.message : e instanceof Error ? e.stack ?? e.message : String(e));
