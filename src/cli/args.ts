/* The options of the command line. */
import { MOST_THREADS } from '../exec/parallel/pool.ts';
export type OutputFormat = 'csv' | 'tsv' | 'table' | 'json' | 'nd-json' | 'automatic';
export const OUTPUT_FORMATS: readonly OutputFormat[] = ['csv', 'tsv', 'table', 'json', 'nd-json', 'automatic'];
export interface CliOptions {
  readonly dataPath: string | null;
  readonly batchSize: number | null;
  readonly commands: readonly string[];
  readonly files: readonly string[];
  /** Files that run before the prompt appears, or null for the one in the home folder. */
  readonly startup: readonly string[] | null;
  readonly memoryLimit: string | null;
  readonly memoryPool: 'greedy' | 'fair';
  readonly topMemoryConsumers: number;
  readonly diskLimit: string | null;
  readonly format: OutputFormat;
  readonly quiet: boolean;
  /** Rows printed of a table, or null for all. */
  readonly maxRows: number | null;
  readonly spark: boolean;
  readonly threads: number | 'auto';
}
/** Something is wrong with the options. */
export class UsageError extends Error { override readonly name = 'UsageError'; }

interface Option { readonly long: string; readonly short?: string; readonly value?: string; /** Takes the values up to the next option. */ readonly many?: boolean; readonly help: string }
const OPTIONS: readonly Option[] = [
  { long: 'command', short: 'c', value: 'SQL', many: true, help: 'Run these statements, then exit' },
  { long: 'file', short: 'f', value: 'FILE', many: true, help: 'Run the statements in these files, then exit' },
  { long: 'rc', short: 'r', value: 'FILE', many: true, help: 'Run these files at the start instead of ~/.datafusionrc' },
  { long: 'format', value: 'FORMAT', help: `How results are printed: ${OUTPUT_FORMATS.join(', ')} [default: automatic]` },
  { long: 'maxrows', value: 'N', help: "Rows shown of each table, or 'inf' for all [default: 40]" },
  { long: 'quiet', short: 'q', help: 'Print results and nothing else' },
  { long: 'data-path', short: 'p', value: 'DIR', help: 'Folder that file names start from [default: the current one]' },
  { long: 'batch-size', short: 'b', value: 'N', help: 'Rows in a batch' },
  { long: 'memory-limit', short: 'm', value: 'SIZE', help: "Memory for queries, such as '10g' [default: no limit]" },
  { long: 'mem-pool-type', value: 'TYPE', help: 'How memory is divided: greedy or fair [default: greedy]' },
  { long: 'top-memory-consumers', value: 'N', help: 'Largest users of memory to name when it runs out, 0 for none [default: 3]' },
  { long: 'disk-limit', short: 'd', value: 'SIZE', help: "Disk space for queries that do not fit in memory, such as '10g' [default: 100g]" },
  { long: 'threads', short: 't', value: 'N', help: "Worker threads that run queries, or 'auto' for one per core [default: 1]" },
  { long: 'spark', help: 'Use the SQL dialect and the functions of Apache Spark' },
  { long: 'help', short: 'h', help: 'Show this help' },
  { long: 'version', short: 'V', help: 'Print the installed version' },
];
export function usage(program = 'datafusion'): string {
  const names = OPTIONS.map((o) => `  ${o.short === undefined ? '    ' : `-${o.short}, `}--${o.long}${o.value === undefined ? '' : ` <${o.value}>${o.many ? '...' : ''}`}`), width = Math.max(...names.map((n) => n.length));
  return `SQL on CSV, JSON, Parquet, Arrow and Avro files.\n\nUsage: ${program} [OPTIONS]\n\nWithout -c or -f it reads statements from the terminal or from standard input.\n\nOptions:\n${names.map((n, i) => `${n.padEnd(width)}  ${OPTIONS[i]!.help}`).join('\n')}\n\nExample:\n  ${program} -q --format json -c "SELECT 1 AS id"\n`;
}

const UNITS: Readonly<Record<string, number>> = { '': 0, b: 0, k: 1, kb: 1, m: 2, mb: 2, g: 3, gb: 3, t: 4, tb: 4 };
/** `10g`, `512mb` or a number of bytes, as a number of bytes. */
export function byteSize(text: string, what: string): string {
  const m = /^\s*(\d+)\s*([a-z]*)\s*$/i.exec(text), unit = m === null ? undefined : UNITS[m[2]!.toLowerCase()];
  if (m === null || unit === undefined) throw new UsageError(`Invalid ${what} '${text}'`);
  const n = Number(m[1]) * 1024 ** unit;
  if (!Number.isSafeInteger(n)) throw new UsageError(`${what[0]!.toUpperCase()}${what.slice(1)} '${text}' is too large`);
  return String(n);
}
/** Rows to print, or null for all. */
export function rowLimit(text: string): number | null {
  if (/^(inf|infinite|none)$/i.test(text)) return null;
  if (!/^\d+$/.test(text)) throw new UsageError(`Invalid maxrows ${text}. Valid inputs are natural numbers or 'none', 'inf', or 'infinite' for no limit.`);
  return Number(text);
}
/** Worker threads for queries. */
function threads(text: string | null): number | 'auto' {
  if (text === null) return 1;
  if (text.toLowerCase() === 'auto') return 'auto';
  if (!/^\d+$/.test(text) || Number(text) < 1 || Number(text) > MOST_THREADS) throw new UsageError(`Invalid threads '${text}'. Valid inputs are 'auto' and whole numbers from 1 to ${MOST_THREADS}.`);
  return Number(text);
}
export function outputFormat(text: string): OutputFormat | null { const f = text.toLowerCase(); return OUTPUT_FORMATS.find((x) => x === f) ?? null; }

export function parseArgs(args: readonly string[]): CliOptions | 'help' | 'version' {
  const given = new Map<string, string[]>();
  let i = 0;
  while (i < args.length) {
    let arg = args[i++]!, value: string | null = null, o: Option | undefined;
    if (arg.startsWith('--')) {
      const at = arg.indexOf('=');
      if (at > 0) { value = arg.slice(at + 1); arg = arg.slice(0, at); }
      o = OPTIONS.find((x) => `--${x.long}` === arg);
    } else if (/^-[^-]/.test(arg)) {
      o = OPTIONS.find((x) => x.short === arg[1]);
      if (o !== undefined && arg.length > 2) { if (o.value === undefined && arg[2] !== '=') { args = [...args.slice(0, i), `-${arg.slice(2)}`, ...args.slice(i)]; } else value = arg.slice(arg[2] === '=' ? 3 : 2); arg = arg.slice(0, 2); }
    }
    if (o === undefined) throw new UsageError(`unexpected argument '${arg}' found`);
    if (o.value === undefined) {
      if (value !== null) throw new UsageError(`unexpected value '${value}' for '--${o.long}'`);
      if (o.long === 'help' || o.long === 'version') return o.long;
      given.set(o.long, []);
      continue;
    }
    const values = value === null ? [] : [value], more = (): boolean => i < args.length && !/^-./.test(args[i]!);
    if (value === null) do { if (more()) values.push(args[i++]!); } while (o.many && more());
    if (values.length === 0) throw new UsageError(`a value is required for '--${o.long} <${o.value}>' but none was supplied`);
    if (!o.many && given.has(o.long)) throw new UsageError(`the argument '--${o.long} <${o.value}>' cannot be used multiple times`);
    given.set(o.long, [...given.get(o.long) ?? [], ...values]);
  }
  const one = (name: string): string | null => given.get(name)?.[0] ?? null;
  const choice = <T extends string>(name: string, of: readonly T[], or: T): T => {
    const v = one(name), found = v === null ? or : of.find((x) => x === v.toLowerCase());
    if (found === undefined) throw new UsageError(`invalid value '${v}' for '--${name}' [possible values: ${of.join(', ')}]`);
    return found;
  };
  const whole = (name: string, least: number): number | null => { const v = one(name); if (v !== null && (!/^\d+$/.test(v) || Number(v) < least)) throw new UsageError(`Invalid ${name.replaceAll('-', ' ')} '${v}'`); return v === null ? null : Number(v); };
  const commands = given.get('command') ?? [], files = given.get('file') ?? [], startup = given.get('rc') ?? null, memory = one('memory-limit'), disk = one('disk-limit');
  if (commands.includes('')) throw new UsageError('-c flag expects only non empty commands');
  if (files.length > 0 && startup !== null) throw new UsageError("the argument '--rc <FILE>...' cannot be used with '--file <FILE>...'");
  return {
    dataPath: one('data-path'), batchSize: whole('batch-size', 1), commands, files, startup, memoryLimit: memory === null ? null : byteSize(memory, 'memory pool size'), memoryPool: choice('mem-pool-type', ['greedy', 'fair'], 'greedy'),
    topMemoryConsumers: whole('top-memory-consumers', 0) ?? 3, diskLimit: disk === null ? null : byteSize(disk, 'disk limit'), format: choice('format', OUTPUT_FORMATS, 'automatic'), quiet: given.has('quiet'), maxRows: rowLimit(one('maxrows') ?? '40'), spark: given.has('spark'), threads: threads(one('threads')),
  };
}
