// Ported from Apache DataFusion's datasource/url.rs (Apache-2.0).
/* Locations of tables: a file, a directory, or a pattern that files in a directory match. */
import { existsSync, statSync } from 'node:fs';
import { isAbsolute, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { type FileInfo, type FileStore, LOCAL } from '../datasource/store.ts';
import type { SessionState } from '../physical/plan.ts';
import { DataFusionError, configErr } from '../util/errors.ts';
import { globRegExp } from '../util/glob.ts';

const hidesValue = (s: string): boolean => s.includes('=');
/** Splits a path before the first component with a wildcard. */
function splitGlob(path: string): readonly [string, string | null] {
  const i = path.search(/[?*[]/);
  if (i < 0) return [path, null];
  const at = path.lastIndexOf('/', i) + 1;
  return at === 0 ? ['.', path] : [path.slice(0, at), path.slice(at)];
}
const isFolder = (path: string): boolean => { try { return statSync(path).isDirectory(); } catch { return false; } };
const isDirectory = (path: string): boolean => isFolder(path) || (path.endsWith('/') && !existsSync(path));
/** The path of a file as part of a URL would name it, without its first and last slash. */
function decoded(path: string): string { try { return decodeURIComponent(path).replace(/^\//, '').replace(/\/$/, ''); } catch { throw new DataFusionError('EXTERNAL', `Path "${path}" contained non-unicode characters`); } }

export class TableUrl {
  readonly href: string;
  /** Path of the file or directory, without its first and last slash. */
  readonly prefix: string;
  readonly glob: string | null;
  private readonly pattern: RegExp | null;
  /** A borrowed file stays with the plan, outside the session's named stores. */
  readonly boundStore: FileStore | null;
  constructor(href: string, glob: string | null = null, boundStore: FileStore | null = null) {
    this.boundStore = boundStore;
    const { pathname } = new URL(href);
    this.href = href; this.glob = glob; this.prefix = decoded(pathname);
    this.pattern = glob === null ? null : globRegExp(glob);
  }
  /** Reads a URL, or a path of the local disk that may have wildcards. */
  static parse(s: string): TableUrl {
    if (!isAbsolute(s) && URL.canParse(s)) {
      // The original takes `*` in a URL for a part of the name. A `?` begins a query in a URL.
      const [path, glob] = /^file:/i.test(s) || s.search(/[*[]/) < 0 ? [s, null] : splitGlob(s);
      return new TableUrl(new URL(path).href, glob);
    }
    if (s === '') throw new DataFusionError('EXTERNAL', 'Failed to convert path to URL: ');
    const [path, glob] = splitGlob(s), full = resolve(path);
    return new TableUrl(pathToFileURL(isDirectory(path) && full !== '/' ? `${full}/` : full).href, glob);
  }
  withGlob(glob: string): TableUrl { return new TableUrl(this.href, glob, this.boundStore); }
  get isCollection(): boolean { return new URL(this.href).pathname.endsWith('/'); }
  /** Whether this is a directory of the local disk. */
  get isFolder(): boolean { return this.isCollection && this.href.startsWith('file:'); }
  /** What follows the last dot of a file's name. */
  get extension(): string | null {
    const name = new URL(this.href).pathname.split('/').at(-1)!;
    return name.includes('.') && !name.endsWith('.') ? name.split('.').at(-1)! : null;
  }
  /** Scheme and host, which tell the store. */
  get origin(): string { const u = new URL(this.href); return `${u.protocol}//${u.host}`; }
  /** The components of a path below this location, or null if it is not below it. */
  segments(path: string): string[] | null {
    if (!path.startsWith(this.prefix)) return null;
    let rest = path.slice(this.prefix.length);
    if (rest !== '' && this.prefix !== '') { if (!rest.startsWith('/')) return null; rest = rest.slice(1); }
    return rest === '' ? [] : rest.split('/');
  }
  /** Whether a file belongs to the table. Directories that stand for a value of a partition column do not count. */
  contains(path: string, ignoreSubdirectories: boolean): boolean {
    const own = this.segments(path)?.filter((s) => !hidesValue(s));
    if (own === undefined) return false;
    if (this.pattern === null) return !ignoreSubdirectories || own.length <= 1;
    return ignoreSubdirectories ? own.length > 0 && this.pattern.test(own[0]!) : this.pattern.test(own.join('/'));
  }
  /** Files of the table, below `directory` if given, whose names end in `extension`. */
  async files(state: SessionState, extension: string, directory: string | null = null): Promise<FileInfo[]> {
    const store = storeOf(state, this), ignore = state.config.bool('execution.listing_table_ignore_subdirectory'), at = directory === null ? this.prefix : [this.prefix, directory].filter((s) => s !== '').join('/');
    const one = this.isCollection ? null : await store.info(at), all = one === null ? await store.list(at) : [one];
    return all.filter((f) => f.path.endsWith(extension) && this.contains(f.path, ignore)).sort((a, b) => (a.path < b.path ? -1 : 1));
  }
  toString(): string { return this.href; }
}
/**
 * The location for a path that is to be read. Other than the location of a new table, which may be filled later, it must be there.
 * A file that is called like a pattern, such as `r[1].csv`, goes before the pattern.
 */
export async function locate(path: string, state: SessionState): Promise<string> {
  const url = TableUrl.parse(path), store = storeOf(state, url), literal = url.glob !== null && (isAbsolute(path) || !URL.canParse(path)) ? resolve(path) : null;
  if (literal !== null && await store.info(literal.slice(1)) !== null) return pathToFileURL(literal).href;
  const there = url.isCollection ? store !== LOCAL || isFolder(`/${url.prefix}`) : await store.info(url.prefix) !== null || (await store.list(url.prefix)).length > 0;
  if (!there) throw new DataFusionError('IO', `There is no file or folder ${JSON.stringify(path)}`);
  return path;
}
export function storeOf(state: SessionState, url: TableUrl): FileStore {
  const s = url.boundStore ?? state.stores.get(url.origin);
  if (s === undefined) throw configErr(`Nothing is known about where files of ${url.origin} are. Register a store for them: ctx.registerStore('${url.origin}', store)`);
  return s;
}
