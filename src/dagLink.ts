import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { dagUrl } from './pipelines';

/** What a user's DAG link script is told about the clicked pipeline. */
export interface DagLinkInput {
  /** The name the extension shows. */
  name: string;
  /** The file it was read from, and any other files that define the same name. */
  file: string;
  line: number;
  alsoIn: string[];
  /** True when no name was written in the code, so `name` is just the file name. */
  nameFromFile: boolean;
  /** The folders that are scanned for DAGs. */
  dagsRoots: string[];
  host: string;
}

/** The script returns a DAG id, a full http(s) address, or nothing (use the shown name). */
export type DagLinkScript = (input: DagLinkInput) => unknown;

/** `~` is the home folder; a relative path starts at the first workspace folder. */
export function scriptPath(setting: string, workspace: string | undefined, home = os.homedir()): string {
  const s = setting.trim();
  if (s === '~' || s.startsWith('~/')) return path.join(home, s.slice(1));
  return path.isAbsolute(s) || !workspace ? s : path.join(workspace, s);
}

/** The script file a setting points to, or undefined when the setting is empty or the file is not there: the default is used then. */
export function existingScript(setting: string | undefined, workspace: string | undefined, home = os.homedir()): string | undefined {
  if (!setting?.trim()) return undefined;
  const file = scriptPath(setting, workspace, home);
  return fs.existsSync(file) ? file : undefined;
}

/** Loads the script fresh each time, so edits apply without reloading the window. */
export function loadDagLinkScript<T = DagLinkScript>(file: string): T {
  delete require.cache[require.resolve(file)];
  const fn = require(file);
  if (typeof fn !== 'function') throw new Error('the script must set module.exports to a function');
  return fn as T;
}

/** The address to open, or undefined when the host is needed but missing or invalid. */
export function dagLink(input: DagLinkInput, script?: DagLinkScript): string | undefined {
  const out = script?.(input);
  if (out !== undefined && out !== null && typeof out !== 'string') throw new Error('the script must return a DAG id, a web address, or nothing');
  const text = (out ?? '').trim();
  if (/^https?:\/\//i.test(text)) return text;
  return dagUrl(input.host, text || input.name);
}

/** What a user's DAG source script is told about the file that is about to be opened. */
export interface DagSourceInput {
  name: string;
  /** The file the extension read (it may be a downloaded copy or a generated file). */
  file: string;
  line: number;
  /** `file` relative to the scanned DAG folder, with forward slashes. */
  relativePath: string;
  dagsRoots: string[];
}

/** The line that mentions the name, nearest to where it was in the other copy; the old line number when there is none. */
export function localLine(text: string, name: string, line: number): number {
  const lines = text.split('\n');
  const hits = lines.flatMap((l, i) => (l.includes(`"${name}"`) || l.includes(`'${name}'`) ? [i + 1] : []));
  if (hits.length) return hits.reduce((a, b) => (Math.abs(b - line) < Math.abs(a - line) ? b : a));
  return Math.max(1, Math.min(line, lines.length));
}

/**
 * Asks the script for your own copy of a DAG file. It returns a path, `{ file, line }`, or nothing.
 * Undefined means: open the file the extension read.
 */
export function dagSource(name: string, file: string, line: number, dagsRoots: string[], script: (i: DagSourceInput) => unknown): { file: string; line: number } | undefined {
  const root = dagsRoots.find((r) => file.startsWith(r + path.sep)) ?? path.dirname(file);
  const out = script({ name, file, line, relativePath: path.relative(root, file).split(path.sep).join('/'), dagsRoots });
  if (out === undefined || out === null || out === '') return undefined;
  const o = (typeof out === 'string' ? { file: out } : out) as { file?: unknown; line?: unknown };
  if (typeof o.file !== 'string') throw new Error('the script must return a file path, { file, line }, or nothing');
  const target = scriptPath(o.file, undefined);
  if (!path.isAbsolute(target) || !fs.existsSync(target)) throw new Error(`the script returned a file that does not exist: ${o.file}`);
  return { file: target, line: typeof o.line === 'number' ? o.line : localLine(fs.readFileSync(target, 'utf8'), name, line) };
}
