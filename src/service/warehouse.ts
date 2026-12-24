import { lstat, mkdir, readFile, realpath, rename, rm, writeFile } from 'node:fs/promises';
import { dirname, isAbsolute, posix, relative, resolve, sep } from 'node:path';

export interface WarehouseFileIO {
  mkdir(location: string): Promise<void>;
  delete(location: string): Promise<void>;
  move(source: string, destination: string): Promise<void>;
  /** Whether this adapter may change files at the location. Every location is managed when omitted. */
  manages?(location: string): boolean;
  /** Lets a move be checked before its metadata is committed. */
  exists?(location: string): Promise<boolean>;
  recycle?(location: string, purge: boolean): Promise<void>;
  truncateAcid?(location: string, writeId: bigint): Promise<void>;
}

const windows = process.platform === 'win32';

/** Splits a location the way Hadoop does. The path is raw, so %, ?, # and spaces are ordinary characters. */
export function splitLocation(location: string): { scheme: string; authority: string; path: string } {
  let scheme = '', authority = '', path = location;
  const match = /^([a-z][a-z\d+.-]*):/i.exec(location);
  if (match && !(windows && match[1]!.length === 1)) {
    scheme = match[1]!.toLowerCase();
    path = location.slice(match[0].length);
  }
  if (scheme && path.startsWith('//')) {
    const end = path.indexOf('/', 2);
    authority = path.slice(2, end < 0 ? undefined : end);
    path = end < 0 ? '' : path.slice(end);
  }
  return { scheme, authority, path };
}

function joinLocation(scheme: string, authority: string, path: string): string {
  const normalized = posix.normalize('/' + path);
  const trimmed = normalized.length > 1 ? normalized.replace(/\/+$/, '') : authority ? '' : '/';
  return scheme + ':' + (authority ? '//' + authority : '') + trimmed;
}

/** The canonical form of a location, such as file:/warehouse/sales.db. */
export function warehouseLocation(location: string): string {
  const { scheme, authority, path } = splitLocation(location);
  if (scheme) return joinLocation(scheme, authority, path);
  const local = resolve(path);
  return joinLocation('file', '', windows ? local.replaceAll('\\', '/') : local);
}

/** Resolves a location from a client against the filesystem that holds the warehouse. */
export function qualifyLocation(location: string, warehouse: string): string {
  const value = splitLocation(location), base = splitLocation(warehouseLocation(warehouse));
  if (value.path.includes('\0') || (value.path ? !value.path.startsWith('/') : !value.authority)) {
    throw new Error('Location must be an absolute path: ' + location);
  }
  const scheme = value.scheme || base.scheme;
  const authority = value.authority || (scheme === base.scheme ? base.authority : '');
  return joinLocation(scheme, authority, value.path);
}

export function withinLocation(parent: string, child: string): boolean {
  if (!parent || !child) return false;
  const root = warehouseLocation(parent).replace(/\/$/, '');
  const location = warehouseLocation(child).replace(/\/$/, '');
  return location === root || location.startsWith(root + '/');
}

export function childLocation(parent: string, child: string): string {
  const parts = child.split('/').filter(Boolean);
  if (parts.some(part => part === '.' || part === '..' || part.includes('\0'))) {
    throw new Error('Invalid warehouse child path');
  }
  return [warehouseLocation(parent).replace(/\/$/, ''), ...parts].join('/');
}

/** The directory name of a table. Hive writes special characters as their ASCII code, such as a-45-b. */
export function tableDirectory(name: string): string {
  return name.replace(/[^\p{L}\p{Nd}_]/gu, character => '-' + character.charCodeAt(0) + '-');
}

function inside(root: string, path: string): boolean {
  const part = relative(root, path);
  return part === '' || (!part.startsWith('..' + sep) && part !== '..' && !isAbsolute(part));
}

function localPath(location: string): string {
  const { scheme, authority, path } = splitLocation(warehouseLocation(location));
  if (scheme !== 'file') throw new Error('A warehouse file adapter is required for ' + location);
  if (authority && authority !== 'localhost') throw new Error('File locations cannot name a host: ' + location);
  return resolve(windows ? path.replace(/^\/(?=[a-z]:)/i, '') : path);
}

async function exists(path: string): Promise<boolean> {
  try { await lstat(path); return true; }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return false;
    throw error;
  }
}

export class LocalWarehouseFileIO implements WarehouseFileIO {
  private readonly roots: string[];
  private readonly realRoots = new Map<string, Promise<string>>();

  constructor(location: string, additionalRoots: string[] = []) {
    this.roots = [location, ...additionalRoots].map(localPath);
  }

  manages(location: string): boolean {
    let path: string;
    try { path = localPath(location); } catch { return false; }
    return this.roots.some(root => inside(root, path));
  }

  async exists(location: string): Promise<boolean> {
    return exists(await this.resolveSafe(location, true));
  }

  private async resolveSafe(location: string, allowRoot: boolean): Promise<string> {
    const path = localPath(location);
    const root = this.roots.find(root => inside(root, path));
    if (root === undefined || (!allowRoot && this.roots.includes(path))) {
      throw new Error('Location is outside the warehouse or is the warehouse root');
    }
    let real = this.realRoots.get(root);
    if (!real) {
      real = mkdir(root, { recursive: true }).then(() => realpath(root));
      this.realRoots.set(root, real);
      real.catch(() => this.realRoots.delete(root));
    }
    const allowed = await real;
    let ancestor = path;
    for (;;) {
      try {
        if (!inside(allowed, await realpath(ancestor))) throw new Error('Location resolves outside the warehouse');
        return path;
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
        const parent = dirname(ancestor);
        if (parent === ancestor) throw error;
        ancestor = parent;
      }
    }
  }

  async mkdir(location: string): Promise<void> {
    await mkdir(await this.resolveSafe(location, true), { recursive: true });
  }

  async delete(location: string): Promise<void> {
    await rm(await this.resolveSafe(location, false), { recursive: true, force: true });
  }

  async move(source: string, destination: string): Promise<void> {
    const from = await this.resolveSafe(source, false);
    const to = await this.resolveSafe(destination, false);
    if (from === to) return;
    const sourceExists = await exists(from), destinationExists = await exists(to);
    if (!sourceExists && destinationExists) return;
    if (!sourceExists || destinationExists) throw new Error('Warehouse move source or destination is invalid');
    await mkdir(dirname(to), { recursive: true });
    try { await rename(from, to); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT' && !await exists(from) && await exists(to)) return;
      throw error;
    }
  }

  async truncateAcid(location: string, writeId: bigint): Promise<void> {
    if (writeId < 1n) throw new Error('An ACID write id is required');
    const base = childLocation(location, 'base_' + writeId.toString().padStart(7, '0'));
    const directory = await this.resolveSafe(base, false);
    await mkdir(directory, { recursive: true });
    const metadata = await this.resolveSafe(childLocation(base, '_metadata_acid'), false);
    const contents = '{"thisFileVersion":"0","dataFormat":"truncated"}';
    try { await writeFile(metadata, contents, { flag: 'wx' }); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error;
      const existing: unknown = JSON.parse(await readFile(metadata, 'utf8'));
      if (!existing || typeof existing !== 'object' ||
          (existing as Record<string, unknown>).thisFileVersion !== '0' ||
          (existing as Record<string, unknown>).dataFormat !== 'truncated') throw error;
    }
  }
}

const escaped = new Set(Array.from('"#%\'*/:=?\\{[]^', c => c.charCodeAt(0)));

export function escapePartitionValue(value: string): string {
  if (value.length === 0) return '__HIVE_DEFAULT_PARTITION__';
  let result = '';
  for (const character of value) {
    const code = character.charCodeAt(0);
    result += code < 32 || code === 127 || escaped.has(code)
      ? '%' + code.toString(16).toUpperCase().padStart(2, '0') : character;
  }
  return result;
}

export function unescapePartitionValue(value: string): string {
  return value.replace(/%([\da-f]{2})/gi, (_, hex: string) => String.fromCharCode(parseInt(hex, 16)));
}

export function partitionName(keys: Array<{ name?: string }>, values: string[]): string {
  if (keys.length !== values.length) throw new Error('Partition value count does not match partition keys');
  return keys.map((key, index) =>
    escapePartitionValue((key.name ?? '').toLowerCase()) + '=' + escapePartitionValue(values[index]!),
  ).join('/');
}

export function partitionSpec(name: string): Record<string, string> {
  if (!name) return {};
  return Object.fromEntries(name.split('/').map(part => {
    const index = part.indexOf('=');
    if (index <= 0) throw new Error('Invalid partition name ' + name);
    return [unescapePartitionValue(part.slice(0, index)), unescapePartitionValue(part.slice(index + 1))];
  }));
}
