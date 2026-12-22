import { lstat, mkdir, readFile, realpath, rename, rm, writeFile } from 'node:fs/promises';
import { dirname, isAbsolute, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

export interface WarehouseFileIO {
  mkdir(location: string): Promise<void>;
  delete(location: string): Promise<void>;
  move(source: string, destination: string): Promise<void>;
  recycle?(location: string, purge: boolean): Promise<void>;
  truncateAcid?(location: string, writeId: bigint): Promise<void>;
}

export function warehouseLocation(location: string): string {
  if (location.startsWith('file:')) {
    const url = pathToFileURL(resolve(fileURLToPath(location)));
    return url.pathname === '/' ? url.href : url.href.replace(/\/+$/, '');
  }
  if (/^[a-z][a-z\d+.-]*:/i.test(location)) return location.replace(/\/+$/, '');
  return warehouseLocation(pathToFileURL(resolve(location)).href);
}

export function withinLocation(parent: string, child: string): boolean {
  if (!parent || !child) return false;
  const root = warehouseLocation(parent).replace(/\/+$/, '');
  const location = warehouseLocation(child).replace(/\/+$/, '');
  return location === root || location.startsWith(root + '/');
}

export function childLocation(parent: string, child: string): string {
  const relativeChild = child.replace(/^\/+/, '');
  if (relativeChild.split('/').some(part => part === '.' || part === '..' || part.includes('\0'))) {
    throw new Error('Invalid warehouse child path');
  }
  if (parent.startsWith('file:')) {
    return pathToFileURL(join(fileURLToPath(parent), relativeChild)).href;
  }
  return parent.replace(/\/+$/, '') + '/' + encodeURI(relativeChild).replace(/[?#]/g, encodeURIComponent);
}

function inside(root: string, path: string): boolean {
  const part = relative(root, path);
  return part === '' || (!part.startsWith('..' + sep) && part !== '..' && !isAbsolute(part));
}

function localPath(location: string): string {
  if (location.startsWith('file:')) return resolve(fileURLToPath(location));
  if (/^[a-z][a-z\d+.-]*:/i.test(location)) throw new Error('A warehouse file adapter is required for ' + location);
  return resolve(location);
}

async function exists(path: string): Promise<boolean> {
  try { await lstat(path); return true; }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return false;
    throw error;
  }
}

export class LocalWarehouseFileIO implements WarehouseFileIO {
  private readonly root: string;
  private rootReal: Promise<string> | undefined;

  constructor(location: string) { this.root = localPath(location); }

  private async resolveSafe(location: string, allowRoot: boolean): Promise<string> {
    const path = localPath(location);
    if (!inside(this.root, path) || (!allowRoot && path === this.root)) {
      throw new Error('Location is outside the warehouse or is the warehouse root');
    }
    this.rootReal ??= mkdir(this.root, { recursive: true }).then(() => realpath(this.root));
    const root = await this.rootReal;
    let ancestor = path;
    for (;;) {
      try {
        if (!inside(root, await realpath(ancestor))) throw new Error('Location resolves outside the warehouse');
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
