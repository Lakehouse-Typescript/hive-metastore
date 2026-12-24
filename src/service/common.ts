import type { StructValue } from '../protocol/schema-types.js';
import type { MetadataTransaction, ObjectKey, ObjectScope, StoredObject } from '../storage/store.js';
import { childLocation, qualifyLocation, type WarehouseFileIO, withinLocation } from './warehouse.js';
import { type Effect, effectTouches, pendingEffects, performEffect } from './effects.js';
import { notificationMessage } from './messages.js';
import type { DelegationTokenProvider } from './administration.js';
import { MetastoreError } from '../error-definitions.js';


export { MetastoreError } from '../error-definitions.js';

export class CommittedFailure extends MetastoreError {}

export function fail(type: string, message: string): never {
  throw new MetastoreError(type, message);
}

export function object(value: unknown): StructValue {
  if (!value || typeof value !== 'object' || Array.isArray(value) || value instanceof Uint8Array) {
    return fail('InvalidObjectException', 'Expected a metadata object');
  }
  return value as StructValue;
}

export function text(value: unknown, fallback = ''): string {
  return typeof value === 'string' ? value : fallback;
}

export function array<T = unknown>(value: unknown): T[] {
  return Array.isArray(value) ? value as T[] : [];
}

export function integer(value: unknown, fallback = 0): number {
  return typeof value === 'number' && Number.isSafeInteger(value) ? value : fallback;
}

export function long(value: unknown, fallback = 0n): bigint {
  if (typeof value === 'bigint') return value;
  return typeof value === 'number' && Number.isSafeInteger(value) ? BigInt(value) : fallback;
}

/** Hive compares object names after trimming and lowercasing them. */
export function identifier(value: unknown): string { return text(value).trim().toLowerCase(); }

export function normalized(value: unknown, label: string): string {
  const name = identifier(value);
  if (!/^[a-z0-9_]+$/.test(name)) fail('InvalidObjectException', 'Invalid ' + label + ' name: ' + text(value));
  return name;
}

/** Database and table names can contain any printable ASCII character except a backslash. */
export function objectName(value: unknown, label: string, type = 'InvalidObjectException'): string {
  const name = identifier(value);
  if (!/^[\x20-\x5b\x5d-\x7e]+$/.test(name)) fail(type, 'Invalid ' + label + ' name: ' + text(value));
  return name;
}

/** Reads a duration such as 30, 30s, 12h or 7d. The unit is seconds when it is left out. */
export function seconds(value: string): number | undefined {
  const match = /^(\d+)\s*(ms|s|sec|seconds?|m|min|minutes?|h|hours?|d|days?)?$/i.exec(value.trim());
  if (!match) return undefined;
  const unit = (match[2] ?? 's').toLowerCase();
  const scale = unit === 'ms' ? 0.001 : unit.startsWith('m') ? 60 : unit.startsWith('h') ? 3600 : unit.startsWith('d') ? 86400 : 1;
  return Number(match[1]) * scale;
}

export function key(kind: string, catalog = '', database = '', table = '', name = ''): ObjectKey {
  return { kind, catalog, database, table, key: name };
}

export function writeIdSequence(catalog: string, database: string, table: string): string {
  return 'write:' + JSON.stringify([catalog, database, table]);
}

export function limit<T>(values: T[], max: unknown): T[] {
  const count = integer(max, -1);
  return count < 0 ? values : values.slice(0, count);
}

/** Hive name patterns use * for any text, . for one character, and | between alternatives. */
export function matchesPattern(value: string, pattern: unknown): boolean {
  if (typeof pattern !== 'string' || pattern === '*') return true;
  const input = value.toLowerCase();
  return pattern.toLowerCase().split('|').some(part => {
    const pattern = part.replaceAll('.*', '*');
    let i = 0, j = 0, star = -1, checkpoint = 0;
    while (i < input.length) {
      if (pattern[j] === '*') { star = j++; checkpoint = i; }
      else if (pattern[j] === '.' || pattern[j] === input[i]) { i++; j++; }
      else if (star >= 0) { j = star + 1; i = ++checkpoint; }
      else return false;
    }
    while (pattern[j] === '*') j++;
    return j === pattern.length;
  });
}

export interface ServiceSettings {
  defaultCatalog: string;
  warehouse: string;
  fileIO: WarehouseFileIO;
  manageDirectories: boolean;
  transactionTimeoutMs: number;
  config: Record<string, string>;
  startedAt: bigint;
  counters: Map<string, bigint>;
  log?: (entry: { level: 'info' | 'warn' | 'error'; event: string; method?: string; error?: string }) => void;
  delegationTokens?: DelegationTokenProvider;
  evaluatePartitionExpression?: (
    expression: Uint8Array, partitions: StructValue[], table: StructValue, options: { defaultPartitionName: string },
  ) => Promise<{ partitions: StructValue[]; hasUnknownPartitions: boolean }>;
}

export class ServiceContext {
  readonly effects: string[] = [];

  constructor(readonly tx: MetadataTransaction, readonly settings: ServiceSettings, readonly method: string) {}

  catalog(value?: unknown): string {
    return identifier(value) || this.settings.defaultCatalog;
  }

  address(catalog: unknown, database: unknown): [string, string] {
    const name = text(database);
    if (name.startsWith('@')) {
      const separator = name.indexOf('#');
      if (separator < 2) return fail('MetaException', 'Invalid catalog-qualified database name');
      return [this.catalog(name.slice(1, separator)), this.database(name.slice(separator + 1))];
    }
    return [this.catalog(catalog), this.database(database)];
  }

  database(value: unknown): string { return identifier(value); }
  table(value: unknown): string { return identifier(value); }

  /** Resolves a client-supplied location against the filesystem that holds the warehouse. */
  location(value: unknown): string {
    try { return text(value) ? qualifyLocation(text(value), this.settings.warehouse) : ''; }
    catch (error) { return fail('MetaException', (error as Error).message); }
  }

  async listKeys(scope: ObjectScope): Promise<ObjectKey[]> {
    return this.tx.listKeys ? this.tx.listKeys(scope) : (await this.tx.list(scope)).map(row => row.key);
  }

  /** Reads a setting by its current name or by the older name that starts with hive. */
  config(name: string): string | undefined {
    return this.settings.config[name] ?? this.settings.config['hive.' + name];
  }

  /** Reads the next objects of a scope in key order. */
  async listAfter<T>(scope: Omit<ObjectKey, 'key'>, after: string, limit: number): Promise<Array<StoredObject<T>>> {
    if (this.tx.listAfter) return this.tx.listAfter<T>(scope, after, limit);
    return (await this.tx.list<T>(scope)).filter(row => row.key.key > after)
      .sort((a, b) => a.key.key < b.key.key ? -1 : 1).slice(0, limit);
  }

  /** Reads objects by key, in the requested order, and skips missing keys. */
  async getMany<T>(scope: Omit<ObjectKey, 'key'>, names: string[]): Promise<T[]> {
    if (!this.tx.getMany) {
      const values = await Promise.all(names.map(name => this.tx.get<T>({ ...scope, key: name })));
      return values.filter(value => value !== undefined) as T[];
    }
    const found = new Map((await this.tx.getMany<T>(scope, names)).map(row => [row.key.key, row.value]));
    return names.flatMap(name => { const value = found.get(name); return value === undefined ? [] : [value]; });
  }

  async requireCatalog(catalog: string): Promise<StructValue> {
    const value = await this.tx.get<StructValue>(key('catalog', catalog));
    return value ?? fail('NoSuchObjectException', 'Catalog ' + catalog + ' does not exist');
  }

  async requireDatabase(catalog: string, database: string): Promise<StructValue> {
    const value = await this.tx.get<StructValue>(key('database', catalog, database));
    return value ?? fail('NoSuchObjectException', 'Database ' + database + ' does not exist');
  }

  async requireTable(catalog: string, database: string, table: string): Promise<StructValue> {
    const value = await this.tx.get<StructValue>(key('table', catalog, database, table));
    return value ?? fail('NoSuchObjectException', database + '.' + table + ' table not found');
  }

  now(): number { return Math.floor(Date.now() / 1000); }

  manages(location: string): boolean {
    return this.settings.manageDirectories && Boolean(location) && (this.settings.fileIO.manages?.(location) ?? true);
  }

  private unmanaged(operation: string, location: string): never {
    return fail('MetaException', 'Cannot ' + operation + ' ' + location + ': the metastore does not manage files there');
  }

  /** Whether files at the location can be removed. The warehouse root always stays in place. */
  private removable(location: string): boolean {
    return this.manages(location) && !withinLocation(location, this.settings.warehouse);
  }

  /** Finishes queued changes to the same paths so that new work sees their result. */
  private async settle(...locations: string[]): Promise<void> {
    const pending = [...await pendingEffects(this.tx)].filter(([id]) => !this.effects.includes(id));
    if (!pending.length) return;
    const required = new Map<string, Effect>();
    for (const [id, effect] of pending.reverse()) {
      if (effectTouches(effect, locations) || [...required.values()].some(later =>
        effectTouches(effect, [later.location, later.destination ?? '']))) required.set(id, effect);
    }
    for (const [id, effect] of [...required].reverse()) {
      await performEffect(this.settings.fileIO, effect);
      await this.tx.delete(key('effect', '', '', '', id));
    }
  }

  /** Creates a directory before the metadata commits, so a failed request leaves no metadata behind. */
  async mkdir(...requested: string[]): Promise<void> {
    const locations = [...new Set(requested)].filter(location => this.manages(location));
    if (!locations.length) return;
    try {
      await this.settle(...locations);
      for (let start = 0; start < locations.length; start += 32) {
        await Promise.all(locations.slice(start, start + 32).map(location => this.settings.fileIO.mkdir(location)));
      }
    } catch (error) {
      fail('MetaException', 'Cannot create ' + (locations.length === 1 ? locations[0] : 'the requested directories') +
        ': ' + (error instanceof Error ? error.message : String(error)));
    }
  }

  private async queue(effect: Effect): Promise<void> {
    const id = (await this.tx.nextId('effect')).toString().padStart(20, '0');
    await this.tx.put(key('effect', '', '', '', id), effect);
    this.effects.push(id);
  }

  /** Queues the removal of a directory. Files outside the managed locations stay in place. */
  async remove(location: string): Promise<void> {
    if (!this.settings.manageDirectories || !location) return;
    if (this.removable(location)) await this.queue({ operation: 'delete', location });
    else this.settings.log?.({ level: 'warn', event: 'warehouse-files-kept', method: this.method, error: location });
  }

  /** Changes files before the metadata commits, so that a failure leaves the metadata as it was. */
  private async perform(effect: Effect): Promise<void> {
    try {
      await this.settle(effect.location);
      await performEffect(this.settings.fileIO, effect);
    } catch (error) {
      fail('MetaException', 'Cannot truncate ' + effect.location + ': ' + (error instanceof Error ? error.message : String(error)));
    }
  }

  async truncate(location: string): Promise<void> {
    if (!this.settings.manageDirectories || !location) return;
    if (!this.removable(location)) this.unmanaged('truncate', location);
    await this.perform({ operation: 'truncate', location });
  }

  /** Queues a move and reports whether the metadata should point to the destination. */
  async move(source: string, destination: string, required = false): Promise<boolean> {
    if (!this.settings.manageDirectories) return true;
    if (!this.removable(source) || !this.removable(destination)) {
      if (required) this.unmanaged('move', this.removable(source) ? destination : source);
      return false;
    }
    const { fileIO } = this.settings;
    if (fileIO.exists) {
      await this.settle(source, destination);
      if (await fileIO.exists(destination)) {
        fail(required ? 'MetaException' : 'InvalidOperationException', 'New location ' + destination + ' already exists');
      }
      if (!await fileIO.exists(source)) return true;
    }
    await this.queue({ operation: 'move', location: source, destination });
    return true;
  }

  async acidTruncate(location: string, writeId: bigint): Promise<void> {
    if (!this.settings.manageDirectories || !location) return;
    if (!this.settings.fileIO.truncateAcid) fail('MetaException', 'The warehouse adapter must support ACID truncation');
    if (!this.manages(location)) this.unmanaged('truncate', location);
    await this.perform({ operation: 'acidTruncate', location, writeId });
  }

  async event(type: string, catalog: string, database: string, table: string, data: unknown): Promise<bigint> {
    const id = await this.tx.nextId('notification');
    const time = this.now();
    const message = notificationMessage(type, database, table, time, object(data));
    await this.tx.put(key('notification', '', '', '', id.toString().padStart(20, '0')), {
      eventId: id, eventTime: time, eventType: type, dbName: database || undefined,
      tableName: table || undefined, catName: catalog || undefined, message, messageFormat: 'json-0.2',
    });
    return id;
  }

  databaseLocation(catalog: StructValue, database: string): string {
    const root = text(catalog.locationUri, this.settings.warehouse);
    if (database === 'default') return root;
    try { return childLocation(root, database + '.db'); }
    catch { return fail('InvalidObjectException', 'Invalid database name: ' + database); }
  }
}

export type Handler = (context: ServiceContext, args: unknown[]) => Promise<unknown> | unknown;
export interface Operation {
  write: boolean;
  handle: Handler;
  external?: (settings: ServiceSettings, args: unknown[], principal?: string) => Promise<unknown>;
}
export type Registry = Map<string, Operation>;

export function register(registry: Registry, names: string[], write: boolean, handle: Handler): void {
  for (const name of names) {
    if (registry.has(name)) throw new Error('Duplicate operation ' + name);
    registry.set(name, { write, handle });
  }
}
