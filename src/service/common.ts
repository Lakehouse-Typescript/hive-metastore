import type { StructValue } from '../protocol/schema-types.js';
import type { MetadataTransaction, ObjectKey } from '../storage/store.js';
import { childLocation, type WarehouseFileIO } from './warehouse.js';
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

export function normalized(value: unknown, label: string): string {
  const name = text(value).trim().toLowerCase();
  if (!name || !/^[a-z0-9_]+$/.test(name)) fail('InvalidObjectException', 'Invalid ' + label + ' name: ' + text(value));
  return name;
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

export function matchesPattern(value: string, pattern: string): boolean {
  if (!pattern || pattern === '*') return true;
  return pattern.split('|').some(part => {
    const pattern = part.replace(/\.\*/g, '*').toLowerCase();
    const input = value.toLowerCase();
    let i = 0, j = 0, star = -1, checkpoint = 0;
    while (i < input.length) {
      if (pattern[j] === input[i]) { i++; j++; }
      else if (pattern[j] === '*') { star = j++; checkpoint = i; }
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
  delegationTokens?: DelegationTokenProvider;
  evaluatePartitionExpression?: (
    expression: Uint8Array, partitions: StructValue[], table: StructValue, options: { defaultPartitionName: string },
  ) => Promise<{ partitions: StructValue[]; hasUnknownPartitions: boolean }>;
}

export class ServiceContext {
  readonly effects: string[] = [];

  constructor(readonly tx: MetadataTransaction, readonly settings: ServiceSettings, readonly method: string) {}

  catalog(value?: unknown): string {
    return value ? normalized(value, 'catalog') : this.settings.defaultCatalog;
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

  database(value: unknown): string { return normalized(value, 'database'); }
  table(value: unknown): string { return normalized(value, 'table'); }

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

  async mkdir(location: string): Promise<void> {
    await this.effect('mkdir', location);
  }

  async effect(operation: 'mkdir' | 'delete' | 'move' | 'truncate', location: string, destination?: string): Promise<void> {
    if (!this.settings.manageDirectories || !location) return;
    const id = (await this.tx.nextId('effect')).toString().padStart(20, '0');
    await this.tx.put(key('effect', '', '', '', id), { operation, location, destination });
    this.effects.push(id);
  }

  async acidTruncate(location: string, writeId: bigint): Promise<void> {
    if (!this.settings.manageDirectories || !location) return;
    if (!this.settings.fileIO.truncateAcid) fail('MetaException', 'The warehouse adapter must support ACID truncation');
    const id = (await this.tx.nextId('effect')).toString().padStart(20, '0');
    await this.tx.put(key('effect', '', '', '', id), { operation: 'acidTruncate', location, writeId });
    this.effects.push(id);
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
    return database === 'default' ? root : childLocation(root, database + '.db');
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
