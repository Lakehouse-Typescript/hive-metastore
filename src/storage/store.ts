import { DatabaseSync, type StatementSync } from 'node:sqlite';
import pg from 'pg';
import { decodeStored, encodeStored } from './codec.js';

export interface ObjectKey {
  kind: string;
  catalog: string;
  database: string;
  table: string;
  key: string;
}

export type ObjectScope = Partial<ObjectKey>;

export interface StoredObject<T> {
  key: ObjectKey;
  value: T;
}

export interface MetadataTransaction {
  get<T>(key: ObjectKey): Promise<T | undefined>;
  list<T>(scope: ObjectScope): Promise<Array<StoredObject<T>>>;
  /** Lists keys without reading their values. */
  listKeys?(scope: ObjectScope): Promise<ObjectKey[]>;
  /** Reads table names and parameters without transferring column and storage descriptors. */
  listTableParameters?(catalog: string, database: string): Promise<Array<{
    tableName: string; parameters: Record<string, string>;
  }>>;
  /** Reads many objects that share a scope. The result can be in any order. */
  getMany?<T>(scope: Omit<ObjectKey, 'key'>, keys: string[]): Promise<Array<StoredObject<T>>>;
  /** Fetches table definitions in one database. Missing names are omitted and results may be unordered. */
  getTables?<T>(catalog: string, database: string, names: string[]): Promise<Array<StoredObject<T>>>;
  listAfter?<T>(scope: Omit<ObjectKey, 'key'>, after: string, limit: number): Promise<Array<StoredObject<T>>>;
  put(key: ObjectKey, value: unknown): Promise<void>;
  delete(scope: ObjectScope): Promise<number>;
  nextId(sequence: string, count?: number): Promise<bigint>;
  currentId(sequence: string): Promise<bigint>;
  seedId(sequence: string, value: bigint): Promise<void>;
  setId?(sequence: string, value: bigint): Promise<void>;
}

export interface MetadataStore {
  transaction<T>(write: boolean, action: (tx: MetadataTransaction) => Promise<T>): Promise<T>;
  close(): Promise<void>;
}

type Row = Record<string, unknown>;
type SqlResult = { rows: Row[]; changes: number };
type Query = (sql: string, parameters?: Array<string | number>) => Promise<SqlResult>;

const columns = {
  kind: 'kind',
  catalog: 'catalog_name',
  database: 'database_name',
  table: 'table_name',
  key: 'object_key',
} as const;
const keyNames = Object.keys(columns) as Array<keyof ObjectKey>;

function where(scope: ObjectScope): { sql: string; values: string[] } {
  const values: string[] = [];
  const terms: string[] = [];
  for (const name of keyNames) {
    const value = scope[name];
    if (value !== undefined) {
      terms.push(columns[name] + ' = ?');
      values.push(value);
    }
  }
  return { sql: terms.length ? ' WHERE ' + terms.join(' AND ') : '', values };
}

function toKey(row: Row): ObjectKey {
  return {
    kind: row.kind as string, catalog: row.catalog_name as string,
    database: row.database_name as string, table: row.table_name as string,
    key: row.object_key as string,
  };
}

class Transaction implements MetadataTransaction {
  constructor(
    private readonly query: Query, private readonly writable: boolean, private readonly dialect: 'sqlite' | 'postgres',
  ) {}

  private write(): void {
    if (!this.writable) throw new Error('A read transaction cannot change metadata');
  }

  async get<T>(key: ObjectKey): Promise<T | undefined> {
    const rows = await this.list<T>(key);
    return rows[0]?.value;
  }

  async list<T>(scope: ObjectScope): Promise<Array<StoredObject<T>>> {
    const filter = where(scope);
    const result = await this.query(
      'SELECT * FROM hms_objects' + filter.sql +
      ' ORDER BY kind, catalog_name, database_name, table_name, object_key', filter.values,
    );
    return result.rows.map(row => ({ key: toKey(row), value: decodeStored<T>(row.payload as string) }));
  }

  async listKeys(scope: ObjectScope): Promise<ObjectKey[]> {
    const filter = where(scope);
    const result = await this.query(
      'SELECT kind, catalog_name, database_name, table_name, object_key FROM hms_objects' + filter.sql +
      ' ORDER BY kind, catalog_name, database_name, table_name, object_key', filter.values,
    );
    return result.rows.map(toKey);
  }

  async listTableParameters(catalog: string, database: string) {
    const projection = this.dialect === 'sqlite' ? "payload -> 'parameters'" : "(payload::json -> 'parameters')::text";
    const filter = where({ kind: 'table', catalog, database });
    const result = await this.query(
      'SELECT table_name, ' + projection + ' AS params FROM hms_objects' + filter.sql + ' ORDER BY table_name',
      filter.values,
    );
    // A tagged top-level object needs the full storage decoder.
    if (result.rows.some(row => row.params == null)) {
      const rows = await this.list<{ parameters?: Record<string, string> }>({ kind: 'table', catalog, database });
      return rows.map(row => ({ tableName: row.key.table, parameters: row.value.parameters ?? {} }));
    }
    return result.rows.map(row => ({
      tableName: row.table_name as string, parameters: decodeStored<Record<string, string>>(row.params as string),
    }));
  }

  getMany<T>(scope: Omit<ObjectKey, 'key'>, keys: string[]): Promise<Array<StoredObject<T>>> {
    return this.selectMany(scope, 'object_key', keys);
  }

  getTables<T>(catalog: string, database: string, names: string[]): Promise<Array<StoredObject<T>>> {
    return this.selectMany({ kind: 'table', catalog, database, key: '' }, 'table_name', names);
  }

  private async selectMany<T>(
    scope: ObjectScope, column: 'object_key' | 'table_name', keys: string[],
  ): Promise<Array<StoredObject<T>>> {
    const filter = where(scope), rows: Array<StoredObject<T>> = [];
    for (let start = 0; start < keys.length; start += 500) {
      const batch = keys.slice(start, start + 500);
      const result = await this.query(
        'SELECT * FROM hms_objects' + filter.sql + ' AND ' + column + ' IN (' + batch.map(() => '?').join(', ') + ')',
        [...filter.values, ...batch],
      );
      for (const row of result.rows) rows.push({ key: toKey(row), value: decodeStored<T>(row.payload as string) });
    }
    return rows;
  }

  async listAfter<T>(
    scope: Omit<ObjectKey, 'key'>, after: string, limit: number,
  ): Promise<Array<StoredObject<T>>> {
    if (!Number.isSafeInteger(limit) || limit < 1) throw new Error('Invalid page size');
    const filter = where(scope);
    const result = await this.query(
      'SELECT * FROM hms_objects' + filter.sql + (filter.sql ? ' AND' : ' WHERE') +
        ' object_key > ? ORDER BY object_key LIMIT ?',
      [...filter.values, after, limit],
    );
    return result.rows.map(row => ({ key: toKey(row), value: decodeStored<T>(row.payload as string) }));
  }

  async put(key: ObjectKey, value: unknown): Promise<void> {
    this.write();
    await this.query(
      'INSERT INTO hms_objects (kind, catalog_name, database_name, table_name, object_key, payload)' +
      ' VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (kind, catalog_name, database_name, table_name, object_key)' +
      ' DO UPDATE SET payload = excluded.payload',
      [...keyNames.map(name => key[name]), encodeStored(value)],
    );
  }

  async delete(scope: ObjectScope): Promise<number> {
    this.write();
    const filter = where(scope);
    if (!filter.sql) throw new Error('Deleting all metadata requires a scope');
    const result = await this.query('DELETE FROM hms_objects' + filter.sql, filter.values);
    return result.changes;
  }

  async nextId(sequence: string, count = 1): Promise<bigint> {
    this.write();
    if (!Number.isSafeInteger(count) || count < 1 || count > 1_000_000) throw new Error('Invalid sequence size');
    const first = await this.currentId(sequence) + 1n;
    const last = first + BigInt(count) - 1n;
    if (last > 9223372036854775807n) throw new Error('Metadata sequence exhausted');
    await this.query(
      'INSERT INTO hms_sequences (name, value) VALUES (?, ?) ON CONFLICT (name) DO UPDATE SET value = excluded.value',
      [sequence, last.toString()],
    );
    return first;
  }

  async currentId(sequence: string): Promise<bigint> {
    const result = await this.query('SELECT CAST(value AS TEXT) AS value FROM hms_sequences WHERE name = ?', [sequence]);
    return result.rows[0] ? BigInt(result.rows[0].value as string) : 0n;
  }

  async seedId(sequence: string, value: bigint): Promise<void> {
    this.write();
    if (value < 0n || value > 9223372036854775807n) throw new Error('Invalid sequence value');
    if (value <= await this.currentId(sequence)) return;
    await this.setId(sequence, value);
  }

  async setId(sequence: string, value: bigint): Promise<void> {
    this.write();
    if (value < 0n || value > 9223372036854775807n) throw new Error('Invalid sequence value');
    await this.query(
      'INSERT INTO hms_sequences (name, value) VALUES (?, ?) ON CONFLICT (name) DO UPDATE SET value = excluded.value',
      [sequence, value.toString()],
    );
  }
}

const schema = [
  'CREATE TABLE IF NOT EXISTS hms_objects (' +
    'kind TEXT NOT NULL, catalog_name TEXT NOT NULL, database_name TEXT NOT NULL,' +
    ' table_name TEXT NOT NULL, object_key TEXT NOT NULL, payload TEXT NOT NULL,' +
    ' PRIMARY KEY (kind, catalog_name, database_name, table_name, object_key))',
  'CREATE INDEX IF NOT EXISTS hms_objects_scope ON hms_objects (catalog_name, database_name, table_name, kind)',
  'CREATE INDEX IF NOT EXISTS hms_objects_key ON hms_objects (kind, object_key)',
  'CREATE TABLE IF NOT EXISTS hms_sequences (name TEXT PRIMARY KEY, value BIGINT NOT NULL)',
  'CREATE TABLE IF NOT EXISTS hms_schema_version (version INTEGER PRIMARY KEY)',
];

class Mutex {
  private tail: Promise<void> = Promise.resolve();

  async run<T>(action: () => Promise<T>): Promise<T> {
    const previous = this.tail;
    let release!: () => void;
    this.tail = new Promise<void>(resolve => { release = resolve; });
    await previous;
    try { return await action(); }
    finally { release(); }
  }
}

async function retrySQLiteBusy<T>(action: () => T): Promise<T> {
  const deadline = Date.now() + 10_000;
  let delay = 5;
  for (;;) {
    try { return action(); }
    catch (error) {
      const code = (error as { errcode?: number }).errcode;
      if (code === undefined || ![5, 6].includes(code & 0xff) || Date.now() >= deadline) throw error;
      await new Promise(resolve => setTimeout(resolve, delay));
      delay = Math.min(delay * 2, 100);
    }
  }
}

export class SQLiteMetadataStore implements MetadataStore {
  private readonly database: DatabaseSync;
  private readonly mutex = new Mutex();
  private readonly statements = new Map<string, StatementSync>();
  private readonly ready: Promise<void>;
  private closed = false;

  constructor(filename: string) {
    this.database = new DatabaseSync(filename);
    this.database.exec('PRAGMA busy_timeout = 0; PRAGMA foreign_keys = ON;');
    this.ready = this.initialize();
  }

  private async initialize(): Promise<void> {
    let begun = false;
    try {
      await retrySQLiteBusy(() => this.database.exec('PRAGMA journal_mode = WAL'));
      await retrySQLiteBusy(() => this.database.exec('BEGIN IMMEDIATE'));
      begun = true;
      for (const sql of schema) this.database.exec(sql);
      const row = this.database.prepare('SELECT MAX(version) AS version FROM hms_schema_version').get();
      if (row?.version != null && row.version !== 1) throw new Error('Unsupported metastore schema version');
      this.database.exec('INSERT INTO hms_schema_version (version) VALUES (1) ON CONFLICT DO NOTHING');
      this.database.exec('COMMIT');
    } catch (error) {
      if (begun) this.database.exec('ROLLBACK');
      this.database.close();
      this.closed = true;
      throw error;
    }
  }

  async transaction<T>(write: boolean, action: (tx: MetadataTransaction) => Promise<T>): Promise<T> {
    await this.ready;
    return this.mutex.run(async () => {
      if (this.closed) throw new Error('Metadata store is closed');
      await retrySQLiteBusy(() => this.database.exec(write ? 'BEGIN IMMEDIATE' : 'BEGIN'));
      const query: Query = async (sql, parameters = []) => {
        let statement = this.statements.get(sql);
        if (!statement) {
          statement = this.database.prepare(sql);
          this.statements.set(sql, statement);
        }
        if (/^SELECT\b/i.test(sql)) {
          return { rows: statement.all(...parameters) as Row[], changes: 0 };
        }
        const result = statement.run(...parameters);
        return { rows: [], changes: Number(result.changes) };
      };
      try {
        const result = await action(new Transaction(query, write, 'sqlite'));
        this.database.exec('COMMIT');
        return result;
      } catch (error) {
        this.database.exec('ROLLBACK');
        throw error;
      }
    });
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  async close(): Promise<void> {
    try { await this.ready; } catch { return; }
    await this.mutex.run(async () => {
      if (!this.closed) {
        this.database.close();
        this.closed = true;
      }
    });
  }
}

export class PostgreSQLMetadataStore implements MetadataStore {
  private readonly pool: InstanceType<typeof pg.Pool>;
  private readonly ready: Promise<void>;

  constructor(config: string | pg.PoolConfig) {
    this.pool = new pg.Pool(typeof config === 'string' ? { connectionString: config } : config);
    // An idle connection reports a database restart here. The pool replaces it on the next request.
    this.pool.on('error', () => {});
    this.ready = this.initialize();
    this.ready.catch(() => {});
  }

  /** Runs work on one connection, and discards the connection when it no longer works. */
  private async connected<T>(action: (client: pg.PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    let failure: Error | undefined;
    const onError = (error: Error): void => { failure = error; };
    client.on('error', onError);
    try { return await action(client); }
    catch (error) {
      try { await client.query('ROLLBACK'); }
      catch (rollback) { failure ??= rollback instanceof Error ? rollback : new Error(String(rollback)); }
      throw error;
    } finally {
      client.off('error', onError);
      client.release(failure);
    }
  }

  private async initialize(): Promise<void> {
    await this.connected(async client => {
      await client.query('BEGIN');
      await client.query('SELECT pg_advisory_xact_lock(724139220127::bigint)');
      for (const sql of schema) await client.query(sql);
      const result = await client.query('SELECT MAX(version) AS version FROM hms_schema_version');
      if (result.rows[0]?.version != null && result.rows[0].version !== 1) {
        throw new Error('Unsupported metastore schema version');
      }
      await client.query('INSERT INTO hms_schema_version (version) VALUES (1) ON CONFLICT DO NOTHING');
      await client.query('COMMIT');
    });
  }

  async transaction<T>(write: boolean, action: (tx: MetadataTransaction) => Promise<T>): Promise<T> {
    await this.ready;
    return this.connected(async client => {
      await client.query(write ? 'BEGIN' : 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
      // Serialize writes across service instances, including sequence allocation and cascades.
      if (write) await client.query('SELECT pg_advisory_xact_lock(724139220127::bigint)');
      const query: Query = async (sql, parameters = []) => {
        let index = 0;
        const statement = sql.replace(/\?/g, () => '$' + ++index);
        const result = await client.query(statement, parameters);
        return { rows: result.rows as Row[], changes: result.rowCount ?? 0 };
      };
      const result = await action(new Transaction(query, write, 'postgres'));
      await client.query('COMMIT');
      return result;
    });
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  async close(): Promise<void> {
    try { await this.ready; } finally { await this.pool.end(); }
  }
}
