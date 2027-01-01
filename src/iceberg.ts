import type { MetastoreClient } from './client.js';
import { MetastoreError } from './error-definitions.js';
import { RemoteMetastoreError } from './protocol/rpc.js';

export interface IcebergCatalogOptions {
  readonly signal?: AbortSignal | undefined;
}

export interface IcebergTableIdentifier {
  readonly namespace: readonly string[];
  readonly name: string;
}

/** The catalog keeps the table type returned by the caller's metadata reader. */
export type IcebergHiveCatalog<T> = ReturnType<typeof icebergHiveCatalog<T>>;

function missing(message: string, cause?: unknown): Error {
  return Object.assign(new Error(message, { cause }), { icebergCode: 'CATALOG_NOT_FOUND' });
}

function database(namespace: readonly string[]): string {
  const [name] = namespace;
  if (namespace.length !== 1 || !name?.trim()) { throw missing('Expected one Hive database name'); }
  return name;
}

// The Thrift connection can have other outstanding requests. Only stop waiting for this one.
async function request<T>(signal: AbortSignal | undefined, start: () => Promise<T>): Promise<T> {
  if (!signal) { return start(); }
  signal.throwIfAborted();
  let stop: () => void;
  const aborted = new Promise<never>((_, reject) => {
    stop = () => reject(signal.reason);
    signal.addEventListener('abort', stop, { once: true });
  });
  try {
    return await Promise.race([aborted, start()]);
  } finally {
    signal.removeEventListener('abort', stop!);
  }
}

/** Read a Hive database as an Iceberg catalog. Each load follows the current metastore pointer. */
export function icebergHiveCatalog<T>(
  client: Pick<MetastoreClient, 'call'>,
  open: (metadataLocation: string) => Promise<T>,
) {
  return {
    async listNamespaces(parent: readonly string[] = [], { signal }: IcebergCatalogOptions = {}): Promise<string[][]> {
      signal?.throwIfAborted();
      if (parent.length) { return []; }
      const names = await request(signal, () => client.call('get_all_databases'));
      return names.map(name => [name]);
    },

    async listTables(namespace: readonly string[], { signal }: IcebergCatalogOptions = {}): Promise<IcebergTableIdentifier[]> {
      signal?.throwIfAborted();
      const db = database(namespace);
      const names = await request(signal, () => client.call(
        'get_table_names_by_filter', db, 'hive_filter_field_params__table_type like "ICEBERG"', -1,
      ));
      return names.map(name => ({ namespace: [db], name }));
    },

    async loadTable({ namespace, name }: IcebergTableIdentifier, { signal }: IcebergCatalogOptions = {}): Promise<T> {
      signal?.throwIfAborted();
      const dbName = database(namespace);
      if (!name.trim()) { throw new TypeError('Expected a Hive table name'); }
      const { table } = await request(signal, () => client.call('get_table_req', { dbName, tblName: name }))
        .catch((error: unknown) => {
          if ((error instanceof RemoteMetastoreError || error instanceof MetastoreError) &&
              error.type === 'NoSuchObjectException' && !signal?.aborted) {
            throw missing('Unknown Hive table ' + dbName + '.' + name, error);
          }
          throw error;
        });
      if (table.parameters?.table_type?.toUpperCase() !== 'ICEBERG') {
        throw missing(dbName + '.' + name + ' is not an Iceberg table');
      }
      const location = table.parameters.metadata_location;
      if (!location?.trim()) { throw new TypeError('Missing metadata_location for ' + dbName + '.' + name); }
      return request(signal, () => open(location));
    },
  };
}
