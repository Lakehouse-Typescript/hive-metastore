# Hive Metastore — Thrift client and server for TypeScript

Manage Apache Hive table metadata with a TypeScript metastore server and typed Thrift client. The service implements the Hive 4.1.0 interface and accepts Hive 3.1.3 wire requests.

Node.js 22.15+ · [`hive-metastore` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#quick-start) · [TypeScript client](#typescript-client) · [Embedded server](#embedded-server) · [Features](https://github.com/Lakehouse-Typescript/hive-metastore/blob/main/FEATURES.md) · [Guides](docs/) · [Development](#development) · [License](LICENSE)

## Quick start

Use Node.js 22.15 or newer. For a local metastore, run these commands in a project directory and keep the server running while you try the client.

~~~sh
npm install hive-metastore
npx hive-metastore serve --sqlite ./metastore.sqlite --warehouse ./warehouse
~~~

The server listens on `127.0.0.1:9083`. Continue with the [TypeScript client](#typescript-client) in another terminal, or point an existing Hive client at `thrift://127.0.0.1:9083`.

For a shared deployment, choose PostgreSQL and set the connection URL for your database. The following command uses the same default port as the SQLite example, so run one server at a time on that port.

~~~sh
HMS_POSTGRES_URL='postgresql://user:password@localhost/metastore' \
  npx hive-metastore serve --warehouse ./warehouse
~~~

The service creates and versions its metadata tables on startup. SQLite uses the local filesystem. PostgreSQL supports multiple service instances sharing one metadata store.

## TypeScript client

Keep the SQLite server running. In the same project, save this example as
`events.mjs` and run `node events.mjs` against a fresh metastore. It creates
one partition and prints a location ending in `analytics.db/events`.
The table location stays the same as you add partitions for more days.

~~~ts
import { MetastoreClient } from 'hive-metastore';

const client = new MetastoreClient({
  host: '127.0.0.1',
  port: 9083,
  protocol: 'compact',
  transport: 'framed',
});

try {
  await client.call('create_database', { name: 'analytics' });
  await client.call('create_table', {
    dbName: 'analytics',
    tableName: 'events',
    tableType: 'MANAGED_TABLE',
    sd: { cols: [{ name: 'id', type: 'bigint' }] },
    partitionKeys: [{ name: 'day', type: 'string' }],
  });
  await client.call('append_partition', 'analytics', 'events', ['2026-12-16']);
  const table = await client.call('get_table', 'analytics', 'events');
  console.log(table.sd?.location);
  const days = await client.call('get_partition_names', 'analytics', 'events', 10);
  console.log(days); // ['day=2026-12-16']
} finally {
  client.close();
}
~~~

The last call asks for up to ten partition names. It reuses the open Thrift
connection and retrieves just the names needed to choose a day.

The generated interfaces cover the Hive service and its data structures. Thrift `i64` values use JavaScript `bigint`, binary values use `Uint8Array`, and maps with non-string keys use `Map`.

## Embedded server

~~~ts
import { createMetastoreServer } from 'hive-metastore';

const server = await createMetastoreServer({
  sqlitePath: './metastore.sqlite',
  warehouse: './warehouse',
});

try {
  await server.listen(9083, '127.0.0.1');
  const databases = await server.call('get_all_databases');
  console.log(databases);
} finally {
  await server.close();
}
~~~

Use `postgres` with a connection URL or a `pg` pool configuration for PostgreSQL. An application can supply its own `MetadataStore`, `WarehouseFileIO`, authorization callback, token authority, and partition-expression evaluator. See [deployment and integration](docs/deployment.md).

## Capabilities

- Catalogs, databases, tables, partitions, functions, types, constraints, and schema registry
- Column statistics, privileges, roles, notifications, and property maps
- Transactions, locks, write IDs, compaction queues, and replication metadata
- Materialized-view state, resource plans, and scheduled queries
- Binary and compact Thrift protocols, buffered and framed transports
- TLS, mutual TLS, SASL PLAIN over TLS, and per-method authorization
- Local and WebHDFS warehouse operations, with adapters for other storage systems

See the [compatibility guide](docs/compatibility.md) for integration details and verified client coverage.

## Look up a table

Use the client entry for Thrift calls, generated request and response types,
protocol limits and remote errors. This reads an existing table on the local metastore.

```ts
import { MetastoreClient, RemoteMetastoreError } from 'hive-metastore/client';

const client = new MetastoreClient({ host: '127.0.0.1', port: 9083 });
try {
  console.log(await client.call('get_table', 'analytics', 'events'));
} catch (error) {
  if (error instanceof RemoteMetastoreError) console.error(error.message);
  throw error;
} finally {
  await client.close();
}
```

## Resource cleanup

Use `using` with `MetastoreClient` to call `close()` on scope exit. Use `await using`
with `MetastoreServer`, `PostgreSQLMetadataStore` and `SQLiteMetadataStore` to call
`close()` on scope exit.

Declare your resources in startup order. The client then closes before the listener and
its backing store.

## Narrow caught errors

Import `isMetastoreError` from `hive-metastore` or `hive-metastore/errors`.
`isMetastoreError(error, 'NoSuchObjectException')` narrows `error.type` to
`'NoSuchObjectException'`. Pass several values to match any of them, or just
`error` to match the class.

## Development

~~~sh
npm test
npm run test:postgres
npm run test:java
~~~

The PostgreSQL suite starts a temporary local server and requires PostgreSQL server binaries. Set `HMS_PG_BINDIR` to their directory when needed. The Java suite requires a JDK and downloads checksum-verified Hive and Thrift jars. Set `HMS_JAVA_JAR_CACHE` to reuse a cache.

Run the live compatibility comparison against a dedicated Hive metastore instance.

~~~sh
HMS_REFERENCE_PORT=9083 npm run test:reference
~~~

The suite creates and removes a uniquely named database. Set `HMS_REFERENCE_HOST`, `HMS_REFERENCE_PROTOCOL`, and `HMS_REFERENCE_TRANSPORT` when needed. The defaults are `127.0.0.1`, `binary`, and `buffered`.

Set `HMS_REFERENCE_ACID=1` to also compare transactional statistics snapshots on a Hive instance with ACID and ORC support.

Set `HMS_REFERENCE_NDV_DENSITY=1` when the reference instance has `metastore.stats.ndv.densityfunction=true`.

Run `npm run test:webhdfs` against a dedicated test warehouse with `HMS_TEST_WEBHDFS_ROOT` and `HMS_TEST_WEBHDFS_ENDPOINT` set. The suite creates and removes a uniquely named directory. Set `HMS_TEST_WEBHDFS_DATANODES` to comma-separated DataNode origins and use `HMS_TEST_WEBHDFS_USER` or `HMS_TEST_WEBHDFS_TOKEN_FILE` for authentication. Set `HMS_TEST_WEBHDFS_ALLOW_HTTP=1` for a trusted HTTP test cluster.

Generated TypeScript files are checked in. Regenerate them with Apache Thrift 0.22.0.

~~~sh
THRIFT=/path/to/thrift npm run generate
npm run typecheck
~~~

### Match a literal percent sign

Use the filter fixture to compare a SQL wildcard with an escaped percent
sign. It shows how to select a literal character in a name that also contains
wildcard text.

~~~sh
npm run build
node --test test/filter.test.mjs
~~~

This project is distributed under the [Apache License 2.0](LICENSE). The bundled Hive and Thrift IDL files retain their upstream notices.

[lh-pkg]: https://www.npmjs.com/package/hive-metastore
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs

### Inspect Thrift limits

The client and server start with `defaultProtocolLimits` (100 MiB per message,
1,000,000 entries per collection and depth 64). Pass `limits: { maxCollectionSize: 500 }`
to override just the collection size. Catch `ProtocolLimitError` to see the first
budget crossed. A list of 501 items reports `limit === 'maxCollectionSize'`,
`maximum === 500` and `observed === 501`. A framed message that crosses the
byte budget first reports `maxMessageBytes` as soon as its header arrives.
