# Apache Hive Metastore configuration and Thrift examples

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

- [Shared metastore](#shared-metastore)
- [TypeScript client](#typescript-client)
- [Embedded server](#embedded-server)
- [Capabilities](#capabilities)
- [Look up a table](#look-up-a-table)
- [Query Iceberg tables](#query-iceberg-tables)
- [Resource cleanup](#resource-cleanup)
- [Narrow caught errors](#narrow-caught-errors)
- [Development](#development)

## Shared metastore

For a shared deployment, choose PostgreSQL and set the connection URL for your database. The following command uses the same default port as the SQLite example, so run one server at a time on that port.

~~~sh
HMS_POSTGRES_URL='postgresql://user:password@localhost/metastore' \
  npx hive-metastore serve --warehouse ./warehouse
~~~

The service creates and versions its metadata tables on startup. SQLite uses the local filesystem. PostgreSQL supports multiple service instances sharing one metadata store.

## TypeScript client

The [partition example](README.md#quick-start) connects to `thrift://127.0.0.1:9083`.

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

### Read several table locations

A warehouse can load the published Iceberg metadata file and the Delta log
root for a join in one Thrift request. Ask for the table name, storage
location and parameters. This keeps the response small even for wide tables.

```ts
const { tables } = await client.call('get_table_objects_by_name_req', {
  dbName: 'sales',
  tblNames: ['orders', 'regions'],
  projectionSpec: { fieldList: ['tableName', 'sd.location', 'parameters'] },
});
for (const table of tables) {
  console.log(table.tableName, table.parameters?.metadata_location ?? table.sd?.location);
}
```

Results follow the first occurrence of each requested name and include the
tables that exist. The SQLite and PostgreSQL stores read up to 500 definitions
per query. Custom stores can implement `MetadataTransaction.getTables` to
fetch each page in bulk, or keep using `get` for individual definitions.

## Query Iceberg tables

Attach a read-only Hive catalog to a local Spark SQL session. A Hive database
maps to one namespace. Each table load opens the exact
[`metadata_location` published by the metastore](https://iceberg.apache.org/spec/#metastore-tables).
A later query sees newly published metadata. An open table keeps its snapshot.

```ts
import { icebergHiveCatalog, MetastoreClient } from 'hive-metastore/client';
import { IcebergTable } from 'iceberg-typescript';
import { SqlSession } from 'spark-sql';

using client = new MetastoreClient({ host: '127.0.0.1', port: 9083 });
const catalog = icebergHiveCatalog(client, IcebergTable.fromMetadata);
const sql = new SqlSession().attachCatalog('hms', catalog);
console.table((await sql.query('SHOW TABLES IN hms.shop')).rows);
console.table((await sql.query('SELECT id, title FROM hms.shop.orders ORDER BY id')).rows);
console.table((await sql.query('SELECT snapshot_id FROM hms.shop.orders.snapshots')).rows);
```

For object storage, supply `path => IcebergTable.fromMetadata(path, io)` with
the warehouse's FileIO. The caller owns the client. Cancelling a catalog read
stops waiting for it and keeps the shared connection open.

Discovery uses the [Iceberg Java HiveCatalog filter](https://github.com/apache/iceberg/blob/main/hive-metastore/src/main/java/org/apache/iceberg/hive/HiveCatalog.java)
in one Thrift request. The server stores Iceberg table and view markers in
upper case and matches older mixed-case markers. SQLite and PostgreSQL read
just names and parameters for this filter. Custom stores may provide
`MetadataTransaction.listTableParameters` or let the service filter full tables.

Run the [working example](docs/iceberg.mjs) with `hive-metastore`,
`iceberg-typescript` and `spark-sql` installed together. It creates a temporary
metastore and checks two snapshots. Optionally supply absolute paths to the
Apache Spark SQL executable and its matching Iceberg runtime JAR. Apache
Spark then appends the second row, creates a second table and runs the same
join as the local SQL session.

```sh
node docs/iceberg.mjs
node docs/iceberg.mjs "$SPARK_HOME/bin/spark-sql" "$ICEBERG_SPARK_JAR"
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
`'NoSuchObjectException'`. Pass `error` alone to match the class. Pass several values to match any one of them.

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

### Inspect Thrift limits

The client and server start with `defaultProtocolLimits` (100 MiB per message,
1,000,000 entries per collection and depth 64). Pass `limits: { maxCollectionSize: 500 }`
to override just the collection size. Catch `ProtocolLimitError` to see the first
budget crossed. A list of 501 items reports `limit === 'maxCollectionSize'`,
`maximum === 500` and `observed === 501`. A framed message that crosses the
byte budget first reports `maxMessageBytes` as soon as its header arrives.
