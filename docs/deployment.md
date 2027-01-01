# Deployment and integration

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Metadata storage](#metadata-storage) · [Retention](#retention) · [Listener and authentication](#listener-and-authentication) · [Programmatic configuration](#programmatic-configuration) · [Warehouse operations](#warehouse-operations) · [Message limits](#message-limits) · [WebHDFS](#webhdfs) · [Additional integrations](#additional-integrations) · [CLI configuration](#cli-configuration)

## Metadata storage

SQLite is ready for local use. Set `--sqlite` to the metadata file and `--warehouse` to the warehouse root.

~~~sh
npm start -- serve --sqlite ./data/metastore.sqlite --warehouse ./warehouse
~~~

Create the parent directory for the SQLite file before starting the service. SQLite uses WAL mode and serializes writes across connections.

For shared deployments, set `HMS_POSTGRES_URL` or pass `--postgres`. Every instance should use the same database and warehouse.

~~~sh
HMS_POSTGRES_URL='postgresql://user:password@db.example/metastore' \
  npm start -- serve --warehouse /srv/hive/warehouse
~~~

The service creates `hms_objects`, `hms_sequences`, and `hms_schema_version` in the configured PostgreSQL schema. A pool configuration can set `options` to select a schema. Writes use a PostgreSQL advisory lock to coordinate sequences and multi-object changes across instances. Reads use a repeatable snapshot.

Back up the metadata database and warehouse together. The metadata format belongs to this service and is independent of the Java metastore's relational schema.

Custom metadata stores should provide atomic transactions, consistent read snapshots, and serialized writes across instances. Sequence allocation and metadata changes must commit together. The caller retains ownership of a supplied store.

For replication that restores a lower write-ID watermark, implement the optional `setId` transaction method. The built-in stores support it. Replay replaces the table's stale write-ID mappings in the same transaction.

Custom stores can implement three optional methods to read just the data each request needs.

| Method | Result |
| --- | --- |
| `listAfter` | The next objects of a scope in ascending key order. Keys are strictly greater than the supplied cursor. |
| `listKeys` | Only the key names in a scope. Name listings use it. |
| `getMany` | The objects with the given keys in one scope, in any order. Missing keys are left out. |

## Retention

Maintenance runs every 30 seconds and removes records after every client has finished using them.

| Records | Kept for |
| --- | --- |
| Notification events | `metastore.event.db.listener.timetolive`, one day by default. Accepts units such as `7d` or `12h`. |
| Committed transactions and their write-ID mappings | One day, and longer while an open transaction can still ask about them |
| Aborted transactions | One day when they wrote nothing. Others stay until a compaction cleans the files of an unpartitioned table. |
| Finished scheduled queries | `metastore.scheduled.queries.execution.max.age`, 30 days by default |
| Finished compactions | The last three successful, three failed, and two refused or aborted compactions of each table or partition |

A replication consumer must read events within their time to live. Raise the setting in `config` for slower consumers.

## Listener and authentication

The CLI listens on loopback by default. Remote listeners require authentication or the explicit `--allow-unauthenticated-remote` option.

For mutual TLS, provide the server certificate, private key, and client certificate authority.

~~~sh
HMS_POSTGRES_URL='postgresql://user:password@db.example/metastore' \
npm start -- serve --host 0.0.0.0 \
  --tls-cert /etc/hms/server.crt --tls-key /etc/hms/server.key \
  --tls-ca /etc/hms/clients-ca.crt --require-client-cert \
  --policy-file /etc/hms/policy.json \
  --warehouse /srv/hive/warehouse
~~~

Verified client certificate common names become principals. A policy file maps principals to allowed Thrift methods.

~~~json
{
  "analytics-reader": ["get_database", "get_table", "get_partitions", "get_all_databases"],
  "warehouse-service": ["*"]
}
~~~

The wildcard grants access to every method. A configured policy grants RPC access only to listed principals. When you omit the policy, authenticated connections have access to every method.

SASL PLAIN is available over TLS. Generate a password hash interactively and place the output in the users file.

~~~sh
node dist/cli.js hash-password
~~~

~~~json
{
  "warehouse-service": "scrypt$<32 hex salt characters>$<64 hex hash characters>"
}
~~~

~~~sh
npm start -- serve --host 0.0.0.0 \
  --tls-cert /etc/hms/server.crt --tls-key /etc/hms/server.key \
  --users-file /etc/hms/users.json --policy-file /etc/hms/policy.json \
  --warehouse /srv/hive/warehouse
~~~

Keep the users file, private keys, and database credentials in protected storage. A TLS-only listener provides encryption. Use mutual TLS or SASL PLAIN to authenticate a principal.

The Thrift `set_ugi` identity is session metadata. Use the verified TLS or SASL principal for access decisions. Hive role and privilege records are available through the metadata API. Applications can enforce object-level rules through the server's `authorize` callback.

## Programmatic configuration

~~~ts
import { readFile } from 'node:fs/promises';
import { createMetastoreServer } from 'hive-metastore';

const server = await createMetastoreServer({
  postgres: process.env.HMS_POSTGRES_URL!,
  warehouse: '/srv/hive/warehouse',
  tls: {
    cert: await readFile('/etc/hms/server.crt'),
    key: await readFile('/etc/hms/server.key'),
    ca: await readFile('/etc/hms/clients-ca.crt'),
    requestCert: true,
    rejectUnauthorized: true,
  },
  authorize(principal, method, args) {
    return principal === 'warehouse-service';
  },
  logger(entry) {
    process.stderr.write(JSON.stringify(entry) + '\n');
  },
});

await server.listen(9083, '0.0.0.0');
process.on('SIGTERM', () => { void server.close(); });
~~~

The server accepts a `store` implementing `MetadataStore` as an alternative to `sqlitePath` or `postgres`. A supplied store remains owned by the caller. Protocol limits, socket timeouts, transaction timeouts, and Hive configuration values can be set through `MetastoreServerOptions`.

## Warehouse operations

The local adapter manages directories under the configured warehouse root. Managed table and partition changes create, move, truncate, or delete their data directories according to the request. The files of an external table stay in place unless `external.table.purge` is `TRUE`.

The service manages files only under the warehouse and any additional roots selected with `--managed-root` or `managedRoots`. For a table outside these roots, the client creates the directory and manages file deletion.

~~~sh
npm start -- serve --warehouse /srv/hive/warehouse --managed-root /srv/hive/external
~~~

| Change | Order | When the file operation fails |
| --- | --- | --- |
| Create or truncate a directory | Before the metadata commits | The request reports an error and preserves the existing metadata |
| Move | After the metadata commits | The request reports the failure and the service retries the move |
| Delete | After the metadata commits | The request succeeds, the logger receives an error, and the files stay in place |

Use a fresh destination for a rename. The service checks for an existing directory before making any changes. It records moves and deletes with the metadata, resumes interrupted operations at startup and processes overlapping paths in order.

A delete that returns an error gets a single attempt. This protects files that a client may subsequently write to the same path. Configure the logger to identify files that remain.

## Message limits

Requests and responses can be up to 100 MiB, the default limit of Hive. Set `--max-message-bytes` or `limits.maxMessageBytes` on the server, and `limits.maxMessageBytes` on the TypeScript client. A larger response is reported as an error and the connection stays open.

## WebHDFS

Configure an HDFS warehouse URI, the NameNode HTTPS origin, and the trusted DataNode origins used for file creation.

~~~sh
npm start -- serve --warehouse hdfs://nameservice/warehouse \
  --webhdfs-endpoint https://namenode.example:9871 \
  --webhdfs-datanode-origin https://datanode1.example:9865 \
  --webhdfs-datanode-origin https://datanode2.example:9865 \
  --webhdfs-token-file /etc/hms/hdfs-token
~~~

The token file contains the Hadoop delegation token. It is read for each NameNode request, which supports rotation. For a cluster using simple authentication, set `--webhdfs-user` instead. Configure the system trust store or `NODE_EXTRA_CA_CERTS` for private certificate authorities.

WebHDFS operations stay inside the configured HDFS root. File creation follows redirects only to configured DataNode origins. The `--webhdfs-allow-http` flag enables HTTP for explicitly trusted environments.

For programmatic use, create a `WebHdfsWarehouseFileIO` and pass it as `fileIO`.

~~~ts
import { readFile } from 'node:fs/promises';
import { createMetastoreServer, WebHdfsWarehouseFileIO } from 'hive-metastore';

const warehouse = 'hdfs://nameservice/warehouse';
const fileIO = new WebHdfsWarehouseFileIO({
  root: warehouse,
  endpoint: 'https://namenode.example:9871',
  dataNodeOrigins: ['https://datanode1.example:9865'],
  delegationToken: async () => (await readFile('/etc/hms/hdfs-token', 'utf8')).trim(),
});
const server = await createMetastoreServer({ postgres: process.env.HMS_POSTGRES_URL!, warehouse, fileIO });
~~~

The adapter also accepts a header provider or a custom fetch implementation for a deployment's authenticated gateway. A highly available NameNode endpoint can be provided by that gateway.

Supply `fileIO` to integrate another filesystem. The adapter implements `mkdir`, `delete`, and `move`. It can also implement `truncateAcid` and `recycle` for ACID truncation and change management. Operations should be idempotent because the durable effect queue retries them after interruption.

Adapters can supply two optional checks. `manages(location)` identifies the paths the adapter handles and leaves other locations to the client. `exists(location)` protects existing rename destinations and lets the service skip moves for absent source directories.

Use Hadoop paths exactly as supplied. Spaces, `%` and `#` are literal filename characters. Preserve them and skip URL decoding.

Version 0.1.0 stored locations as URLs. The first start after an upgrade converts a location when only the directory with the decoded name exists. Back up the metadata before an upgrade.

Use `manageDirectories: false` or `--metadata-only` when another service owns warehouse files. Locations remain in table and partition metadata.

## Additional integrations

- `evaluatePartitionExpression` can extend the built-in Hive expression evaluator. It returns matching partitions and an unknown-partitions flag. Its fourth argument includes `defaultPartitionName`.
- `delegationTokens` connects token issuance, renewal, and cancellation to an authenticated token authority.
- `authorize` receives the verified principal, method name, and decoded arguments for each request.
- `fileIO.recycle` connects change-management requests to the deployment's recycle storage.

The TypeScript client accepts TLS connection options and SASL PLAIN credentials. Pass a trusted CA and the expected server name for a private certificate authority.

~~~ts
import { readFile } from 'node:fs/promises';
import { MetastoreClient } from 'hive-metastore';

const client = new MetastoreClient({
  host: 'hms.example',
  port: 9083,
  tls: { ca: await readFile('/etc/hms/ca.crt'), servername: 'hms.example' },
  saslPlain: { username: 'warehouse-service', password: process.env.HMS_PASSWORD! },
});
~~~

## CLI configuration

Run `npm start -- --help` for all options. The following environment variables provide defaults for the matching flags.

| Variable | Flag |
| --- | --- |
| `HMS_HOST` | `--host` |
| `HMS_PORT` | `--port` |
| `HMS_SQLITE_PATH` | `--sqlite` |
| `HMS_POSTGRES_URL` | `--postgres` |
| `HMS_WAREHOUSE` | `--warehouse` |
| `HMS_MANAGED_ROOTS` | Comma-separated `--managed-root` values |
| `HMS_MAX_MESSAGE_BYTES` | `--max-message-bytes` |
| `HMS_TLS_CERT` | `--tls-cert` |
| `HMS_TLS_KEY` | `--tls-key` |
| `HMS_TLS_CA` | `--tls-ca` |
| `HMS_USERS_FILE` | `--users-file` |
| `HMS_POLICY_FILE` | `--policy-file` |
| `HMS_WEBHDFS_ENDPOINT` | `--webhdfs-endpoint` |
| `HMS_WEBHDFS_USER` | `--webhdfs-user` |
| `HMS_WEBHDFS_TOKEN_FILE` | `--webhdfs-token-file` |
| `HMS_WEBHDFS_DATANODE_ORIGINS` | Comma-separated `--webhdfs-datanode-origin` values |
