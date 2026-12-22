# Deployment and integration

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

Custom stores can implement `listAfter` for key-ordered paging. Notification queries use it to read recent events in bounded pages. Each page contains keys strictly greater than the supplied cursor in ascending order.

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

The wildcard grants access to every method. With a policy configured, principals absent from the file have no RPC access. Without a policy, authenticated connections have access to every method.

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
import { createMetastoreServer } from './dist/index.js';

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

The local adapter manages directories under the configured warehouse root. Managed table and partition changes create, move, truncate, or delete their data directories according to the request. External-table data follows the table's purge settings.

Warehouse operations are recorded with the metadata transaction and run after it commits. Operations on overlapping paths run in order. The service retries pending operations during startup and periodic maintenance. If an operation fails, the request reports the failure and the committed metadata remains available. Configure the logger to monitor warehouse recovery.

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
import { createMetastoreServer, WebHdfsWarehouseFileIO } from './dist/index.js';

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

Use `manageDirectories: false` or `--metadata-only` when another service owns warehouse files. Locations remain in table and partition metadata.

## Additional integrations

- `evaluatePartitionExpression` can extend the built-in Hive expression evaluator. It returns matching partitions and an unknown-partitions flag. Its fourth argument includes `defaultPartitionName`.
- `delegationTokens` connects token issuance, renewal, and cancellation to an authenticated token authority.
- `authorize` receives the verified principal, method name, and decoded arguments for each request.
- `fileIO.recycle` connects change-management requests to the deployment's recycle storage.

The TypeScript client accepts TLS connection options and SASL PLAIN credentials. Pass a trusted CA and the expected server name for a private certificate authority.

~~~ts
import { readFile } from 'node:fs/promises';
import { MetastoreClient } from './dist/index.js';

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
| `HMS_TLS_CERT` | `--tls-cert` |
| `HMS_TLS_KEY` | `--tls-key` |
| `HMS_TLS_CA` | `--tls-ca` |
| `HMS_USERS_FILE` | `--users-file` |
| `HMS_POLICY_FILE` | `--policy-file` |
| `HMS_WEBHDFS_ENDPOINT` | `--webhdfs-endpoint` |
| `HMS_WEBHDFS_USER` | `--webhdfs-user` |
| `HMS_WEBHDFS_TOKEN_FILE` | `--webhdfs-token-file` |
| `HMS_WEBHDFS_DATANODE_ORIGINS` | Comma-separated `--webhdfs-datanode-origin` values |
