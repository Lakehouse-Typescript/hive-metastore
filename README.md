# Hive Metastore — Apache Hive Thrift client and server for TypeScript

Create databases, manage table schemas and list partitions from Node.js. Use SQLite for a local metastore or PostgreSQL for shared metadata. The server accepts Hive 3.1.3 and 4.1.0 wire requests.

Node.js 22.15+ · [`hive-metastore` on npm](https://www.npmjs.com/package/hive-metastore) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/hive-metastore/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/hive-metastore/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

Start a fresh local metastore with SQLite.

~~~sh
npm install hive-metastore
npx hive-metastore serve --sqlite ./metastore.sqlite --warehouse ./warehouse
~~~

In the same project, save this as `events.mjs`. Run `node events.mjs` in a second terminal while the server listens on `127.0.0.1:9083`.

~~~js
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

The client creates a managed table and one partition. It prints a location ending in `analytics.db/events` and the partition name `day=2026-12-16`.

## Guides

[PostgreSQL setup](https://github.com/Lakehouse-Typescript/hive-metastore/blob/main/GUIDE.md#shared-metastore) · [Embed the server](https://github.com/Lakehouse-Typescript/hive-metastore/blob/main/GUIDE.md#embedded-server) · [Look up a table](https://github.com/Lakehouse-Typescript/hive-metastore/blob/main/GUIDE.md#look-up-a-table) · [Development](https://github.com/Lakehouse-Typescript/hive-metastore/blob/main/GUIDE.md#development)
