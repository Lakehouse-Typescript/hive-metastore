# Hive Metastore - TypeScript client and Thrift server for Apache Hive

Manage Apache Hive databases, schemas and partitions in Node.js with a typed Thrift client. The server handles Hive 3.1.3 and 4.1.0 requests. Use SQLite for a local metastore or PostgreSQL to share metadata across servers.

Node.js 22.15+ · [`hive-metastore` on npm](https://www.npmjs.com/package/hive-metastore) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/hive-metastore/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/hive-metastore/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Notice](NOTICE)

## Quick start

Create a managed table and list its daily partition. In a fresh directory, start a SQLite metastore on `127.0.0.1:9083`.

~~~sh
npm install hive-metastore
npx hive-metastore serve --sqlite ./metastore.sqlite --warehouse ./warehouse
~~~

Leave the server running and save this as `events.mjs` in the same directory. The client creates the managed table `analytics.events` and adds a partition for one day.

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

In a second terminal, run `node events.mjs`. The first line gives the table location, ending in `analytics.db/events`. The next lists `day=2026-12-16`. Press Ctrl+C in the first terminal to stop the server.

## Command line

Run `npx hive-metastore --help` to see available options. Run `npx hive-metastore --version` to check the installed version.

The SQLite file holds catalog records and the warehouse directory holds table data. Keep both paths when you restart the metastore so the client can open the same tables.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `hive-metastore`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `hive-metastore` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/hive-metastore" --version
```

## Guides

[PostgreSQL setup](https://github.com/Lakehouse-Typescript/hive-metastore/blob/main/GUIDE.md#shared-metastore) · [Embed the server](https://github.com/Lakehouse-Typescript/hive-metastore/blob/main/GUIDE.md#embedded-server) · [Look up a table](https://github.com/Lakehouse-Typescript/hive-metastore/blob/main/GUIDE.md#look-up-a-table) · [Development](https://github.com/Lakehouse-Typescript/hive-metastore/blob/main/GUIDE.md#development)
