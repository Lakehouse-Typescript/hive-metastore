import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { createMetastoreServer, MetastoreClient } from '../dist/index.js';

export async function fixture(t, options = {}) {
  const url = process.env.HMS_TEST_POSTGRES_URL;
  let admin, schema, store = { sqlitePath: ':memory:' };
  if (url) {
    admin = new pg.Pool({ connectionString: url });
    schema = 'hms_test_' + randomUUID().replaceAll('-', '');
    await admin.query('CREATE SCHEMA ' + schema);
    store = { postgres: { connectionString: url, options: '-c search_path=' + schema } };
  }
  let server;
  try {
    server = await createMetastoreServer({ ...store, manageDirectories: false, ...options });
  } catch (error) {
    if (admin) {
      await admin.query('DROP SCHEMA ' + schema + ' CASCADE');
      await admin.end();
    }
    throw error;
  }
  const clients = [];
  let address;
  t.after(async () => {
    for (const client of clients) client.close();
    try { await server.close(); }
    finally {
      if (admin) {
        try { await admin.query('DROP SCHEMA ' + schema + ' CASCADE'); }
        finally { await admin.end(); }
      }
    }
  });
  async function connect(options = {}) {
    address ??= await server.listen(0);
    const client = new MetastoreClient({ port: address.port, ...options });
    clients.push(client);
    return client;
  }
  return { server, connect };
}

export function table(db = 'analytics', name = 'events', partitioned = true) {
  return {
    dbName: db, tableName: name, owner: 'user03', tableType: 'MANAGED_TABLE',
    parameters: { purpose: 'test' },
    sd: {
      cols: [{ name: 'id', type: 'bigint' }, { name: 'value', type: 'string' }],
      inputFormat: 'org.apache.hadoop.mapred.TextInputFormat',
      outputFormat: 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat',
      serdeInfo: { serializationLib: 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe' },
    },
    partitionKeys: partitioned ? [{ name: 'day', type: 'string' }] : [],
  };
}

export async function seed(client) {
  await client.call('create_database', { name: 'analytics', description: 'Analytics' });
  await client.call('create_table', table());
}

export function hasType(type) {
  return error => error.type === type;
}
