import assert from 'node:assert/strict';
import test from 'node:test';
import { icebergHiveCatalog } from '../dist/client-api.js';
import { createMetastoreServer, SQLiteMetadataStore } from '../dist/index.js';
import { fixture, table } from './support.mjs';

const filter = 'hive_filter_field_params__table_type like "ICEBERG"';
const id = { namespace: ['default'], name: 'orders' };

function entry(name, type = 'iceberg', location = 's3://bucket/a%20b/v1.metadata.json') {
  return {
    ...table('default', name, false), tableType: 'EXTERNAL_TABLE',
    parameters: { table_type: type, metadata_location: location, $hms: 'literal' },
  };
}

test('Hive discovery sends a single filtered request and loads only the selected metadata pointer', async t => {
  const { connect, server } = await fixture(t);
  const client = await connect({ protocol: 'compact', transport: 'framed' });
  const first = entry('orders');
  await server.call('create_table', first);
  for (const [name, type] of [['sales', 'ICEBERG'], ['costs', 'Iceberg'], ['delta', 'Delta'], ['view', 'iceberg_view']]) {
    await client.call('create_table', entry(name, type));
  }
  assert.equal(first.parameters.table_type, 'iceberg');
  const calls = [], opened = [];
  const catalog = icebergHiveCatalog({
    call(method, ...args) {
      calls.push([method, ...args]);
      return client.call(method, ...args);
    },
  }, async (...args) => { opened.push(args); return { location: args[0] }; });
  assert.deepEqual(await catalog.listNamespaces(), [['default']]);
  assert.deepEqual(await catalog.listNamespaces(['default']), []);
  assert.deepEqual(await catalog.listTables(['default']), ['costs', 'orders', 'sales'].map(name => ({ ...id, name })));
  assert.deepEqual(calls, [['get_all_databases'], ['get_table_names_by_filter', 'default', filter, -1]]);
  assert.deepEqual(opened, []);
  const old = await catalog.loadTable(id);
  const next = entry('orders', 'IceBerg', 's3://bucket/a%20b/v2.metadata.json');
  next.parameters.previous_metadata_location = first.parameters.metadata_location;
  await client.call('alter_table', 'default', 'orders', next);
  const current = await catalog.loadTable(id);
  assert.deepEqual(opened, [[first.parameters.metadata_location], [next.parameters.metadata_location]]);
  assert.equal(old.location, first.parameters.metadata_location);
  assert.equal(current.location, next.parameters.metadata_location);
  for (const [name, marker] of [['orders', 'ICEBERG'], ['delta', 'Delta'], ['view', 'ICEBERG_VIEW']]) {
    assert.equal((await client.call('get_table', 'default', name)).parameters.table_type, marker);
  }
  const list = (expr, max = -1) => client.call('get_table_names_by_filter', 'default', expr, max);
  assert.deepEqual(await list(filter, 2), ['costs', 'orders']);
  assert.deepEqual(await list(filter + " AND hive_filter_field_tablename__ = 'orders'"), ['orders']);
  assert.deepEqual(await list(filter + " AND hive_filter_field_owner__ = 'user03'"), ['costs', 'orders', 'sales']);
});

test('Hive missing tables are distinct from unreadable Iceberg metadata', async t => {
  const { connect, server } = await fixture(t);
  const client = await connect();
  const invalid = entry('invalid', 'ICEBERG', '  ');
  invalid.parameters.previous_metadata_location = 's3://bucket/old.metadata.json';
  invalid.sd.location = 's3://bucket/root';
  await client.call('create_table', invalid);
  await client.call('create_table', entry('plain', 'DELTA'));
  await client.call('create_table', entry('orders'));
  for (const source of [server, client]) {
    const opened = [];
    const failure = new Error('metadata read failed');
    const catalog = icebergHiveCatalog(source, async location => { opened.push(location); throw failure; });
    const missing = { icebergCode: 'CATALOG_NOT_FOUND' };
    await assert.rejects(catalog.listTables([]), missing);
    await assert.rejects(catalog.loadTable({ namespace: ['default', 'orders'], name: 'snapshots' }), missing);
    await assert.rejects(catalog.loadTable({ ...id, name: 'missing' }), error =>
      error.icebergCode === missing.icebergCode && error.cause.type === 'NoSuchObjectException');
    await assert.rejects(catalog.loadTable({ ...id, name: 'plain' }), missing);
    await assert.rejects(catalog.loadTable({ ...id, name: 'invalid' }), /Missing metadata_location/);
    assert.deepEqual(opened, []);
    await assert.rejects(catalog.loadTable(id), error => error === failure);
    assert.deepEqual(opened, ['s3://bucket/a%20b/v1.metadata.json']);
  }
});

test('cancelling a Hive lookup leaves the shared client available', async t => {
  const { connect } = await fixture(t);
  const client = await connect();
  await client.call('create_table', entry('orders'));
  const loading = Promise.withResolvers();
  const release = Promise.withResolvers();
  const catalog = icebergHiveCatalog(client, () => { loading.resolve(); return release.promise; });
  const controller = new AbortController();
  const options = { signal: controller.signal };
  const read = catalog.loadTable(id, options);
  await loading.promise;
  const reason = new Error('query ended');
  controller.abort(reason);
  await assert.rejects(read, error => error === reason);
  release.reject(new Error('late result'));
  await assert.rejects(catalog.listNamespaces([], options), error => error === reason);
  await assert.rejects(catalog.listTables(['default'], options), error => error === reason);
  await assert.rejects(catalog.loadTable(id, options), error => error === reason);
  assert.deepEqual(await catalog.listTables(['default']), [id]);
});

test('discovery reads older mixed-case markers with projected and custom stores', async t => {
  const store = new SQLiteMetadataStore(':memory:');
  t.after(() => store.close());
  let fallback = false;
  const custom = {
    transaction: (write, run) => store.transaction(write, tx => {
      if (fallback) { tx.listTableParameters = undefined; }
      else {
        const list = tx.list.bind(tx);
        tx.list = scope => {
          assert.ok(scope.kind !== 'table' || scope.table, 'decoded full table definitions');
          return list(scope);
        };
      }
      return run(tx);
    }),
  };
  const server = await createMetastoreServer({ store: custom, manageDirectories: false });
  t.after(() => server.close());
  const key = { kind: 'table', catalog: 'hive', database: 'default', table: 'orders', key: '' };
  await store.transaction(true, tx => tx.put(key, entry('orders', 'Iceberg')));
  const catalog = icebergHiveCatalog(server, async path => path);
  for (const mode of [false, true]) {
    fallback = mode;
    assert.deepEqual(await catalog.listTables(['default']), [id]);
    assert.equal(await catalog.loadTable(id), 's3://bucket/a%20b/v1.metadata.json');
  }
});
