import assert from 'node:assert/strict';
import test from 'node:test';
import { createMetastoreServer, SQLiteMetadataStore } from '../dist/index.js';
import { fixture, table } from './support.mjs';

test('a compact Thrift table projection fetches the requested names in order across pages', async t => {
  const { connect, server } = await fixture(t);
  const client = await connect({ protocol: 'compact', transport: 'framed' });
  await server.call('create_database', { name: 'sales' });
  for (const name of ['receipts', 'locations', 'returns']) {
    await server.call('create_table', {
      ...table('sales', name, false),
      parameters: { table_type: 'ICEBERG', metadata_location: 'file:/root/' + name + '/v2.metadata.json' },
    });
  }
  const missing = Array.from({ length: 500 }, (_, i) => 'missing_' + i);
  const tblNames = ['RETURNS', ...missing, 'receipts', 'returns', 'locations'];
  const { tables } = await client.call('get_table_objects_by_name_req', {
    dbName: 'sales', tblNames, projectionSpec: { fieldList: ['tableName', 'sd.location', 'parameters'] },
  });
  assert.deepEqual(tables.map(item => item.tableName), ['returns', 'receipts', 'locations']);
  for (const item of tables) {
    assert.deepEqual(Object.keys(item.sd), ['location']);
    assert.equal(item.parameters.metadata_location, 'file:/root/' + item.tableName + '/v2.metadata.json');
  }
  const full = await client.call('get_table_objects_by_name', 'sales', tblNames);
  assert.deepEqual(full.map(item => item.tableName), ['returns', 'receipts', 'locations']);
  assert.ok(full.every(item => item.sd.cols.length === 2));
  const filtered = await client.call('get_table_objects_by_name_req', {
    dbName: 'sales', tblNames, tablesPattern: 're*', projectionSpec: { fieldList: ['tableName'] },
  });
  assert.deepEqual(filtered.tables.map(t => t.tableName), ['returns', 'receipts']);
  assert.ok(filtered.tables.every(t => t.sd === undefined && t.parameters === undefined));
  assert.deepEqual(await client.call('get_table_objects_by_name', 'sales', []), []);
});

test('a host store may return unordered pages or supply single-key reads', async t => {
  const store = new SQLiteMetadataStore(':memory:');
  t.after(() => store.close());
  const reads = [];
  let fallback = false;
  const host = {
    close: async () => {},
    transaction: (write, run) => store.transaction(write, async tx => {
      const read = tx.getTables.bind(tx);
      tx.getTables = fallback ? undefined : async (catalog, database, names) => {
        reads.push(names.length);
        return (await read(catalog, database, names)).reverse();
      };
      return run(tx);
    }),
  };
  const server = await createMetastoreServer({ store: host, manageDirectories: false });
  t.after(() => server.close());
  await server.call('create_database', { name: 'sales' });
  for (const name of ['tax', 'discounts']) await server.call('create_table', table('sales', name, false));
  const names = ['discounts', 'tax', ...Array.from({ length: 499 }, (_, i) => 'unknown_' + i)];
  const read = () => server.call('get_table_objects_by_name', 'sales', names);
  const first = await read();
  assert.deepEqual(reads, [500, 1]);
  assert.deepEqual(first.map(entry => entry.tableName), ['discounts', 'tax']);
  fallback = true;
  assert.deepEqual(await read(), first);
});

test('table storage preserves tagged data, literal marker keys and independent values', async t => {
  const store = new SQLiteMetadataStore(':memory:');
  t.after(() => store.close());
  const address = { kind: 'table', catalog: 'hive', database: 'sales', table: 'orders', key: '' };
  const value = {
    id: 9007199254740993n, decimals: [new Map([[1n, new Set([2n])]])],
    data: Buffer.from([0, 255]), parameters: { $hms: 'literal', ['__proto__']: 'field' },
  };
  await store.transaction(true, async tx => {
    await tx.put(address, value);
    await tx.put({ ...address, database: 'staging' }, { id: 0n });
    await tx.put({ ...address, key: 'extra' }, { id: 2n });
  });
  await store.transaction(false, async tx => {
    const rows = await tx.getTables('hive', 'sales', ['orders']);
    assert.deepEqual(rows, [{ key: address, value }]);
    rows[0].value.data.fill(1);
    rows[0].value.decimals[0].clear();
    assert.deepEqual(await tx.get(address), value);
  });
});
