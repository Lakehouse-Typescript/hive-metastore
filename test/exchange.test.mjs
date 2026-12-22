import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { createMetastoreServer } from '../dist/index.js';
import { fixture, hasType, table } from './support.mjs';

function partitioned(name, parameters = {}) {
  return { ...table('analytics', name), parameters,
    partitionKeys: [{ name: 'day', type: 'string' }, { name: 'region', type: 'string' }] };
}

function grant(name, principal, columnName) {
  return { hiveObject: { objectType: columnName ? 5 : 3, dbName: 'analytics', objectName: name,
    ...(columnName ? { columnName } : {}) }, principalName: principal, principalType: 1,
    grantInfo: { privilege: 'SELECT', grantor: 'owner', grantorType: 1, grantOption: false } };
}

test('partition exchange validates schemas and updates statistics, grants and notifications', async t => {
  const { connect } = await fixture(t);
  const c = await connect({ protocol: 'compact', transport: 'framed' });
  await c.call('create_database', { name: 'analytics' });
  for (const name of ['source', 'destination']) {
    await c.call('create_table', partitioned(name, { PARTITION_LEVEL_PRIVILEGE: 'TRUE' }));
  }
  await c.call('create_table', { ...partitioned('different'), sd: { cols: [{ name: 'id', type: 'int' }] } });
  await c.call('grant_privileges', { privileges: [grant('source', 'source_reader'),
    grant('destination', 'dest_reader'), grant('destination', 'column_reader', 'id')] });
  for (const values of [['a', 'eu'], ['a', 'us'], ['b', 'us']]) {
    await c.call('append_partition', 'analytics', 'source', values);
  }
  await c.call('append_partition', 'analytics', 'destination', ['b', 'us']);
  const ref = (name, values, columnName) => ({ objectType: columnName ? 5 : 4, dbName: 'analytics',
    objectName: name, partValues: values, ...(columnName ? { columnName } : {}) });
  assert.equal((await c.call('get_privilege_set', ref('source', ['a', 'eu']), 'source_reader', [])).userPrivileges.source_reader.length, 1);
  await c.call('update_partition_column_statistics', {
    statsDesc: { isTblLevel: false, dbName: 'analytics', tableName: 'source', partName: 'day=a/region=eu' },
    statsObj: [{ colName: 'id', colType: 'bigint', statsData: { longStats: { numNulls: 0n, numDVs: 3n } } }],
  });
  const before = (await c.call('get_current_notificationEventId')).eventId;
  await assert.rejects(c.call('exchange_partitions', { day: 'a' }, 'analytics', 'source', 'analytics', 'different'), hasType('MetaException'));
  await assert.rejects(c.call('exchange_partitions', { typo: 'a' }, 'analytics', 'source', 'analytics', 'destination'), hasType('MetaException'));
  await assert.rejects(c.call('exchange_partitions', { day: 'b' }, 'analytics', 'source', 'analytics', 'destination'), hasType('MetaException'));
  assert.equal((await c.call('get_current_notificationEventId')).eventId, before);
  const moved = await c.call('exchange_partitions', { day: 'a' }, 'analytics', 'source', 'analytics', 'destination');
  assert.equal(moved.length, 2);
  assert.deepEqual(await c.call('get_partition_names', 'analytics', 'source', -1), ['day=b/region=us']);
  assert.equal((await c.call('get_privilege_set', ref('source', ['a', 'eu']), 'source_reader', [])).userPrivileges.source_reader, undefined);
  assert.equal((await c.call('get_privilege_set', ref('destination', ['a', 'eu']), 'dest_reader', [])).userPrivileges.dest_reader.length, 1);
  assert.equal((await c.call('get_privilege_set', ref('destination', ['a', 'eu'], 'id'), 'column_reader', [])).userPrivileges.column_reader.length, 1);
  const stats = await c.call('get_partitions_statistics_req', { dbName: 'analytics', tblName: 'destination',
    colNames: ['id'], partNames: ['day=a/region=eu'] });
  assert.deepEqual(stats.partStats, {});
  assert.equal((await c.call('get_partition', 'analytics', 'destination', ['a', 'eu'])).parameters.COLUMN_STATS_ACCURATE, undefined);
  const events = (await c.call('get_next_notification', { lastEvent: before })).events;
  assert.deepEqual(events.map(event => event.eventType), ['ADD_PARTITION', 'DROP_PARTITION', 'DROP_PARTITION']);
  const response = await c.call('exchange_partition', { day: 'a', region: 'eu' }, 'analytics', 'destination', 'analytics', 'source');
  assert.equal(response.values, undefined);
});

test('partition exchange moves custom locations and rejects shared paths', async t => {
  const work = await mkdtemp(join(process.cwd(), '.test-exchange-'));
  t.after(() => rm(work, { recursive: true, force: true }));
  const root = join(work, 'warehouse');
  const c = await createMetastoreServer({ sqlitePath: ':memory:', warehouse: root });
  try {
    await c.call('create_database', { name: 'analytics' });
    await c.call('create_table', partitioned('source'));
    await c.call('create_table', partitioned('destination'));
    const custom = pathToFileURL(join(root, 'custom')).href;
    await c.call('add_partition', { dbName: 'analytics', tableName: 'source', values: ['a', 'eu'], sd: { location: custom } });
    await c.call('add_partition', { dbName: 'analytics', tableName: 'source', values: ['b', 'eu'], sd: { location: custom } });
    await writeFile(join(fileURLToPath(custom), 'data'), 'payload');
    await assert.rejects(c.call('exchange_partitions', { day: 'a' }, 'analytics', 'source', 'analytics', 'destination'), hasType('MetaException'));
    await c.call('drop_partition', 'analytics', 'source', ['b', 'eu'], false);
    const [moved] = await c.call('exchange_partitions', { day: 'a' }, 'analytics', 'source', 'analytics', 'destination');
    assert.equal(await readFile(join(fileURLToPath(moved.sd.location), 'data'), 'utf8'), 'payload');
    await assert.rejects(stat(fileURLToPath(custom)), { code: 'ENOENT' });
  } finally { await c.close(); }
});
