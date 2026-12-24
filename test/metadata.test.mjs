import test from 'node:test';
import assert from 'node:assert/strict';
import { fixture, hasType, seed, table } from './support.mjs';

function stats(part, high, engine = 'hive') {
  return {
    statsDesc: { isTblLevel: !part, dbName: 'analytics', tableName: 'events', ...(part ? { partName: part } : {}) },
    statsObj: [{ colName: 'id', colType: 'bigint', statsData: {
      longStats: { lowValue: 1n, highValue: high, numNulls: 0n, numDVs: high },
    } }],
    engine,
  };
}

test('statistics survive partition renames and stay separate by engine', async t => {
  const { connect } = await fixture(t);
  const client = await connect({ protocol: 'compact', transport: 'framed' });
  await seed(client);
  const first = await client.call('append_partition', 'analytics', 'events', ['a']);
  await client.call('append_partition', 'analytics', 'events', ['b']);
  await client.call('update_table_column_statistics', stats('', 20n));
  await client.call('update_partition_column_statistics', stats('day=a', 5n));
  await client.call('update_partition_column_statistics', stats('day=b', 9n));
  await client.call('update_partition_column_statistics', stats('day=a', 12n, 'other'));
  const aggregate = await client.call('get_aggr_stats_for', {
    dbName: 'analytics', tblName: 'events', colNames: ['id'], partNames: ['day=a', 'day=b'], engine: 'hive',
  });
  assert.equal(aggregate.partsFound, 2n);
  assert.equal(aggregate.colStats[0].statsData.longStats.highValue, 9n);
  await client.call('markPartitionForEvent', 'analytics', 'events', { day: 'a' }, 1);
  await client.call('rename_partition', 'analytics', 'events', ['a'], { ...first, values: ['c'] });
  assert.equal(await client.call('isPartitionMarkedForEvent', 'analytics', 'events', { day: 'c' }, 1), true);
  const renamed = await client.call('get_partitions_statistics_req', {
    dbName: 'analytics', tblName: 'events', colNames: ['id'], partNames: ['day=c'], engine: 'other',
  });
  assert.equal(renamed.partStats['day=c'][0].statsData.longStats.highValue, 12n);
  assert.equal((await client.call('get_table_column_statistics', 'analytics', 'events', 'id')).statsObj[0].statsData.longStats.highValue, 20n);
  assert.equal(await client.call('delete_partition_column_statistics', 'analytics', 'events', 'day=c', 'id', 'hive'), true);
  await client.call('drop_partition', 'analytics', 'events', ['c'], false);
  assert.equal(await client.call('isPartitionMarkedForEvent', 'analytics', 'events', { day: 'b' }, 1), false);
});

test('statistics requests validate, merge and update column accuracy', async t => {
  const { connect } = await fixture(t);
  const c = await connect({ protocol: 'compact', transport: 'framed' });
  await seed(c);
  const first = stats('', 5n), second = stats('', 9n);
  first.statsObj[0].statsData.longStats.numNulls = 2n;
  second.statsObj[0].statsData.longStats.numNulls = 3n;
  await c.call('update_table_column_statistics_req', { colStats: [first] });
  const accuracy = async () => JSON.parse((await c.call('get_table', 'analytics', 'events')).parameters.COLUMN_STATS_ACCURATE);
  assert.deepEqual(await accuracy(), { COLUMN_STATS: { id: 'true' } });
  await assert.rejects(c.call('update_table_column_statistics_req', { colStats: [first, second] }), hasType('InvalidInputException'));
  await assert.rejects(c.call('update_table_column_statistics_req', { colStats: [second], needMerge: true }), hasType('InvalidInputException'));
  await c.call('set_aggr_stats_for', { colStats: [second], needMerge: true });
  const merged = (await c.call('get_table_column_statistics', 'analytics', 'events', 'id')).statsObj[0];
  assert.equal(merged.statsData.longStats.numNulls, 5n);
  assert.equal(merged.statsData.longStats.highValue, 9n);
  await assert.rejects(c.call('get_table_column_statistics', 'analytics', 'events', 'value'), hasType('NoSuchObjectException'));
  await c.call('update_table_column_statistics', { ...first, engine: 'other' });
  await c.call('delete_table_column_statistics', 'analytics', 'events', 'id', 'hive');
  assert.deepEqual(await accuracy(), { COLUMN_STATS: { id: 'true' } });
  await c.call('delete_table_column_statistics', 'analytics', 'events', 'id', 'other');
  assert.equal((await c.call('get_table', 'analytics', 'events')).parameters.COLUMN_STATS_ACCURATE, undefined);
});

test('requested column statistics follow the engine and partition accuracy', async t => {
  const { connect } = await fixture(t);
  const c = await connect({ protocol: 'compact', transport: 'framed' });
  await seed(c);
  for (const day of ['a', 'b', 'c']) await c.call('append_partition', 'analytics', 'events', [day]);
  await c.call('update_table_column_statistics', stats('', 10n, 'other'));
  await c.call('update_partition_column_statistics', stats('day=a', 5n, 'other'));
  await c.call('update_partition_column_statistics', stats('day=b', 9n, 'hive'));
  const request = { dbName: 'analytics', tblName: 'events', getColumnStats: true, engine: 'other' };
  assert.equal((await c.call('get_table_req', request)).table.colStats.statsObj[0].statsData.longStats.highValue, 10n);
  assert.equal((await c.call('get_table_req', { ...request, engine: 'missing' })).table.colStats, undefined);
  const byNames = { db_name: 'analytics', tbl_name: 'events', names: ['day=a', 'day=b', 'day=c'], engine: 'other' };
  const plain = (await c.call('get_partitions_by_names_req', byNames)).partitions;
  assert.ok(plain.every(part => part.colStats === undefined));
  const withStats = (await c.call('get_partitions_by_names_req', { ...byNames, get_col_stats: true })).partitions;
  assert.equal(withStats[0].colStats.statsObj[0].statsData.longStats.highValue, 5n);
  assert.equal(withStats[1].colStats, undefined);
  assert.equal(withStats[2].colStats, undefined);
});

test('statistics deletion without partition names covers every partition', async t => {
  const { server: c } = await fixture(t);
  await seed(c);
  for (const value of ['a', 'b']) {
    await c.call('append_partition', 'analytics', 'events', [value]);
    await c.call('update_partition_column_statistics', stats('day=' + value, 5n));
  }
  assert.equal(await c.call('delete_column_statistics_req', {
    db_name: 'analytics', tbl_name: 'events', col_names: ['id'],
  }), true);
  const result = await c.call('get_partitions_statistics_req', {
    dbName: 'analytics', tblName: 'events', colNames: ['id'], partNames: ['day=a', 'day=b'],
  });
  assert.deepEqual(result.partStats, {});
});

test('statistics compliance follows the requested write-id snapshot', async t => {
  const { server: c } = await fixture(t);
  await c.call('create_database', { name: 'analytics' });
  await c.call('create_table', { ...table('analytics', 'events', false), parameters: {
    transactional: 'true', COLUMN_STATS_ACCURATE: '{"BASIC_STATS":"true"}',
  } });
  const snapshot = 'analytics.events:2:9223372036854775807::';
  const hidden = 'analytics.events:2:1:1:';
  await c.call('update_table_column_statistics_req', { colStats: [stats('', 5n)], writeId: 1n, validWriteIdList: snapshot });
  const request = { dbName: 'analytics', tblName: 'events', getColumnStats: true };
  const plain = await c.call('get_table_req', request);
  assert.equal(plain.isStatsCompliant, undefined);
  assert.equal(plain.table.isStatsCompliant, undefined);
  assert.equal(plain.table.colStats.isStatsCompliant, undefined);
  const valid = await c.call('get_table_req', { ...request, validWriteIdList: snapshot });
  assert.equal(valid.table.isStatsCompliant, true);
  assert.equal(valid.table.colStats.isStatsCompliant, true);
  const invalid = await c.call('get_table_req', { ...request, validWriteIdList: hidden });
  assert.equal(invalid.table.isStatsCompliant, false);
  assert.equal(invalid.table.colStats, undefined);
  assert.equal(invalid.table.parameters.COLUMN_STATS_ACCURATE, undefined);
  const statsRequest = { dbName: 'analytics', tblName: 'events', colNames: ['id'] };
  assert.deepEqual(await c.call('get_table_statistics_req', { ...statsRequest, validWriteIdList: hidden }), { tableStats: [] });
  assert.equal((await c.call('get_table_statistics_req', { ...statsRequest, validWriteIdList: snapshot })).tableStats.length, 1);
  assert.equal((await c.call('get_table_req', { ...request, validWriteIdList: snapshot })).table.isStatsCompliant, true);
  await assert.rejects(c.call('update_table_column_statistics', stats('', 7n)), hasType('MetaException'));
});

test('statistics requests ignore missing partitions and honor empty column lists', async t => {
  const { server: c } = await fixture(t);
  await seed(c);
  await c.call('append_partition', 'analytics', 'events', ['a']);
  await c.call('update_table_column_statistics', stats('', 5n));
  await c.call('update_partition_column_statistics', stats('day=a', 5n));
  const request = { dbName: 'analytics', tblName: 'events', colNames: [], partNames: ['day=a', 'day=missing'] };
  assert.deepEqual(await c.call('get_table_statistics_req', request), { tableStats: [] });
  assert.deepEqual(await c.call('get_partitions_statistics_req', request), { partStats: {} });
  assert.deepEqual(await c.call('get_aggr_stats_for', request), { colStats: [], partsFound: 0n });
  const result = await c.call('get_partitions_statistics_req', { ...request, colNames: ['id'] });
  assert.deepEqual(Object.keys(result.partStats), ['day=a']);
  const aggregate = await c.call('get_aggr_stats_for', { ...request, colNames: ['id'], partNames: ['day=a', 'day=a'] });
  assert.equal(aggregate.partsFound, 1n);
  await c.call('append_partition', 'analytics', 'events', ['b']);
  await c.call('update_partition_column_statistics', {
    statsDesc: { isTblLevel: false, dbName: 'analytics', tableName: 'events', partName: 'day=b' },
    statsObj: [{ colName: 'value', colType: 'string', statsData: {
      stringStats: { maxColLen: 8n, avgColLen: 4, numNulls: 2n, numDVs: 4n },
    } }],
  });
  const partial = await c.call('get_aggr_stats_for', { ...request, colNames: ['id', 'value'], partNames: ['day=a', 'day=b'] });
  assert.equal(partial.partsFound, 0n);
  assert.deepEqual(partial.colStats.map(stat => stat.colName).sort(), ['id', 'value']);
});

test('partition statistics respect snapshots and invalidate stale accuracy', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  await c.call('create_database', { name: 'analytics' });
  await c.call('create_table', { ...table(), parameters: { transactional: 'true' } });
  await c.call('add_partition', { dbName: 'analytics', tableName: 'events', values: ['a'],
    parameters: { COLUMN_STATS_ACCURATE: '{"BASIC_STATS":"true"}' } });
  const snapshot = 'analytics.events:2:9223372036854775807::';
  const hidden = 'analytics.events:2:9223372036854775807::1';
  await c.call('update_partition_column_statistics_req', { colStats: [stats('day=a', 5n)],
    writeId: 1n, validWriteIdList: snapshot });
  const request = { dbName: 'analytics', tblName: 'events', colNames: ['id'], partNames: ['day=a'] };
  assert.equal((await c.call('get_partitions_statistics_req', { ...request, validWriteIdList: snapshot })).partStats['day=a'].length, 1);
  assert.deepEqual(await c.call('get_partitions_statistics_req', { ...request, validWriteIdList: hidden }), { partStats: {} });
  await assert.rejects(c.call('get_aggr_stats_for', { ...request, validWriteIdList: hidden }), /Missing result/);
  await c.call('update_partition_column_statistics_req', { colStats: [stats('day=a', 7n)],
    writeId: 2n, validWriteIdList: 'analytics.events:2:1:1:' });
  const part = await c.call('get_partition', 'analytics', 'events', ['a']);
  assert.equal(part.writeId, 2n);
  assert.equal(part.parameters.COLUMN_STATS_ACCURATE, undefined);
});

test('table renames preserve statistics, grants, constraints and open transactions', async t => {
  const { server: c } = await fixture(t);
  await seed(c);
  await c.call('create_database', { name: 'archive' });
  await c.call('create_table', table('analytics', 'dependents', false));
  await c.call('append_partition', 'analytics', 'events', ['a']);
  await c.call('update_table_column_statistics', stats('', 5n));
  await c.call('update_partition_column_statistics', stats('day=a', 8n));
  const refs = [
    { objectType: 3, dbName: 'analytics', objectName: 'events' },
    { objectType: 4, dbName: 'analytics', objectName: 'events', partValues: ['a'] },
  ];
  await c.call('grant_privileges', { privileges: refs.map(hiveObject => ({
    hiveObject, principalName: 'user06', principalType: 1,
    grantInfo: { privilege: 'SELECT', grantor: 'user03', grantorType: 1, grantOption: false },
  })) });
  await c.call('add_primary_key', { primaryKeyCols: [{
    table_db: 'analytics', table_name: 'events', column_name: 'id', key_seq: 1, pk_name: 'events_pk',
  }] });
  await c.call('add_foreign_key', { foreignKeyCols: [{
    pktable_db: 'analytics', pktable_name: 'events', pkcolumn_name: 'id',
    fktable_db: 'analytics', fktable_name: 'dependents', fkcolumn_name: 'id',
    key_seq: 1, fk_name: 'dependent_fk', pk_name: 'events_pk',
  }] });
  const [txn] = (await c.call('open_txns', { num_txns: 1, user: 'user03', hostname: 'localhost' })).txn_ids;
  await c.call('allocate_table_write_ids', { dbName: 'analytics', tableName: 'events', txnIds: [txn] });
  await c.call('lock', { txnid: txn, user: 'user03', hostname: 'localhost', component: [{
    dbname: 'analytics', tablename: 'events', level: 2, type: 2, operationType: 3,
  }] });
  await c.call('add_dynamic_partitions', { txnid: txn, writeid: 1n, dbname: 'analytics',
    tablename: 'events', partitionnames: ['day=a'], operationType: 3 });
  await c.call('compact2', { dbname: 'analytics', tablename: 'events', type: 2 });
  const old = await c.call('get_table', 'analytics', 'events');
  await c.call('alter_table', 'analytics', 'events', { ...old, dbName: 'archive', tableName: 'orders' });
  const tableStats = await c.call('get_table_column_statistics', 'archive', 'orders', 'id');
  const partStats = await c.call('get_partition_column_statistics', 'archive', 'orders', 'day=a', 'id');
  assert.equal(tableStats.statsDesc.tableName, 'orders');
  assert.equal(partStats.statsDesc.dbName, 'archive');
  for (const ref of refs) {
    const result = await c.call('get_privilege_set', { ...ref, dbName: 'archive', objectName: 'orders' }, 'user06', []);
    assert.equal(result.userPrivileges.user06[0].privilege, 'SELECT');
  }
  assert.equal((await c.call('get_primary_keys', { db_name: 'archive', tbl_name: 'orders' })).primaryKeys[0].table_name, 'orders');
  assert.equal((await c.call('get_foreign_keys', { foreign_db_name: 'analytics', foreign_tbl_name: 'dependents',
    parent_db_name: 'archive', parent_tbl_name: 'orders' })).foreignKeys[0].pktable_name, 'orders');
  assert.equal((await c.call('show_locks', { dbname: 'archive', tablename: 'orders' })).locks.length, 1);
  assert.equal((await c.call('show_compact', { dbName: 'archive', tbName: 'orders' })).compacts.length, 1);
  await c.call('commit_txn', { txnid: txn });
  const [next] = (await c.call('open_txns', { num_txns: 1, user: 'user03', hostname: 'localhost' })).txn_ids;
  const allocated = await c.call('allocate_table_write_ids', { dbName: 'archive', tableName: 'orders', txnIds: [next] });
  assert.equal(allocated.txnToWriteIds[0].writeId, 2n);
  await c.call('abort_txn', { txnid: next });
});

test('schema changes invalidate affected statistics and cascade partition columns', async t => {
  const { server: c } = await fixture(t);
  await seed(c);
  const part = await c.call('append_partition', 'analytics', 'events', ['a']);
  const valueStats = { colName: 'value', colType: 'string', statsData: {
    stringStats: { maxColLen: 3n, avgColLen: 2, numNulls: 0n, numDVs: 2n },
  } };
  for (const target of ['', 'day=a']) {
    const value = stats(target, 5n);
    value.statsObj.push(valueStats);
    await c.call(target ? 'update_partition_column_statistics' : 'update_table_column_statistics', value);
  }
  const old = await c.call('get_table', 'analytics', 'events');
  const sd = { ...old.sd, cols: [{ name: 'id', type: 'int' }, { name: 'value', type: 'string' }] };
  await c.call('alter_table_with_cascade', 'analytics', 'events', { ...old, sd }, true);
  assert.equal((await c.call('get_partition', 'analytics', 'events', ['a'])).sd.cols[0].type, 'int');
  for (const target of ['', 'day=a']) {
    const result = target
      ? await c.call('get_partitions_statistics_req', { dbName: 'analytics', tblName: 'events', partNames: [target], colNames: ['id', 'value'] })
      : await c.call('get_table_statistics_req', { dbName: 'analytics', tblName: 'events', colNames: ['id', 'value'] });
    assert.deepEqual((target ? result.partStats[target] : result.tableStats).map(s => s.colName), ['value']);
  }
  assert.deepEqual(JSON.parse((await c.call('get_partition', 'analytics', 'events', ['a'])).parameters.COLUMN_STATS_ACCURATE),
    { COLUMN_STATS: { value: 'true' } });
  await assert.rejects(c.call('alter_table', 'analytics', 'events', {
    ...old, partitionKeys: [{ name: 'different', type: 'string' }],
  }), hasType('InvalidOperationException'));
  await c.call('alter_partition', 'analytics', 'events', { ...part, sd: {
    ...part.sd, cols: [{ name: 'id', type: 'bigint' }, { name: 'value', type: 'int' }],
  } });
  await assert.rejects(c.call('get_partition_column_statistics', 'analytics', 'events', 'day=a', 'value'), hasType('NoSuchObjectException'));
});

test('roles, grants, constraints and schema registry', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  await seed(c);
  assert.equal(await c.call('create_role', { roleName: 'reader', ownerName: 'user03' }), true);
  assert.equal(await c.call('grant_role', 'reader', 'user06', 1, 'user03', 1, true), true);
  const ref = { objectType: 3, dbName: 'analytics', objectName: 'events' };
  assert.equal(await c.call('grant_privileges', { privileges: [{
    hiveObject: ref, principalName: 'reader', principalType: 2,
    grantInfo: { privilege: 'SELECT', grantor: 'user03', grantorType: 1, grantOption: true },
  }] }), true);
  const granted = await c.call('get_privilege_set', ref, 'user06', []);
  assert.equal(granted.rolePrivileges.reader[0].privilege, 'SELECT');
  assert.deepEqual((await c.call('get_role_grants_for_principal', { principal_name: 'user06', principal_type: 1 }))
    .principalGrants.map(g => g.roleName), ['reader', 'public']);

  await c.call('add_primary_key', { primaryKeyCols: [{
    table_db: 'analytics', table_name: 'events', column_name: 'id', key_seq: 1, pk_name: 'events_pk',
  }] });
  assert.equal((await c.call('get_primary_keys', { db_name: 'analytics', tbl_name: 'events' })).primaryKeys[0].pk_name, 'events_pk');
  await c.call('drop_constraint', { dbname: 'analytics', tablename: 'events', constraintname: 'events_pk' });
  assert.equal((await c.call('get_all_table_constraints', {
    catName: 'hive', dbName: 'analytics', tblName: 'events',
  })).allTableConstraints.primaryKeys.length, 0);

  const name = { catName: 'hive', dbName: 'analytics', schemaName: 'event_schema' };
  await c.call('create_ischema', { name: 'event_schema', catName: 'hive', dbName: 'analytics', schemaType: 1 });
  await c.call('add_schema_version', { schema: name, version: 1, state: 1,
    cols: [{ name: 'id', type: 'bigint' }], schemaText: '{"type":"record"}' });
  assert.equal((await c.call('get_schema_latest_version', name)).version, 1);
  await c.call('add_serde', { name: 'events_serde', serializationLib: 'example.Serde' });
  await c.call('map_schema_version_to_serde', { schemaVersion: { schema: name, version: 1 }, serdeName: 'events_serde' });
  assert.equal((await c.call('get_schema_version', { schema: name, version: 1 })).serDe.name, 'events_serde');
  await c.call('set_schema_version_state', { schemaVersion: { schema: name, version: 1 }, state: 5 });
  await assert.rejects(c.call('drop_ischema', name), e => Boolean(e.type));
  await c.call('drop_schema_version', { schema: name, version: 1 });
  await c.call('drop_ischema', name);
});

test('notifications describe mutations and preserve thrift object JSON', async t => {
  const { connect } = await fixture(t);
  const c = await connect({ protocol: 'compact' });
  await seed(c);
  await c.call('append_partition', 'analytics', 'events', ['today']);
  const id = await c.call('get_current_notificationEventId');
  const notifications = await c.call('get_next_notification', { lastEvent: 0n, maxEvents: 100 });
  assert.equal(id.eventId, notifications.events.at(-1).eventId);
  assert.deepEqual(notifications.events.map(e => e.eventType), ['CREATE_DATABASE', 'CREATE_TABLE', 'ADD_PARTITION']);
  for (const event of notifications.events) assert.doesNotThrow(() => JSON.parse(event.message));
  const tableEvent = JSON.parse(notifications.events[1].message);
  assert.ok(tableEvent.tableObjJson);
  assert.equal(typeof JSON.parse(tableEvent.tableObjJson), 'object');
});
