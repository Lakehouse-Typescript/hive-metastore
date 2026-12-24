import test from 'node:test';
import assert from 'node:assert/strict';
import { fixture, hasType, seed, table } from './support.mjs';

for (const protocol of ['binary', 'compact']) for (const transport of ['buffered', 'framed']) {
  test('catalog and partition lifecycle over ' + protocol + '/' + transport, async t => {
    const { connect } = await fixture(t);
    const client = await connect({ protocol, transport });
    assert.deepEqual(await client.call('get_all_databases'), ['default']);
    await client.call('create_database_req', {
      databaseName: 'analytics', description: 'Analytics', parameters: { team: 'data' },
    });
    await assert.rejects(client.call('create_database', { name: 'analytics' }), hasType('AlreadyExistsException'));
    await client.call('create_table_req', { table: table() });
    const result = await client.call('get_table_req', { dbName: 'analytics', tblName: 'events' });
    assert.equal(result.table.tableName, 'events');
    assert.equal(result.table.sd.cols[0].type, 'bigint');
    assert.equal(typeof result.table.id, 'bigint');
    assert.deepEqual((await client.call('get_schema', 'analytics', 'events')).map(c => c.name), ['id', 'value', 'day']);
    assert.deepEqual(await client.call('get_tables', 'analytics', 'ev*'), ['events']);

    const first = await client.call('append_partition', 'analytics', 'events', ['2026-12-16']);
    assert.deepEqual(first.values, ['2026-12-16']);
    await client.call('append_partition_by_name', 'analytics', 'events', 'day=2026-12-17');
    await client.call('append_partition', 'analytics', 'events', ['a/b']);
    assert.deepEqual(await client.call('get_partition_names', 'analytics', 'events', -1),
      ['day=2026-12-16', 'day=2026-12-17', 'day=a%2Fb']);
    assert.match((await client.call('get_partition_by_name', 'analytics', 'events', 'day=a%2Fb')).sd.location, /day=a%2Fb$/);
    assert.equal((await client.call('get_partitions_by_filter', 'analytics', 'events', "day >= '2026-12-17'", -1)).length, 2);
    assert.equal((await client.call('get_partitions_by_names_req', {
      db_name: 'analytics', tbl_name: 'events', names: ['day=a%2Fb'],
    })).partitions[0].values[0], 'a/b');
    const specs = await client.call('get_partitions_with_specs', {
      dbName: 'analytics', tblName: 'events', filterSpec: { filterMode: 0, filters: ['day=a%2Fb'] },
    });
    assert.deepEqual(specs.partitionSpec[0].sharedSDPartitionSpec.partitions[0].values, ['a/b']);
    const renamed = { ...first, values: ['2026-12-18'] };
    await client.call('rename_partition', 'analytics', 'events', ['2026-12-16'], renamed);
    assert.equal((await client.call('get_partition', 'analytics', 'events', ['2026-12-18'])).values[0], '2026-12-18');
    await client.call('drop_partition_by_name', 'analytics', 'events', 'day=a%2Fb', false);
    await assert.rejects(client.call('get_partition', 'analytics', 'events', ['a/b']), hasType('NoSuchObjectException'));
    await assert.rejects(client.call('drop_database', 'analytics', false, false), hasType('InvalidOperationException'));
    await client.call('drop_database', 'analytics', false, true);
    await assert.rejects(client.call('get_database', 'analytics'), hasType('NoSuchObjectException'));
  });
}

test('catalogs, table alteration and filtering', async t => {
  const { server } = await fixture(t);
  const call = server.call.bind(server);
  await call('create_catalog', { catalog: { name: 'other', locationUri: 'file:///warehouse/other' } });
  await call('create_database', { name: 'reports', catalogName: 'other' });
  await call('create_table', { ...table('reports', 'daily'), catName: 'other' });
  assert.equal((await call('get_table_req', { catName: 'other', dbName: 'reports', tblName: 'daily' })).table.tableName, 'daily');
  await seed(server);
  await call('create_table', table('analytics', 'archive', false));
  assert.deepEqual(await call('get_table_names_by_filter', 'analytics',
    "hive_filter_field_tablename__ LIKE 'ev.*'", -1), ['events']);
  const old = await call('get_table', 'analytics', 'events');
  await call('alter_table', 'analytics', 'events', { ...old, tableName: 'renamed' });
  assert.equal((await call('get_table', 'analytics', 'renamed')).id, old.id);
  await assert.rejects(call('get_table', 'analytics', 'events'), e => Boolean(e.type));
  await call('drop_database_req', { name: 'reports', catalogName: 'other', ignoreUnknownDb: false, deleteData: false, cascade: true });
  assert.equal((await call('get_catalog', { name: 'other' })).catalog.name, 'other');
});

test('partition specs group descriptors and round-trip special locations', async t => {
  const { server: c } = await fixture(t);
  await seed(c);
  const first = await c.call('append_partition', 'analytics', 'events', ['a/b']);
  await c.call('append_partition', 'analytics', 'events', ['b']);
  const table = await c.call('get_table', 'analytics', 'events');
  await c.call('add_partition', { ...first, values: ['variant'], sd: {
    ...first.sd, location: table.sd.location + '/day=variant', cols: [{ name: 'id', type: 'int' }],
  } });
  await c.call('add_partition', { ...first, values: ['custom'], sd: { ...first.sd, location: 'file:///outside/custom' } });
  const request = { dbName: 'analytics', tblName: 'events' };
  const specs = (await c.call('get_partitions_with_specs', request)).partitionSpec;
  assert.equal(specs.length, 3);
  const shared = specs.find(s => s.sharedSDPartitionSpec?.partitions.length === 2);
  assert.deepEqual(shared.sharedSDPartitionSpec.partitions.map(p => p.values[0]).sort(), ['a/b', 'b']);
  assert.equal(shared.rootPath, table.sd.location);
  assert.equal(specs.find(s => s.partitionList).partitionList.partitions[0].values[0], 'custom');
  const projected = (await c.call('get_partitions_with_specs', { ...request,
    projectionSpec: { fieldList: ['values'] } })).partitionSpec;
  assert.equal(projected.length, 1);
  assert.deepEqual(projected[0].sharedSDPartitionSpec.sd, {});
  for (const value of ['a/b', 'b']) await c.call('drop_partition', 'analytics', 'events', [value], false);
  assert.equal(await c.call('add_partitions_pspec', [shared]), 2);
  assert.equal((await c.call('get_partition', 'analytics', 'events', ['a/b'])).sd.location, first.sd.location);
});

test('batch changes roll back metadata on failure', async t => {
  const { server } = await fixture(t);
  const call = server.call.bind(server);
  await seed(server);
  await assert.rejects(call('add_partitions', [
    { dbName: 'analytics', tableName: 'events', values: ['one'] },
    { dbName: 'analytics', tableName: 'events', values: ['one'] },
  ]), hasType('MetaException'));
  await call('append_partition', 'analytics', 'events', ['two']);
  await assert.rejects(call('add_partitions', [
    { dbName: 'analytics', tableName: 'events', values: ['one'] },
    { dbName: 'analytics', tableName: 'events', values: ['two'] },
  ]), hasType('AlreadyExistsException'));
  assert.deepEqual(await call('get_partition_names', 'analytics', 'events', -1), ['day=two']);
  const events = await call('get_next_notification', { lastEvent: 0n });
  assert.equal(events.events.filter(e => e.eventType === 'ADD_PARTITION').length, 1);
});

test('partition expression drops are atomic and respect archive protection', async t => {
  const { server: c } = await fixture(t, { async evaluatePartitionExpression(expression, partitions) {
    const value = Buffer.from(expression).toString();
    return { partitions: partitions.filter(part => part.values[0] === value), hasUnknownPartitions: value === 'unknown' };
  } });
  await seed(c);
  for (const value of ['a', 'b']) await c.call('append_partition', 'analytics', 'events', [value]);
  await c.call('add_partition', { dbName: 'analytics', tableName: 'events', values: ['archived'],
    parameters: { is_archived: 'true', archiving_level: '0', original_location: 'file:///warehouse/archive' } });
  const drop = (exprs, extra = {}) => c.call('drop_partitions_req', {
    dbName: 'analytics', tblName: 'events', parts: { exprs }, ifExists: false, ...extra,
  });
  await assert.rejects(drop([{ expr: Buffer.from('a') }, { expr: Buffer.from('unknown') }]), hasType('MetaException'));
  await assert.rejects(drop([{ expr: Buffer.from('missing') }]), hasType('NoSuchObjectException'));
  await assert.rejects(drop([{ expr: Buffer.from('archived'), partArchiveLevel: 1 }]), hasType('MetaException'));
  assert.equal((await c.call('get_partitions', 'analytics', 'events', -1)).length, 3);
  const result = await drop([{ expr: Buffer.from('a') }, { expr: Buffer.from('archived'), partArchiveLevel: 1 }],
    { ignoreProtection: true, skipColumnSchemaForPartition: true });
  assert.deepEqual(result.partitions.map(part => part.values[0]), ['a', 'archived']);
  assert.equal(result.partitions[0].sd.cols, undefined);
  assert.deepEqual(await c.call('get_partition_names', 'analytics', 'events', -1), ['day=b']);
});

test('partition name requests honor the empty filter, ordering and default marker', async t => {
  const calls = [];
  const { connect } = await fixture(t, { async evaluatePartitionExpression(expr, partitions, _table, options) {
    calls.push(options.defaultPartitionName);
    return { partitions: Buffer.from(expr).toString() === 'none' ? [] : partitions, hasUnknownPartitions: false };
  } });
  const c = await connect({ protocol: 'compact', transport: 'framed' });
  await c.call('create_database', { name: 'analytics' });
  await c.call('create_table', { ...table(), partitionKeys: [
    { name: 'bucket', type: 'int' }, { name: 'region', type: 'string' },
  ] });
  for (const values of [['2', 'a'], ['10', 'a'], ['1', 'b'], ['DEFAULT', 'z']]) {
    await c.call('append_partition', 'analytics', 'events', values);
  }
  const request = { dbName: 'analytics', tblName: 'events', expr: Buffer.from([255]), defaultPartitionName: 'DEFAULT' };
  assert.deepEqual(await c.call('get_partition_names_req', { ...request, order: '0:+', maxParts: 3 }),
    ['bucket=1/region=b', 'bucket=2/region=a', 'bucket=10/region=a']);
  assert.deepEqual(await c.call('get_partition_names_req', { ...request, order: '1,0:+-' }),
    ['bucket=10/region=a', 'bucket=2/region=a', 'bucket=1/region=b', 'bucket=DEFAULT/region=z']);
  await assert.rejects(c.call('get_partition_names_req', { ...request, order: '0,1:+' }), hasType('MetaException'));
  await assert.rejects(c.call('get_partition_names_req', { ...request, order: '4:+' }), hasType('MetaException'));
  assert.deepEqual(calls, []);
  const empty = await c.call('get_partitions_spec_by_expr', { ...request, expr: Buffer.from('none') });
  assert.deepEqual(empty.partitionsSpec, []);
  assert.deepEqual(calls, ['DEFAULT']);
});
