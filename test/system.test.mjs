import test from 'node:test';
import assert from 'node:assert/strict';
import { methods } from '../dist/generated/schema.js';
import { fixture, hasType, seed } from './support.mjs';

test('every Hive service method has a registered handler', async t => {
  const { server } = await fixture(t);
  assert.deepEqual(Object.keys(methods).filter(name => !server.registry.has(name)), []);
});

test('legacy type names retain their case and follow Hive responses', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  assert.equal(await c.call('create_type', { name: 'Person', fields: [{ name: 'id', type: 'int' }] }), true);
  assert.equal((await c.call('get_type', ' Person ')).name, 'Person');
  await assert.rejects(c.call('get_type', 'person'), hasType('NoSuchObjectException'));
  assert.equal(await c.call('create_type', { name: 'person' }), true);
  assert.deepEqual((await c.call('get_type', 'person')).fields, []);
  await assert.rejects(c.call('create_type', { name: 'Person' }), hasType('AlreadyExistsException'));
  for (const name of ['', 'bad-name', ' Person ']) {
    await assert.rejects(c.call('create_type', { name }), hasType('InvalidObjectException'));
  }
  await assert.rejects(c.call('get_type_all', 'Person'), hasType('MetaException'));
  assert.equal(await c.call('drop_type', 'missing'), true);
  assert.equal(await c.call('drop_type', ' Person '), true);
  assert.equal((await c.call('get_type', 'person')).name, 'person');
});

test('property maps support read-only expressions and projections', async t => {
  const { connect } = await fixture(t);
  const c = await connect({ protocol: 'compact', transport: 'framed' });
  await c.call('set_properties', { nameSpace: 'hms', propertyMap: {
    'theme': 'dark', 'analytics.events.priority': 'high', 'analytics.events.owner': 'user03',
    'analytics.archive.priority': 'low', 'analytics.archive.owner': 'user06',
  } });
  const result = await c.call('get_properties', {
    nameSpace: 'hms', mapPrefix: 'analytics',
    mapPredicate: "priority == 'high' and size(owner) > 2",
    mapSelection: ['owner', "{'label': priority}"],
  });
  assert.deepEqual(result.properties, { 'analytics.events': { owner: 'user03', label: 'high' } });
  const matched = await c.call('get_properties', {
    nameSpace: 'hms', mapPrefix: 'analytics', mapPredicate: "owner =~ 'user03.*' && priority !~ ['low']",
  });
  assert.equal(matched.properties['analytics.events'].owner, 'user03');
  assert.deepEqual((await c.call('get_properties', { nameSpace: 'hms', mapPrefix: '' })).properties.hms, { theme: 'dark' });
  await assert.rejects(c.call('get_properties', { nameSpace: 'unknown', mapPrefix: '' }), hasType('NoSuchObjectException'));
  await assert.rejects(c.call('get_properties', {
    nameSpace: 'hms', mapPrefix: '', mapPredicate: "owner = 'user03'",
  }), hasType('MetaException'));
});

test('file metadata, runtime statistics, functions and types persist through the wire', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  await seed(c);
  await c.call('put_file_metadata', { fileIds: [42n, 43n], metadata: [Buffer.from('one'), Buffer.from('two')], type: 1 });
  const files = await c.call('get_file_metadata', { fileIds: [42n, 43n, 44n] });
  assert.equal(files.isSupported, true);
  assert.equal(Buffer.from(files.metadata.get(42n)).toString(), 'one');
  await c.call('clear_file_metadata', { fileIds: [42n] });
  assert.equal((await c.call('get_file_metadata', { fileIds: [42n] })).metadata.size, 0);
  assert.equal((await c.call('get_file_metadata_by_expr', { fileIds: [43n], expr: Buffer.from('expr') })).isSupported, false);

  await c.call('add_runtime_stats', { createTime: 10, weight: 1, payload: Buffer.from('first') });
  await c.call('add_runtime_stats', { createTime: 20, weight: 1, payload: Buffer.from('second') });
  const stats = await c.call('get_runtime_stats', { maxWeight: 1, maxCreateTime: 0 });
  assert.equal(stats.length, 1);
  assert.equal(Buffer.from(stats[0].payload).toString(), 'second');

  await c.call('create_function', {
    functionName: 'normalize', dbName: 'analytics', className: 'example.Normalize',
    ownerName: 'user03', ownerType: 1, functionType: 1, resourceUris: [],
  });
  assert.deepEqual(await c.call('get_functions', 'analytics', '*'), ['normalize']);
  assert.equal((await c.call('get_function', 'analytics', 'normalize')).className, 'example.Normalize');
  await c.call('drop_function', 'analytics', 'normalize');
  assert.equal(await c.call('create_type', { name: 'person', fields: [{ name: 'id', type: 'int' }] }), true);
  assert.equal((await c.call('get_type', 'person')).fields[0].type, 'int');
  assert.equal(await c.call('drop_type', 'person'), true);
});

test('ACID write notifications merge files and remain idempotent', async t => {
  const { connect } = await fixture(t);
  const c = await connect({ protocol: 'compact', transport: 'framed' });
  await seed(c);
  await c.call('append_partition', 'analytics', 'events', ['a']);
  const request = { txnId: 7n, writeId: 3n, db: 'analytics', table: 'events', partitionVals: ['a'],
    fileInfo: { filesAdded: ['file:///warehouse/one'], subDirectoryList: ['delta_1'] } };
  await c.call('add_write_notification_log', request);
  await c.call('add_write_notification_log', request);
  await c.call('add_write_notification_log', { ...request,
    fileInfo: { filesAdded: ['file:///warehouse/two'], subDirectoryList: ['delta_2'] } });
  const writes = await c.call('get_all_write_event_info', { txnId: 7n });
  assert.equal(writes.length, 1);
  assert.deepEqual(writes[0].files.split(']'), ['file:///warehouse/two###delta_2', 'file:///warehouse/one###delta_1']);
  const events = (await c.call('get_next_notification', { lastEvent: 0n, eventTypeList: ['ACID_WRITE'] })).events;
  assert.equal(events.length, 2);
  const message = JSON.parse(events[1].message);
  assert.equal(message.txnid, 7);
  assert.equal(message.writeId, 3);
  assert.equal(message.partition, 'day=a');
  assert.ok(message.tableObjJson);
  await c.call('drop_table', 'analytics', 'events', false);
  assert.equal((await c.call('get_all_write_event_info', { txnId: 7n, dbName: 'analytics', tableName: 'events' })).length, 1);
});

test('notification paging respects filters, response caps and count limits', async t => {
  const { server: c } = await fixture(t, { config: { 'metastore.max.event.response': '3' } });
  await seed(c);
  await c.call('add_partitions', Array.from({ length: 260 }, (_, i) => ({
    dbName: 'analytics', tableName: 'events', values: [String(i)],
  })));
  await c.call('create_database', { name: 'later' });
  const first = await c.call('get_next_notification', { lastEvent: 0n, maxEvents: 20 });
  assert.equal(first.events.length, 3);
  const last = await c.call('get_next_notification', { lastEvent: 2n, eventTypeList: ['CREATE_DATABASE'] });
  assert.deepEqual(last.events.map(e => e.dbName), ['later']);
  const count = await c.call('get_notification_events_count', { fromEventId: 0n, dbName: 'analytics', limit: 2n });
  assert.equal(count.eventsCount, 2n);
  assert.equal((await c.call('get_notification_events_count', { fromEventId: 0n, dbName: 'analytics' })).eventsCount, 262n);
});
