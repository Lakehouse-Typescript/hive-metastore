import test from 'node:test';
import assert from 'node:assert/strict';
import { fixture, hasType, seed, table } from './support.mjs';

test('resource plans manage pools, mappings, triggers and activation', async t => {
  const { connect } = await fixture(t);
  const c = await connect({ protocol: 'compact', transport: 'framed' });
  const base = { resourcePlanName: 'interactive', ns: 'default' };
  await c.call('create_resource_plan', { resourcePlan: { name: 'interactive', queryParallelism: 4 } });
  await c.call('alter_wm_pool', { poolPath: 'default', pool: { ...base, poolPath: 'default', allocFraction: 0.5, queryParallelism: 2 } });
  await c.call('create_wm_pool', { pool: { ...base, poolPath: 'batch', allocFraction: 0.5, queryParallelism: 2 } });
  await c.call('create_wm_trigger', { trigger: { ...base, triggerName: 'slow', triggerExpression: 'elapsed > 30', actionExpression: 'KILL' } });
  await c.call('create_or_update_wm_mapping', { mapping: { ...base, entityType: 'USER', entityName: 'user03', poolPath: 'batch' } });
  await c.call('create_or_drop_wm_trigger_to_pool_mapping', { ...base, triggerName: 'slow', poolPath: 'batch' });
  const validation = await c.call('validate_resource_plan', base);
  assert.deepEqual(validation.errors, []);
  const active = await c.call('alter_resource_plan', { resourcePlanName: 'interactive',
    resourcePlan: { status: 1 }, isEnableAndActivate: true });
  assert.equal(active.fullResourcePlan.plan.status, 1);
  assert.equal((await c.call('get_active_resource_plan', {})).resourcePlan.pools.length, 2);
  await assert.rejects(c.call('drop_wm_pool', { ...base, poolPath: 'batch' }), hasType('InvalidOperationException'));
  await c.call('alter_resource_plan', { resourcePlanName: 'interactive', resourcePlan: { status: 3 }, isForceDeactivate: true });
  await c.call('drop_wm_mapping', { mapping: { ...base, entityType: 'USER', entityName: 'user03' } });
  await c.call('drop_wm_trigger', { ...base, triggerName: 'slow' });
  await c.call('drop_wm_pool', { ...base, poolPath: 'batch' });
  await c.call('drop_resource_plan', { ...base });
  assert.deepEqual((await c.call('get_all_resource_plans', {})).resourcePlans, []);
});

test('projection selects nested fields and filters partition parameters', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  await seed(c);
  await c.call('add_partition', { dbName: 'analytics', tableName: 'events', values: ['today'],
    parameters: { keep_one: '1', keep_private: '2', other: '3', '%rate': '4', '😀': '5' } });
  const tables = await c.call('get_table_objects_by_name_req', { dbName: 'analytics', tblNames: ['events'],
    projectionSpec: { fieldList: ['tableName', 'sd.cols.name'] } });
  assert.equal(tables.tables[0].tableName, 'events');
  assert.deepEqual(tables.tables[0].sd.cols, [{ name: 'id' }, { name: 'value' }]);
  assert.equal(tables.tables[0].sd.inputFormat, undefined);
  const response = await c.call('get_partitions_with_specs', { dbName: 'analytics', tblName: 'events',
    projectionSpec: { fieldList: ['values', 'sd.location', 'parameters'], includeParamKeyPattern: 'keep_%',
      excludeParamKeyPattern: '%private' } });
  const spec = response.partitionSpec[0];
  const part = spec.sharedSDPartitionSpec.partitions[0];
  assert.deepEqual(part.parameters, { keep_one: '1' });
  assert.deepEqual(Object.keys(spec.sharedSDPartitionSpec.sd), ['location']);
  const projected = async pattern => (await c.call('get_partitions_with_specs', {
    dbName: 'analytics', tblName: 'events', projectionSpec: {
      fieldList: ['values', 'parameters'], includeParamKeyPattern: pattern,
    },
  })).partitionSpec[0].sharedSDPartitionSpec.partitions[0].parameters;
  const { transient_lastDdlTime, ...all } = await projected('%');
  assert.ok(transient_lastDdlTime);
  assert.deepEqual(all, { keep_one: '1', keep_private: '2', other: '3', '%rate': '4', '😀': '5' });
  assert.deepEqual(await projected('_'), { '😀': '5' });
});

test('partition privileges follow a rename and disappear on drop', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  await c.call('create_database', { name: 'analytics' });
  await c.call('create_table', { ...table(), parameters: { PARTITION_LEVEL_PRIVILEGE: 'TRUE' } });
  const part = await c.call('append_partition', 'analytics', 'events', ['a']);
  const ref = { objectType: 4, dbName: 'analytics', objectName: 'events', partValues: ['a'] };
  await c.call('grant_privileges', { privileges: [{ hiveObject: ref, principalName: 'user03', principalType: 1,
    grantInfo: { privilege: 'SELECT' } }] });
  assert.equal((await c.call('get_partition_with_auth', 'analytics', 'events', ['a'], 'user03', [])).privileges.userPrivileges.user03.length, 1);
  await c.call('rename_partition', 'analytics', 'events', ['a'], { ...part, values: ['b'] });
  assert.equal((await c.call('get_partition_with_auth', 'analytics', 'events', ['b'], 'user03', [])).privileges.userPrivileges.user03.length, 1);
  await c.call('drop_partition', 'analytics', 'events', ['b'], false);
  assert.deepEqual(await c.call('list_privileges', 'user03', 1, { ...ref, partValues: ['b'] }), []);
});
