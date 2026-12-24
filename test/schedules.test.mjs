import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { nextQuartzTime } from '../dist/service/quartz.js';
import { fixture, hasType } from './support.mjs';

function seconds(year, month, day, hour = 0, minute = 0, second = 0) {
  return new Date(year, month - 1, day, hour, minute, second).getTime() / 1000;
}

test('Quartz schedules support ranges, names and calendar rules', () => {
  assert.equal(nextQuartzTime('0 */15 9-10 ? * MON-FRI', seconds(2026, 12, 16, 9, 15)), seconds(2026, 12, 16, 9, 30));
  assert.equal(nextQuartzTime('0 0 0 L * ?', seconds(2026, 2, 1)), seconds(2026, 2, 28));
  assert.equal(nextQuartzTime('0 0 9 ? * MON#2', seconds(2026, 12, 1)), seconds(2026, 12, 14, 9));
  assert.equal(nextQuartzTime('0 0 9 ? * FRIL', seconds(2026, 12, 1)), seconds(2026, 12, 25, 9));
  assert.equal(nextQuartzTime('0 0 9 1W * ?', seconds(2026, 7, 31)), seconds(2026, 8, 3, 9));
  assert.equal(nextQuartzTime('0 0 9 LW * ?', seconds(2026, 5, 1)), seconds(2026, 5, 29, 9));
  assert.equal(nextQuartzTime('0 0 0 1 JAN ? 2025', seconds(2026, 1, 1)), undefined);
  assert.throws(() => nextQuartzTime('0 90 * * * ?', seconds(2026, 1, 1)), hasType('InvalidInputException'));
});

test('Quartz handles daylight saving gaps and repeated hours', () => {
  const program = [
    "import {nextQuartzTime} from './dist/service/quartz.js';",
    "import assert from 'node:assert/strict';",
    "assert.equal(nextQuartzTime('0 30 2 * * ?', Date.parse('2026-03-28T03:00:00+01:00')/1000), Date.parse('2026-03-30T02:30:00+02:00')/1000);",
    "assert.equal(nextQuartzTime('0 30 2 * * ?', Date.parse('2026-10-25T02:45:00+02:00')/1000), Date.parse('2026-10-25T02:30:00+01:00')/1000);",
  ].join('');
  execFileSync(process.execPath, ['--input-type=module', '-e', program], { env: { ...process.env, TZ: 'Europe/Berlin' } });
});

test('scheduled query lifecycle is exclusive and failures can disable it', async t => {
  const { connect } = await fixture(t, { config: { 'metastore.scheduled.queries.autodisable.count': '2' } });
  const c = await connect({ protocol: 'compact' });
  const scheduleKey = { scheduleName: 'daily', clusterNamespace: 'warehouse' };
  const query = { scheduleKey, enabled: true, schedule: '0 0 0 * * ?', user: 'user03', query: 'SELECT 1' };
  await c.call('scheduled_query_maintenance', { type: 1, scheduledQuery: query });
  await assert.rejects(c.call('scheduled_query_maintenance', { type: 1, scheduledQuery: query }), hasType('AlreadyExistsException'));
  await c.call('scheduled_query_maintenance', { type: 2, scheduledQuery: { ...query, nextExecution: 1 } });
  const [one, two] = await Promise.all([
    c.call('scheduled_query_poll', { clusterNamespace: 'warehouse' }),
    c.call('scheduled_query_poll', { clusterNamespace: 'warehouse' }),
  ]);
  assert.ok(one.executionId);
  assert.equal(two.executionId, undefined);
  assert.equal(one.query, '/* schedule: daily */SELECT 1');
  await c.call('scheduled_query_progress', { scheduledExecutionId: one.executionId, state: 1, executorQueryId: 'q1' });
  await c.call('scheduled_query_progress', { scheduledExecutionId: one.executionId, state: 2, executorQueryId: 'q1' });
  await assert.rejects(c.call('scheduled_query_progress', {
    scheduledExecutionId: one.executionId, state: 3, executorQueryId: 'q1',
  }), hasType('InvalidOperationException'));
  await c.call('scheduled_query_maintenance', { type: 2, scheduledQuery: { ...query, nextExecution: 1 } });
  const next = await c.call('scheduled_query_poll', { clusterNamespace: 'warehouse' });
  await c.call('scheduled_query_progress', { scheduledExecutionId: next.executionId, state: 2, executorQueryId: 'q2' });
  assert.equal((await c.call('get_scheduled_query', scheduleKey)).enabled, false);
  await c.call('scheduled_query_maintenance', { type: 3, scheduledQuery: { scheduleKey } });
  await assert.rejects(c.call('get_scheduled_query', scheduleKey), hasType('NoSuchObjectException'));
});

test('Quartz expressions that Hive refuses are errors', () => {
  const now = seconds(2026, 12, 16, 9, 1);
  for (const expression of ['0 0 0 * * MON', '0 0 0 * * *', '0 0 0 ? * ?', '0 0/60 * * * ?', '0 0 */24 * * ?', '0 0 0 L-0 * ?',
    '0 0 0 * * ? 2026-2024', '* * * * *']) {
    assert.throws(() => nextQuartzTime(expression, now), hasType('InvalidInputException'), expression);
  }
  assert.equal(nextQuartzTime('0 /5 * * * ?', now), seconds(2026, 12, 16, 9, 5));
  assert.equal(nextQuartzTime('0 0 */23 * * ?', now), seconds(2026, 12, 16, 23));
  // Times are 32-bit seconds in the metastore interface.
  assert.equal(nextQuartzTime('0 0 0 1 1 ? 2099', now), undefined);
});

test('schedule settings accept Hive names and time units', async t => {
  const { server } = await fixture(t, { config: {
    'hive.metastore.scheduled.queries.progress.timeout': '10m', 'metastore.scheduled.queries.execution.max.age': '2d',
  } });
  const scheduleKey = { scheduleName: 'daily', clusterNamespace: 'warehouse' };
  const query = { scheduleKey, enabled: true, schedule: '0 0 0 * * ?', user: 'user03', query: 'SELECT 1', nextExecution: 1 };
  const stored = () => server.store.transaction(false, tx => tx.list({ kind: 'scheduledExecution' }));
  const age = (id, seconds) => server.store.transaction(true, async tx => {
    const row = (await tx.list({ kind: 'scheduledExecution' })).find(row => BigInt(row.key.key) === id);
    await tx.put(row.key, { ...row.value, lastUpdate: row.value.lastUpdate - seconds });
  });
  const start = async () => {
    await server.call('scheduled_query_maintenance', { type: 2, scheduledQuery: query });
    return (await server.call('scheduled_query_poll', { clusterNamespace: 'warehouse' })).executionId;
  };
  await server.call('scheduled_query_maintenance', { type: 1, scheduledQuery: query });
  const first = await start();
  await age(first, 300);
  await server.maintain();
  assert.equal(await start(), undefined);
  await age(first, 400);
  await server.maintain();
  assert.equal((await stored())[0].value.state, 4);
  const second = await start();
  await server.call('scheduled_query_progress', { scheduledExecutionId: second, state: 3 });
  await age(first, 2 * 86400);
  await server.maintain();
  assert.deepEqual((await stored()).map(row => BigInt(row.key.key)), [second]);
  // An execution cannot report after its schedule was dropped, also when a new one has the same name.
  const third = await start();
  await server.call('scheduled_query_maintenance', { type: 3, scheduledQuery: { scheduleKey } });
  await server.call('scheduled_query_maintenance', { type: 1, scheduledQuery: query });
  await assert.rejects(server.call('scheduled_query_progress', { scheduledExecutionId: third, state: 3 }), hasType('InvalidOperationException'));
});

test('scheduled queries can be disabled by their Hive name', async t => {
  const { server } = await fixture(t, { config: { 'hive.metastore.scheduled.queries.enabled': 'false' } });
  await assert.rejects(server.call('scheduled_query_poll', { clusterNamespace: 'warehouse' }), hasType('MetaException'));
});
