import test from 'node:test';
import assert from 'node:assert/strict';
import { createMetastoreServer, SQLiteMetadataStore } from '../dist/index.js';
import { fixture, hasType, seed, table } from './support.mjs';

async function open(c, count = 1) {
  return (await c.call('open_txns', { num_txns: count, user: 'user03', hostname: 'localhost' })).txn_ids;
}
async function allocate(c, ids, tableName = 'events') {
  return (await c.call('allocate_table_write_ids', { dbName: 'analytics', tableName, txnIds: ids })).txnToWriteIds;
}
function lockRequest(id, operationType, type = 2) {
  return { txnid: id, user: 'user03', hostname: 'localhost', component: [{
    dbname: 'analytics', tablename: 'events', level: 2, type, operationType, isTransactional: true,
  }] };
}

test('transaction snapshots, write conflicts and rebuild locks', async t => {
  const { connect } = await fixture(t);
  const c = await connect({ protocol: 'compact', transport: 'framed' });
  await seed(c);
  const [a, b] = await open(c, 2);
  assert.deepEqual((await allocate(c, [a, b])).map(x => x.writeId), [1n, 2n]);
  assert.equal((await c.call('lock', lockRequest(a, 3))).state, 1);
  assert.equal((await c.call('lock', lockRequest(b, 3))).state, 1);
  const pending = (await c.call('get_valid_write_ids', { fullTableNames: ['analytics.events'] })).tblValidWriteIds[0];
  assert.deepEqual(pending.invalidWriteIds, [1n]);
  assert.equal(pending.minOpenWriteId, 1n);
  const own = (await c.call('get_valid_write_ids', { fullTableNames: ['analytics.events'], writeId: 2n })).tblValidWriteIds[0];
  assert.deepEqual(own.invalidWriteIds, [1n]);
  assert.equal(own.writeIdHighWaterMark, 2n);
  await c.call('heartbeat', { txnid: a });
  await c.call('commit_txn', { txnid: a });
  await assert.rejects(c.call('commit_txn', { txnid: b }), hasType('TxnAbortedException'));
  assert.equal(await c.call('get_latest_txnid_in_conflict', b), a);
  const done = (await c.call('get_valid_write_ids', { fullTableNames: ['analytics.events'] })).tblValidWriteIds[0];
  assert.deepEqual(done.invalidWriteIds, [2n]);
  assert.deepEqual([...done.abortedBits], [1]);
  assert.equal(done.writeIdHighWaterMark, 2n);

  const [rebuild, other] = await open(c, 2);
  assert.deepEqual(await c.call('get_lock_materialization_rebuild', 'analytics', 'events', rebuild), { lockid: rebuild, state: 1 });
  assert.equal((await c.call('get_lock_materialization_rebuild', 'analytics', 'events', other)).state, 4);
  assert.equal(await c.call('heartbeat_lock_materialization_rebuild', 'analytics', 'events', rebuild), true);
  await c.call('abort_txn', { txnid: rebuild });
  assert.equal((await c.call('get_lock_materialization_rebuild', 'analytics', 'events', other)).state, 1);
  await c.call('abort_txn', { txnid: other });
});

test('a writer that waited for an exclusive lock learns of the conflict and can commit', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  await seed(c);
  const [a, b] = await open(c, 2);
  await allocate(c, [a]);
  assert.equal((await c.call('lock', lockRequest(a, 3, 4))).state, 1);
  const waiting = await c.call('lock', lockRequest(b, 3, 4));
  assert.equal(waiting.state, 2);
  const shown = (await c.call('show_locks', { txnid: b })).locks;
  assert.deepEqual(shown.map(lock => [lock.txnid, lock.blockedByIntId, lock.lockIdInternal]), [[b, 1n, 1n]]);
  assert.equal(await c.call('get_latest_txnid_in_conflict', b), 0n);
  await c.call('commit_txn', { txnid: a, exclWriteEnabled: true });
  assert.equal((await c.call('check_lock', { lockid: waiting.lockid, txnid: b })).state, 1);
  assert.equal(await c.call('get_latest_txnid_in_conflict', b), a);
  await c.call('commit_txn', { txnid: b, exclWriteEnabled: true });
  assert.equal(await c.call('get_latest_txnid_in_conflict', b), 0n);
});

test('writes to different dynamic partitions do not conflict', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  await seed(c);
  const outcome = async partitions => {
    const ids = await open(c, 2), writes = await allocate(c, ids);
    for (const [index, txnid] of ids.entries()) {
      const request = lockRequest(txnid, 3);
      request.component[0].isDynamicPartitionWrite = true;
      await c.call('lock', request);
      await c.call('add_dynamic_partitions', { txnid, writeid: writes[index].writeId, dbname: 'analytics',
        tablename: 'events', partitionnames: [partitions[index]], operationType: 3 });
    }
    await c.call('commit_txn', { txnid: ids[0], exclWriteEnabled: false });
    return c.call('commit_txn', { txnid: ids[1], exclWriteEnabled: false }).then(() => 'committed', error => error.type);
  };
  assert.equal(await outcome(['day=a', 'day=b']), 'committed');
  assert.equal(await outcome(['day=a', 'day=a']), 'TxnAbortedException');
});

test('closed transactions are reported the way Hive clients expect', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  const [a, b, d] = await open(c, 3);
  await c.call('commit_txn', { txnid: a });
  await c.call('abort_txn', { txnid: b });
  await assert.rejects(c.call('abort_txn', { txnid: a }), hasType('NoSuchTxnException'));
  await assert.rejects(c.call('heartbeat', { txnid: a }), hasType('NoSuchTxnException'));
  await assert.rejects(c.call('heartbeat', { txnid: b }), hasType('TxnAbortedException'));
  await c.call('abort_txns', { txn_ids: [a, b, d, d + 100n] });
  await assert.rejects(c.call('commit_txn', { txnid: d }), hasType('TxnAbortedException'));
  await c.call('unlock', { lockid: 12345n });
});

test('write ids exist before the table of CREATE TABLE AS SELECT', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  await seed(c);
  const [id] = await open(c);
  assert.deepEqual((await allocate(c, [id], 'copied')).map(write => write.writeId), [1n]);
  await c.call('create_table', table('analytics', 'copied'));
  const valid = async () => (await c.call('get_valid_write_ids', { fullTableNames: ['analytics.copied'] })).tblValidWriteIds[0];
  assert.deepEqual((await valid()).invalidWriteIds, [1n]);
  await c.call('commit_txn', { txnid: id });
  assert.deepEqual([(await valid()).writeIdHighWaterMark, (await valid()).invalidWriteIds], [1n, []]);
});

test('requests that must not wait are refused while an exclusive lock is held', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  const [a, b] = await open(c, 2);
  await c.call('lock', lockRequest(a, 5, 3));
  const read = await c.call('lock', { ...lockRequest(b, 1, 1), zeroWaitReadEnabled: true });
  assert.equal(read.state, 4);
  assert.match(read.errorMessage, /existing exclusive lock .*db:analytics table:events .*type:EXCLUSIVE/);
  assert.equal((await c.call('lock', { ...lockRequest(b, 2, 4), exclusiveCTAS: true })).state, 4);
  assert.equal((await c.call('show_locks', { txnid: b })).locks.length, 0);
});

test('a dropped table leaves no compactions, and a new replica of it takes the source state', async t => {
  const { server: c } = await fixture(t);
  await seed(c);
  const create = () => c.call('create_table', table('analytics', 'replica'));
  const state = high => c.call('repl_tbl_writeid_state', { dbName: 'analytics', tableName: 'replica', user: 'u', hostName: 'h',
    validWriteIdlist: 'analytics.replica:' + high + ':9223372036854775807::2' });
  const highest = async () => (await c.call('get_max_allocated_table_write_id', { dbName: 'analytics', tableName: 'replica' })).maxWriteId;
  await create();
  await state(9);
  assert.equal((await c.call('show_compact', {})).compacts.length, 1);
  await c.call('drop_table', 'analytics', 'replica', false);
  assert.equal((await c.call('show_compact', {})).compacts.length, 0);
  await create();
  await state(5);
  assert.equal(await highest(), 5n);
  await state(7);
  assert.equal(await highest(), 5n);
});

test('exclusive locks wait until the holder releases', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  const first = await c.call('lock', lockRequest(0n, 1, 3));
  const second = await c.call('lock', lockRequest(0n, 1, 1));
  assert.equal(first.state, 1);
  assert.equal(second.state, 2);
  assert.equal((await c.call('show_locks', {})).locks.length, 2);
  await c.call('unlock', { lockid: first.lockid });
  assert.equal((await c.call('check_lock', { lockid: second.lockid })).state, 1);
  await c.call('unlock', { lockid: second.lockid });
});

test('replicated write state is idempotent and queues cleanup', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  await seed(c);
  await c.call('create_table', table('analytics', 'replica'));
  const request = { dbName: 'analytics', tableName: 'replica', user: 'user03', hostName: 'localhost',
    validWriteIdlist: 'analytics.replica:5:9223372036854775807::2,4', partNames: ['day=a', 'day=b'] };
  await c.call('repl_tbl_writeid_state', request);
  await c.call('repl_tbl_writeid_state', request);
  assert.equal((await c.call('get_max_allocated_table_write_id', { dbName: 'analytics', tableName: 'replica' })).maxWriteId, 5n);
  assert.equal((await c.call('show_compact', { dbName: 'analytics', tbName: 'replica' })).compacts.length, 2);
  const [id] = await open(c);
  assert.equal((await allocate(c, [id], 'replica'))[0].writeId, 6n);
});

test('replayed transactions preserve source write ids and support retries', async t => {
  const { server: c } = await fixture(t);
  await seed(c);
  await c.call('append_partition', 'analytics', 'events', ['a']);
  const policy = 'analytics.*';
  const request = { num_txns: 2, user: 'replica', hostname: 'localhost', txn_type: 1,
    replPolicy: policy, replSrcTxnIds: [100n, 101n] };
  const ids = (await c.call('open_txns', request)).txn_ids;
  assert.deepEqual((await c.call('open_txns', request)).txn_ids, ids);
  const allocation = { dbName: 'analytics', tableName: 'events', replPolicy: policy,
    srcTxnToWriteIdList: [{ txnId: 100n, writeId: 5n }, { txnId: 101n, writeId: 6n }] };
  const expected = [{ txnId: ids[0], writeId: 5n }, { txnId: ids[1], writeId: 6n }];
  assert.deepEqual((await c.call('allocate_table_write_ids', allocation)).txnToWriteIds, expected);
  assert.deepEqual((await c.call('allocate_table_write_ids', allocation)).txnToWriteIds, expected);
  await c.call('commit_txn', { txnid: 100n, txn_type: 1, replPolicy: policy,
    writeEventInfos: [{ writeId: 5n, database: 'analytics', table: 'events', partition: 'day=a',
      files: 'hdfs://source/file#checksum#cm#delta_0000005_0000005_0000' }] });
  await c.call('commit_txn', { txnid: 100n, txn_type: 1, replPolicy: policy });
  await c.call('abort_txn', { txnid: 101n, txn_type: 1, replPolicy: policy });
  await c.call('abort_txn', { txnid: 101n, txn_type: 1, replPolicy: policy });
  assert.deepEqual((await c.call('allocate_table_write_ids', allocation)).txnToWriteIds, []);
  const events = await c.call('get_all_write_event_info', { txnId: ids[0] });
  assert.equal(events.length, 1);
  assert.equal(events[0].writeId, 5n);
});

test('replay replaces stale write mappings and commit metadata is atomic', async t => {
  const { server: c } = await fixture(t);
  await seed(c);
  const [a, b, d] = await open(c, 3);
  await allocate(c, [a, b, d]);
  const policy = 'analytics.*';
  await c.call('open_txns', { num_txns: 1, user: 'replica', hostname: 'localhost',
    txn_type: 1, replPolicy: policy, replSrcTxnIds: [42n] });
  const request = { dbName: 'analytics', tableName: 'events', replPolicy: policy,
    srcTxnToWriteIdList: [{ txnId: 42n, writeId: 2n }] };
  assert.equal((await c.call('allocate_table_write_ids', request)).txnToWriteIds[0].writeId, 2n);
  assert.equal((await c.call('get_max_allocated_table_write_id', { dbName: 'analytics', tableName: 'events' })).maxWriteId, 2n);
  const table = await c.call('get_table', 'analytics', 'events');
  await c.call('alter_table', 'analytics', 'events', { ...table, parameters: { ...table.parameters, _meta_state: 'old' } });
  await assert.rejects(c.call('commit_txn', { txnid: 42n, txn_type: 1, replPolicy: policy,
    replLastIdInfo: { database: 'analytics', table: 'events', lastReplId: 9n, partitionList: ['day=missing'] },
  }), hasType('MetaException'));
  assert.equal((await c.call('get_database', 'analytics')).parameters?.['repl.last.id'], undefined);
  await c.call('commit_txn', { txnid: 42n, txn_type: 1, replPolicy: policy,
    replLastIdInfo: { database: 'analytics', table: 'events', lastReplId: 9n },
    keyValue: { tableId: table.id, key: '_meta_state', value: 'new' } });
  assert.equal((await c.call('get_database', 'analytics')).parameters['repl.last.id'], '9');
  assert.equal((await c.call('get_table', 'analytics', 'events')).parameters._meta_state, 'new');
  const [next] = await open(c);
  assert.equal((await allocate(c, [next]))[0].writeId, 3n);
  await c.call('abort_txns', { txn_ids: [a, b, d, next] });
});

test('transaction notifications track write ids and read-only transactions stay read-only', async t => {
  const { server: c } = await fixture(t);
  await seed(c);
  const [readOnly] = (await c.call('open_txns', { num_txns: 1, user: 'reader', hostname: 'localhost', txn_type: 2 })).txn_ids;
  await assert.rejects(allocate(c, [readOnly]), hasType('MetaException'));
  await c.call('commit_txn', { txnid: readOnly });
  const [writer] = await open(c);
  await allocate(c, [writer]);
  await c.call('commit_txn', { txnid: writer });
  await c.call('commit_txn', { txnid: writer });
  const events = (await c.call('get_next_notification', { lastEvent: 0n,
    eventTypeList: ['OPEN_TXN', 'ALLOC_WRITE_ID_EVENT', 'COMMIT_TXN'] })).events;
  assert.deepEqual(events.map(e => e.eventType), ['OPEN_TXN', 'ALLOC_WRITE_ID_EVENT', 'COMMIT_TXN']);
  assert.deepEqual(JSON.parse(events[1].message).writeIdList, [1]);
  assert.deepEqual(JSON.parse(events[2].message).writeIds, [1]);
});

test('aborting a replay target marks its database for reconciliation', async t => {
  const { server: c } = await fixture(t);
  await seed(c);
  const [target] = (await c.call('open_txns', { num_txns: 1, user: 'replica', hostname: 'localhost',
    txn_type: 1, replPolicy: 'analytics.*', replSrcTxnIds: [77n] })).txn_ids;
  await c.call('abort_txn', { txnid: target });
  assert.equal((await c.call('get_database', 'analytics')).parameters['repl.incompatible'], 'true');
  await c.call('commit_txn', { txnid: 77n, txn_type: 1, replPolicy: 'analytics.*' });
});

test('materialization invalidation and compaction lifecycle', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  await seed(c);
  const [a] = await open(c);
  await allocate(c, [a]);
  await c.call('lock', lockRequest(a, 2));
  await c.call('commit_txn', { txnid: a });
  const metadata = { catName: 'hive', dbName: 'analytics', tblName: 'mv', tablesUsed: new Set(['analytics.events']),
    validTxnList: JSON.stringify({ validTxnList: a + '$analytics.events:1:9223372036854775807::', tableSnapshots: null }) };
  const [b] = await open(c);
  await allocate(c, [b]);
  await c.call('lock', lockRequest(b, 3));
  await c.call('commit_txn', { txnid: b });
  const current = b + ':9223372036854775807::';
  const result = await c.call('get_materialization_invalidation_info', metadata, current);
  assert.equal(result.sourceTablesUpdateDeleteModified, true);
  assert.equal(result.sourceTablesCompacted, false);
  const queued = await c.call('compact2', { dbname: 'analytics', tablename: 'events', type: 2 });
  assert.equal(queued.accepted, true);
  assert.equal((await c.call('compact2', { dbname: 'analytics', tablename: 'events', type: 2 })).accepted, false);
  const { ci } = await c.call('find_next_compact2', { workerId: 'worker-1' });
  assert.equal(ci.id, queued.id);
  await c.call('mark_compacted', { ...ci, highestWriteId: 2n });
  assert.equal((await c.call('get_materialization_invalidation_info', metadata, current)).sourceTablesCompacted, true);
  await c.call('mark_cleaned', ci);
  assert.equal((await c.call('show_compact', {})).compacts[0].state, 'succeeded');
});

async function stored(t) {
  const store = new SQLiteMetadataStore(':memory:');
  const start = () => createMetastoreServer({ store, manageDirectories: false });
  const server = await start();
  const servers = [server];
  t.after(async () => { for (const s of servers) await s.close(); await store.close(); });
  const rows = kind => store.transaction(false, tx => tx.list({ kind }));
  return { store, server, rows, async restart() { const next = await start(); servers.push(next); return next; },
    // Moves the end of every closed transaction and the time of every event two days back.
    age: () => store.transaction(true, async tx => {
      for (const kind of ['abortedTxn', 'committedTxn', 'notification']) for (const { key, value } of await tx.list({ kind })) {
        const next = { ...value };
        if (next.closedTime !== undefined) next.closedTime -= 172_800_000n;
        if (next.eventTime !== undefined) next.eventTime -= 172_800;
        await tx.put(key, next);
      }
    }) };
}
const validWrites = async (c, extra = {}) =>
  (await c.call('get_valid_write_ids', { fullTableNames: ['analytics.events'], ...extra })).tblValidWriteIds[0];

test('maintenance forgets closed transactions but not what an open one can see', async t => {
  const { server: c, rows, age } = await stored(t);
  await seed(c);
  const [first] = await open(c);
  const [reader] = await open(c);
  const { txn_high_water_mark: high } = await c.call('get_open_txns');
  await allocate(c, [first]);
  await c.call('commit_txn', { txnid: first });
  const view = high + ':' + first + ':' + first + ',' + reader + ':';
  assert.deepEqual((await validWrites(c, { validTxnList: view })).invalidWriteIds, [1n]);
  await age();
  await c.maintain();
  // The reader began while the first transaction was open, so its write must stay invisible.
  assert.deepEqual((await validWrites(c, { validTxnList: view })).invalidWriteIds, [1n]);
  await c.call('commit_txn', { txnid: reader });
  const [aborted, empty, last] = await open(c, 3);
  await allocate(c, [aborted, last]);
  await c.call('abort_txns', { txn_ids: [aborted, empty] });
  await c.call('commit_txn', { txnid: last });
  const before = await validWrites(c);
  assert.deepEqual([before.writeIdHighWaterMark, before.invalidWriteIds], [3n, [2n]]);
  await age();
  await c.maintain();
  assert.deepEqual(await rows('committedTxn'), []);
  assert.deepEqual((await rows('abortedTxn')).map(row => row.value.id), [aborted]);
  assert.deepEqual((await rows('writeMapping')).map(row => row.value.writeId), [2n]);
  assert.deepEqual(await validWrites(c), before);
  await assert.rejects(c.call('commit_txn', { txnid: last }), hasType('NoSuchTxnException'));
  const [next] = await open(c);
  assert.equal((await allocate(c, [next]))[0].writeId, 4n);
  assert.deepEqual((await validWrites(c)).invalidWriteIds, [2n, 4n]);
});

test('old notifications expire after their time to live', async t => {
  const { server: c, age } = await stored(t);
  await seed(c);
  await age();
  await c.call('append_partition', 'analytics', 'events', ['a']);
  await c.maintain();
  const { events } = await c.call('get_next_notification', { lastEvent: 0n });
  assert.deepEqual(events.map(event => event.eventType), ['ADD_PARTITION']);
  assert.equal((await c.call('get_current_notificationEventId')).eventId, events[0].eventId);
});

test('transactions of an earlier version keep their state', async t => {
  const { store, server: c, rows, restart } = await stored(t);
  await seed(c);
  const [a, b, d] = await open(c, 3);
  await allocate(c, [a, b, d]);
  await store.transaction(true, async tx => {
    const all = await tx.list({ kind: 'txn' });
    await tx.put(all[0].key, { ...all[0].value, state: 1 });
    await tx.put(all[1].key, { ...all[1].value, state: 2 });
    await tx.delete({ kind: 'system', key: 'transactionLayout' });
  });
  const next = await restart();
  assert.deepEqual((await next.call('get_open_txns')).open_txns, [b, d]);
  assert.deepEqual((await validWrites(next)).invalidWriteIds, [2n, 3n]);
  await next.call('commit_txn', { txnid: a });
  await assert.rejects(next.call('commit_txn', { txnid: b }), hasType('TxnAbortedException'));
  assert.equal((await rows('committedTxn')).length, 1);
});

test('concurrent updates conflict on the table, its database and nothing else', async t => {
  const { server: c } = await fixture(t);
  await seed(c);
  await c.call('create_table', table('analytics', 'other'));
  const update = (id, tablename, operationType = 3) => c.call('lock', { txnid: id, user: 'u', hostname: 'h', component: [{
    dbname: 'analytics', ...(tablename ? { tablename } : {}), level: tablename ? 2 : 1, type: 2, operationType, isTransactional: true,
  }] });
  const outcome = async (first, second) => {
    const [a, b] = await open(c, 2);
    await update(a, ...first);
    await update(b, ...second);
    await c.call('commit_txn', { txnid: a });
    return c.call('commit_txn', { txnid: b }).then(() => 'committed', error => error.type);
  };
  assert.equal(await outcome(['events'], ['events']), 'TxnAbortedException');
  assert.equal(await outcome(['events'], ['other']), 'committed');
  assert.equal(await outcome(['events', 2], ['events']), 'committed');
  assert.equal(await outcome(['events'], [undefined]), 'TxnAbortedException');
  assert.equal(await outcome([undefined], ['events', 4]), 'TxnAbortedException');
});

test('finished compactions are cleaned up and their history stays short', async t => {
  const { server: c, rows } = await stored(t);
  await seed(c);
  await c.call('create_table', table('analytics', 'flat', false));
  const [a, b] = await open(c, 2);
  await allocate(c, [a, b], 'flat');
  const lock = lockRequest(a, 3);
  lock.component[0].tablename = 'flat';
  await c.call('lock', lock);
  await c.call('commit_txn', { txnid: a });
  await c.call('abort_txn', { txnid: b });
  assert.equal((await rows('writeCommit')).length, 1);
  for (let i = 0; i < 5; i++) {
    await c.call('compact2', { dbname: 'analytics', tablename: 'flat', type: 2 });
    const { ci } = await c.call('find_next_compact2', { workerId: 'worker-1' });
    await c.call('mark_compacted', { ...ci, highestWriteId: 2n });
    await c.call('mark_cleaned', { ...ci, highestWriteId: 2n });
  }
  assert.equal((await rows('writeCommit')).length, 0);
  assert.deepEqual((await rows('writeMapping')).map(row => row.value.txnId), [a]);
  assert.equal((await c.call('show_compact', {})).compacts.length, 3);
});
