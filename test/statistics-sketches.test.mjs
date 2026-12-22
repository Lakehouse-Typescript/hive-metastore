import test from 'node:test';
import assert from 'node:assert/strict';
import { fixture, seed, table } from './support.mjs';

for (const [name, config, bitVector, histogram] of [
  ['defaults', {}, false, false],
  ['bitvector', { 'metastore.stats.fetch.bitvector': 'true' }, true, false],
  ['histogram', { 'hive.stats.fetch.kll': 'true' }, false, true],
  ['both', { 'hive.stats.fetch.bitvector': 'true', 'metastore.stats.fetch.kll': 'true' }, true, true],
]) {
  test('statistics responses honor sketch flags with ' + name, async t => {
    const { connect } = await fixture(t, { config });
    const c = await connect();
    await seed(c);
    const stat = (part, byte) => ({
      statsDesc: { isTblLevel: !part, dbName: 'analytics', tableName: 'events', ...(part ? { partName: 'day=' + part } : {}) },
      statsObj: [{ colName: 'id', colType: 'bigint', statsData: { longStats: {
        lowValue: 1n, highValue: 5n, numNulls: 0n, numDVs: 5n,
        bitVectors: Buffer.from([byte]), histogram: Buffer.from([byte + 10]),
      } } }],
    });
    await c.call('update_table_column_statistics', stat('', 1));
    for (const [index, day] of ['a', 'b', 'c'].entries()) {
      await c.call('append_partition', 'analytics', 'events', [day]);
      await c.call('update_partition_column_statistics', stat(day, index + 1));
    }
    const check = stats => {
      assert.equal(Object.hasOwn(stats, 'bitVectors'), bitVector);
      assert.equal(Object.hasOwn(stats, 'histogram'), histogram);
      if (bitVector) assert.deepEqual(stats.bitVectors, Buffer.from([1]));
      if (histogram) assert.deepEqual(stats.histogram, Buffer.from([11]));
    };
    const table = await c.call('get_table_req', { dbName: 'analytics', tblName: 'events', getColumnStats: true });
    check(table.table.colStats.statsObj[0].statsData.longStats);
    const partition = await c.call('get_partitions_by_names_req', {
      db_name: 'analytics', tbl_name: 'events', names: ['day=a'], get_col_stats: true,
    });
    check(partition.partitions[0].colStats.statsObj[0].statsData.longStats);
    const legacy = await c.call('get_table_column_statistics', 'analytics', 'events', 'id');
    check(legacy.statsObj[0].statsData.longStats);
    const selected = await c.call('get_partitions_statistics_req', {
      dbName: 'analytics', tblName: 'events', colNames: ['id'], partNames: ['day=a'],
    });
    check(selected.partStats['day=a'][0].statsData.longStats);
    const aggregate = await c.call('get_aggr_stats_for', {
      dbName: 'analytics', tblName: 'events', colNames: ['id'], partNames: ['day=a', 'day=b', 'day=c'],
    });
    const data = aggregate.colStats[0].statsData.longStats;
    assert.equal(Object.hasOwn(data, 'bitVectors'), false);
    assert.equal(Object.hasOwn(data, 'histogram'), false);
  });
}

test('empty and unsupported sketches are omitted from responses', async t => {
  const { connect } = await fixture(t, { config: {
    'metastore.stats.fetch.bitvector': 'true', 'metastore.stats.fetch.kll': 'true',
  } });
  const c = await connect();
  await c.call('create_database', { name: 'analytics' });
  const base = table('analytics', 'samples', false);
  await c.call('create_table', { ...base, sd: { ...base.sd, cols: [
    { name: 'i', type: 'bigint' }, { name: 'j', type: 'bigint' },
    { name: 'b', type: 'boolean' }, { name: 'bytes', type: 'binary' },
  ] } });
  await c.call('update_table_column_statistics', {
    statsDesc: { isTblLevel: true, dbName: 'analytics', tableName: 'samples' },
    statsObj: [
      { colName: 'i', colType: 'bigint', statsData: { longStats: {
        numNulls: 0n, numDVs: 1n, bitVectors: Buffer.from('HL'), histogram: Buffer.alloc(0),
      } } },
      { colName: 'j', colType: 'bigint', statsData: { longStats: {
        numNulls: 0n, numDVs: 1n, bitVectors: Buffer.from([0xc8, 0xcc]),
      } } },
      { colName: 'b', colType: 'boolean', statsData: { booleanStats: {
        numTrues: 1n, numFalses: 0n, numNulls: 0n, bitVectors: Buffer.from([1]),
      } } },
      { colName: 'bytes', colType: 'binary', statsData: { binaryStats: {
        maxColLen: 1n, avgColLen: 1, numNulls: 0n, bitVectors: Buffer.from([1]),
      } } },
    ],
  });
  const result = await c.call('get_table_statistics_req', {
    dbName: 'analytics', tblName: 'samples', colNames: ['i', 'j', 'b', 'bytes'],
  });
  for (const stat of result.tableStats) {
    const data = Object.values(stat.statsData)[0];
    if (stat.colName === 'j') assert.deepEqual(data.bitVectors, Buffer.from([0xc8, 0xcc]));
    else assert.equal(Object.hasOwn(data, 'bitVectors'), false);
    assert.equal(Object.hasOwn(data, 'histogram'), false);
  }
  assert.equal(result.tableStats.length, 4);
});
