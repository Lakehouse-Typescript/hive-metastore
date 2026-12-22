import test from 'node:test';
import assert from 'node:assert/strict';
import { fixture, table } from './support.mjs';

const columns = [
  ['i', 'bigint', 'longStats'], ['d', 'double', 'doubleStats'], ['s', 'string', 'stringStats'],
  ['b', 'binary', 'binaryStats'], ['f', 'boolean', 'booleanStats'], ['dt', 'date', 'dateStats'],
  ['ts', 'timestamp', 'timestampStats'], ['dc', 'decimal(10,1)', 'decimalStats'],
];

function data(kind, index) {
  const lo = index ? 6 : 1, hi = index ? 10 : 5, numNulls = BigInt(index + 1), numDVs = BigInt(index + 3);
  const decimal = n => ({ scale: 1, unscaled: Buffer.from([n]) });
  switch (kind) {
    case 'longStats': return { lowValue: BigInt(lo), highValue: BigInt(hi), numNulls, numDVs };
    case 'doubleStats': return { lowValue: lo + 0.5, highValue: hi + 0.5, numNulls, numDVs };
    case 'dateStats': return { lowValue: { daysSinceEpoch: BigInt(lo) }, highValue: { daysSinceEpoch: BigInt(hi) }, numNulls, numDVs };
    case 'timestampStats': return { lowValue: { secondsSinceEpoch: BigInt(lo) }, highValue: { secondsSinceEpoch: BigInt(hi) }, numNulls, numDVs };
    case 'decimalStats': return { lowValue: decimal(lo * 10 + 1), highValue: decimal(hi * 10 + 1), numNulls, numDVs };
    case 'stringStats': return { maxColLen: BigInt(4 + 4 * index), avgColLen: 2 + 2 * index, numNulls, numDVs };
    case 'binaryStats': return { maxColLen: BigInt(4 + 4 * index), avgColLen: 2 + 2 * index, numNulls };
    case 'booleanStats': return { numTrues: BigInt(1 + index), numFalses: BigInt(3 + index), numNulls };
  }
}

async function seedStatistics(c) {
  await c.call('create_database', { name: 'analytics' });
  const base = table('analytics', 'samples');
  await c.call('create_table', { ...base, sd: { ...base.sd, cols: columns.map(([name, type]) => ({ name, type })) } });
  for (const [index, day] of ['a', 'b', 'c'].entries()) {
    await c.call('append_partition', 'analytics', 'samples', [day]);
    if (index === 2) continue;
    await c.call('update_partition_column_statistics', {
      statsDesc: { isTblLevel: false, dbName: 'analytics', tableName: 'samples', partName: 'day=' + day },
      statsObj: columns.map(([colName, colType, kind]) => ({ colName, colType, statsData: { [kind]: data(kind, index) } })),
    });
  }
}

test('aggregate statistics extrapolate missing partitions for each type', async t => {
  const { connect } = await fixture(t);
  const c = await connect({ protocol: 'compact', transport: 'framed' });
  await seedStatistics(c);
  const request = { dbName: 'analytics', tblName: 'samples', colNames: columns.map(([name]) => name),
    partNames: ['day=a', 'day=b', 'day=c'] };
  const result = await c.call('get_aggr_stats_for', request);
  assert.equal(result.partsFound, 2n);
  const stats = Object.fromEntries(result.colStats.map(stat => [stat.colName, Object.values(stat.statsData)[0]]));
  assert.deepEqual(stats.i, { lowValue: 1n, highValue: 15n, numNulls: 3n, numDVs: 5n });
  assert.deepEqual(stats.d, { lowValue: 1.5, highValue: 15.5, numNulls: 3n, numDVs: 5n });
  assert.deepEqual(stats.s, { maxColLen: 12n, avgColLen: 6, numNulls: 3n, numDVs: 5n });
  assert.deepEqual(stats.b, { maxColLen: 12n, avgColLen: 6, numNulls: 3n });
  assert.deepEqual(stats.f, { numTrues: 3n, numFalses: 9n, numNulls: 3n });
  assert.deepEqual(stats.dt, { lowValue: { daysSinceEpoch: 1n }, highValue: { daysSinceEpoch: 15n }, numNulls: 3n, numDVs: 5n });
  assert.deepEqual(stats.ts, { lowValue: { secondsSinceEpoch: 1n }, highValue: { secondsSinceEpoch: 15n }, numNulls: 3n, numDVs: 5n });
  assert.deepEqual(stats.dc.highValue, { scale: 1, unscaled: Buffer.from([0, 151]) });
  assert.deepEqual(stats.dc.lowValue, { scale: 16, unscaled: Buffer.from('27147114877ffc', 'hex') });
  for (const [order, lowValue, highValue] of [
    ['abc', 1n, 15n], ['cba', 1n, 15n], ['bac', -4n, 10n],
    ['acb', 1n, 10n], ['bca', 1n, 10n], ['cab', -4n, 10n],
  ]) {
    const result = await c.call('get_aggr_stats_for', {
      ...request, colNames: ['i'], partNames: [...order].map(day => 'day=' + day),
    });
    const stats = result.colStats[0].statsData.longStats;
    assert.deepEqual([stats.lowValue, stats.highValue], [lowValue, highValue], order);
  }
});

test('aggregate NDV tuning applies to numeric statistics', async t => {
  const { server: c } = await fixture(t, { config: { 'metastore.stats.ndv.tuner': '0.5' } });
  await seedStatistics(c);
  const request = { dbName: 'analytics', tblName: 'samples', colNames: ['i', 's'], partNames: ['day=a', 'day=b'] };
  const result = await c.call('get_aggr_stats_for', request);
  const stats = Object.fromEntries(result.colStats.map(stat => [stat.colName, Object.values(stat.statsData)[0]]));
  assert.equal(stats.i.numDVs, 5n);
  assert.equal(stats.s.numDVs, 4n);
});

test('aggregate NDV density uses the observed range and clamps to the available bounds', async t => {
  const { server: c } = await fixture(t, { config: {
    'metastore.stats.ndv.densityfunction': 'true', 'metastore.stats.ndv.tuner': '1',
  } });
  await seedStatistics(c);
  await c.call('update_partition_column_statistics', {
    statsDesc: { isTblLevel: false, dbName: 'analytics', tableName: 'samples', partName: 'day=b' },
    statsObj: [{ colName: 'i', colType: 'bigint', statsData: {
      longStats: { lowValue: 3n, highValue: 8n, numNulls: 0n, numDVs: 4n },
    } }],
  });
  const result = await c.call('get_aggr_stats_for', {
    dbName: 'analytics', tblName: 'samples', colNames: ['i'], partNames: ['day=a', 'day=b'],
  });
  assert.equal(result.colStats[0].statsData.longStats.numDVs, 5n);
  const partial = await c.call('get_aggr_stats_for', {
    dbName: 'analytics', tblName: 'samples', colNames: ['i'], partNames: ['day=a', 'day=b', 'day=c'],
  });
  assert.equal(partial.colStats[0].statsData.longStats.numDVs, 7n);
});
