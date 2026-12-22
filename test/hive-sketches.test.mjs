import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { mergeHiveNdv } from '../dist/service/hive-ndv.js';
import { mergeHiveKll } from '../dist/service/hive-kll.js';
import { hiveSketchOracle } from '../scripts/hive-sketch-oracle.mjs';
import { fixture, seed } from './support.mjs';

const fixtureData = JSON.parse(readFileSync(new URL('./fixtures/hive-sketches.json', import.meta.url)));
const sketches = Object.fromEntries(Object.entries(fixtureData.sketches).map(([name, value]) => [name, Buffer.from(value, 'base64')]));

test('Hive HLL and FM merges match Java estimates and round-trip', () => {
  for (const { mode, names, estimate, bytes } of fixtureData.ndv) {
    const merged = mergeHiveNdv(names.map(name => sketches[name]), mode === 'aggregate');
    assert.ok(merged, names.join(', '));
    assert.equal(merged.estimate.toString(), estimate, names.join(', '));
    const java = mergeHiveNdv([Buffer.from(bytes, 'base64')]);
    assert.ok(java);
    assert.deepEqual(mergeHiveNdv([merged.bytes]).bytes, java.bytes);
  }
  assert.equal(mergeHiveNdv([sketches.h12a, sketches.h10a]), undefined);
  assert.equal(mergeHiveNdv([sketches.h8a], true), undefined);
  assert.equal(mergeHiveNdv([sketches.f16a, sketches.f32a]), undefined);
  assert.equal(mergeHiveNdv([sketches.h10a, sketches.f16a]), undefined);
  for (const bytes of [Buffer.alloc(0), Buffer.from('HLL'), Buffer.from('FM\xff\xff'), sketches.h10a.subarray(0, -1)]) {
    assert.equal(mergeHiveNdv([bytes]), undefined);
  }
});

test('Hive KLL merges preserve counts, bounds and compatible groups', () => {
  const merged = mergeHiveKll([sketches.k200a, sketches.k200b]);
  assert.ok(merged);
  assert.equal(merged.readBigInt64LE(8), 2000n);
  const start = 20 + 4 * merged[18];
  assert.equal(merged.readFloatLE(start), 0);
  assert.equal(merged.readFloatLE(start + 4), 1499);
  assert.ok(mergeHiveKll([merged]));
  assert.equal(mergeHiveKll([sketches.k200empty, sketches.k200single]).readFloatLE(8), 17);
  const largest = mergeHiveKll([sketches.k20a, sketches.k8a, sketches.k8b]);
  assert.equal(largest.readUInt16LE(4), 8);
  assert.equal(largest.readBigInt64LE(8), 2000n);
  const first = mergeHiveKll([sketches.k20a, sketches.k8a], true);
  assert.equal(first.readUInt16LE(4), 20);
  assert.equal(mergeHiveKll([Buffer.from([5, 1, 15]), sketches.k200a.subarray(0, 20)]), undefined);
});

test('aggregate statistics use merged sketches and extrapolate adjacent groups', async t => {
  const { server: c } = await fixture(t, { config: {
    'metastore.stats.fetch.bitvector': 'true', 'metastore.stats.fetch.kll': 'true',
  } });
  await seed(c);
  for (const [index, name] of ['a', 'b', 'c', 'd', 'e'].entries()) {
    await c.call('append_partition', 'analytics', 'events', [name]);
    if (name === 'c' || name === 'e') continue;
    await c.call('update_partition_column_statistics', {
      statsDesc: { isTblLevel: false, dbName: 'analytics', tableName: 'events', partName: 'day=' + name },
      statsObj: [{ colName: 'id', colType: 'bigint', statsData: { longStats: {
        lowValue: BigInt(index === 3 ? 100 : index * 50),
        highValue: BigInt(index === 3 ? 199 : index * 50 + 99),
        numNulls: BigInt(index + 1), numDVs: 100n,
        bitVectors: sketches[['h10a', 'h10b', '', 'h10c'][index]],
        histogram: sketches[index === 0 ? 'k200a' : 'k200b'],
      } } }],
    });
  }
  const request = { dbName: 'analytics', tblName: 'events', colNames: ['id'] };
  const full = (await c.call('get_aggr_stats_for', { ...request, partNames: ['day=a', 'day=b'] })).colStats[0].statsData.longStats;
  assert.equal(full.numDVs, 150n);
  assert.equal(mergeHiveNdv([full.bitVectors]).estimate, 150n);
  assert.equal(full.histogram.readBigInt64LE(8), 2000n);
  const partial = (await c.call('get_aggr_stats_for', {
    ...request, partNames: ['day=a', 'day=b', 'day=c', 'day=d', 'day=e'],
  })).colStats[0].statsData.longStats;
  assert.equal(partial.lowValue, -20n);
  assert.equal(partial.highValue, 239n);
  assert.equal(partial.numDVs, 160n);
  assert.equal(partial.numNulls, 11n);
  assert.equal(Object.hasOwn(partial, 'bitVectors'), false);
  assert.equal(partial.histogram.readBigInt64LE(8), 3000n);
});

test('Java reads TypeScript merges and can merge them again', { skip: !process.env.HMS_HIVE_CLASSPATH }, () => {
  const oracle = hiveSketchOracle();
  try {
    const ndv = mergeHiveNdv([sketches.h10a, sketches.h10b], true);
    const kll = mergeHiveKll([sketches.k200a, sketches.k200b]);
    const [estimate, encoded] = oracle.run([
      ['ndv', 'direct', ndv.bytes.toString('base64')].join('\t'),
      ['merge-kll', kll.toString('base64'), sketches.k200a.toString('base64')].join('\t'),
    ]);
    assert.equal(estimate.split('\t')[0], ndv.estimate.toString());
    assert.ok(mergeHiveNdv([Buffer.from(estimate.split('\t')[1], 'base64')]));
    const [info] = oracle.run([['read-kll', encoded].join('\t')]);
    assert.deepEqual(info.split('\t').slice(0, 4).map(Number), [200, 3000, 0, 1499]);
    const javaKll = mergeHiveKll([Buffer.from(encoded, 'base64'), sketches.k200b]);
    const [roundTrip] = oracle.run([['read-kll', javaKll.toString('base64')].join('\t')]);
    assert.deepEqual(roundTrip.split('\t').slice(0, 4).map(Number), [200, 4000, 0, 1499]);
  } finally { oracle.close(); }
});
