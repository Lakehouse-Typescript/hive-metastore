import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createMetastoreServer, MetastoreClient } from '../dist/index.js';

const port = Number(process.env.HMS_REFERENCE_PORT);
const protocol = process.env.HMS_REFERENCE_PROTOCOL ?? 'binary';
const transport = process.env.HMS_REFERENCE_TRANSPORT ?? 'buffered';
if (!Number.isInteger(port) || port < 1 || port > 65535 ||
    !['binary', 'compact'].includes(protocol) || !['buffered', 'framed'].includes(transport)) {
  throw new Error('Set HMS_REFERENCE_PORT and use a supported protocol and transport');
}

const reference = new MetastoreClient({ host: process.env.HMS_REFERENCE_HOST ?? '127.0.0.1', port, protocol, transport });
const server = await createMetastoreServer({ sqlitePath: ':memory:', manageDirectories: false,
  ...(process.env.HMS_REFERENCE_NDV_DENSITY === '1'
    ? { config: { 'metastore.stats.ndv.densityfunction': 'true' } } : {}),
});
const local = new MetastoreClient({ port: (await server.listen(0)).port, protocol, transport });
const db = 'hms_reference_' + randomUUID().replaceAll('-', '');
const created = [];

async function compare(label, method, args, select = value => value) {
  const results = [];
  for (const client of [reference, local]) results.push(select(await client.call(method, ...args)));
  assert.deepEqual(results[1], results[0], label);
  process.stdout.write('PASS ' + label + '\n');
}

async function compareError(label, method, args) {
  const results = [];
  for (const client of [reference, local]) {
    try { await client.call(method, ...args); results.push('success'); }
    catch (error) { results.push(error.type ?? error.name); }
  }
  assert.notEqual(results[0], 'success', label);
  assert.equal(results[1], results[0], label);
  process.stdout.write('PASS ' + label + '\n');
}

const table = name => ({
  dbName: db, tableName: name, owner: 'reference_test', tableType: 'EXTERNAL_TABLE',
  parameters: { EXTERNAL: 'TRUE' },
  sd: {
    cols: [{ name: 'id', type: 'bigint' }, { name: 'value', type: 'string' }],
    inputFormat: 'org.apache.hadoop.mapred.TextInputFormat',
    outputFormat: 'org.apache.hadoop.mapred.TextOutputFormat',
    serdeInfo: { serializationLib: 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe' },
  },
  partitionKeys: [{ name: 'day', type: 'string' }],
});

try {
  for (const client of [reference, local]) {
    await client.call('create_database', { name: db });
    created.push(client);
    for (const name of ['events', 'archive']) await client.call('create_table', table(name));
  }
  for (const day of ['a', 'b', 'c']) {
    await compare('append ' + day, 'append_partition', [db, 'events', [day]], part => ({
      values: part.values, columns: part.sd.cols.map(column => [column.name, column.type]),
      ddlTimePresent: Boolean(part.parameters?.transient_lastDdlTime),
    }));
  }
  await compare('partition names', 'get_partition_names', [db, 'events', -1], names => [...names].sort());
  await compare('partition filter', 'get_partitions_by_filter', [db, 'events', "day >= 'b'", -1],
    parts => parts.map(part => part.values[0]).sort());
  await compare('partition order', 'get_partition_names_req', [{
    dbName: db, tblName: 'events', expr: Buffer.from([255]), order: '0:-',
  }]);
  await compare('partition values', 'get_partition_values', [{
    dbName: db, tblName: 'events', partitionKeys: [{ name: 'day', type: 'string' }], maxParts: -1n,
  }], result => result.partitionValues.map(value => value.row[0]).sort());
  await compare('shared partition specs', 'get_partitions_with_specs', [{
    dbName: db, tblName: 'events', filterSpec: { filterMode: 0, filters: ['day=b'] },
    projectionSpec: { fieldList: ['values', 'sd.location'] },
  }], result => result.partitionSpec.map(spec => ({
    shared: Boolean(spec.sharedSDPartitionSpec),
    values: spec.sharedSDPartitionSpec?.partitions.map(part => part.values),
    hasLocation: Boolean(spec.sharedSDPartitionSpec?.sd.location),
  })));
  const stats = { statsDesc: { isTblLevel: true, dbName: db, tableName: 'events' }, engine: 'hive',
    statsObj: [{ colName: 'id', colType: 'bigint', statsData: {
      longStats: { lowValue: 1n, highValue: 5n, numNulls: 0n, numDVs: 5n },
    } }] };
  await compare('write table statistics', 'update_table_column_statistics', [stats]);
  await compare('read table statistics', 'get_table_statistics_req', [{ dbName: db, tblName: 'events', colNames: ['id'] }]);
  await compare('empty statistics columns', 'get_table_statistics_req', [{ dbName: db, tblName: 'events', colNames: [] }]);
  await compare('write partition statistics', 'update_partition_column_statistics', [{ ...stats,
    statsDesc: { ...stats.statsDesc, isTblLevel: false, partName: 'day=b' },
  }]);
  await compare('read partition statistics', 'get_partitions_statistics_req', [{
    dbName: db, tblName: 'events', colNames: ['id'], partNames: ['day=b', 'day=missing'],
  }]);
  await compare('empty aggregate columns', 'get_aggr_stats_for', [{
    dbName: db, tblName: 'events', colNames: [], partNames: ['day=b'],
  }]);
  await compare('aggregate partition statistics', 'get_aggr_stats_for', [{
    dbName: db, tblName: 'events', colNames: ['id'], partNames: ['day=b'],
  }]);
  await compare('write second partition statistics', 'update_partition_column_statistics', [{ ...stats,
    statsDesc: { ...stats.statsDesc, isTblLevel: false, partName: 'day=c' },
    statsObj: [{ colName: 'id', colType: 'bigint', statsData: {
      longStats: { lowValue: 6n, highValue: 10n, numNulls: 2n, numDVs: 4n },
    } }],
  }]);
  await compare('aggregate multiple partitions', 'get_aggr_stats_for', [{
    dbName: db, tblName: 'events', colNames: ['id'], partNames: ['day=b', 'day=c'],
  }]);
  for (const order of ['abc', 'cba', 'bac', 'acb', 'bca', 'cab']) {
    const parts = [...order].map(day => 'day=' + day);
    await compare('extrapolate ' + parts.join(','), 'get_aggr_stats_for', [{
      dbName: db, tblName: 'events', colNames: ['id'], partNames: parts,
    }]);
  }
  await compare('table statistics attachment', 'get_table_req', [{ dbName: db, tblName: 'events', getColumnStats: true }],
    result => ({ columns: result.table.colStats?.statsObj.map(stat => stat.colName),
      tableCompliance: result.table.isStatsCompliant, resultCompliance: result.isStatsCompliant,
      statsCompliance: result.table.colStats?.isStatsCompliant }));
  await compare('exchange partition', 'exchange_partitions', [{ day: 'a' }, db, 'events', db, 'archive'],
    parts => parts.map(part => part.values));
  await compare('source after exchange', 'get_partition_names', [db, 'events', -1], names => [...names].sort());
  await compare('destination after exchange', 'get_partition_names', [db, 'archive', -1], names => [...names].sort());
  await compareError('duplicate partition', 'append_partition', [db, 'events', ['b']]);
  await compareError('missing partition', 'get_partition', [db, 'events', ['missing']]);
  if (process.env.HMS_REFERENCE_ACID === '1') {
    const capabilities = ['MANAGERAWMETADATA', 'HIVEFULLACIDWRITE', 'HIVEMANAGESTATS', 'HIVECACHEINVALIDATE', 'CONNECTORWRITE'];
    const acid = { ...table('acid'), tableType: 'MANAGED_TABLE', partitionKeys: [], parameters: {
      transactional: 'true', transactional_properties: 'default', COLUMN_STATS_ACCURATE: '{"BASIC_STATS":"true"}',
    }, sd: {
      cols: [{ name: 'id', type: 'bigint' }], inputFormat: 'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat',
      outputFormat: 'org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat',
      serdeInfo: { serializationLib: 'org.apache.hadoop.hive.ql.io.orc.OrcSerde' },
    } };
    await compare('create ACID table', 'create_table_req', [{ table: acid, processorCapabilities: capabilities }]);
    const snapshot = db + '.acid:2:9223372036854775807::';
    const hidden = db + '.acid:2:1:1:';
    await compare('write ACID statistics', 'update_table_column_statistics_req', [{
      colStats: [{ ...stats, statsDesc: { ...stats.statsDesc, tableName: 'acid' } }], writeId: 1n, validWriteIdList: snapshot,
    }]);
    for (const [label, validWriteIdList] of [['unrestricted', undefined], ['visible', snapshot], ['open', hidden]]) {
      await compare('ACID table snapshot ' + label, 'get_table_req', [{ dbName: db, tblName: 'acid',
        getColumnStats: true, processorCapabilities: capabilities, ...(validWriteIdList ? { validWriteIdList } : {}),
      }], result => ({ tableCompliance: result.table.isStatsCompliant, writeId: result.table.writeId,
        statsCompliance: result.table.colStats?.isStatsCompliant, columns: result.table.colStats?.statsObj.map(stat => stat.colName),
        accuracy: result.table.parameters?.COLUMN_STATS_ACCURATE }));
      await compare('ACID statistics snapshot ' + label, 'get_table_statistics_req', [{ dbName: db, tblName: 'acid',
        colNames: ['id'], ...(validWriteIdList ? { validWriteIdList } : {}),
      }]);
    }
    await compare('invalidate ACID statistics', 'update_table_column_statistics_req', [{
      colStats: [{ ...stats, statsDesc: { ...stats.statsDesc, tableName: 'acid' } }],
      writeId: 2n, validWriteIdList: hidden,
    }]);
    await compare('ACID statistics after invalidation', 'get_table_req', [{ dbName: db, tblName: 'acid',
      getColumnStats: true, processorCapabilities: capabilities,
    }], result => ({ writeId: result.table.writeId, accuracy: result.table.parameters?.COLUMN_STATS_ACCURATE,
      columns: result.table.colStats?.statsObj.map(stat => stat.colName) }));
  }
} finally {
  const cleanup = await Promise.allSettled(created.map(client => client.call('drop_database', db, true, true)));
  reference.close();
  local.close();
  await server.close();
  const failures = cleanup.filter(result => result.status === 'rejected').map(result => result.reason);
  if (failures.length) throw new AggregateError(failures, 'Reference test cleanup failed for ' + db);
}
