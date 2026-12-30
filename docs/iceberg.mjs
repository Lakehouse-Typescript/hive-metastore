import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { promisify } from 'node:util';
import { createMetastoreServer, icebergHiveCatalog, MetastoreClient } from 'hive-metastore';
import { defineSchema, IcebergTable, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { SqlSession } from 'spark-sql';

const [sparkSql, icebergJar] = process.argv.slice(2);
if (Boolean(sparkSql) !== Boolean(icebergJar)) {
  throw new TypeError('Supply the spark-sql executable and the matching Iceberg runtime JAR together');
}

const work = await mkdtemp(join(tmpdir(), 'hive-iceberg-'));
const warehouse = join(work, 'warehouse');
const server = await createMetastoreServer({ sqlitePath: ':memory:', warehouse, manageDirectories: false });
const { port } = await server.listen(0, '127.0.0.1');
const client = new MetastoreClient({ host: '127.0.0.1', port });
try {
  const schema = defineSchema([required('id', 'long'), required('title', 'string')]);
  const empty = await LocalTable.create(join(work, 'orders'), schema, { formatVersion: 2 });
  const first = { id: 9007199254740993n, title: 'Coffee' };
  const second = { id: -9007199254740995n, title: 'Tea' };
  const orders = await empty.append([first]);
  await client.call('create_database', { name: 'shop' });
  await client.call('create_table', {
    dbName: 'shop', tableName: 'orders', tableType: 'EXTERNAL_TABLE',
    parameters: { EXTERNAL: 'TRUE', table_type: 'iceberg', metadata_location: orders.metadataLocation },
    sd: {
      location: orders.metadata.location,
      cols: [{ name: 'id', type: 'bigint' }, { name: 'title', type: 'string' }],
    },
  });

  const catalog = icebergHiveCatalog(client, IcebergTable.fromMetadata);
  const sql = new SqlSession().attachCatalog('hms', catalog);
  const pinned = await catalog.loadTable({ namespace: ['shop'], name: 'orders' });
  assert.deepEqual((await sql.query('SHOW TABLES IN hms.shop')).rows, [['shop', 'orders']]);
  const select = 'SELECT id, title FROM hms.shop.orders ORDER BY id';
  assert.deepEqual((await sql.query(select)).rows, [[first.id, first.title]]);

  if (sparkSql) {
    const query = 'SELECT o.id, o.title, t.label FROM hms.shop.orders o ' +
      'JOIN hms.shop.tags t ON o.id = t.id ORDER BY id';
    const conf = [
      'spark.ui.enabled=false',
      'spark.sql.shuffle.partitions=2',
      'spark.sql.catalog.hms=org.apache.iceberg.spark.SparkCatalog',
      'spark.sql.catalog.hms.type=hive',
      'spark.sql.catalog.hms.uri=thrift://127.0.0.1:' + port,
      'spark.sql.catalog.hms.warehouse=' + pathToFileURL(warehouse).href,
    ];
    const statements = [
      select,
      "INSERT INTO hms.shop.orders VALUES (-9007199254740995L, 'Tea')",
      'CREATE TABLE hms.shop.tags (id BIGINT, label STRING) USING iceberg',
      "INSERT INTO hms.shop.tags VALUES (9007199254740993L, 'hot'), (-9007199254740995L, 'cold')",
      query,
    ];
    const { stdout } = await promisify(execFile)(sparkSql, [
      '--master', 'local[2]', '--jars', icebergJar, ...conf.flatMap(value => ['--conf', value]),
      '-e', statements.join(';'),
    ], { cwd: work, env: { ...process.env, SPARK_LOCAL_IP: '127.0.0.1' } });
    const joined = (await sql.query(query)).rows;
    assert.deepEqual(joined, [[second.id, second.title, 'cold'], [first.id, first.title, 'hot']]);
    assert.deepEqual(stdout.trim().split(/\r?\n/), [
      [first.id, first.title], ...joined,
    ].map(row => row.join('\t')));
    console.table(joined);
  } else {
    // This temporary metastore has a single writer. Shared writers use the Iceberg commit protocol.
    const next = await orders.append([second]);
    const table = await client.call('get_table', 'shop', 'orders');
    table.parameters.metadata_location = next.metadataLocation;
    await client.call('alter_table', 'shop', 'orders', table);
  }

  const current = await sql.query(select);
  assert.deepEqual(current.rows, [[second.id, second.title], [first.id, first.title]]);
  assert.deepEqual(await Array.fromAsync(pinned.scan()), [first]);
  const history = await sql.query('SELECT operation FROM hms.shop.orders.snapshots');
  assert.deepEqual(history.rows, [['append'], ['append']]);
  console.table(current.rows);
} finally {
  client.close();
  await server.close();
  await rm(work, { recursive: true, force: true });
}
