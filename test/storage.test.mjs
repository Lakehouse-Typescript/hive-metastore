import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, mkdir, readFile, rm, stat, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import {
  createMetastoreServer, LocalWarehouseFileIO, PostgreSQLMetadataStore, SQLiteMetadataStore,
} from '../dist/index.js';

test('startup moves legacy type keys to their original case', async () => {
  const store = new SQLiteMetadataStore(':memory:');
  const address = { kind: 'type', catalog: 'hive', database: '', table: '', key: 'person' };
  const spaced = { ...address, key: 'other' };
  let server;
  try {
    await store.transaction(true, tx => tx.put(address, { name: 'Person', fields: [{ name: 'id', type: 'int' }] }));
    await store.transaction(true, tx => tx.put(spaced, { name: ' other ' }));
    server = await createMetastoreServer({ store, manageDirectories: false });
    assert.equal((await server.call('get_type', 'Person')).fields[0].type, 'int');
    assert.equal((await server.call('get_type', 'other')).name, 'other');
    await assert.rejects(server.call('get_type', 'person'), error => error.type === 'NoSuchObjectException');
    assert.equal(await server.call('create_type', { name: 'person' }), true);
    assert.equal((await server.call('get_type', 'Person')).name, 'Person');
  } finally {
    if (server) await server.close();
    await store.close();
  }
});

test('conflicting type keys leave stored metadata unchanged', async () => {
  const store = new SQLiteMetadataStore(':memory:');
  const lower = { kind: 'type', catalog: 'hive', database: '', table: '', key: 'person' };
  const upper = { ...lower, key: 'Person' };
  try {
    await store.transaction(true, async tx => {
      await tx.put(lower, { name: 'Person', fields: [] });
      await tx.put(upper, { name: 'Person', fields: [{ name: 'id', type: 'int' }] });
    });
    await assert.rejects(createMetastoreServer({ store, manageDirectories: false }), /Conflicting stored type name/);
    await store.transaction(false, async tx => {
      assert.deepEqual((await tx.get(lower)).fields, []);
      assert.equal((await tx.get(upper)).fields[0].type, 'int');
    });
  } finally { await store.close(); }
});
import { key } from '../dist/service/common.js';
import { hasType, seed, table } from './support.mjs';

// Hadoop writes a local path as file:/path and does not escape characters in it.
const pathOf = location => location.replace(/^file:/, '');
const locationOf = path => 'file:' + path;

async function directory(t, prefix) {
  const path = await mkdtemp(join(process.cwd(), '.test-' + prefix + '-'));
  t.after(() => rm(path, { recursive: true, force: true }));
  return path;
}

test('warehouse changes follow managed table and partition lifecycles', async t => {
  const work = await directory(t, 'warehouse'), root = join(work, 'warehouse');
  const server = await createMetastoreServer({ sqlitePath: join(work, 'metadata.sqlite'), warehouse: root });
  try {
    await seed(server);
    const old = await server.call('get_table', 'analytics', 'events');
    const part = await server.call('append_partition', 'analytics', 'events', ['a/b']);
    const partPath = pathOf(part.sd.location);
    await writeFile(join(partPath, 'data.txt'), 'hello');
    await server.call('rename_partition', 'analytics', 'events', ['a/b'], { ...part, values: ['c/d'] });
    const renamed = await server.call('get_partition', 'analytics', 'events', ['c/d']);
    assert.equal(await readFile(join(pathOf(renamed.sd.location), 'data.txt'), 'utf8'), 'hello');
    await server.call('alter_table', 'analytics', 'events', { ...old, tableName: 'renamed' });
    const moved = await server.call('get_partition', 'analytics', 'renamed', ['c/d']);
    assert.equal(await readFile(join(pathOf(moved.sd.location), 'data.txt'), 'utf8'), 'hello');
    await server.call('drop_table', 'analytics', 'renamed', true);
    await assert.rejects(stat(pathOf(moved.sd.location)), { code: 'ENOENT' });
    await server.call('create_table', { ...table('analytics', 'external', false), tableType: 'EXTERNAL_TABLE' });
    const external = await server.call('get_table', 'analytics', 'external');
    await writeFile(join(pathOf(external.sd.location), 'keep.txt'), 'keep');
    await server.call('drop_table', 'analytics', 'external', true);
    assert.equal(await readFile(join(pathOf(external.sd.location), 'keep.txt'), 'utf8'), 'keep');
    await server.call('create_table', {
      ...table('analytics', 'flagged', false), parameters: { EXTERNAL: 'TRUE' },
    });
    const flagged = await server.call('get_table', 'analytics', 'flagged');
    await writeFile(join(pathOf(flagged.sd.location), 'keep.txt'), 'keep');
    await server.call('drop_database', 'analytics', true, true);
    assert.equal(await readFile(join(pathOf(flagged.sd.location), 'keep.txt'), 'utf8'), 'keep');
  } finally { await server.close(); }
});

test('failed batches leave no partition directories', async t => {
  const work = await directory(t, 'batch-directories');
  const server = await createMetastoreServer({ sqlitePath: join(work, 'metadata.sqlite'), warehouse: join(work, 'warehouse') });
  try {
    await seed(server);
    const events = await server.call('get_table', 'analytics', 'events');
    await assert.rejects(server.call('add_partitions', [
      { dbName: 'analytics', tableName: 'events', values: ['one'] },
      { dbName: 'analytics', tableName: 'events', values: ['one'] },
    ]), hasType('MetaException'));
    await server.call('append_partition', 'analytics', 'events', ['two']);
    await assert.rejects(server.call('add_partitions', [
      { dbName: 'analytics', tableName: 'events', values: ['one'] },
      { dbName: 'analytics', tableName: 'events', values: ['two'] },
    ]), hasType('AlreadyExistsException'));
    await assert.rejects(stat(join(pathOf(events.sd.location), 'day=one')), { code: 'ENOENT' });
    assert.deepEqual(await server.call('get_partition_names', 'analytics', 'events', -1), ['day=two']);
  } finally { await server.close(); }
});

test('dropping tables and archived partitions uses their data locations', async t => {
  const work = await directory(t, 'custom-locations'), root = join(work, 'warehouse');
  const server = await createMetastoreServer({ sqlitePath: join(work, 'metadata.sqlite'), warehouse: root });
  try {
    await seed(server);
    const custom = locationOf(join(root, 'custom-partition'));
    const archive = locationOf(join(root, 'shared-archive'));
    const original = locationOf(join(root, 'original-partition'));
    await mkdir(pathOf(original), { recursive: true });
    await server.call('add_partition', { dbName: 'analytics', tableName: 'events', values: ['custom'], sd: { location: custom } });
    await server.call('add_partition', { dbName: 'analytics', tableName: 'events', values: ['archived'],
      sd: { location: archive }, parameters: { is_archived: 'true', original_location: original } });
    await writeFile(join(pathOf(archive), 'shared'), 'keep');
    await server.call('drop_partition', 'analytics', 'events', ['archived'], true);
    await assert.rejects(stat(pathOf(original)), { code: 'ENOENT' });
    assert.equal(await readFile(join(pathOf(archive), 'shared'), 'utf8'), 'keep');
    await server.call('drop_table', 'analytics', 'events', true);
    await assert.rejects(stat(pathOf(custom)), { code: 'ENOENT' });
  } finally { await server.close(); }
});

test('a directory that cannot be created leaves no metadata', async t => {
  const work = await directory(t, 'warehouse-create'), root = join(work, 'warehouse');
  const local = new LocalWarehouseFileIO(root);
  let blocked = false;
  const fileIO = {
    async mkdir(location) {
      if (blocked) throw new Error('Warehouse temporarily unavailable');
      await local.mkdir(location);
    },
    delete: location => local.delete(location),
    move: (source, destination) => local.move(source, destination),
  };
  const server = await createMetastoreServer({ sqlitePath: ':memory:', warehouse: root, fileIO });
  const refused = error => error.type === 'MetaException' && /temporarily unavailable/.test(error.message);
  try {
    blocked = true;
    await assert.rejects(server.call('create_database', { name: 'analytics' }), refused);
    await assert.rejects(server.call('get_database', 'analytics'), hasType('NoSuchObjectException'));
    blocked = false;
    await server.call('create_database', { name: 'analytics' });
    blocked = true;
    await assert.rejects(server.call('create_table', table()), refused);
    blocked = false;
    await server.call('create_table', table());
    blocked = true;
    await assert.rejects(server.call('append_partition', 'analytics', 'events', ['a']), refused);
    assert.deepEqual(await server.call('get_partition_names', 'analytics', 'events', -1), []);
    assert.deepEqual((await server.call('get_next_notification', { lastEvent: 0n })).events.map(e => e.eventType),
      ['CREATE_DATABASE', 'CREATE_TABLE']);
    blocked = false;
    await server.call('append_partition', 'analytics', 'events', ['a']);
  } finally { await server.close(); }
});

test('a failed delete does not fail the request and never removes later files', async t => {
  const work = await directory(t, 'warehouse-delete'), root = join(work, 'warehouse');
  const local = new LocalWarehouseFileIO(root), logs = [];
  let blocked = true;
  const fileIO = {
    mkdir: location => local.mkdir(location),
    async delete(location) {
      if (blocked) throw new Error('Warehouse temporarily unavailable');
      await local.delete(location);
    },
    move: (source, destination) => local.move(source, destination),
  };
  const options = { sqlitePath: join(work, 'metadata.sqlite'), warehouse: root, fileIO, logger: entry => logs.push(entry) };
  let server = await createMetastoreServer(options);
  let path;
  try {
    await seed(server);
    const part = await server.call('append_partition', 'analytics', 'events', ['a']);
    path = pathOf(part.sd.location);
    await assert.rejects(server.call('truncate_table', 'analytics', 'events'), hasType('MetaException'));
    await server.call('drop_partition', 'analytics', 'events', ['a'], true);
    assert.ok(logs.some(entry => entry.event === 'warehouse-effect' && /temporarily unavailable/.test(entry.error)));
    // Clients write the files first and add the partition afterwards.
    await writeFile(join(path, 'new'), 'new');
    blocked = false;
    await server.maintain();
    await server.call('append_partition', 'analytics', 'events', ['a']);
    assert.equal(await readFile(join(path, 'new'), 'utf8'), 'new');
  } finally { await server.close(); }
  server = await createMetastoreServer(options);
  try { assert.equal(await readFile(join(path, 'new'), 'utf8'), 'new'); } finally { await server.close(); }
});

test('warehouse changes interrupted after their commit finish at the next start', async t => {
  const work = await directory(t, 'warehouse-recovery'), root = join(work, 'warehouse');
  const local = new LocalWarehouseFileIO(root), operations = [];
  let blocked = false;
  const fileIO = {
    async mkdir(location) { operations.push('mkdir'); await local.mkdir(location); },
    async delete(location) { operations.push('delete'); await local.delete(location); },
    async move(source, destination) {
      operations.push('move');
      if (blocked) throw new Error('Warehouse temporarily unavailable');
      await local.move(source, destination);
    },
  };
  const store = new SQLiteMetadataStore(join(work, 'metadata.sqlite'));
  const options = { store, warehouse: root, fileIO };
  let server = await createMetastoreServer(options);
  let old, archived;
  try {
    await seed(server);
    await server.call('create_table', table('analytics', 'archive', false));
    old = await server.call('get_table', 'analytics', 'events');
    archived = await server.call('get_table', 'analytics', 'archive');
    for (const { sd } of [old, archived]) await writeFile(join(pathOf(sd.location), 'data'), sd.location);
    blocked = true;
    await assert.rejects(server.call('alter_table', 'analytics', 'events', { ...old, tableName: 'renamed' }), /temporarily unavailable/);
    // The process stops before it can delete the files of the dropped table.
    server.processEffects = async () => {};
    await server.call('drop_table', 'analytics', 'archive', true);
  } finally { await server.close(); }
  assert.equal(await readFile(join(pathOf(archived.sd.location), 'data'), 'utf8'), archived.sd.location);
  blocked = false;
  operations.length = 0;
  server = await createMetastoreServer(options);
  try {
    assert.deepEqual(operations, ['move', 'delete']);
    const renamed = await server.call('get_table', 'analytics', 'renamed');
    assert.equal(await readFile(join(pathOf(renamed.sd.location), 'data'), 'utf8'), old.sd.location);
    await assert.rejects(stat(pathOf(old.sd.location)), { code: 'ENOENT' });
    await assert.rejects(stat(pathOf(archived.sd.location)), { code: 'ENOENT' });
  } finally { await server.close(); await store.close(); }
});

test('local warehouse rejects paths outside its root and symlink escapes', async t => {
  const work = await directory(t, 'paths'), root = join(work, 'warehouse'), outside = join(work, 'outside');
  await mkdir(root); await mkdir(outside);
  await symlink(outside, join(root, 'linked'));
  const io = new LocalWarehouseFileIO(root);
  await assert.rejects(io.mkdir(locationOf(join(outside, 'new'))));
  await assert.rejects(io.mkdir(locationOf(join(root, 'linked', 'new'))));
  await assert.rejects(io.delete(locationOf(root)));
  await io.mkdir(locationOf(join(root, 'normal')));
  assert.equal((await stat(join(root, 'normal'))).isDirectory(), true);
  const from = join(root, 'from'), to = join(root, 'to');
  await writeFile(from, 'first'); await writeFile(to, 'second');
  await assert.rejects(io.move(locationOf(from), locationOf(to)));
  assert.equal(await readFile(from, 'utf8'), 'first');
  assert.equal(await readFile(to, 'utf8'), 'second');
  const moved = locationOf(join(root, 'moved'));
  await io.move(locationOf(from), moved);
  await io.move(locationOf(from), moved);
});

test('truncation respects partition boundaries and ACID skip-deletion metadata', async t => {
  const work = await directory(t, 'truncate');
  const server = await createMetastoreServer({ sqlitePath: join(work, 'metadata.sqlite'), warehouse: join(work, 'warehouse') });
  try {
    await seed(server);
    const a = await server.call('append_partition', 'analytics', 'events', ['a']);
    const b = await server.call('append_partition', 'analytics', 'events', ['b']);
    const aPath = pathOf(a.sd.location), bPath = pathOf(b.sd.location);
    await writeFile(join(aPath, 'data'), 'a');
    await writeFile(join(bPath, 'data'), 'b');
    await server.call('truncate_table', 'analytics', 'events', ['day=a']);
    await assert.rejects(stat(join(aPath, 'data')), { code: 'ENOENT' });
    assert.equal(await readFile(join(bPath, 'data'), 'utf8'), 'b');
    assert.equal((await stat(aPath)).isDirectory(), true);

    await server.call('create_table', {
      ...table('analytics', 'acid', false), parameters: { transactional: 'true' },
    });
    const acid = await server.call('get_table', 'analytics', 'acid');
    const acidPath = pathOf(acid.sd.location);
    await writeFile(join(acidPath, 'old'), 'old');
    const request = {
      dbName: 'analytics', tableName: 'acid',
      environmentContext: { properties: { truncateSkipDataDeletion: 'true' } },
    };
    await assert.rejects(server.call('truncate_table_req', request), error => error.type === 'MetaException');
    await server.call('truncate_table_req', { ...request, writeId: 23n });
    const metadata = join(acidPath, 'base_0000023', '_metadata_acid');
    assert.deepEqual(JSON.parse(await readFile(metadata, 'utf8')), { thisFileVersion: '0', dataFormat: 'truncated' });
    assert.equal(await readFile(join(acidPath, 'old'), 'utf8'), 'old');
    await writeFile(metadata, '{"dataFormat":"truncated","thisFileVersion":"0"}');
    await server.call('truncate_table_req', { ...request, writeId: 23n });
    assert.equal((await server.call('get_table', 'analytics', 'acid')).writeId, 23n);
  } finally { await server.close(); }
});

test('SQLite persists metadata and serializes independent connections without blocking', async t => {
  const work = await directory(t, 'sqlite'), filename = join(work, 'metadata.sqlite');
  const a = new SQLiteMetadataStore(filename), b = new SQLiteMetadataStore(filename);
  let entered;
  const started = new Promise(resolve => { entered = resolve; });
  try {
    const first = a.transaction(true, async tx => {
      await tx.put(key('example', '', '', '', 'one'), { value: 1n });
      entered();
      await delay(40);
    });
    await started;
    const second = b.transaction(true, async tx => {
      assert.equal((await tx.get(key('example', '', '', '', 'one'))).value, 1n);
      await tx.put(key('example', '', '', '', 'two'), { value: 2n });
    });
    await Promise.all([first, second]);
  } finally { await Promise.all([a.close(), b.close()]); }
  const reopened = new SQLiteMetadataStore(filename);
  try {
    assert.equal((await reopened.transaction(false, tx => tx.get(key('example', '', '', '', 'two')))).value, 2n);
    await assert.rejects(reopened.transaction(true, async tx => {
      await tx.put(key('example', '', '', '', 'bad'), { value: 3n });
      throw new Error('rollback');
    }));
    assert.equal(await reopened.transaction(false, tx => tx.get(key('example', '', '', '', 'bad'))), undefined);
  } finally { await reopened.close(); }
});

test('PostgreSQL connections recover after the database closes them', { skip: !process.env.HMS_TEST_POSTGRES_URL }, async () => {
  const connectionString = process.env.HMS_TEST_POSTGRES_URL, name = 'hms_recovery_test';
  const admin = new pg.Client({ connectionString });
  await admin.connect();
  await admin.query('CREATE SCHEMA ' + name);
  const store = new PostgreSQLMetadataStore({ connectionString, application_name: name, options: '-c search_path=' + name });
  const terminate = () => admin.query('SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1', [name]);
  const address = key('example', '', '', '', 'one');
  try {
    await store.transaction(true, tx => tx.put(address, { value: 1n }));
    assert.ok((await terminate()).rowCount > 0);
    await delay(50);
    assert.equal((await store.transaction(false, tx => tx.get(address))).value, 1n);
    // The error of the interrupted request must reach the caller, and its change must not.
    await assert.rejects(store.transaction(true, async tx => {
      await tx.put(address, { value: 2n });
      await terminate();
      await tx.get(address);
    }), /terminat/i);
    assert.equal((await store.transaction(true, tx => tx.get(address))).value, 1n);
  } finally {
    await store.close();
    await admin.query('DROP SCHEMA ' + name + ' CASCADE');
    await admin.end();
  }
});
