import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, mkdir, readFile, rm, stat, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { createMetastoreServer, LocalWarehouseFileIO, SQLiteMetadataStore } from '../dist/index.js';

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
import { seed, table } from './support.mjs';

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
    const partPath = fileURLToPath(part.sd.location);
    await writeFile(join(partPath, 'data.txt'), 'hello');
    await server.call('rename_partition', 'analytics', 'events', ['a/b'], { ...part, values: ['c/d'] });
    const renamed = await server.call('get_partition', 'analytics', 'events', ['c/d']);
    assert.equal(await readFile(join(fileURLToPath(renamed.sd.location), 'data.txt'), 'utf8'), 'hello');
    await server.call('alter_table', 'analytics', 'events', { ...old, tableName: 'renamed' });
    const moved = await server.call('get_partition', 'analytics', 'renamed', ['c/d']);
    assert.equal(await readFile(join(fileURLToPath(moved.sd.location), 'data.txt'), 'utf8'), 'hello');
    await server.call('drop_table', 'analytics', 'renamed', true);
    await assert.rejects(stat(fileURLToPath(moved.sd.location)), { code: 'ENOENT' });
    await server.call('create_table', { ...table('analytics', 'external', false), tableType: 'EXTERNAL_TABLE' });
    const external = await server.call('get_table', 'analytics', 'external');
    await writeFile(join(fileURLToPath(external.sd.location), 'keep.txt'), 'keep');
    await server.call('drop_table', 'analytics', 'external', true);
    assert.equal(await readFile(join(fileURLToPath(external.sd.location), 'keep.txt'), 'utf8'), 'keep');
    await server.call('create_table', {
      ...table('analytics', 'flagged', false), parameters: { EXTERNAL: 'TRUE' },
    });
    const flagged = await server.call('get_table', 'analytics', 'flagged');
    await writeFile(join(fileURLToPath(flagged.sd.location), 'keep.txt'), 'keep');
    await server.call('drop_database', 'analytics', true, true);
    assert.equal(await readFile(join(fileURLToPath(flagged.sd.location), 'keep.txt'), 'utf8'), 'keep');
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
    ]), error => error.type === 'AlreadyExistsException');
    await assert.rejects(stat(join(fileURLToPath(events.sd.location), 'day=one')), { code: 'ENOENT' });
    assert.deepEqual(await server.call('get_partition_names', 'analytics', 'events', -1), []);
  } finally { await server.close(); }
});

test('dropping tables and archived partitions uses their data locations', async t => {
  const work = await directory(t, 'custom-locations'), root = join(work, 'warehouse');
  const server = await createMetastoreServer({ sqlitePath: join(work, 'metadata.sqlite'), warehouse: root });
  try {
    await seed(server);
    const custom = pathToFileURL(join(root, 'custom-partition')).href;
    const archive = pathToFileURL(join(root, 'shared-archive')).href;
    const original = pathToFileURL(join(root, 'original-partition')).href;
    await mkdir(fileURLToPath(original), { recursive: true });
    await server.call('add_partition', { dbName: 'analytics', tableName: 'events', values: ['custom'], sd: { location: custom } });
    await server.call('add_partition', { dbName: 'analytics', tableName: 'events', values: ['archived'],
      sd: { location: archive }, parameters: { is_archived: 'true', original_location: original } });
    await writeFile(join(fileURLToPath(archive), 'shared'), 'keep');
    await server.call('drop_partition', 'analytics', 'events', ['archived'], true);
    await assert.rejects(stat(fileURLToPath(original)), { code: 'ENOENT' });
    assert.equal(await readFile(join(fileURLToPath(archive), 'shared'), 'utf8'), 'keep');
    await server.call('drop_table', 'analytics', 'events', true);
    await assert.rejects(stat(fileURLToPath(custom)), { code: 'ENOENT' });
  } finally { await server.close(); }
});

test('warehouse recovery preserves dependent operation order across restarts', async t => {
  const work = await directory(t, 'warehouse-recovery'), root = join(work, 'warehouse');
  const local = new LocalWarehouseFileIO(root), operations = [];
  let blocked = true;
  const fileIO = {
    async mkdir(location) {
      operations.push(['mkdir', location]);
      if (blocked && location.endsWith('/events')) throw new Error('Warehouse temporarily unavailable');
      await local.mkdir(location);
    },
    async delete(location) { operations.push(['delete', location]); await local.delete(location); },
    async move(source, destination) { operations.push(['move', source]); await local.move(source, destination); },
  };
  const options = { sqlitePath: join(work, 'metadata.sqlite'), warehouse: root, fileIO };
  let server = await createMetastoreServer(options);
  let location;
  try {
    await server.call('create_database', { name: 'analytics' });
    await assert.rejects(server.call('create_table', table()), /temporarily unavailable/);
    location = (await server.call('get_table', 'analytics', 'events')).sd.location;
    await assert.rejects(server.call('drop_table', 'analytics', 'events', true), /temporarily unavailable/);
    await server.call('create_table', table('analytics', 'archive', false));
  } finally { await server.close(); }
  blocked = false;
  server = await createMetastoreServer(options);
  try {
    const completed = operations.filter(([, path]) => path === location);
    assert.deepEqual(completed.map(([operation]) => operation), ['mkdir', 'mkdir', 'mkdir', 'delete']);
    await assert.rejects(stat(fileURLToPath(location)), { code: 'ENOENT' });
    assert.equal((await server.call('get_table', 'analytics', 'archive')).tableName, 'archive');
  } finally { await server.close(); }
});

test('local warehouse rejects paths outside its root and symlink escapes', async t => {
  const work = await directory(t, 'paths'), root = join(work, 'warehouse'), outside = join(work, 'outside');
  await mkdir(root); await mkdir(outside);
  await symlink(outside, join(root, 'linked'));
  const io = new LocalWarehouseFileIO(root);
  await assert.rejects(io.mkdir(pathToFileURL(join(outside, 'new')).href));
  await assert.rejects(io.mkdir(pathToFileURL(join(root, 'linked', 'new')).href));
  await assert.rejects(io.delete(pathToFileURL(root).href));
  await io.mkdir(pathToFileURL(join(root, 'normal')).href);
  assert.equal((await stat(join(root, 'normal'))).isDirectory(), true);
  const from = join(root, 'from'), to = join(root, 'to');
  await writeFile(from, 'first'); await writeFile(to, 'second');
  await assert.rejects(io.move(pathToFileURL(from).href, pathToFileURL(to).href));
  assert.equal(await readFile(from, 'utf8'), 'first');
  assert.equal(await readFile(to, 'utf8'), 'second');
  const moved = pathToFileURL(join(root, 'moved')).href;
  await io.move(pathToFileURL(from).href, moved);
  await io.move(pathToFileURL(from).href, moved);
});

test('truncation respects partition boundaries and ACID skip-deletion metadata', async t => {
  const work = await directory(t, 'truncate');
  const server = await createMetastoreServer({ sqlitePath: join(work, 'metadata.sqlite'), warehouse: join(work, 'warehouse') });
  try {
    await seed(server);
    const a = await server.call('append_partition', 'analytics', 'events', ['a']);
    const b = await server.call('append_partition', 'analytics', 'events', ['b']);
    const aPath = fileURLToPath(a.sd.location), bPath = fileURLToPath(b.sd.location);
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
    const acidPath = fileURLToPath(acid.sd.location);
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
