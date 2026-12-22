import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { createMetastoreServer, WebHdfsWarehouseFileIO } from '../dist/index.js';
import { seed } from '../test/support.mjs';

const env = process.env;
if (!env.HMS_TEST_WEBHDFS_ROOT || !env.HMS_TEST_WEBHDFS_ENDPOINT) {
  throw new Error('Set HMS_TEST_WEBHDFS_ROOT and HMS_TEST_WEBHDFS_ENDPOINT to a test warehouse');
}
const root = env.HMS_TEST_WEBHDFS_ROOT;
const warehouse = root.replace(/\/+$/, '') + '/hms-check-' + randomUUID();
const io = new WebHdfsWarehouseFileIO({
  root, endpoint: env.HMS_TEST_WEBHDFS_ENDPOINT,
  dataNodeOrigins: (env.HMS_TEST_WEBHDFS_DATANODES ?? '').split(',').map(s => s.trim()).filter(Boolean),
  allowInsecureHttp: env.HMS_TEST_WEBHDFS_ALLOW_HTTP === '1',
  ...(env.HMS_TEST_WEBHDFS_USER ? { user: env.HMS_TEST_WEBHDFS_USER } : {}),
  ...(env.HMS_TEST_WEBHDFS_TOKEN_FILE ? { delegationToken: async () =>
    (await readFile(env.HMS_TEST_WEBHDFS_TOKEN_FILE, 'utf8')).trim() } : {}),
});
let server, failure;
try {
  server = await createMetastoreServer({ sqlitePath: ':memory:', warehouse, fileIO: io });
  await seed(server);
  const part = await server.call('append_partition', 'analytics', 'events', ['a/b']);
  await server.call('rename_partition', 'analytics', 'events', ['a/b'], { ...part, values: ['next'] });
  const renamed = await server.call('get_partition', 'analytics', 'events', ['next']);
  await io.truncateAcid(renamed.sd.location, 7n);
  const marker = renamed.sd.location + '/base_0000007/_metadata_acid';
  await io.move(marker, marker + '.moved');
  await server.call('drop_table', 'analytics', 'events', true);
  assert.deepEqual(await server.call('get_all_databases'), ['analytics', 'default']);
} catch (error) {
  failure = error;
} finally {
  try { if (server) await server.close(); } catch (error) { failure ??= error; }
  try { await io.delete(warehouse); } catch (error) { failure ??= error; }
}
if (failure) throw failure;
process.stdout.write('WebHDFS integration passed\n');
