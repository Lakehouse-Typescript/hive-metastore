import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { createMetastoreServer, WebHdfsWarehouseFileIO } from '../dist/index.js';
import { seed } from './support.mjs';

async function listen(handler) {
  const server = createServer(handler);
  await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
  return {
    origin: 'http://127.0.0.1:' + server.address().port,
    close: () => new Promise((resolve, reject) => server.close(error => error ? reject(error) : resolve())),
  };
}

async function hdfs() {
  const paths = new Map([['/', null], ['/warehouse', null]]);
  const requests = [];
  let redirectOverride;
  const reply = (res, status, value) => {
    res.writeHead(status, { 'content-type': 'application/json' });
    res.end(JSON.stringify(value));
  };
  const data = await listen(async (req, res) => {
    const url = new URL(req.url, 'http://local');
    const path = decodeURIComponent(url.pathname.slice('/webhdfs/v1'.length));
    requests.push({ node: 'data', path, query: url.searchParams, expect: req.headers.expect });
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    paths.set(path, Buffer.concat(chunks).toString());
    res.writeHead(201).end();
  });
  const name = await listen((req, res) => {
    const url = new URL(req.url, 'http://local');
    const path = decodeURIComponent(url.pathname.slice('/webhdfs/v1'.length));
    const op = url.searchParams.get('op');
    requests.push({ node: 'name', path, query: url.searchParams });
    if (op === 'GETFILESTATUS') return paths.has(path) ? reply(res, 200, { FileStatus: {} }) : reply(res, 404, {});
    if (op === 'MKDIRS') {
      let current = '';
      for (const part of path.split('/').filter(Boolean)) { current += '/' + part; paths.set(current, null); }
      return reply(res, 200, { boolean: true });
    }
    if (op === 'DELETE') {
      const found = paths.has(path);
      for (const key of paths.keys()) if (key === path || key.startsWith(path + '/')) paths.delete(key);
      return reply(res, 200, { boolean: found });
    }
    if (op === 'RENAME') {
      const destination = url.searchParams.get('destination');
      if (!paths.has(path) || paths.has(destination)) return reply(res, 200, { boolean: false });
      for (const [key, value] of [...paths]) {
        if (key === path || key.startsWith(path + '/')) {
          paths.delete(key);
          paths.set(destination + key.slice(path.length), value);
        }
      }
      return reply(res, 200, { boolean: true });
    }
    if (op === 'CREATE') {
      res.writeHead(307, { location: redirectOverride ?? data.origin + url.pathname + url.search }).end();
      return;
    }
    reply(res, 400, {});
  });
  return { paths, requests, name, data, redirect(value) { redirectOverride = value; },
    async close() { await Promise.all([name.close(), data.close()]); } };
}

test('WebHDFS manages warehouse lifecycle and ACID markers', async () => {
  const cluster = await hdfs();
  const root = 'hdfs://nameservice/warehouse';
  const io = new WebHdfsWarehouseFileIO({
    root, endpoint: cluster.name.origin, dataNodeOrigins: [cluster.data.origin],
    allowInsecureHttp: true, delegationToken: async () => 'rotating-token',
  });
  const server = await createMetastoreServer({ sqlitePath: ':memory:', warehouse: root, fileIO: io });
  try {
    await seed(server);
    const partition = await server.call('append_partition', 'analytics', 'events', ['a/b']);
    assert.match(partition.sd.location, /day=a%2Fb$/);
    const path = '/warehouse/analytics.db/events/day=a%2Fb';
    assert.equal(cluster.paths.has(path), true);
    await server.call('rename_partition', 'analytics', 'events', ['a/b'], { ...partition, values: ['c'] });
    const next = '/warehouse/analytics.db/events/day=c';
    assert.equal(cluster.paths.has(path), false);
    assert.equal(cluster.paths.has(next), true);
    await io.move(root + '/analytics.db/events/day=c', root + '/analytics.db/events/day=c2');
    await io.move(root + '/analytics.db/events/day=c', root + '/analytics.db/events/day=c2');
    await io.truncateAcid(root + '/analytics.db/events/day=c2', 7n);
    const marker = cluster.paths.get(next + '2/base_0000007/_metadata_acid');
    assert.deepEqual(JSON.parse(marker), { thisFileVersion: '0', dataFormat: 'truncated' });
    assert.equal(cluster.requests.find(r => r.node === 'data').expect, '100-continue');
    assert.ok(cluster.requests.every(r => r.query.get('delegation') === 'rotating-token'));
    await io.delete(root + '/analytics.db/events/day=c2');
    await io.delete(root + '/analytics.db/events/day=c2');
  } finally { await server.close(); await cluster.close(); }
});

test('WebHDFS confines paths and validates data node redirects', async () => {
  const cluster = await hdfs();
  const root = 'hdfs://nameservice/warehouse';
  const options = { root, endpoint: cluster.name.origin, allowInsecureHttp: true, user: 'warehouse' };
  try {
    assert.throws(() => new WebHdfsWarehouseFileIO({ root, endpoint: cluster.name.origin }), /HTTPS/);
    const io = new WebHdfsWarehouseFileIO(options);
    for (const path of [root, 'hdfs://other/warehouse/table', 'hdfs://nameservice/warehouse2/table',
      root + '/a/../../other', root + '/a\\b', 'hdfs://user@nameservice/warehouse/table']) {
      await assert.rejects(io.delete(path), /outside|invalid/);
    }
    assert.equal(cluster.requests.length, 0);
    cluster.redirect('http://127.0.0.1:1/webhdfs/v1/warehouse/table/base_0000001/_metadata_acid?op=CREATE');
    await assert.rejects(io.truncateAcid(root + '/table', 1n), /outside the configured data nodes/);
    assert.equal(cluster.requests.filter(r => r.node === 'data').length, 0);
    assert.ok(cluster.requests.every(r => r.query.get('user.name') === 'warehouse'));
  } finally { await cluster.close(); }
});

test('WebHDFS decodes reused byte buffers and releases readers after success and failure', async () => {
  const root = 'hdfs://nameservice/warehouse';
  const bytes = Buffer.from('{"FileStatus":{"pathSuffix":"東京"}}');
  const buffer = new Uint8Array(1);
  let offset = 0;
  const ok = new ReadableStream({
    pull(controller) {
      if (offset === bytes.length) return controller.close();
      buffer[0] = bytes[offset++];
      controller.enqueue(buffer);
    },
  }, { highWaterMark: 0 });
  let canceled = false;
  const large = new ReadableStream({
    start(controller) { controller.enqueue(new Uint8Array(65537)); },
    cancel() { canceled = true; return new Promise(() => {}); },
  });
  const invalid = new Response('{');
  const responses = [new Response(ok), new Response(large), invalid,
    new Response(new ReadableStream({ cancel() { throw new Error('cleanup failed'); } }), { status: 404 })];
  const io = new WebHdfsWarehouseFileIO({ root, endpoint: 'https://name', fetch: async () => responses.shift() });
  assert.equal(await io.exists(root), true);
  assert.equal(ok.locked, false);
  await assert.rejects(io.exists(root), /exceeds the configured limit/);
  assert.equal(canceled, true);
  assert.equal(large.locked, false);
  await assert.rejects(io.exists(root), /invalid JSON/);
  assert.equal(invalid.body.locked, false);
  assert.equal(await io.exists(root), false);
});
