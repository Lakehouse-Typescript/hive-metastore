import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { MetastoreClient, MetastoreError } from '../dist/index.js';
import { fixture, hasType } from './support.mjs';

const openssl = spawnSync('openssl', ['version'], { stdio: 'ignore' }).status === 0;

async function certificates(t) {
  const dir = await mkdtemp(join(process.cwd(), '.test-tls-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const run = args => execFileSync('openssl', args, { cwd: dir, stdio: 'ignore' });
  const key = ['-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes'];
  run(['req', '-x509', ...key, '-keyout', 'ca.key', '-out', 'ca.crt', '-days', '1', '-subj', '/CN=Test CA',
    '-addext', 'basicConstraints=critical,CA:TRUE']);
  for (const [name, cn, usage] of [['server', 'localhost', 'serverAuth'], ['client', 'service', 'clientAuth']]) {
    run(['req', '-new', ...key, '-keyout', name + '.key', '-out', name + '.csr', '-subj', '/CN=' + cn]);
    await writeFile(join(dir, name + '.ext'), 'extendedKeyUsage=' + usage + '\n' +
      (name === 'server' ? 'subjectAltName=DNS:localhost,IP:127.0.0.1\n' : ''));
    run(['x509', '-req', '-in', name + '.csr', '-CA', 'ca.crt', '-CAkey', 'ca.key', '-CAcreateserial',
      '-out', name + '.crt', '-days', '1', '-extfile', name + '.ext']);
  }
  const read = name => readFile(join(dir, name));
  return { dir, ca: await read('ca.crt'), cert: await read('server.crt'), key: await read('server.key'),
    clientCert: await read('client.crt'), clientKey: await read('client.key') };
}

test('remote listeners require an explicit authentication choice', async t => {
  const { server } = await fixture(t);
  await assert.rejects(server.listen(0, '0.0.0.0'), /requires authentication/);
});

test('TLS, SASL and authorization protect RPC access', { skip: !openssl }, async t => {
  const tls = await certificates(t);
  const tokens = new Map(), recycled = [];
  const { connect } = await fixture(t, {
    tls: { cert: tls.cert, key: tls.key },
    saslPlain: { verify: (user, password) => user === 'user03' && password === 'correct' },
    authorize: (principal, method) => principal === 'user03' && method !== 'drop_database',
    delegationTokens: {
      async issue(owner, renewer, principal) {
        if (owner !== principal || renewer !== principal) throw new MetastoreError('MetaException', 'Access denied');
        tokens.set('example', principal); return 'example';
      },
      async renew(token, principal) {
        if (tokens.get(token) !== principal) throw new Error('denied');
        return 123n;
      },
      async cancel(token, principal) {
        if (tokens.get(token) !== principal) throw new Error('denied');
        tokens.delete(token);
      },
    },
    fileIO: { async mkdir() {}, async delete() {}, async move() {}, async recycle(path, purge) { recycled.push([path, purge]); } },
  });
  const secure = { ca: tls.ca, servername: 'localhost' };
  const c = await connect({ tls: secure, saslPlain: { username: 'user03', password: 'correct' },
    protocol: 'compact', transport: 'framed' });
  assert.ok((await c.call('get_all_databases')).includes('default'));
  await assert.rejects(c.call('drop_database', 'anything', false, false), hasType('MetaException'));
  const token = await c.call('get_delegation_token', 'user03', 'user03');
  assert.equal(await c.call('renew_delegation_token', token), 123n);
  await c.call('cancel_delegation_token', token);
  assert.equal(tokens.size, 0);
  await c.call('cm_recycle', { dataPath: 'file:///warehouse/item', purge: true });
  assert.deepEqual(recycled, [['file:///warehouse/item', true]]);
  const bad = await connect({ tls: secure, saslPlain: { username: 'user03', password: 'incorrect' } });
  await assert.rejects(bad.call('get_all_databases'), /authentication|closed/i);
});

test('mutual TLS maps the verified certificate subject to the principal', { skip: !openssl }, async t => {
  const tls = await certificates(t);
  const { connect } = await fixture(t, { tls: { cert: tls.cert, key: tls.key, ca: tls.ca,
    requestCert: true, rejectUnauthorized: true }, authorize: principal => principal === 'service' });
  const c = await connect({ tls: { ca: tls.ca, cert: tls.clientCert, key: tls.clientKey, servername: 'localhost' } });
  assert.deepEqual(await c.call('get_all_databases'), ['default']);
  const missing = await connect({ tls: { ca: tls.ca, servername: 'localhost' }, timeoutMs: 2000 });
  await assert.rejects(missing.call('get_all_databases'));
});

test('CLI serves with password hashes and an RPC policy', { skip: !openssl }, async t => {
  const tls = await certificates(t);
  const hash = execFileSync(process.execPath, ['dist/cli.js', 'hash-password'], {
    input: 'correct\n', encoding: 'utf8', stdio: ['pipe', 'pipe', 'ignore'],
  }).trim();
  assert.match(hash, /^scrypt\$[a-f0-9]{32}\$[a-f0-9]{64}$/);
  await writeFile(join(tls.dir, 'users.json'), JSON.stringify({ user03: hash }), { mode: 0o600 });
  await writeFile(join(tls.dir, 'policy.json'), JSON.stringify({ user03: ['get_all_databases'] }));
  const child = spawn(process.execPath, ['dist/cli.js', 'serve', '--port', '0', '--metadata-only',
    '--sqlite', join(tls.dir, 'meta.sqlite'), '--tls-cert', join(tls.dir, 'server.crt'),
    '--tls-key', join(tls.dir, 'server.key'), '--users-file', join(tls.dir, 'users.json'),
    '--policy-file', join(tls.dir, 'policy.json')], { stdio: ['ignore', 'pipe', 'pipe'] });
  let client;
  try {
    const port = await new Promise((resolve, reject) => {
      child.stdout.on('data', data => {
        const match = /listening on 127\.0\.0\.1:(\d+)/.exec(data.toString());
        if (match) resolve(Number(match[1]));
      });
      child.once('error', reject);
      child.once('exit', code => reject(new Error('CLI exited ' + code)));
    });
    client = new MetastoreClient({ port, tls: { ca: tls.ca, servername: 'localhost' },
      saslPlain: { username: 'user03', password: 'correct' } });
    assert.deepEqual(await client.call('get_all_databases'), ['default']);
    await assert.rejects(client.call('create_database', { name: 'blocked' }), hasType('MetaException'));
  } finally {
    client?.close();
    child.kill('SIGTERM');
    await new Promise(resolve => child.once('exit', resolve));
  }
});
