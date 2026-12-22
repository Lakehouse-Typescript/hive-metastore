import { spawn, execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdir, readFile, writeFile, mkdtemp, rm } from 'node:fs/promises';
import { join, delimiter } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createMetastoreServer, MetastoreClient, RemoteMetastoreError } from '../dist/index.js';

const root = fileURLToPath(new URL('..', import.meta.url));
const cache = process.env.HMS_JAVA_JAR_CACHE ?? join(root, '.test-java-cache');
const artifacts = [
  ['org/apache/hive/hive-standalone-metastore/3.1.3/hive-standalone-metastore-3.1.3.jar', '779d11d856d9f41b5f78658fdf7ddf1626f03c7ae5d808582484c3744597a1f3'],
  ['org/apache/hive/hive-standalone-metastore-common/4.1.0/hive-standalone-metastore-common-4.1.0.jar', 'f736b210c6fbf1d4a30b4d0fad8390c07a9d1c66a48b7cdd474a1e00dc0464b3'],
  ['org/apache/thrift/libthrift/0.20.0/libthrift-0.20.0.jar', '52b4ccf7d4cd5cab6429b2507c31d8c1a358ea9d8ae0ba109dd2d865856e7c12'],
  ['org/apache/thrift/libfb303/0.9.3/libfb303-0.9.3.jar', '23fc397a42181b17bb7d0fada2213735ed8db38cfbf038d12b9c00ea7419e11b'],
  ['org/slf4j/slf4j-api/2.0.16/slf4j-api-2.0.16.jar', 'a12578dde1ba00bd9b816d388a0b879928d00bab3c83c240f7013bf4196c579a'],
];

await mkdir(cache, { recursive: true });
const jars = [];
for (const [path, hash] of artifacts) {
  const destination = join(cache, path.split('/').at(-1));
  let data;
  try { data = await readFile(destination); } catch {}
  const digest = bytes => createHash('sha256').update(bytes).digest('hex');
  if (!data || digest(data) !== hash) {
    const response = await fetch('https://repo.maven.apache.org/maven2/' + path);
    if (!response.ok) throw new Error('Download failed for ' + path + ': ' + response.status);
    data = Buffer.from(await response.arrayBuffer());
    if (digest(data) !== hash) throw new Error('Checksum mismatch for ' + path);
    await writeFile(destination, data);
  }
  jars.push(destination);
}
const work = await mkdtemp(join(root, '.test-java-'));
const server = await createMetastoreServer({ sqlitePath: ':memory:', manageDirectories: false });
try {
  const address = await server.listen(0);
  for (const version of [0, 1]) {
    const output = join(work, String(version));
    await mkdir(output);
    const classpath = [output, jars[version], ...jars.slice(2)].join(delimiter);
    execFileSync('javac', ['-cp', classpath, '-d', output, join(root, 'test/java/Interop.java')], { stdio: 'inherit' });
    for (const compact of [false, true]) for (const framed of [false, true]) {
      const args = ['-cp', classpath, 'Interop', 'client', '127.0.0.1', String(address.port),
        String(compact), String(framed), 'java_' + version + '_' + Number(compact) + Number(framed)];
      await new Promise((resolve, reject) => {
        const child = spawn('java', args, { stdio: 'inherit' });
        child.once('error', reject);
        child.once('exit', code => code === 0 ? resolve() : reject(new Error('Java client exited ' + code)));
      });
    }
    if (version === 1) for (const compact of [false, true]) for (const framed of [false, true]) {
      const child = spawn('java', ['-cp', classpath, 'Interop', 'server', String(compact), String(framed)],
        { stdio: ['ignore', 'pipe', 'inherit'] });
      const port = await new Promise((resolve, reject) => {
        child.stdout.once('data', data => resolve(Number(data.toString().trim())));
        child.once('error', reject);
        child.once('exit', code => reject(new Error('Java server exited ' + code)));
      });
      const client = new MetastoreClient({ port, protocol: compact ? 'compact' : 'binary', transport: framed ? 'framed' : 'buffered' });
      try {
        if (!(await client.call('get_all_databases')).includes('default')) throw new Error('Java server response mismatch');
        await client.call('create_database', { name: 'interop' });
        const db = await client.call('get_database', 'interop');
        if (db.name !== 'interop') throw new Error('Java database mismatch');
        try { await client.call('get_database', 'missing'); throw new Error('Expected missing database'); }
        catch (error) { if (!(error instanceof RemoteMetastoreError) || error.type !== 'NoSuchObjectException') throw error; }
      } finally { client.close(); child.kill(); }
    }
  }
} finally {
  await server.close();
  await rm(work, { recursive: true, force: true });
}
