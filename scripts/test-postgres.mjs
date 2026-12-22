import { execFileSync, spawn } from 'node:child_process';
import { mkdtemp, readdir, rm, access } from 'node:fs/promises';
import { createServer } from 'node:net';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));

async function findBinaries() {
  const candidates = [];
  if (process.env.HMS_PG_BINDIR) candidates.push(process.env.HMS_PG_BINDIR);
  try { candidates.push(execFileSync('pg_config', ['--bindir'], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim()); } catch {}
  try {
    const versions = (await readdir('/usr/lib/postgresql')).sort((a, b) => Number(b) - Number(a));
    candidates.push(...versions.map(v => '/usr/lib/postgresql/' + v + '/bin'));
  } catch {}
  for (const dir of candidates) {
    try { await access(join(dir, 'initdb')); await access(join(dir, 'pg_ctl')); return dir; } catch {}
  }
  throw new Error('PostgreSQL server binaries are required. Set HMS_PG_BINDIR to their directory.');
}

async function freePort() {
  const socket = createServer();
  await new Promise((resolve, reject) => socket.once('error', reject).listen(0, '127.0.0.1', resolve));
  const port = socket.address().port;
  await new Promise((resolve, reject) => socket.close(error => error ? reject(error) : resolve()));
  return port;
}

const bin = await findBinaries(), port = await freePort();
const work = await mkdtemp(join(root, '.test-postgres-')), data = join(work, 'data');
let started = false;
try {
  execFileSync(join(bin, 'initdb'), ['-D', data, '-U', 'hms_test', '--auth=trust', '--no-locale', '-E', 'UTF8', '--no-sync', '--no-instructions'], { stdio: 'ignore' });
  execFileSync(join(bin, 'pg_ctl'), ['-D', data, '-l', join(work, 'postgres.log'), '-o', '-h 127.0.0.1 -p ' + port + " -c unix_socket_directories=''", '-w', 'start'], { stdio: 'pipe' });
  started = true;
  const tests = (await readdir(join(root, 'test'))).filter(file => file.endsWith('.test.mjs')).map(file => join(root, 'test', file));
  const code = await new Promise((resolve, reject) => {
    const child = spawn(process.execPath, ['--test', ...tests], { stdio: 'inherit', env: {
      ...process.env, HMS_TEST_POSTGRES_URL: 'postgresql://hms_test@127.0.0.1:' + port + '/postgres',
    } });
    child.once('error', reject);
    child.once('exit', code => resolve(code ?? 1));
  });
  process.exitCode = code;
} finally {
  try {
    if (started) execFileSync(join(bin, 'pg_ctl'), ['-D', data, '-m', 'fast', '-w', 'stop'], { stdio: 'pipe' });
  } finally { await rm(work, { recursive: true, force: true }); }
}
