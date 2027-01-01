#!/usr/bin/env node
import { createRequire } from 'node:module';
import { randomBytes, scrypt, timingSafeEqual } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { parseArgs } from 'node:util';
import { createMetastoreServer, type MetastoreServerOptions } from './server.js';
import { methodDefinition } from './protocol/rpc.js';
import { WebHdfsWarehouseFileIO } from './service/webhdfs.js';

const usage = `Usage:
  hive-metastore serve [options]
  hive-metastore hash-password

Options
  --host ADDRESS                  Listen address (default 127.0.0.1)
  --port NUMBER                   TCP port (default 9083)
  --sqlite PATH                   SQLite metadata file
  --postgres URL                  PostgreSQL connection URL
  --warehouse LOCATION            Warehouse root
  --managed-root LOCATION         Local directory outside the warehouse where the
                                  service may create and delete files, repeatable
  --metadata-only                 Leave warehouse files to the caller
  --webhdfs-endpoint ORIGIN       WebHDFS NameNode HTTPS origin
  --webhdfs-user NAME             WebHDFS simple-auth user
  --webhdfs-token-file PATH       Hadoop delegation token
  --webhdfs-datanode-origin URL   Trusted data node origin, repeatable
  --webhdfs-allow-http            Permit HTTP for configured WebHDFS origins
  --tls-cert PATH                 TLS certificate
  --tls-key PATH                  TLS private key
  --tls-ca PATH                   Certificate authority
  --require-client-cert           Require a trusted client certificate
  --users-file PATH               SASL PLAIN users with scrypt hashes
  --policy-file PATH              Per-principal RPC method allowlist
  --allow-unauthenticated-remote  Allow an unauthenticated remote listener
  --max-message-bytes NUMBER      Largest request or response (default 104857600)
  -h, --help                      Show this help
  --version                       Print the installed version

Options can also be set with HMS_HOST, HMS_PORT, HMS_SQLITE_PATH,
HMS_POSTGRES_URL, HMS_WAREHOUSE, HMS_TLS_CERT, HMS_TLS_KEY, HMS_TLS_CA,
HMS_USERS_FILE, HMS_POLICY_FILE, HMS_WEBHDFS_ENDPOINT, HMS_WEBHDFS_USER,
HMS_WEBHDFS_TOKEN_FILE, HMS_WEBHDFS_DATANODE_ORIGINS, HMS_MANAGED_ROOTS, and
HMS_MAX_MESSAGE_BYTES. Separate several origins or roots with commas.
Passwords for hash-password are read from stdin.

Example:
  hive-metastore serve --sqlite catalog.db --warehouse ./warehouse`;

function derive(password: string, salt: Buffer): Promise<Buffer> {
  return new Promise((resolve, reject) => scrypt(password, salt, 32, (error, result) =>
    error ? reject(error) : resolve(result)));
}

async function passwordFromStdin(): Promise<string> {
  if (!process.stdin.isTTY) {
    const chunks: Buffer[] = [];
    let length = 0;
    for await (const chunk of process.stdin) {
      const bytes = Buffer.from(chunk as Uint8Array);
      length += bytes.length;
      if (length > 4096) throw new Error('Password is too long');
      chunks.push(bytes);
    }
    return Buffer.concat(chunks).toString('utf8').replace(/\r?\n$/, '');
  }
  process.stderr.write('Password '); 
  const input = process.stdin;
  input.setRawMode(true);
  input.resume();
  return await new Promise<string>((resolve, reject) => {
    let value = '';
    const done = (error?: Error): void => {
      input.off('data', onData);
      input.setRawMode(false);
      input.pause();
      process.stderr.write('\n');
      if (error) reject(error);
      else resolve(value);
    };
    const onData = (chunk: Buffer): void => {
      for (const char of chunk.toString('utf8')) {
        if (char === '\r' || char === '\n') { done(); return; }
        if (char === '\u0003' || char === '\u0004') { done(new Error('Input cancelled')); return; }
        if (char === '\u007f' || char === '\b') value = value.slice(0, -1);
        else if (value.length < 4096) value += char;
      }
    };
    input.on('data', onData);
  });
}

function parseUsers(input: string): Map<string, { salt: Buffer; hash: Buffer }> {
  const value: unknown = JSON.parse(input);
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('Invalid users file');
  const users = new Map<string, { salt: Buffer; hash: Buffer }>();
  for (const [name, entry] of Object.entries(value)) {
    const match = typeof entry === 'string' && /^scrypt\$([0-9a-f]{32})\$([0-9a-f]{64})$/i.exec(entry);
    if (!name || name.includes('\0') || !match) throw new Error('Invalid users file entry');
    users.set(name, { salt: Buffer.from(match[1]!, 'hex'), hash: Buffer.from(match[2]!, 'hex') });
  }
  if (!users.size) throw new Error('Users file is empty');
  return users;
}

function parsePolicy(input: string): Map<string, Set<string>> {
  const value: unknown = JSON.parse(input);
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('Invalid policy file');
  const policy = new Map<string, Set<string>>();
  for (const [principal, methods] of Object.entries(value)) {
    if (!principal || !Array.isArray(methods) || methods.some(method =>
      typeof method !== 'string' || method !== '*' && !methodDefinition(method))) {
      throw new Error('Invalid policy file entry');
    }
    policy.set(principal, new Set(methods as string[]));
  }
  return policy;
}

async function main(): Promise<void> {
  if (process.argv.length === 3 && process.argv[2] === '--version') {
    const { version } = createRequire(import.meta.url)('../package.json') as { version: string };
    console.log(version);
    return;
  }
  const { values, positionals } = parseArgs({ allowPositionals: true, options: {
    host: { type: 'string' }, port: { type: 'string' }, sqlite: { type: 'string' }, postgres: { type: 'string' },
    warehouse: { type: 'string' }, 'metadata-only': { type: 'boolean' },
    'managed-root': { type: 'string', multiple: true }, 'max-message-bytes': { type: 'string' }, 'tls-cert': { type: 'string' },
    'webhdfs-endpoint': { type: 'string' }, 'webhdfs-user': { type: 'string' },
    'webhdfs-token-file': { type: 'string' }, 'webhdfs-datanode-origin': { type: 'string', multiple: true },
    'webhdfs-allow-http': { type: 'boolean' },
    'tls-key': { type: 'string' }, 'tls-ca': { type: 'string' }, 'require-client-cert': { type: 'boolean' },
    'users-file': { type: 'string' }, 'policy-file': { type: 'string' },
    'allow-unauthenticated-remote': { type: 'boolean' }, help: { type: 'boolean', short: 'h' },
  } });
  if (values.help) { process.stdout.write(usage + '\n'); return; }
  const command = positionals[0] ?? 'serve';
  if (positionals.length > 1 || !['serve', 'hash-password'].includes(command)) throw new Error(usage);
  if (command === 'hash-password') {
    const password = await passwordFromStdin();
    if (!password) throw new Error('A password is required');
    const salt = randomBytes(16), hash = await derive(password, salt);
    process.stdout.write('scrypt$' + salt.toString('hex') + '$' + hash.toString('hex') + '\n');
    return;
  }
  const env = process.env;
  const sqlite = values.sqlite ?? env.HMS_SQLITE_PATH, postgres = values.postgres ?? env.HMS_POSTGRES_URL;
  if (sqlite && postgres) throw new Error('Choose SQLite or PostgreSQL');
  const host = values.host ?? env.HMS_HOST ?? '127.0.0.1';
  const port = Number(values.port ?? env.HMS_PORT ?? 9083);
  if (!Number.isInteger(port) || port < 0 || port > 65535) throw new Error('Invalid port');
  const maxMessage = values['max-message-bytes'] ?? env.HMS_MAX_MESSAGE_BYTES;
  const maxMessageBytes = maxMessage === undefined ? undefined : Number(maxMessage);
  if (maxMessageBytes !== undefined && (!Number.isSafeInteger(maxMessageBytes) || maxMessageBytes < 1024 ||
      maxMessageBytes > 0x7fffffff)) throw new Error('Invalid maximum message size');
  const managedRoots = values['managed-root'] ??
    env.HMS_MANAGED_ROOTS?.split(',').map(value => value.trim()).filter(Boolean) ?? [];
  const cert = values['tls-cert'] ?? env.HMS_TLS_CERT, key = values['tls-key'] ?? env.HMS_TLS_KEY;
  const ca = values['tls-ca'] ?? env.HMS_TLS_CA;
  const requireClientCert = values['require-client-cert'] ?? false;
  if (Boolean(cert) !== Boolean(key) || (ca || requireClientCert) && !cert || requireClientCert && !ca) {
    throw new Error('TLS requires a certificate and key, and client verification requires a CA');
  }
  const usersFile = values['users-file'] ?? env.HMS_USERS_FILE;
  const users = usersFile ? parseUsers(await readFile(usersFile, 'utf8')) : undefined;
  const policyFile = values['policy-file'] ?? env.HMS_POLICY_FILE;
  const policy = policyFile ? parsePolicy(await readFile(policyFile, 'utf8')) : undefined;
  const warehouse = values.warehouse ?? env.HMS_WAREHOUSE ?? './warehouse';
  const webEndpoint = values['webhdfs-endpoint'] ?? env.HMS_WEBHDFS_ENDPOINT;
  const webUser = values['webhdfs-user'] ?? env.HMS_WEBHDFS_USER;
  const tokenFile = values['webhdfs-token-file'] ?? env.HMS_WEBHDFS_TOKEN_FILE;
  const dataNodes = values['webhdfs-datanode-origin'] ??
    env.HMS_WEBHDFS_DATANODE_ORIGINS?.split(',').map(value => value.trim()).filter(Boolean) ?? [];
  if (!webEndpoint && (webUser || tokenFile || dataNodes.length || values['webhdfs-allow-http'])) {
    throw new Error('WebHDFS options require a NameNode endpoint');
  }
  if (webEndpoint && values['metadata-only']) throw new Error('Choose WebHDFS or metadata-only mode');
  const fileIO = webEndpoint ? new WebHdfsWarehouseFileIO({
    root: warehouse, endpoint: webEndpoint, dataNodeOrigins: dataNodes,
    allowInsecureHttp: values['webhdfs-allow-http'] ?? false,
    ...(webUser ? { user: webUser } : {}),
    ...(tokenFile ? { async delegationToken() {
      const token = (await readFile(tokenFile, 'utf8')).trim();
      if (!token || token.length > 8192) throw new Error('Invalid WebHDFS token file');
      return token;
    } } : {}),
  }) : undefined;
  const options: MetastoreServerOptions = {
    ...(sqlite ? { sqlitePath: sqlite } : {}), ...(postgres ? { postgres } : {}),
    warehouse,
    ...(managedRoots.length ? { managedRoots } : {}),
    ...(maxMessageBytes === undefined ? {} : { limits: { maxMessageBytes } }),
    ...(fileIO ? { fileIO } : {}),
    manageDirectories: !values['metadata-only'],
    allowUnauthenticatedRemote: values['allow-unauthenticated-remote'] ?? false,
    ...(cert && key ? { tls: { cert: await readFile(cert), key: await readFile(key),
      ...(ca ? { ca: await readFile(ca) } : {}), requestCert: requireClientCert, rejectUnauthorized: requireClientCert } } : {}),
    ...(users ? { saslPlain: { async verify(username: string, password: string) {
      const user = users.get(username);
      const hash = await derive(password, user?.salt ?? Buffer.alloc(16));
      return Boolean(user && timingSafeEqual(hash, user.hash));
    } } } : {}),
    ...(policy ? { authorize(principal: string | undefined, method: string) {
      const allowed = principal ? policy.get(principal) : undefined;
      return Boolean(allowed && (allowed.has('*') || allowed.has(method)));
    } } : {}),
    logger(entry) {
      if (entry.level !== 'info') process.stderr.write(JSON.stringify(entry) + '\n');
    },
  };
  const server = await createMetastoreServer(options);
  try {
    const address = await server.listen(port, host);
    process.stdout.write('Hive metastore listening on ' + address.address + ':' + address.port + '\n');
  } catch (error) { await server.close(); throw error; }
  let stopping = false;
  const stop = (): void => {
    if (stopping) return;
    stopping = true;
    void server.close().catch(error => { process.stderr.write(String(error) + '\n'); process.exitCode = 1; });
  };
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);
}

void main().catch(error => {
  if (error instanceof Error && 'code' in error && error.code === 'ERR_PARSE_ARGS_UNKNOWN_OPTION') {
    const message = error.message.split('. To specify a positional argument')[0];
    console.error(`hive-metastore: ${message}\nRun hive-metastore --help for usage.`);
  } else {
    process.stderr.write((error instanceof Error ? error.message : String(error)) + '\n');
  }
  process.exitCode = 1;
});
