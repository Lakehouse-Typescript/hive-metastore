import { createServer as createTcpServer, type AddressInfo, type Server, type Socket } from 'node:net';
import { createServer as createTlsServer, TLSSocket, type TlsOptions } from 'node:tls';
import type { PoolConfig } from 'pg';
import type { MetastoreMethods } from './generated/types.js';
import { argumentsList, methodDefinition, resultFields } from './protocol/rpc.js';
import {
  decodeMessage, defaultProtocolLimits, encodeMessage, NeedMoreData, ProtocolError,
  type ProtocolLimits, type ThriftMessage,
} from './protocol/thrift.js';
import {
  detectProtocol, detectTransport, frame, readFrame, readSaslPacket, saslPacket,
  type ThriftTransport, writeSocket,
} from './protocol/transport.js';
import { initializeCatalog, registerCatalogs } from './service/catalogs.js';
import { registerAdministration, type DelegationTokenProvider } from './service/administration.js';
import { registerCompactions } from './service/compactions.js';
import {
  CommittedFailure, fail, key, MetastoreError, normalized, object, ServiceContext,
  type Registry, type ServiceSettings, text,
} from './service/common.js';
import { registerPartitions } from './service/partitions.js';
import { registerTables } from './service/tables.js';
import { initializeObjects, registerObjects } from './service/objects.js';
import { registerProcedures, registerSchemas } from './service/schemas.js';
import { maintainSchedules, registerSchedules } from './service/schedules.js';
import { registerStatistics } from './service/statistics.js';
import { initializeSystem, registerSystem } from './service/system.js';
import { initializeRoles, registerAuthorization } from './service/authorization.js';
import { expireTransactions, registerTransactions } from './service/transactions.js';
import { LocalWarehouseFileIO, warehouseLocation, type WarehouseFileIO } from './service/warehouse.js';
import { registerWorkload } from './service/workload.js';
import {
  PostgreSQLMetadataStore, SQLiteMetadataStore, type MetadataStore,
} from './storage/store.js';

export interface SaslPlainOptions {
  verify(username: string, password: string, authorizationId: string): Promise<boolean> | boolean;
  allowInsecure?: boolean;
}

export interface ServerLog {
  level: 'info' | 'warn' | 'error';
  event: string;
  method?: string;
  principal?: string;
  durationMs?: number;
  error?: string;
}

export interface MetastoreServerOptions {
  store?: MetadataStore;
  sqlitePath?: string;
  postgres?: string | PoolConfig;
  warehouse?: string;
  defaultCatalog?: string;
  fileIO?: WarehouseFileIO;
  delegationTokens?: DelegationTokenProvider;
  manageDirectories?: boolean;
  config?: Record<string, string>;
  tls?: TlsOptions;
  saslPlain?: SaslPlainOptions;
  allowUnauthenticatedRemote?: boolean;
  authorize?: (principal: string | undefined, method: string, args: unknown[]) => Promise<boolean> | boolean;
  evaluatePartitionExpression?: ServiceSettings['evaluatePartitionExpression'];
  limits?: Partial<ProtocolLimits>;
  socketTimeoutMs?: number;
  transactionTimeoutMs?: number;
  logger?: (entry: ServerLog) => void;
}

type Invocation = { value: unknown; effects: string[] };
type Effect = {
  operation: 'mkdir' | 'delete' | 'move' | 'truncate' | 'acidTruncate';
  location: string; destination?: string; writeId?: bigint;
};

function overlappingEffects(first: Effect, second: Effect): boolean {
  const locations = (effect: Effect): string[] => [effect.location, effect.destination]
    .filter((location): location is string => Boolean(location))
    .map(location => warehouseLocation(location).replace(/\/+$/, ''));
  return locations(first).some(a => locations(second).some(b =>
    a === b || a.startsWith(b + '/') || b.startsWith(a + '/')));
}

export class MetastoreServer {
  private readonly registry: Registry = new Map();
  private readonly sockets = new Set<Socket>();
  private readonly active = new Set<Promise<unknown>>();
  private readonly store: MetadataStore;
  private readonly ownsStore: boolean;
  private readonly settings: ServiceSettings;
  private readonly limits: ProtocolLimits;
  private readonly localConfig: Record<string, string>;
  private listener: Server | undefined;
  private recovery: NodeJS.Timeout | undefined;
  private closing = false;
  private closePromise: Promise<void> | undefined;

  private constructor(private readonly options: MetastoreServerOptions) {
    if ([options.store, options.sqlitePath, options.postgres].filter(v => v !== undefined).length > 1) {
      throw new Error('Choose one metadata store');
    }
    const warehouse = warehouseLocation(options.warehouse ?? './warehouse');
    const manageDirectories = options.manageDirectories ?? true;
    const fileIO = options.fileIO ?? (manageDirectories
      ? new LocalWarehouseFileIO(warehouse)
      : {
        async mkdir() { throw new Error('No warehouse file adapter configured'); },
        async delete() { throw new Error('No warehouse file adapter configured'); },
        async move() { throw new Error('No warehouse file adapter configured'); },
      });
    this.localConfig = { ...options.config };
    this.settings = {
      defaultCatalog: normalized(options.defaultCatalog ?? 'hive', 'catalog'),
      warehouse, fileIO, manageDirectories, transactionTimeoutMs: options.transactionTimeoutMs ?? 300_000,
      config: this.localConfig, startedAt: BigInt(Math.floor(Date.now() / 1000)), counters: new Map(),
      ...(options.delegationTokens ? { delegationTokens: options.delegationTokens } : {}),
      ...(options.evaluatePartitionExpression ? { evaluatePartitionExpression: options.evaluatePartitionExpression } : {}),
    };
    this.limits = { ...defaultProtocolLimits, ...options.limits };
    if (Object.values(this.limits).some(n => !Number.isSafeInteger(n) || n < 1)) {
      throw new Error('Protocol limits must be positive integers');
    }
    this.ownsStore = !options.store;
    this.store = options.store ?? (options.postgres !== undefined
      ? new PostgreSQLMetadataStore(options.postgres)
      : new SQLiteMetadataStore(options.sqlitePath ?? './metastore.sqlite'));
    registerCatalogs(this.registry);
    registerAdministration(this.registry);
    registerCompactions(this.registry);
    registerTables(this.registry);
    registerPartitions(this.registry);
    registerObjects(this.registry);
    registerSchemas(this.registry);
    registerSchedules(this.registry);
    registerProcedures(this.registry);
    registerStatistics(this.registry);
    registerSystem(this.registry);
    registerAuthorization(this.registry);
    registerTransactions(this.registry);
    registerWorkload(this.registry);
  }

  static async create(options: MetastoreServerOptions = {}): Promise<MetastoreServer> {
    const server = new MetastoreServer(options);
    try {
      const effects = await server.store.transaction(true, async tx => {
        const context = new ServiceContext(tx, server.settings, 'initialize');
        await initializeCatalog(context);
        await initializeObjects(context);
        await initializeSystem(context);
        await initializeRoles(context);
        await expireTransactions(context);
        return context.effects;
      });
      await server.processEffects(effects);
      await server.recoverEffects();
      server.recovery = setInterval(() => {
        const task = server.maintain();
        server.active.add(task);
        void task.catch(error => server.log({ level: 'error', event: 'maintenance', error: String(error) }))
          .finally(() => server.active.delete(task));
      }, 30_000).unref();
      return server;
    } catch (error) {
      if (server.ownsStore) await server.store.close();
      throw error;
    }
  }

  private log(entry: ServerLog): void { this.options.logger?.(entry); }

  private async maintain(): Promise<void> {
    await this.store.transaction(true, async tx => {
      const context = new ServiceContext(tx, this.settings, 'maintenance');
      await expireTransactions(context);
      await maintainSchedules(context);
    });
    await this.recoverEffects();
  }

  private async pendingEffects(): Promise<Map<string, Effect>> {
    const rows = await this.store.transaction(false, tx => tx.list<Effect>({ kind: 'effect' }));
    return new Map(rows.sort((a, b) => a.key.key.localeCompare(b.key.key)).map(row => [row.key.key, row.value]));
  }

  private async processEffect(id: string, pending: Map<string, Effect>): Promise<void> {
    const current = pending.get(id);
    if (!current) return;
    for (const [earlierId, effect] of pending) {
      if (earlierId >= id) break;
      // A later operation must wait for earlier changes to the same paths.
      if (overlappingEffects(effect, current)) await this.processEffect(earlierId, pending);
    }
    await this.store.transaction(true, async tx => {
      const address = key('effect', '', '', '', id);
      const effect = await tx.get<Effect>(address);
      if (!effect) return;
      if (effect.operation === 'mkdir') {
        await this.settings.fileIO.mkdir(effect.location);
      } else if (effect.operation === 'acidTruncate') {
        if (!this.settings.fileIO.truncateAcid || !effect.writeId) throw new Error('ACID truncation adapter is required');
        await this.settings.fileIO.truncateAcid(effect.location, effect.writeId);
      } else if (effect.operation === 'move') {
        if (!effect.destination) throw new Error('Missing destination for warehouse move');
        await this.settings.fileIO.move(effect.location, effect.destination);
      } else {
        await this.settings.fileIO.delete(effect.location);
        if (effect.operation === 'truncate') await this.settings.fileIO.mkdir(effect.location);
      }
      await tx.delete(address);
    });
    pending.delete(id);
  }

  private async processEffects(ids: string[]): Promise<void> {
    if (!ids.length) return;
    const pending = await this.pendingEffects();
    for (const id of ids) await this.processEffect(id, pending);
  }

  private async recoverEffects(): Promise<void> {
    const pending = await this.pendingEffects();
    for (const id of [...pending.keys()]) {
      try { await this.processEffect(id, pending); }
      catch (error) { this.log({ level: 'error', event: 'warehouse-effect', error: String(error) }); }
    }
  }

  private async invoke(name: string, args: unknown[], principal?: string, config = this.localConfig): Promise<unknown> {
    if (this.closing) throw new Error('Metastore is closing');
    const operation = this.registry.get(name);
    if (!operation) {
      const definition = methodDefinition(name);
      const message = 'Operation ' + name + ' is not available';
      if (definition?.throws.some(f => f.type.name === 'MetaException')) fail('MetaException', message);
      throw new Error(message);
    }
    if (this.options.authorize && !await this.options.authorize(principal, name, args)) {
      fail('MetaException', 'Access denied');
    }
    const started = Date.now();
    this.settings.counters.set(name, (this.settings.counters.get(name) ?? 0n) + 1n);
    try {
      const result = operation.external
        ? { value: await operation.external(this.settings, args, principal), effects: [] }
        : await this.store.transaction<Invocation>(operation.write, async tx => {
        const context = new ServiceContext(tx, { ...this.settings, config }, name);
        const value = await operation.handle(context, args);
        return { value, effects: context.effects };
        });
      await this.processEffects(result.effects);
      if (result.value instanceof CommittedFailure) throw result.value;
      this.log({ level: 'info', event: 'request', method: name, durationMs: Date.now() - started,
        ...(principal ? { principal } : {}) });
      return result.value;
    } catch (error) {
      this.log({ level: 'warn', event: 'request-failed', method: name, durationMs: Date.now() - started,
        error: error instanceof Error ? error.message : String(error), ...(principal ? { principal } : {}) });
      throw error;
    }
  }

  async call<K extends keyof MetastoreMethods>(
    method: K, ...args: MetastoreMethods[K]['args']
  ): Promise<MetastoreMethods[K]['result']> {
    const task = this.invoke(method, args);
    this.active.add(task);
    try { return await task as MetastoreMethods[K]['result']; }
    finally { this.active.delete(task); }
  }

  private async reply(request: ThriftMessage, principal?: string, config = this.localConfig): Promise<ThriftMessage | undefined> {
    const method = methodDefinition(request.name);
    const base = { name: request.name, sequence: request.sequence };
    const applicationError = (message: string, type: number): ThriftMessage => ({
      ...base, type: 3, value: { message, type },
    });
    if (request.type !== 1 && request.type !== 4) return applicationError('Invalid request message type', 2);
    if (!method) return applicationError('Unknown method ' + request.name, 1);
    try {
      const value = await this.invoke(request.name, argumentsList(method, request.value), principal, config);
      if (request.type === 4 || method.oneway) return undefined;
      return { ...base, type: 2, value: method.returns.kind === 'void' ? {} : { success: value } };
    } catch (error) {
      if (request.type === 4 || method.oneway) return undefined;
      if (error instanceof MetastoreError) {
        const field = method.throws.find(f => f.type.name === error.type) ??
          method.throws.find(f => f.type.name === 'MetaException');
        if (field) return { ...base, type: 2, value: { [field.name]: { message: error.message } } };
      }
      const message = error instanceof Error ? error.message : String(error);
      return applicationError(message, 6);
    }
  }

  async listen(port = 9083, host = '127.0.0.1'): Promise<AddressInfo> {
    if (this.listener || this.closing) throw new Error('Metastore is already listening or closed');
    const local = ['127.0.0.1', '::1', 'localhost'].includes(host);
    const mutualTls = Boolean(this.options.tls?.requestCert && this.options.tls.rejectUnauthorized !== false);
    if (!local && !this.options.saslPlain && !mutualTls && !this.options.allowUnauthenticatedRemote) {
      throw new Error('Remote listening requires authentication or explicit allowUnauthenticatedRemote');
    }
    if (this.options.saslPlain && !this.options.tls && !this.options.saslPlain.allowInsecure) {
      throw new Error('SASL PLAIN requires TLS unless allowInsecure is explicitly enabled');
    }
    const listener = this.options.tls
      ? createTlsServer(this.options.tls, socket => this.accept(socket))
      : createTcpServer(socket => this.accept(socket));
    this.listener = listener;
    listener.on('error', error => this.log({ level: 'error', event: 'listener', error: error.message }));
    try {
      await new Promise<void>((resolve, reject) => {
        listener.once('error', reject);
        listener.listen(port, host, () => { listener.off('error', reject); resolve(); });
      });
    } catch (error) { this.listener = undefined; throw error; }
    const address = listener.address();
    if (!address || typeof address === 'string') throw new Error('No TCP address');
    this.log({ level: 'info', event: 'listening' });
    return address;
  }

  private accept(socket: Socket): void {
    this.sockets.add(socket);
    socket.setNoDelay(true);
    socket.setTimeout(this.options.socketTimeoutMs ?? 600_000, () => socket.destroy());
    socket.on('error', error => this.log({ level: 'warn', event: 'connection', error: error.message }));
    socket.on('close', () => this.sockets.delete(socket));
    let principal = socket instanceof TLSSocket && socket.authorized
      ? text(socket.getPeerCertificate().subject?.CN) || undefined : undefined;
    const config = { ...this.localConfig };
    let raw: Buffer = Buffer.alloc(0), application: Buffer = Buffer.alloc(0);
    let transport: ThriftTransport | undefined = this.options.saslPlain ? 'framed' : undefined;
    let saslState: 'start' | 'response' | 'ready' = this.options.saslPlain ? 'start' : 'ready';
    let running = false;
    const process = async (): Promise<void> => {
      if (running) return;
      running = true;
      try {
        while (!socket.destroyed && !this.closing) {
          if (saslState !== 'ready') {
            const packet = readSaslPacket(raw);
            raw = raw.subarray(packet.bytes);
            if (saslState === 'start') {
              if (packet.status !== 1 || packet.value.toString('utf8') !== 'PLAIN') {
                await writeSocket(socket, saslPacket(3, Buffer.from('Unsupported SASL mechanism')));
                socket.end();
                break;
              }
              saslState = 'response';
            } else {
              const fields = packet.value.toString('utf8').split('\0');
              const [authorizationId, username, password] = fields;
              let accepted = false;
              if (packet.status === 2 && fields.length === 3 && username && password !== undefined &&
                  (!authorizationId || authorizationId === username)) {
                try { accepted = await this.options.saslPlain!.verify(username, password, authorizationId ?? ''); }
                catch { accepted = false; }
              }
              if (!accepted) {
                await writeSocket(socket, saslPacket(3, Buffer.from('Authentication failed')));
                socket.end();
                break;
              }
              principal = username;
              saslState = 'ready';
              await writeSocket(socket, saslPacket(5));
            }
            continue;
          }
          if (!transport) transport = detectTransport(raw);
          let input: Buffer;
          if (transport === 'framed') {
            if (!application.length || raw.length) {
              try {
                const packet = readFrame(raw, this.limits.maxMessageBytes);
                raw = raw.subarray(packet.bytes);
                application = application.length ? Buffer.concat([application, packet.value]) : packet.value;
              } catch (error) {
                if (!(error instanceof NeedMoreData) || !application.length) throw error;
              }
            }
            input = application;
          } else input = raw;
          const protocol = detectProtocol(input);
          let decoded: ReturnType<typeof decodeMessage>;
          try {
            decoded = decodeMessage(input, (name, type) => {
              const method = methodDefinition(name);
              return type === 1 || type === 4 ? method?.args ?? [] : method ? resultFields(method) : [];
            }, protocol, this.limits);
          } catch (error) {
            if (error instanceof NeedMoreData && transport === 'framed' && raw.length >= 4 &&
                raw.length >= raw.readUInt32BE(0) + 4) continue;
            throw error;
          }
          if (transport === 'framed') application = application.subarray(decoded.bytes);
          else raw = raw.subarray(decoded.bytes);
          const task = this.reply(decoded.message, principal, config);
          this.active.add(task);
          let response: ThriftMessage | undefined;
          try { response = await task; } finally { this.active.delete(task); }
          if (response && !socket.destroyed) {
            const method = methodDefinition(response.name);
            const bytes = encodeMessage(response, method ? resultFields(method) : [], protocol, this.limits);
            await writeSocket(socket, transport === 'framed' ? frame(bytes) : bytes);
          }
          if (raw.length + application.length < this.limits.maxMessageBytes) socket.resume();
        }
      } catch (error) {
        if (!(error instanceof NeedMoreData)) {
          this.log({ level: 'warn', event: 'protocol', error: error instanceof Error ? error.message : String(error) });
          socket.destroy();
        }
      } finally { running = false; }
    };
    socket.on('data', chunk => {
      raw = raw.length ? Buffer.concat([raw, chunk]) : chunk;
      if (raw.length + application.length > this.limits.maxMessageBytes * 2 + 65536) {
        socket.destroy(new ProtocolError('Connection buffer exceeds the configured limit'));
        return;
      }
      if (raw.length + application.length > this.limits.maxMessageBytes) socket.pause();
      void process();
    });
  }

  async close(): Promise<void> {
    if (this.closePromise) return this.closePromise;
    this.closing = true;
    this.closePromise = this.stop();
    return this.closePromise;
  }

  private async stop(): Promise<void> {
    if (this.recovery) clearInterval(this.recovery);
    const listener = this.listener;
    const stopped = listener ? new Promise<void>(resolve => listener.close(() => resolve())) : Promise.resolve();
    for (const socket of this.sockets) socket.destroy();
    await stopped;
    await Promise.allSettled(this.active);
    if (this.ownsStore) await this.store.close();
  }
}

export function createMetastoreServer(options: MetastoreServerOptions = {}): Promise<MetastoreServer> {
  return MetastoreServer.create(options);
}
