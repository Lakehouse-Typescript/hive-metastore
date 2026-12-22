import { createConnection, type Socket } from 'node:net';
import { connect as connectTls, type ConnectionOptions } from 'node:tls';
import type { MetastoreMethods } from './generated/types.js';
import {
  argumentsObject, methodDefinition, RemoteApplicationError, resultFields, resultValue,
} from './protocol/rpc.js';
import {
  decodeMessage, defaultProtocolLimits, encodeMessage, NeedMoreData, ProtocolError,
  type ProtocolLimits, type ThriftProtocol,
} from './protocol/thrift.js';
import {
  detectProtocol, frame, readFrame, readSaslPacket, saslPacket, type ThriftTransport,
} from './protocol/transport.js';

export interface MetastoreClientOptions {
  host?: string;
  port?: number;
  protocol?: ThriftProtocol;
  transport?: ThriftTransport;
  tls?: ConnectionOptions;
  saslPlain?: { username: string; password: string; authorizationId?: string };
  allowInsecureSaslPlain?: boolean;
  timeoutMs?: number;
  limits?: Partial<ProtocolLimits>;
}

type Pending = {
  method: string;
  resolve(value: unknown): void;
  reject(error: Error): void;
  timer: NodeJS.Timeout;
};

export class MetastoreClient {
  private readonly limits: ProtocolLimits;
  private readonly pending = new Map<number, Pending>();
  private socket: Socket | undefined;
  private connecting: Promise<void> | undefined;
  private sequence = 0;
  private closed = false;

  constructor(private readonly options: MetastoreClientOptions = {}) {
    if (options.saslPlain && !options.tls && !options.allowInsecureSaslPlain) {
      throw new Error('SASL PLAIN requires TLS unless allowInsecureSaslPlain is explicitly enabled');
    }
    this.limits = { ...defaultProtocolLimits, ...options.limits };
  }

  private get framed(): boolean { return Boolean(this.options.saslPlain) || this.options.transport === 'framed'; }

  private async connect(): Promise<void> {
    if (this.closed) throw new Error('Metastore client is closed');
    if (this.connecting) return this.connecting;
    const host = this.options.host ?? '127.0.0.1';
    const port = this.options.port ?? 9083;
    const socket = this.options.tls
      ? connectTls({ ...this.options.tls, host, port })
      : createConnection({ host, port });
    this.socket = socket;
    socket.setNoDelay(true);
    this.connecting = new Promise<void>((resolve, reject) => {
      let ready = false;
      let raw: Buffer = Buffer.alloc(0), application: Buffer = Buffer.alloc(0);
      let authenticating = Boolean(this.options.saslPlain);
      const timer = setTimeout(() => socket.destroy(new Error('Metastore connection timed out')),
        this.options.timeoutMs ?? 30_000).unref();
      const complete = (): void => { ready = true; clearTimeout(timer); resolve(); };
      const close = (error: Error): void => {
        clearTimeout(timer);
        if (!ready) reject(error);
        if (this.socket !== socket) return;
        this.socket = undefined;
        this.connecting = undefined;
        for (const request of this.pending.values()) {
          clearTimeout(request.timer);
          request.reject(error);
        }
        this.pending.clear();
      };
      socket.once(this.options.tls ? 'secureConnect' : 'connect', () => {
        const sasl = this.options.saslPlain;
        if (sasl) {
          const response = Buffer.from((sasl.authorizationId ?? '') + '\0' + sasl.username + '\0' + sasl.password);
          socket.write(Buffer.concat([saslPacket(1, Buffer.from('PLAIN')), saslPacket(2, response)]));
        } else complete();
      });
      socket.on('error', error => { close(error); });
      socket.on('close', () => close(new Error('Metastore connection closed')));
      socket.on('data', chunk => {
        raw = raw.length ? Buffer.concat([raw, chunk]) : chunk;
        try {
          if (raw.length + application.length > this.limits.maxMessageBytes * 2 + 65536) {
            throw new ProtocolError('Metastore response buffer exceeds the configured limit');
          }
          if (authenticating) {
            const packet = readSaslPacket(raw);
            raw = raw.subarray(packet.bytes);
            if (packet.status !== 5) throw new Error('SASL authentication failed');
            authenticating = false;
            complete();
          }
          while (ready && (raw.length || application.length)) {
            if (this.framed && raw.length) {
              try {
                const packet = readFrame(raw, this.limits.maxMessageBytes);
                raw = raw.subarray(packet.bytes);
                application = application.length ? Buffer.concat([application, packet.value]) : packet.value;
              } catch (error) {
                if (!(error instanceof NeedMoreData) || !application.length) throw error;
              }
            }
            const input = this.framed ? application : raw;
            const protocol = detectProtocol(input);
            let decoded: ReturnType<typeof decodeMessage>;
            try {
              decoded = decodeMessage(input, name => {
                const method = methodDefinition(name);
                return method ? resultFields(method) : [];
              }, protocol, this.limits);
            } catch (error) {
              if (error instanceof NeedMoreData && this.framed && raw.length >= 4) {
                const size = raw.readUInt32BE(0);
                if (raw.length >= size + 4) continue;
              }
              throw error;
            }
            if (this.framed) application = application.subarray(decoded.bytes);
            else raw = raw.subarray(decoded.bytes);
            const { message } = decoded;
            const request = this.pending.get(message.sequence);
            if (!request) continue;
            this.pending.delete(message.sequence);
            clearTimeout(request.timer);
            try {
              if (message.name !== request.method) throw new ProtocolError('Mismatched Thrift response');
              if (message.type === 3) {
                throw new RemoteApplicationError(String(message.value.message ?? ''), Number(message.value.type ?? 0));
              }
              if (message.type !== 2) throw new ProtocolError('Invalid Thrift response type');
              request.resolve(resultValue(methodDefinition(request.method)!, message.value));
            } catch (error) {
              request.reject(error instanceof Error ? error : new Error(String(error)));
            }
          }
        } catch (error) {
          if (!(error instanceof NeedMoreData)) socket.destroy(error instanceof Error ? error : new Error(String(error)));
        }
      });
    });
    return this.connecting;
  }

  async call<K extends keyof MetastoreMethods>(
    method: K, ...args: MetastoreMethods[K]['args']
  ): Promise<MetastoreMethods[K]['result']> {
    await this.connect();
    const definition = methodDefinition(method);
    if (!definition || !this.socket) throw new Error('Unknown method or closed connection');
    do { this.sequence = this.sequence % 0x7fffffff + 1; } while (this.pending.has(this.sequence));
    const sequence = this.sequence;
    const data = encodeMessage({
      name: method, type: definition.oneway ? 4 : 1, sequence, value: argumentsObject(definition, args),
    }, definition.args, this.options.protocol ?? 'binary', this.limits);
    const socket = this.socket;
    if (definition.oneway) {
      socket.write(this.framed ? frame(data) : data);
      return undefined as MetastoreMethods[K]['result'];
    }
    return await new Promise<MetastoreMethods[K]['result']>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(sequence);
        reject(new Error('Metastore request timed out: ' + method));
      }, this.options.timeoutMs ?? 30_000).unref();
      this.pending.set(sequence, {
        method, timer, resolve: value => resolve(value as MetastoreMethods[K]['result']), reject,
      });
      socket.write(this.framed ? frame(data) : data, error => {
        if (error) socket.destroy(error);
      });
    });
  }

  close(): void {
    this.closed = true;
    this.socket?.destroy();
  }
}
