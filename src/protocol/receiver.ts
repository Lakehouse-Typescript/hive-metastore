import type { FieldDefinition } from './schema-types.js';
import {
  decodeMessage, type MessageType, NeedMoreData, ProtocolError, ProtocolLimitError, type ProtocolLimits, type ThriftMessage, type ThriftProtocol,
} from './thrift.js';
import { detectProtocol, detectTransport, readFrame, type ThriftTransport } from './transport.js';

const empty = Buffer.alloc(0);

/** Received bytes in one buffer that grows by doubling. Views stay valid because consumed space is never reused. */
export class ByteQueue {
  private buffer: Buffer = empty;
  private start = 0;
  private end = 0;

  get length(): number { return this.end - this.start; }
  get view(): Buffer { return this.buffer.subarray(this.start, this.end); }

  push(chunk: Buffer): void {
    if (!this.length) {
      this.buffer = chunk;
      this.start = 0;
      this.end = chunk.length;
      return;
    }
    if (this.end + chunk.length > this.buffer.length) {
      const size = this.length, next = Buffer.allocUnsafe(Math.max(65536, (size + chunk.length) * 2));
      this.buffer.copy(next, 0, this.start, this.end);
      this.buffer = next;
      this.start = 0;
      this.end = size;
    }
    chunk.copy(this.buffer, this.end);
    this.end += chunk.length;
  }

  consume(size: number): void {
    this.start += size;
    if (this.start >= this.end) {
      this.buffer = empty;
      this.start = this.end = 0;
    }
  }
}

type Container = { compact?: number; types?: [number, number] | [number]; remaining: number };
const compactWire = [0, 2, 2, 3, 6, 8, 10, 4, 11, 15, 14, 13, 12];

/**
 * Finds the end of a message that arrives in pieces. It continues from where the last piece ended,
 * so receiving a large message takes time in proportion to its size.
 */
class MessageScanner {
  private offset = 0;
  private started = false;
  private readonly stack: Container[] = [];
  private data: Buffer = empty;

  constructor(private readonly compact: boolean, private readonly limits: ProtocolLimits) {}

  private cursor = 0;
  private skip(size: number): boolean {
    if (this.cursor + size > this.limits.maxMessageBytes) throw new ProtocolLimitError('maxMessageBytes', this.limits.maxMessageBytes, this.cursor + size);
    if (size < 0) throw new ProtocolError('Invalid or oversized Thrift value');
    if (this.cursor + size > this.data.length) return false;
    this.cursor += size;
    return true;
  }
  private byte(): number { return this.skip(1) ? this.data[this.cursor - 1]! : -1; }
  private varint(maximum = 5): number {
    let result = 0;
    for (let i = 0; i < maximum; i++) {
      const byte = this.byte();
      if (byte < 0) return -1;
      result += (byte & 0x7f) * 2 ** (i * 7);
      if (byte < 0x80) return result;
    }
    throw new ProtocolError('Thrift varint overflow');
  }
  private size(): number {
    if (this.compact) return this.varint();
    if (!this.skip(4)) return -1;
    const size = this.data.readInt32BE(this.cursor - 4);
    if (size < 0) throw new ProtocolError('Invalid Thrift byte length');
    return size;
  }
  private string(): boolean {
    const size = this.size();
    return size >= 0 && this.skip(size);
  }

  private header(): boolean {
    if (this.compact) return this.skip(2) && this.varint() >= 0 && this.string();
    if (!this.skip(4)) return false;
    if (this.data.readInt32BE(this.cursor - 4) < 0) return this.string() && this.skip(4);
    this.cursor -= 4;
    return this.string() && this.skip(5);
  }

  private open(container: Container): boolean {
    if (this.stack.length >= this.limits.maxDepth * 2) throw new ProtocolLimitError('maxDepth', this.limits.maxDepth, Math.floor(this.stack.length / 2) + 1);
    if (container.types && container.remaining > this.limits.maxCollectionSize * container.types.length) {
      throw new ProtocolLimitError('maxCollectionSize', this.limits.maxCollectionSize, container.remaining / container.types.length);
    }
    this.stack.push(container);
    return true;
  }

  private wire(type: number): number {
    const wire = compactWire[type];
    if (wire === undefined) throw new ProtocolError('Invalid compact type ' + type);
    return wire;
  }

  private value(wire: number, inline = false): boolean {
    switch (wire) {
      case 2: return inline || this.skip(1);
      case 3: return this.skip(1);
      case 4: return this.skip(8);
      case 6: return this.compact ? this.varint() >= 0 : this.skip(2);
      case 8: return this.compact ? this.varint() >= 0 : this.skip(4);
      case 10: return this.compact ? this.varint(10) >= 0 : this.skip(8);
      case 11: return this.string();
      case 12: return this.open({ remaining: Infinity });
      case 13: {
        if (!this.compact) {
          const key = this.byte(), value = this.byte(), size = this.size();
          return size >= 0 && this.open({ types: [key, value], remaining: size * 2 });
        }
        const size = this.varint();
        if (size <= 0) return size === 0;
        const types = this.byte();
        return types >= 0 && this.open({ types: [this.wire(types >> 4), this.wire(types & 15)], remaining: size * 2 });
      }
      case 14: case 15: {
        const header = this.byte();
        if (header < 0) return false;
        const size = !this.compact || header >> 4 === 15 ? this.size() : header >> 4;
        return size >= 0 && this.open({ types: [this.compact ? this.wire(header & 15) : header], remaining: size });
      }
      default: throw new ProtocolError('Invalid Thrift wire type ' + wire);
    }
  }

  private step(top: Container): boolean {
    if (top.types) {
      if (!top.remaining) { this.stack.pop(); return true; }
      const type = top.types.length === 2 && top.remaining % 2 ? top.types[1] : top.types[0];
      if (!this.value(type)) return false;
      top.remaining--;
      return true;
    }
    const header = this.byte();
    if (header < 0) return false;
    if ((this.compact ? header & 15 : header) === 0) { this.stack.pop(); return true; }
    if (!this.compact) return this.skip(2) && this.value(header);
    if (header >> 4 === 0 && this.varint() < 0) return false;
    return this.value(this.wire(header & 15), (header & 15) <= 2);
  }

  /** Returns whether the data, which must begin at the same message each time, holds the whole message. */
  complete(data: Buffer): boolean {
    this.data = data;
    try {
      for (;;) {
        this.cursor = this.offset;
        if (!this.started) {
          if (!this.header()) return false;
          this.started = true;
          this.stack.push({ remaining: Infinity });
        } else {
          const top = this.stack.at(-1);
          if (!top) return true;
          if (!this.step(top)) return false;
        }
        this.offset = this.cursor;
      }
    } finally { this.data = empty; }
  }
}

/** Turns socket data into complete Thrift messages for either transport and protocol. */
export class MessageReceiver {
  readonly raw = new ByteQueue();
  private readonly application = new ByteQueue();
  private scanner: MessageScanner | undefined;

  constructor(
    private readonly fields: (name: string, type: MessageType) => FieldDefinition[],
    private readonly limits: ProtocolLimits,
    public transport?: ThriftTransport,
  ) {}

  get length(): number { return this.raw.length + this.application.length; }

  /** Reads the next message, or returns undefined until more data arrives. */
  next(): { message: ThriftMessage; protocol: ThriftProtocol } | undefined {
    try {
      for (;;) {
        if (!this.transport) this.transport = detectTransport(this.raw.view);
        const source = this.transport === 'framed' ? this.application : this.raw;
        if (source.length) {
          const received = this.decode(source);
          if (received) return received;
        }
        if (this.transport !== 'framed') return undefined;
        const packet = readFrame(this.raw.view, this.limits.maxMessageBytes);
        this.application.push(packet.value);
        this.raw.consume(packet.bytes);
      }
    } catch (error) {
      if (error instanceof NeedMoreData) return undefined;
      throw error;
    }
  }

  private decode(source: ByteQueue): { message: ThriftMessage; protocol: ThriftProtocol } | undefined {
    const data = source.view, protocol = detectProtocol(data), waited = this.scanner;
    if (waited && !waited.complete(data)) return undefined;
    try {
      const { message, bytes } = decodeMessage(data, this.fields, protocol, this.limits);
      source.consume(bytes);
      this.scanner = undefined;
      return { message, protocol };
    } catch (error) {
      if (!(error instanceof NeedMoreData)) throw error;
      this.scanner = new MessageScanner(protocol === 'compact', this.limits);
      if (waited || this.scanner.complete(data)) throw new ProtocolError('Invalid Thrift message');
      return undefined;
    }
  }
}
