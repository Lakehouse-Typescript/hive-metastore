import { structs } from '../generated/schema.js';
import type {
  FieldDefinition, StructValue, TypeDefinition,
} from './schema-types.js';
import { NeedMoreData, ProtocolError } from '../error-definitions.js';


export type ThriftProtocol = 'binary' | 'compact';
export type MessageType = 1 | 2 | 3 | 4;

export interface ProtocolLimits {
  maxMessageBytes: number;
  maxCollectionSize: number;
  maxDepth: number;
}

export const defaultProtocolLimits: ProtocolLimits = {
  maxMessageBytes: 16 * 1024 * 1024,
  maxCollectionSize: 1_000_000,
  maxDepth: 64,
};

export { NeedMoreData } from '../error-definitions.js';
export { ProtocolError } from '../error-definitions.js';

const wireTypes: Record<string, number> = {
  void: 1, bool: 2, i8: 3, double: 4, i16: 6, i32: 8, enum: 8,
  i64: 10, string: 11, binary: 11, struct: 12, map: 13, set: 14, list: 15,
};
const compactTypes: Record<number, number> = {
  0: 0, 2: 1, 3: 3, 6: 4, 8: 5, 10: 6, 4: 7,
  11: 8, 15: 9, 14: 10, 13: 11, 12: 12,
};
const binaryTypes: Record<number, number> = {
  0: 0, 1: 2, 2: 2, 3: 3, 4: 6, 5: 8, 6: 10,
  7: 4, 8: 11, 9: 15, 10: 14, 11: 13, 12: 12,
};
const applicationExceptionFields: FieldDefinition[] = [
  { id: 1, name: 'message', type: { kind: 'string' } },
  { id: 2, name: 'type', type: { kind: 'i32' } },
];

export interface ThriftMessage {
  name: string;
  type: MessageType;
  sequence: number;
  value: StructValue;
}

function wireType(type: TypeDefinition): number {
  const result = wireTypes[type.kind];
  if (result === undefined) throw new ProtocolError('Unknown Thrift type');
  return result;
}

function compactType(wire: number): number {
  const result = compactTypes[wire];
  if (result === undefined) throw new ProtocolError('Invalid Thrift wire type ' + wire);
  return result;
}

function fromCompact(type: number): number {
  const result = binaryTypes[type];
  if (result === undefined) throw new ProtocolError('Invalid compact type ' + type);
  return result;
}

function zigzag(value: bigint): bigint {
  return value < 0n ? -value * 2n - 1n : value * 2n;
}

function unzigzag(value: bigint): bigint {
  return (value & 1n) === 0n ? value >> 1n : -(value >> 1n) - 1n;
}

class Reader {
  offset = 0;

  constructor(
    private readonly data: Buffer,
    readonly compact: boolean,
    readonly limits: ProtocolLimits,
  ) {}

  take(size: number): Buffer {
    if (!Number.isSafeInteger(size) || size < 0 || this.offset + size > this.limits.maxMessageBytes) {
      throw new ProtocolError('Invalid or oversized Thrift value');
    }
    if (this.offset + size > this.data.length) throw new NeedMoreData();
    const result = this.data.subarray(this.offset, this.offset + size);
    this.offset += size;
    return result;
  }

  byte(): number { return this.take(1).readUInt8(); }
  signedByte(): number { return this.take(1).readInt8(); }
  short(): number { return this.take(2).readInt16BE(); }
  int(): number { return this.take(4).readInt32BE(); }

  varint(bits: 32 | 64): bigint {
    let result = 0n;
    const bytes = bits === 32 ? 5 : 10;
    for (let i = 0; i < bytes; i++) {
      const byte = this.byte();
      result |= BigInt(byte & 0x7f) << BigInt(i * 7);
      if ((byte & 0x80) === 0) {
        if (result >= (1n << BigInt(bits))) throw new ProtocolError('Thrift varint overflow');
        return result;
      }
    }
    throw new ProtocolError('Thrift varint overflow');
  }

  number(bits: 16 | 32 | 64): number | bigint {
    if (this.compact) {
      const value = unzigzag(this.varint(bits === 64 ? 64 : 32));
      if (bits === 64) return value;
      const number = Number(value);
      if (bits === 16 && (number < -32768 || number > 32767)) {
        throw new ProtocolError('Thrift short overflow');
      }
      return number;
    }
    if (bits === 16) return this.short();
    if (bits === 32) return this.int();
    return this.take(8).readBigInt64BE();
  }

  length(): number {
    const size = this.compact ? Number(this.varint(32)) : this.int();
    if (size < 0 || size > this.limits.maxMessageBytes) {
      throw new ProtocolError('Invalid Thrift byte length');
    }
    return size;
  }

  string(): string { return this.take(this.length()).toString('utf8'); }

  collectionSize(size: number): number {
    if (size < 0 || size > this.limits.maxCollectionSize) {
      throw new ProtocolError('Thrift collection exceeds the configured limit');
    }
    return size;
  }

  fields(definitions: FieldDefinition[] | undefined, depth = 0): StructValue {
    if (depth > this.limits.maxDepth) throw new ProtocolError('Thrift nesting is too deep');
    const result: StructValue = {};
    let previous = 0;
    for (;;) {
      let wire: number;
      let id: number;
      let inlineBool: boolean | undefined;
      if (this.compact) {
        const header = this.byte();
        const type = header & 0x0f;
        if (type === 0) break;
        wire = fromCompact(type);
        const delta = header >> 4;
        id = delta === 0 ? Number(this.number(16)) : previous + delta;
        if (id > 32767) throw new ProtocolError('Invalid Thrift field ID');
        previous = id;
        if (type === 1 || type === 2) inlineBool = type === 1;
      } else {
        wire = this.byte();
        if (wire === 0) break;
        id = this.short();
      }
      const field = definitions?.find(f => f.id === id);
      const type = field && wireType(field.type) === wire ? field.type : undefined;
      const value = this.value(wire, type, depth + 1, inlineBool);
      if (type && field) result[field.name] = value;
    }
    if (definitions) {
      for (const field of definitions) {
        if (!(field.name in result) && field.default !== undefined) {
          result[field.name] = field.type.kind === 'i64' && typeof field.default === 'number'
            ? BigInt(field.default) : field.default;
        }
      }
    }
    return result;
  }

  value(wire: number, type: TypeDefinition | undefined, depth: number, inlineBool?: boolean): unknown {
    if (depth > this.limits.maxDepth) throw new ProtocolError('Thrift nesting is too deep');
    switch (wire) {
      case 2: {
        if (inlineBool !== undefined) return inlineBool;
        const byte = this.byte();
        if (this.compact && byte !== 1 && byte !== 2) throw new ProtocolError('Invalid compact boolean');
        return byte === 1;
      }
      case 3: return this.signedByte();
      case 4: return this.take(8)[this.compact ? 'readDoubleLE' : 'readDoubleBE']();
      case 6: return this.number(16);
      case 8: return this.number(32);
      case 10: return this.number(64);
      case 11: {
        const bytes = this.take(this.length());
        if (!type) return undefined;
        return type.kind === 'binary' ? Buffer.from(bytes) : bytes.toString('utf8');
      }
      case 12: return this.fields(type?.name ? structs[type.name] : undefined, depth);
      case 14:
      case 15: {
        let element: number;
        let size: number;
        if (this.compact) {
          const header = this.byte();
          element = fromCompact(header & 0x0f);
          size = header >> 4;
          if (size === 15) size = Number(this.varint(32));
        } else {
          element = this.byte();
          size = this.int();
        }
        this.collectionSize(size);
        const expected = type?.element;
        if (expected && wireType(expected) !== element) throw new ProtocolError('Thrift list type mismatch');
        const values: unknown[] = [];
        for (let i = 0; i < size; i++) {
          const value = this.value(element, expected, depth + 1);
          if (type) values.push(value);
        }
        return wire === 14 ? new Set(values) : values;
      }
      case 13: {
        let key: number;
        let value: number;
        let size: number;
        if (this.compact) {
          size = this.collectionSize(Number(this.varint(32)));
          if (size === 0) return type?.key?.kind === 'string' ? {} : new Map();
          const header = this.byte();
          key = fromCompact(header >> 4);
          value = fromCompact(header & 0x0f);
        } else {
          key = this.byte();
          value = this.byte();
          size = this.collectionSize(this.int());
        }
        if ((type?.key && wireType(type.key) !== key) ||
            (type?.value && wireType(type.value) !== value)) {
          throw new ProtocolError('Thrift map type mismatch');
        }
        const entries: Array<[unknown, unknown]> = [];
        for (let i = 0; i < size; i++) {
          const k = this.value(key, type?.key, depth + 1);
          const v = this.value(value, type?.value, depth + 1);
          if (type) entries.push([k, v]);
        }
        return type?.key?.kind === 'string' ? Object.fromEntries(entries) : new Map(entries);
      }
      default: throw new ProtocolError('Invalid Thrift wire type ' + wire);
    }
  }
}

class Writer {
  private buffer: Buffer;
  private offset = 0;

  constructor(readonly compact: boolean, readonly limits: ProtocolLimits) {
    this.buffer = Buffer.allocUnsafe(Math.min(1024, limits.maxMessageBytes));
  }

  private reserve(size: number): number {
    const end = this.offset + size;
    if (!Number.isSafeInteger(end) || size < 0 || end > this.limits.maxMessageBytes) {
      throw new ProtocolError('Thrift message exceeds the configured limit');
    }
    if (end > this.buffer.length) {
      const expanded = Buffer.allocUnsafe(Math.min(
        this.limits.maxMessageBytes, Math.max(end, this.buffer.length * 2),
      ));
      this.buffer.copy(expanded, 0, 0, this.offset);
      this.buffer = expanded;
    }
    const start = this.offset;
    this.offset = end;
    return start;
  }

  byte(value: number): void { const offset = this.reserve(1); this.buffer.writeUInt8(value, offset); }
  signedByte(value: number): void { const offset = this.reserve(1); this.buffer.writeInt8(value, offset); }
  short(value: number): void { const offset = this.reserve(2); this.buffer.writeInt16BE(value, offset); }
  int(value: number): void { const offset = this.reserve(4); this.buffer.writeInt32BE(value, offset); }

  bytes(value: Uint8Array): void {
    const offset = this.reserve(value.byteLength);
    this.buffer.set(value, offset);
  }

  varint(value: bigint): void {
    if (value < 0n) throw new ProtocolError('Negative unsigned Thrift varint');
    while (value >= 0x80n) {
      this.byte(Number(value & 0x7fn) | 0x80);
      value >>= 7n;
    }
    this.byte(Number(value));
  }

  number(value: unknown, bits: 16 | 32 | 64): void {
    if (typeof value !== 'bigint' && (typeof value !== 'number' || !Number.isSafeInteger(value))) {
      throw new ProtocolError('Expected an integer');
    }
    const n = BigInt(value);
    const limit = 1n << BigInt(bits - 1);
    if (n < -limit || n >= limit) throw new ProtocolError('Thrift integer out of range');
    if (this.compact) this.varint(zigzag(n));
    else if (bits === 16) this.short(Number(n));
    else if (bits === 32) this.int(Number(n));
    else { const offset = this.reserve(8); this.buffer.writeBigInt64BE(n, offset); }
  }

  length(value: number): void {
    if (this.compact) this.varint(BigInt(value));
    else this.int(value);
  }

  string(value: string): void {
    const bytes = Buffer.from(value, 'utf8');
    this.length(bytes.length);
    this.bytes(bytes);
  }

  fields(definitions: FieldDefinition[], value: StructValue, depth = 0): void {
    if (depth > this.limits.maxDepth) throw new ProtocolError('Thrift nesting is too deep');
    let previous = 0;
    for (const field of [...definitions].sort((a, b) => a.id - b.id)) {
      const item = value[field.name];
      if (item === undefined || item === null) {
        if (field.required) throw new ProtocolError('Missing required field ' + field.name);
        continue;
      }
      const wire = wireType(field.type);
      if (this.compact) {
        let type = compactType(wire);
        if (wire === 2) type = item ? 1 : 2;
        const delta = field.id - previous;
        if (delta > 0 && delta <= 15) this.byte((delta << 4) | type);
        else {
          this.byte(type);
          this.number(field.id, 16);
        }
        previous = field.id;
        if (wire === 2) continue;
      } else {
        this.byte(wire);
        this.short(field.id);
      }
      this.value(field.type, item, depth + 1);
    }
    this.byte(0);
  }

  value(type: TypeDefinition, value: unknown, depth: number): void {
    if (depth > this.limits.maxDepth) throw new ProtocolError('Thrift nesting is too deep');
    switch (type.kind) {
      case 'bool':
        if (typeof value !== 'boolean') throw new ProtocolError('Expected a boolean');
        this.byte(value ? 1 : this.compact ? 2 : 0);
        return;
      case 'i8':
        if (typeof value !== 'number' || !Number.isInteger(value) || value < -128 || value > 127) {
          throw new ProtocolError('Expected a byte');
        }
        this.signedByte(value);
        return;
      case 'i16': this.number(value, 16); return;
      case 'i32': case 'enum': this.number(value, 32); return;
      case 'i64': this.number(value, 64); return;
      case 'double': {
        if (typeof value !== 'number') throw new ProtocolError('Expected a double');
        const offset = this.reserve(8);
        if (this.compact) this.buffer.writeDoubleLE(value, offset);
        else this.buffer.writeDoubleBE(value, offset);
        return;
      }
      case 'string':
        if (typeof value !== 'string') throw new ProtocolError('Expected a string');
        this.string(value);
        return;
      case 'binary':
        if (!(value instanceof Uint8Array)) throw new ProtocolError('Expected binary data');
        this.length(value.byteLength);
        this.bytes(value);
        return;
      case 'struct':
        if (!value || typeof value !== 'object' || Array.isArray(value) || !type.name || !structs[type.name]) {
          throw new ProtocolError('Expected a Thrift struct');
        }
        this.fields(structs[type.name]!, value as StructValue, depth);
        return;
      case 'list': case 'set': {
        if (!type.element || (!Array.isArray(value) && !(value instanceof Set))) {
          throw new ProtocolError('Expected a Thrift collection');
        }
        const values = Array.from(value as Iterable<unknown>);
        this.checkSize(values.length);
        const wire = wireType(type.element);
        if (this.compact) {
          const size = Math.min(values.length, 15);
          this.byte((size << 4) | compactType(wire));
          if (size === 15) this.varint(BigInt(values.length));
        } else {
          this.byte(wire);
          this.int(values.length);
        }
        for (const item of values) this.value(type.element, item, depth + 1);
        return;
      }
      case 'map': {
        if (!type.key || !type.value || !value || typeof value !== 'object') {
          throw new ProtocolError('Expected a Thrift map');
        }
        const entries = value instanceof Map ? [...value.entries()] : Object.entries(value);
        this.checkSize(entries.length);
        const key = wireType(type.key);
        const item = wireType(type.value);
        if (this.compact) {
          this.varint(BigInt(entries.length));
          if (entries.length) this.byte((compactType(key) << 4) | compactType(item));
        } else {
          this.byte(key);
          this.byte(item);
          this.int(entries.length);
        }
        for (const [k, v] of entries) {
          this.value(type.key, k, depth + 1);
          this.value(type.value, v, depth + 1);
        }
        return;
      }
      default: throw new ProtocolError('Cannot write Thrift type ' + type.kind);
    }
  }

  private checkSize(size: number): void {
    if (size > this.limits.maxCollectionSize) throw new ProtocolError('Thrift collection exceeds the configured limit');
  }

  finish(): Buffer { return this.buffer.subarray(0, this.offset); }
}

export function encodeMessage(
  message: ThriftMessage,
  fields: FieldDefinition[],
  protocol: ThriftProtocol = 'binary',
  limits: ProtocolLimits = defaultProtocolLimits,
): Buffer {
  const writer = new Writer(protocol === 'compact', limits);
  if (protocol === 'compact') {
    writer.byte(0x82);
    writer.byte(1 | (message.type << 5));
    writer.varint(BigInt(message.sequence >>> 0));
    writer.string(message.name);
  } else {
    writer.int((0x80010000 | message.type) | 0);
    writer.string(message.name);
    writer.int(message.sequence);
  }
  writer.fields(message.type === 3 ? applicationExceptionFields : fields, message.value);
  return writer.finish();
}

export function decodeMessage(
  data: Buffer,
  fields: (name: string, type: MessageType) => FieldDefinition[],
  protocol: ThriftProtocol = 'binary',
  limits: ProtocolLimits = defaultProtocolLimits,
): { message: ThriftMessage; bytes: number } {
  const reader = new Reader(data, protocol === 'compact', limits);
  let name: string;
  let type: number;
  let sequence: number;
  if (protocol === 'compact') {
    if (reader.byte() !== 0x82) throw new ProtocolError('Invalid compact protocol header');
    const version = reader.byte();
    if ((version & 0x1f) !== 1) throw new ProtocolError('Unsupported compact protocol version');
    type = version >> 5;
    sequence = Number(reader.varint(32)) | 0;
    name = reader.string();
  } else {
    const version = reader.int();
    if (version < 0) {
      if ((version & 0xffff0000) !== (0x80010000 | 0)) throw new ProtocolError('Unsupported binary protocol version');
      type = version & 0xff;
      name = reader.string();
      sequence = reader.int();
    } else {
      name = reader.take(version).toString('utf8');
      type = reader.byte();
      sequence = reader.int();
    }
  }
  if (type < 1 || type > 4) throw new ProtocolError('Invalid Thrift message type');
  const messageType = type as MessageType;
  const value = reader.fields(type === 3 ? applicationExceptionFields : fields(name, messageType));
  return { message: { name, type: messageType, sequence, value }, bytes: reader.offset };
}
