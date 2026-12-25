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

/** Identifies the first budget exceeded during transport, reading or writing. */
export class ProtocolLimitError extends ProtocolError {
  constructor(
    readonly limit: keyof ProtocolLimits,
    readonly maximum: number,
    readonly observed: number,
  ) {
    super(`Thrift ${limit} exceeds the configured limit of ${maximum} (received ${observed})`);
    this.name = 'ProtocolLimitError';
  }
}

export const defaultProtocolLimits: Readonly<ProtocolLimits> = Object.freeze({
  maxMessageBytes: 100 * 1024 * 1024,
  maxCollectionSize: 1_000_000,
  maxDepth: 64,
});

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

type Layout = { sorted: FieldDefinition[]; byId: Map<number, FieldDefinition>; defaults: FieldDefinition[] };
const layouts = new WeakMap<FieldDefinition[], Layout>();

function layout(definitions: FieldDefinition[]): Layout {
  let result = layouts.get(definitions);
  if (!result) {
    result = {
      sorted: [...definitions].sort((a, b) => a.id - b.id),
      byId: new Map(definitions.map(field => [field.id, field])),
      defaults: definitions.filter(field => field.default !== undefined),
    };
    layouts.set(definitions, result);
  }
  return result;
}

const omitted = new WeakMap<object, Set<string>>();

/** Whether the sender left out an optional field that the reader then set to its default value. */
export function wasOmitted(value: object, field: string): boolean {
  return omitted.get(value)?.has(field) ?? false;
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

  /** Moves past the next bytes and returns their start. */
  private advance(size: number): number {
    const start = this.offset, end = start + size;
    if (end > this.limits.maxMessageBytes) throw new ProtocolLimitError('maxMessageBytes', this.limits.maxMessageBytes, end);
    if (!Number.isSafeInteger(size) || size < 0) {
      throw new ProtocolError('Invalid or oversized Thrift value');
    }
    if (end > this.data.length) throw new NeedMoreData();
    this.offset = end;
    return start;
  }

  take(size: number): Buffer {
    const start = this.advance(size);
    return this.data.subarray(start, start + size);
  }

  byte(): number { return this.data[this.advance(1)]!; }
  signedByte(): number { return this.data.readInt8(this.advance(1)); }
  short(): number { return this.data.readInt16BE(this.advance(2)); }
  int(): number { return this.data.readInt32BE(this.advance(4)); }

  varint32(): number {
    let result = 0;
    for (let shift = 0; shift < 35; shift += 7) {
      const byte = this.byte();
      result += (byte & 0x7f) * 2 ** shift;
      if (byte < 0x80) {
        if (result > 0xffffffff) throw new ProtocolError('Thrift varint overflow');
        return result;
      }
    }
    throw new ProtocolError('Thrift varint overflow');
  }

  private varint64(): bigint {
    let result = 0n;
    for (let i = 0; i < 10; i++) {
      const byte = this.byte();
      result |= BigInt(byte & 0x7f) << BigInt(i * 7);
      if (byte < 0x80) {
        if (result >= 1n << 64n) throw new ProtocolError('Thrift varint overflow');
        return result;
      }
    }
    throw new ProtocolError('Thrift varint overflow');
  }

  number(bits: 16 | 32 | 64): number | bigint {
    if (this.compact) {
      if (bits === 64) return unzigzag(this.varint64());
      const value = this.varint32(), number = value % 2 ? -(value + 1) / 2 : value / 2;
      if (bits === 16 && (number < -32768 || number > 32767)) {
        throw new ProtocolError('Thrift short overflow');
      }
      return number;
    }
    if (bits === 16) return this.short();
    if (bits === 32) return this.int();
    return this.data.readBigInt64BE(this.advance(8));
  }

  length(): number {
    const size = this.compact ? this.varint32() : this.int();
    if (size > this.limits.maxMessageBytes) throw new ProtocolLimitError('maxMessageBytes', this.limits.maxMessageBytes, size);
    if (size < 0) {
      throw new ProtocolError('Invalid Thrift byte length');
    }
    return size;
  }

  string(): string {
    const size = this.length(), start = this.advance(size);
    return this.data.toString('utf8', start, start + size);
  }

  collectionSize(size: number): number {
    if (size < 0) throw new ProtocolError('Invalid Thrift collection size');
    if (size > this.limits.maxCollectionSize) {
      throw new ProtocolLimitError('maxCollectionSize', this.limits.maxCollectionSize, size);
    }
    return size;
  }

  fields(definitions: FieldDefinition[] | undefined, depth = 0): StructValue {
    if (depth > this.limits.maxDepth) throw new ProtocolLimitError('maxDepth', this.limits.maxDepth, depth);
    const result: StructValue = {}, known = definitions && layout(definitions);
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
      const field = known?.byId.get(id);
      const type = field && wireType(field.type) === wire ? field.type : undefined;
      const value = this.value(wire, type, depth + 1, inlineBool);
      if (type && field) result[field.name] = value;
    }
    if (known) {
      let missing: Set<string> | undefined;
      for (const field of known.defaults) {
        if (!Object.hasOwn(result, field.name)) {
          if (!missing) omitted.set(result, missing = new Set());
          missing.add(field.name);
          result[field.name] = field.type.kind === 'i64' && typeof field.default === 'number'
            ? BigInt(field.default) : field.default;
        }
      }
    }
    return result;
  }

  value(wire: number, type: TypeDefinition | undefined, depth: number, inlineBool?: boolean): unknown {
    if (depth > this.limits.maxDepth) throw new ProtocolLimitError('maxDepth', this.limits.maxDepth, depth);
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
        if (type && type.kind !== 'binary') return this.string();
        const bytes = this.take(this.length());
        return type ? Buffer.from(bytes) : undefined;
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
          if (size === 15) size = this.varint32();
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
          size = this.collectionSize(this.varint32());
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
    if (end > this.limits.maxMessageBytes) throw new ProtocolLimitError('maxMessageBytes', this.limits.maxMessageBytes, end);
    if (!Number.isSafeInteger(end) || size < 0) {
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

  varint(value: bigint | number): void {
    if (value < 0) throw new ProtocolError('Negative unsigned Thrift varint');
    if (typeof value === 'bigint') {
      while (value >= 0x80n) {
        this.byte(Number(value & 0x7fn) | 0x80);
        value >>= 7n;
      }
      this.byte(Number(value));
      return;
    }
    while (value >= 0x80) {
      this.byte((value % 0x80) | 0x80);
      value = Math.floor(value / 0x80);
    }
    this.byte(value);
  }

  number(value: unknown, bits: 16 | 32 | 64): void {
    if (typeof value !== 'bigint' && (typeof value !== 'number' || !Number.isSafeInteger(value))) {
      throw new ProtocolError('Expected an integer');
    }
    if (bits !== 64 && typeof value === 'number') {
      const limit = 2 ** (bits - 1);
      if (value < -limit || value >= limit) throw new ProtocolError('Thrift integer out of range');
      if (this.compact) this.varint(value < 0 ? -value * 2 - 1 : value * 2);
      else if (bits === 16) this.short(value);
      else this.int(value);
      return;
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
    if (this.compact) this.varint(value);
    else this.int(value);
  }

  string(value: string): void {
    const size = Buffer.byteLength(value, 'utf8');
    this.length(size);
    const offset = this.reserve(size);
    this.buffer.write(value, offset, size, 'utf8');
  }

  fields(definitions: FieldDefinition[], value: StructValue, depth = 0): void {
    if (depth > this.limits.maxDepth) throw new ProtocolLimitError('maxDepth', this.limits.maxDepth, depth);
    let previous = 0;
    for (const field of layout(definitions).sorted) {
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
    if (depth > this.limits.maxDepth) throw new ProtocolLimitError('maxDepth', this.limits.maxDepth, depth);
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
          if (size === 15) this.varint(values.length);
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
          this.varint(entries.length);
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
    if (size > this.limits.maxCollectionSize) throw new ProtocolLimitError('maxCollectionSize', this.limits.maxCollectionSize, size);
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
    writer.varint(message.sequence >>> 0);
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
    sequence = reader.varint32() | 0;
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
