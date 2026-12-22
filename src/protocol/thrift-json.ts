import { structs } from '../generated/schema.js';
import type { StructValue, TypeDefinition } from './schema-types.js';

const names: Record<string, string> = {
  bool: 'tf', i8: 'i8', i16: 'i16', i32: 'i32', enum: 'i32', i64: 'i64',
  double: 'dbl', string: 'str', binary: 'str', struct: 'rec', list: 'lst', set: 'set', map: 'map',
};

function typeName(type: TypeDefinition): string {
  const name = names[type.kind];
  if (!name) throw new Error('Unsupported Thrift JSON type ' + type.kind);
  return name;
}

function valueJson(type: TypeDefinition, value: unknown): string {
  switch (type.kind) {
    case 'bool': return value ? '1' : '0';
    case 'i8': case 'i16': case 'i32': case 'i64': case 'enum':
      return String(value);
    case 'double':
      return Number.isFinite(value as number) ? String(value) : JSON.stringify(String(value));
    case 'string': return JSON.stringify(value);
    case 'binary': return JSON.stringify(Buffer.from(value as Uint8Array).toString('base64'));
    case 'struct':
      return thriftJson(type.name!, value as StructValue);
    case 'list': case 'set': {
      const items = Array.from(value as Iterable<unknown>);
      return '[' + [JSON.stringify(typeName(type.element!)), String(items.length),
        ...items.map(item => valueJson(type.element!, item))].join(',') + ']';
    }
    case 'map': {
      const entries = value instanceof Map ? [...value] : Object.entries(value as StructValue);
      const pairs = entries.map(([k, v]) => JSON.stringify(String(k)) + ':' + valueJson(type.value!, v));
      return '[' + JSON.stringify(typeName(type.key!)) + ',' + JSON.stringify(typeName(type.value!)) +
        ',' + entries.length + ',{' + pairs.join(',') + '}]';
    }
    default: throw new Error('Unsupported Thrift JSON value');
  }
}

export function thriftJson(name: string, value: StructValue): string {
  const fields = structs[name];
  if (!fields) throw new Error('Unknown Thrift struct ' + name);
  const entries: string[] = [];
  for (const field of [...fields].sort((a, b) => a.id - b.id)) {
    const item = value[field.name];
    if (item === null || item === undefined) continue;
    entries.push(JSON.stringify(String(field.id)) + ':{' + JSON.stringify(typeName(field.type)) +
      ':' + valueJson(field.type, item) + '}');
  }
  return '{' + entries.join(',') + '}';
}
