import { methods } from '../generated/schema.js';
import type { FieldDefinition, MethodDefinition, StructValue } from './schema-types.js';
import { RemoteApplicationError } from '../error-definitions.js';


export function methodDefinition(name: string): MethodDefinition | undefined {
  return Object.hasOwn(methods, name) ? methods[name] : undefined;
}

export function resultFields(method: MethodDefinition): FieldDefinition[] {
  return method.returns.kind === 'void'
    ? method.throws
    : [{ id: 0, name: 'success', type: method.returns }, ...method.throws];
}

export function argumentsObject(method: MethodDefinition, args: unknown[]): StructValue {
  return Object.fromEntries(method.args.map((field, index) => [field.name, args[index]]));
}

export function argumentsList(method: MethodDefinition, value: StructValue): unknown[] {
  return method.args.map(field => value[field.name]);
}

export class RemoteMetastoreError extends Error {
  constructor(readonly type: string, message: string, readonly details: StructValue = {}) {
    super(message);
    this.name = type;
  }
}

export { RemoteApplicationError } from '../error-definitions.js';

export function resultValue(method: MethodDefinition, value: StructValue): unknown {
  for (const exception of method.throws) {
    const detail = value[exception.name];
    if (detail && typeof detail === 'object') {
      const fields = detail as StructValue;
      throw new RemoteMetastoreError(exception.type.name ?? 'MetastoreException', String(fields.message ?? ''), fields);
    }
  }
  if (method.returns.kind === 'void') return undefined;
  if (!Object.hasOwn(value, 'success')) throw new RemoteApplicationError('Missing result for ' + method.name, 5);
  return value.success;
}
