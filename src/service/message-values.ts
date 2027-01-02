import type { StructValue } from '../protocol/schema-types.js';
import { MetastoreError } from '../error-definitions.js';

export function fail(type: string, message: string): never {
  throw new MetastoreError(type, message);
}

export function object(value: unknown): StructValue {
  if (!value || typeof value !== 'object' || Array.isArray(value) || value instanceof Uint8Array) {
    return fail('InvalidObjectException', 'Expected a metadata object');
  }
  return value as StructValue;
}

export function text(value: unknown, fallback = ''): string {
  return typeof value === 'string' ? value : fallback;
}

export function array<T = unknown>(value: unknown): T[] {
  return Array.isArray(value) ? value as T[] : [];
}

export function long(value: unknown, fallback = 0n): bigint {
  if (typeof value === 'bigint') return value;
  return typeof value === 'number' && Number.isSafeInteger(value) ? BigInt(value) : fallback;
}
