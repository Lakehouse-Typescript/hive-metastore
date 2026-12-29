const marker = '$hms';

function pack(value: unknown): unknown {
  if (typeof value === 'bigint') return { [marker]: 'integer', value: value.toString() };
  if (value instanceof Uint8Array) return { [marker]: 'bytes', value: Buffer.from(value).toString('base64') };
  if (value instanceof Map) return { [marker]: 'map', value: [...value].map(([k, v]) => [pack(k), pack(v)]) };
  if (value instanceof Set) return { [marker]: 'set', value: [...value].map(pack) };
  if (Array.isArray(value)) return value.map(pack);
  if (value && typeof value === 'object') {
    const entries = Object.entries(value).map(([k, v]) => [k, pack(v)]);
    if (Object.hasOwn(value, marker)) return { [marker]: 'object', value: entries };
    return Object.fromEntries(entries);
  }
  return value;
}

function unpack(value: unknown): unknown {
  // JSON.parse owns this tree. Only tagged values need new containers.
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) value[i] = unpack(value[i]);
    return value;
  }
  if (!value || typeof value !== 'object') return value;
  const object = value as Record<string, unknown>;
  if (Object.hasOwn(object, marker)) {
    const data = object.value;
    switch (object[marker]) {
      case 'integer': return BigInt(data as string);
      case 'bytes': return Buffer.from(data as string, 'base64');
      case 'map': return new Map((data as unknown[][]).map(([k, v]) => [unpack(k), unpack(v)]));
      case 'set': return new Set((data as unknown[]).map(unpack));
      case 'object': return Object.fromEntries((data as Array<[string, unknown]>).map(([k, v]) => [k, unpack(v)]));
      default: throw new Error('Unknown stored metadata type');
    }
  }
  for (const key of Object.keys(object)) {
    const child = object[key];
    if (child && typeof child === 'object') object[key] = unpack(child);
  }
  return object;
}

export function encodeStored(value: unknown): string {
  const encoded = JSON.stringify(pack(value));
  if (encoded === undefined) throw new Error('Metadata cannot be undefined');
  return encoded;
}

export function decodeStored<T>(value: string): T {
  return unpack(JSON.parse(value) as unknown) as T;
}
