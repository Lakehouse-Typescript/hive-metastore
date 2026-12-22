// Apache DataSketches KLL float serialization, as used by Hive histograms.
// Levels contain values with weights of 2^level.
type Kll = {
  k: number;
  m: number;
  minK: number;
  n: bigint;
  min: number;
  max: number;
  levels: number[][];
};

const maxLong = (1n << 63n) - 1n;
const maxBytes = 4 * 1024 * 1024;

function capacity(k: number, m: number, levels: number, level: number): number {
  const depth = levels - level - 1;
  const scaled = (value: number, d: number) => Number(((BigInt(value) * 2n * 2n ** BigInt(d) / 3n ** BigInt(d)) + 1n) / 2n);
  const half = Math.floor(depth / 2);
  return Math.max(m, depth <= 30 ? scaled(k, depth) : scaled(scaled(k, half), depth - half));
}

function totalCapacity(k: number, m: number, levels: number): number {
  let total = 0;
  for (let i = 0; i < levels; i++) total += capacity(k, m, levels, i);
  return total;
}

function compare(a: number, b: number): number {
  if (a === b) return Object.is(a, b) ? 0 : Object.is(a, -0) ? -1 : 1;
  return a < b ? -1 : 1;
}

function readKll(value: unknown): Kll | undefined {
  if (!(value instanceof Uint8Array) || value.length < 8 || value.length > maxBytes) return undefined;
  const bytes = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  const pre = bytes[0]!, version = bytes[1]!, flags = bytes[3]!, k = bytes.readUInt16LE(4), m = bytes[6]!;
  if (bytes[2] !== 15 || m < 2 || m > 8 || m % 2 || k < m || flags & ~7) return undefined;
  if (pre === 2 && version === 1 && flags & 1 && bytes.length === 8) {
    return { k, m, minK: k, n: 0n, min: Infinity, max: -Infinity, levels: [[]] };
  }
  if (pre === 2 && version === 2 && !(flags & 1) && flags & 4 && bytes.length === 12) {
    const item = bytes.readFloatLE(8);
    return Number.isNaN(item) ? undefined : { k, m, minK: k, n: 1n, min: item, max: item, levels: [[item]] };
  }
  if (pre !== 5 || version !== 1 && version !== 3 || flags & 5 || bytes.length < 32) return undefined;
  const n = bytes.readBigInt64LE(8), minK = bytes.readUInt16LE(16), count = bytes[18]!;
  if (n < 2n || minK < 2 || minK > k || !count || count > 61) return undefined;
  const updatable = version === 3, size = totalCapacity(k, m, count);
  const header = 20 + (count + (updatable ? 1 : 0)) * 4;
  if (header + 8 > bytes.length) return undefined;
  const offsets: number[] = [];
  for (let i = 0; i < count + (updatable ? 1 : 0); i++) offsets.push(bytes.readInt32LE(20 + 4 * i));
  if (updatable && offsets.pop() !== size) return undefined;
  offsets.push(size);
  if (offsets[0]! < 0 || offsets.some((v, i) => v > size || i > 0 && v < offsets[i - 1]!)) return undefined;
  const retained = size - offsets[0]!;
  const itemCount = updatable ? size : retained;
  if (header + 8 + itemCount * 4 !== bytes.length) return undefined;
  const min = bytes.readFloatLE(header), max = bytes.readFloatLE(header + 4);
  if (Number.isNaN(min) || Number.isNaN(max) || compare(min, max) > 0) return undefined;
  const levels: number[][] = [];
  let weight = 0n;
  for (let i = 0; i < count; i++) {
    const items: number[] = [];
    for (let j = offsets[i]!; j < offsets[i + 1]!; j++) {
      const index = updatable ? j : j - offsets[0]!;
      const item = bytes.readFloatLE(header + 8 + index * 4);
      if (Number.isNaN(item)) return undefined;
      items.push(item);
    }
    if (i > 0 || flags & 2) {
      if (items.some((v, j) => j > 0 && compare(items[j - 1]!, v) > 0)) return undefined;
    }
    weight += BigInt(items.length) << BigInt(i);
    levels.push(items);
  }
  return weight === n ? { k, m, minK, n, min, max, levels } : undefined;
}

function compress(sketch: Kll): void {
  const levels = sketch.levels;
  let retained = levels.reduce((sum, level) => sum + level.length, 0);
  let target = totalCapacity(sketch.k, sketch.m, levels.length);
  for (let i = 0; i < levels.length; i++) {
    const items = levels[i]!;
    if (retained < target || items.length < capacity(sketch.k, sketch.m, levels.length, i)) continue;
    if (levels.length >= 61 && i === levels.length - 1) throw new Error('KLL level limit');
    const odd = items.length % 2, leftover = odd ? [items[0]!] : [];
    const sorted = items.slice(odd).sort(compare), offset = Math.random() < 0.5 ? 0 : 1;
    const promoted = sorted.filter((_item, index) => index % 2 === offset);
    levels[i] = leftover;
    retained -= promoted.length;
    if (i === levels.length - 1) {
      levels.push([]);
      target = totalCapacity(sketch.k, sketch.m, levels.length);
    }
    levels[i + 1] = [...levels[i + 1]!, ...promoted].sort(compare);
  }
}

function combine(left: Kll, right: Kll): void {
  if (!right.n) return;
  if (!left.n) {
    left.n = right.n; left.min = right.min; left.max = right.max; left.minK = right.minK;
    left.levels = right.levels.map(level => [...level]);
    return;
  }
  if (left.n + right.n > maxLong) throw new Error('KLL count overflow');
  left.n += right.n;
  left.min = Math.min(left.min, right.min); left.max = Math.max(left.max, right.max);
  if (right.levels.length > 1) left.minK = Math.min(left.minK, right.minK);
  for (let i = 0; i < right.levels.length; i++) {
    if (i >= left.levels.length) left.levels.push([]);
    left.levels[i] = left.levels[i]!.concat(right.levels[i]!);
    if (i > 0) left.levels[i]!.sort(compare);
  }
  compress(left);
}

function serialize(sketch: Kll): Buffer {
  const { k, m, n, levels } = sketch;
  const preamble = (bytes: Buffer, version: number, flags: number) => {
    bytes[1] = version; bytes[2] = 15; bytes[3] = flags; bytes.writeUInt16LE(k, 4); bytes[6] = m;
  };
  if (n <= 1n) {
    const bytes = Buffer.alloc(n ? 12 : 8);
    bytes[0] = 2; preamble(bytes, n ? 2 : 1, n ? 4 : 1);
    if (n) bytes.writeFloatLE(sketch.min, 8);
    return bytes;
  }
  const retained = levels.reduce((sum, level) => sum + level.length, 0);
  const size = totalCapacity(k, m, levels.length);
  if (retained > size) throw new Error('KLL capacity exceeded');
  levels[0]!.sort(compare);
  const bytes = Buffer.alloc(20 + 4 * levels.length + 8 + 4 * retained);
  bytes[0] = 5; preamble(bytes, 1, 2);
  bytes.writeBigInt64LE(n, 8); bytes.writeUInt16LE(sketch.minK, 16); bytes[18] = levels.length;
  let offset = size - retained;
  for (let i = 0; i < levels.length; i++) {
    bytes.writeInt32LE(offset, 20 + 4 * i); offset += levels[i]!.length;
  }
  let position = 20 + 4 * levels.length;
  bytes.writeFloatLE(sketch.min, position); bytes.writeFloatLE(sketch.max, position + 4); position += 8;
  for (const level of levels) for (const item of level) { bytes.writeFloatLE(item, position); position += 4; }
  return bytes;
}

/** Hive selects the compatible K group with the largest stream count. */
export function mergeHiveKll(values: unknown[], firstCompatible = false): Buffer | undefined {
  const groups = new Map<number, Kll>();
  try {
    for (const value of values) {
      const current = readKll(value);
      if (!current) continue;
      if (firstCompatible && groups.size && !groups.has(current.k)) continue;
      const group = groups.get(current.k);
      if (group) combine(group, current);
      else groups.set(current.k, current);
    }
    let largest: Kll | undefined;
    for (const group of groups.values()) if (!largest || group.n > largest.n) largest = group;
    return largest ? serialize(largest) : undefined;
  } catch { return undefined; }
}
