import { biasData, rawEstimateData } from './hive-hll-bias.js';

// Hive's HLL and FM wire formats are independent of Apache DataSketches HLL.
// See Hive HyperLogLogUtils, HyperLogLog and FMSketchUtils.
type Hll = { kind: 'hll'; p: number; sparse?: Map<number, number>; dense?: Uint8Array };
type Fm = { kind: 'fm'; vectors: Uint32Array };
type Sketch = Hll | Fm;
export type MergedNdv = { bytes: Buffer; estimate: bigint };

const thresholds = [10, 20, 40, 80, 220, 400, 900, 1800, 3100, 6500, 15500, 20000, 50000, 120000, 350000];
const maxLong = (1n << 63n) - 1n;
const maxBytes = 1024 * 1024;

class Reader {
  position = 4;
  constructor(readonly bytes: Uint8Array) {}
  variable(): bigint {
    let value = 0n;
    for (let shift = 0; shift < 70; shift += 7) {
      const byte = this.bytes[this.position++];
      if (byte === undefined || shift === 63 && byte > 1) throw new Error('Invalid varint');
      value |= BigInt(byte & 127) << BigInt(shift);
      if (!(byte & 128)) return value;
    }
    throw new Error('Invalid varint');
  }
}

function readSketch(bytes: unknown): Sketch | undefined {
  if (!(bytes instanceof Uint8Array) || bytes.length < 4 || bytes.length > maxBytes) return undefined;
  const data = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (data[0] === 70 && data[1] === 77) {
    const count = data.readUInt16LE(2);
    if (!count || count > 1024 || data.length !== 4 + count * 4) return undefined;
    const vectors = new Uint32Array(count);
    for (let i = 0; i < count; i++) vectors[i] = data.readUInt32LE(4 + 4 * i) & 0x7fffffff;
    return { kind: 'fm', vectors };
  }
  if (data[0] !== 72 || data[1] !== 76 || data[2] !== 76) return undefined;
  const p = data[3]! >>> 4, width = data[3]! & 7;
  // The serialized header has four precision bits.
  if (p < 4 || p > 15) return undefined;
  const reader = new Reader(data);
  try {
    reader.variable(); // Cached estimate is recomputed after merging.
    if (!width) {
      const size = reader.variable();
      if (size > BigInt(data.length - reader.position)) return undefined;
      const sparse = new Map<number, number>();
      let previous = 0n;
      for (let i = 0; i < Number(size); i++) {
        previous = BigInt.asUintN(32, previous + reader.variable());
        const encoded = Number(previous), key = encoded >>> 6, rank = encoded & 63;
        if (!rank || rank > 65 - p || sparse.has(key)) return undefined;
        sparse.set(key, rank);
      }
      return reader.position === data.length ? { kind: 'hll', p, sparse } : undefined;
    }
    const bits = width === 7 ? 8 : width, count = 1 << p;
    if (data.length - reader.position !== Math.ceil(count * bits / 8)) return undefined;
    const dense = new Uint8Array(count);
    let offset = reader.position * 8;
    for (let i = 0; i < count; i++) {
      let rank = 0;
      for (let j = 0; j < bits; j++, offset++) rank = (rank << 1) | ((data[offset >>> 3]! >>> (7 - (offset & 7))) & 1);
      if (rank > 65 - p) return undefined;
      dense[i] = rank;
    }
    return { kind: 'hll', p, dense };
  } catch { return undefined; }
}

function dense(hll: Hll): Uint8Array {
  if (hll.dense) return hll.dense;
  const registers = new Uint8Array(1 << hll.p), mask = registers.length - 1;
  for (const [key, rank] of hll.sparse!) {
    const index = key & mask;
    registers[index] = Math.max(registers[index]!, rank);
  }
  delete hll.sparse;
  hll.dense = registers;
  return registers;
}

function squash(hll: Hll, p: number): Hll {
  if (hll.p === p) return hll;
  const registers = new Uint8Array(1 << p), mask = registers.length - 1;
  const add = (hash: bigint) => {
    const index = Number(hash & BigInt(mask)), upper = hash >> BigInt(p);
    let rank = 1, value = upper;
    while (value && !(value & 1n)) { rank++; value >>= 1n; }
    if (!value) rank = 65 - p;
    registers[index] = Math.max(registers[index]!, rank);
  };
  if (hll.sparse) {
    for (const [key, rank] of hll.sparse) {
      // This is the hash reconstruction used by Hive's sparse register.
      add(BigInt.asUintN(64, (1n << BigInt(hll.p + rank - 1)) | BigInt(key)));
    }
  } else {
    for (let i = 0; i < hll.dense!.length; i++) {
      const rank = hll.dense![i]!;
      if (!rank) continue;
      // Hive's dense register reconstructs the hash with a Java int shift.
      const hash = (1 << ((hll.p + rank - 1) & 31)) | i;
      add(BigInt.asUintN(64, BigInt(hash)));
    }
  }
  return { kind: 'hll', p, dense: registers };
}

function mergeHll(left: Hll, right: Hll): boolean {
  if (right.p < left.p) return false;
  right = squash(right, left.p);
  if (left.sparse && right.sparse) {
    for (const [key, rank] of right.sparse) left.sparse.set(key, Math.max(left.sparse.get(key) ?? 0, rank));
    if (left.sparse.size > Math.floor(Math.floor(((1 << left.p) * 6) / 8) / 5)) dense(left);
  } else {
    const a = dense(left), b = dense(right);
    for (let i = 0; i < a.length; i++) if (b[i]! > a[i]!) a[i] = b[i]!;
  }
  return true;
}

function estimateHll(hll: Hll): bigint {
  if (hll.sparse) {
    const m = 1 << 25;
    return BigInt(Math.max(1, Math.round(m * Math.log(m / (m - hll.sparse.size)))));
  }
  const registers = hll.dense!, m = registers.length;
  let sum = 0, zeros = 0;
  for (const rank of registers) { sum += 2 ** -rank; if (!rank) zeros++; }
  const f = Math.fround;
  const alpha = f(f(0.7213) / f(1 + f(f(1.079) / m)));
  const alphaMM = f(f(alpha * m) * m);
  let count = Math.floor(alphaMM * (1 / sum));
  if (count <= 5 * m) {
    const raw = rawEstimateData[hll.p - 4]!, bias = biasData[hll.p - 4]!;
    const distances = new Map<number, number>();
    for (let i = 0; i < raw.length; i++) distances.set((count - raw[i]!) ** 2, i);
    const closest = [...distances].sort(([a], [b]) => a - b).slice(0, 6);
    const correction = Math.trunc(closest.reduce((n, [, i]) => n + bias[i]!, 0) / 6 + 0.5);
    count -= correction;
  }
  const linear = zeros ? Math.round(m * Math.log(m / zeros)) : count;
  if (linear < thresholds[hll.p - 4]!) count = linear;
  if (!Number.isFinite(count) || count >= Number(maxLong)) return maxLong;
  return BigInt(Math.max(1, count));
}

function writeVariable(out: number[], value: bigint): void {
  value = BigInt.asUintN(64, value);
  while (value >= 128n) { out.push(Number(value & 127n) | 128); value >>= 7n; }
  out.push(Number(value));
}

function serializeHll(hll: Hll, estimate: bigint): Buffer {
  const out = [72, 76, 76, hll.p << 4];
  if (hll.sparse) {
    writeVariable(out, estimate);
    writeVariable(out, BigInt(hll.sparse.size));
    let previous = 0;
    for (const [key, rank] of [...hll.sparse].sort(([a], [b]) => a - b)) {
      const encoded = (key << 6) | rank;
      writeVariable(out, BigInt((encoded - previous) | 0));
      previous = encoded;
    }
  } else {
    const registers = hll.dense!;
    let max = 0;
    for (const rank of registers) max = Math.max(max, rank);
    const width = Math.max(1, Math.ceil(Math.log2(max + 1))), bits = width > 6 ? 8 : width;
    out[3] = (hll.p << 4) | (bits === 8 ? 7 : bits);
    writeVariable(out, estimate);
    let byte = 0, used = 0;
    for (const rank of registers) for (let j = bits - 1; j >= 0; j--) {
      byte = (byte << 1) | ((rank >>> j) & 1);
      if (++used === 8) { out.push(byte); byte = 0; used = 0; }
    }
    if (used) out.push(byte << (8 - used));
  }
  return Buffer.from(out);
}

function serializeFm(fm: Fm): MergedNdv {
  const bytes = Buffer.alloc(4 + fm.vectors.length * 4);
  bytes.write('FM'); bytes.writeUInt16LE(fm.vectors.length, 2);
  let sum = 0;
  for (let i = 0; i < fm.vectors.length; i++) {
    const vector = fm.vectors[i]!;
    bytes.writeUInt32LE(vector, 4 + i * 4);
    let rank = 0;
    while (rank < 31 && (vector & (1 << rank))) rank++;
    sum += rank;
  }
  const estimate = Math.floor(2 ** (sum / fm.vectors.length - Math.log(0.77351) / Math.log(2)));
  return { bytes, estimate: estimate >= Number(maxLong) ? maxLong : BigInt(estimate) };
}

/** Merge Hive NDV sketches. Aggregation uses Hive's size-optimized HLL precision. */
export function mergeHiveNdv(values: unknown[], aggregate = false): MergedNdv | undefined {
  if (!values.length) return undefined;
  const sketches = values.map(readSketch);
  if (sketches.some(sketch => !sketch)) return undefined;
  const first = sketches[0]!;
  if (first.kind === 'fm') {
    const vectors = new Uint32Array(first.vectors.length);
    for (const sketch of sketches) {
      if (sketch!.kind !== 'fm' || sketch!.vectors.length !== vectors.length) return undefined;
      for (let i = 0; i < vectors.length; i++) vectors[i] = vectors[i]! | sketch!.vectors[i]!;
    }
    return serializeFm({ kind: 'fm', vectors });
  }
  const result: Hll = aggregate ? { kind: 'hll', p: 10, sparse: new Map() } : first;
  for (const sketch of aggregate ? sketches : sketches.slice(1)) {
    if (sketch!.kind !== 'hll' || !mergeHll(result, sketch!)) return undefined;
  }
  const estimate = estimateHll(result);
  return { bytes: serializeHll(result, estimate), estimate };
}
