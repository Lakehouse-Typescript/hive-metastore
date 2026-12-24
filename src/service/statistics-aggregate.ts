import type { StructValue } from '../protocol/schema-types.js';
import { long, object, text } from './common.js';
import { mergeHiveNdv } from './hive-ndv.js';
import { mergeHiveKll } from './hive-kll.js';

export type StatisticsSample = { index: number; partName: string; stat: StructValue };
type Point = { index: number; value: bigint | number; original: unknown };

function decimalNumber(value: unknown): number | undefined {
  if (!value || typeof value !== 'object') return undefined;
  const decimal = object(value);
  if (!(decimal.unscaled instanceof Uint8Array) || !decimal.unscaled.length || decimal.unscaled.length > 32) return undefined;
  const bytes = Buffer.from(decimal.unscaled);
  let unscaled = BigInt('0x' + bytes.toString('hex'));
  if (bytes[0]! & 0x80) unscaled -= 1n << BigInt(bytes.length * 8);
  const result = Number(unscaled.toString() + 'e' + String(-Number(decimal.scale ?? 0)));
  return Number.isFinite(result) ? result : undefined;
}

function decimalValue(value: number): StructValue {
  const [mantissa = '0', exponent = '0'] = String(value).toLowerCase().split('e');
  const normalized = mantissa.includes('.') ? mantissa : mantissa + '.0';
  const [whole = '0', fraction = ''] = normalized.split('.');
  const unscaled = BigInt(whole + fraction);
  let bytes = 1;
  while (unscaled < -(1n << BigInt(bytes * 8 - 1)) || unscaled >= 1n << BigInt(bytes * 8 - 1)) bytes++;
  const unsigned = BigInt.asUintN(bytes * 8, unscaled).toString(16).padStart(bytes * 2, '0');
  return { unscaled: Buffer.from(unsigned, 'hex'), scale: fraction.length - Number(exponent) };
}

function point(index: number, original: unknown, kind: string, field: string): Point | undefined {
  let value: bigint | number | undefined;
  if (field === 'avgColLen' || kind === 'doubleStats') value = typeof original === 'number' ? original : undefined;
  else if (kind === 'decimalStats') value = decimalNumber(original);
  else if (typeof original === 'bigint' || typeof original === 'number') value = long(original);
  else if (original && typeof original === 'object') {
    const wrapped = object(original);
    const raw = wrapped.daysSinceEpoch ?? wrapped.secondsSinceEpoch;
    if (raw !== undefined) value = long(raw);
  }
  return value === undefined || typeof value === 'number' && !Number.isFinite(value) ? undefined : { index, value, original };
}

const maximumLong = (1n << 63n) - 1n;
function clamp(value: bigint): bigint {
  return value > maximumLong ? maximumLong : value < -maximumLong - 1n ? -maximumLong - 1n : value;
}

function extrapolate(points: Point[], minimum: boolean, lastIndex: number, java = false): unknown {
  if (!points.length) return undefined;
  const ordered = [...points].sort((a, b) => a.value < b.value ? -1 : a.value > b.value ? 1 : 0);
  const low = ordered[0]!, high = ordered[ordered.length - 1]!;
  if (low.value === high.value || low.index === high.index) return low.original;
  const forward = low.index < high.index;
  const distance = forward ? high.index - low.index : low.index - high.index;
  if (typeof low.value === 'bigint' && typeof high.value === 'bigint') {
    const delta = high.value - low.value;
    const numerator = minimum ? forward ? high.index : lastIndex - high.index
      : forward ? lastIndex - low.index : low.index;
    const result = clamp(java
      ? ((minimum ? high.value : low.value) * BigInt(distance * 2) +
          (minimum ? -delta : delta) * BigInt(numerator * 2)) / BigInt(distance * 2)
      : minimum ? high.value - delta * BigInt(numerator) / BigInt(distance)
        : low.value + delta * BigInt(numerator) / BigInt(distance));
    if (typeof low.original === 'object') {
      const wrapped = object(low.original);
      if ('daysSinceEpoch' in wrapped) return { daysSinceEpoch: result };
      if ('secondsSinceEpoch' in wrapped) return { secondsSinceEpoch: result };
    }
    return result;
  }
  const a = Number(low.value), b = Number(high.value);
  const result = minimum
    ? b - (b - a) * (forward ? high.index : lastIndex - high.index) / distance
    : a + (b - a) * (forward ? lastIndex - low.index : low.index) / distance;
  return typeof low.original === 'object' ? decimalValue(result) : result;
}

function aggregateWithSketches(
  merged: StructValue, samples: StatisticsSample[], partitionCount: number, config: Record<string, string>,
): StructValue {
  const union = object(merged.statsData), kind = Object.keys(union)[0];
  if (!kind) return merged;
  const data = { ...object(union[kind]) };
  const values = samples.map(sample => ({ ...sample, data: object(object(sample.stat.statsData)[kind]) }));
  const numeric = ['longStats', 'doubleStats', 'dateStats', 'timestampStats', 'decimalStats'].includes(kind);
  const ndvEnabled = text(config['metastore.stats.fetch.bitvector'] ?? config['hive.stats.fetch.bitvector']).toLowerCase() === 'true';
  const kllEnabled = text(config['metastore.stats.fetch.kll'] ?? config['hive.stats.fetch.kll']).toLowerCase() === 'true';
  const ndv = ndvEnabled && (numeric || kind === 'stringStats')
    ? mergeHiveNdv(values.map(value => value.data.bitVectors), true) : undefined;
  const histogram = kllEnabled && numeric ? mergeHiveKll(values.map(value => value.data.histogram)) : undefined;
  delete data.bitVectors;
  delete data.histogram;

  const useDensity = text(config['metastore.stats.ndv.densityfunction'] ?? config['hive.metastore.stats.ndv.densityfunction']).toLowerCase() === 'true';
  const tuner = Number(text(config['metastore.stats.ndv.tuner']) || text(config['hive.metastore.stats.ndv.tuner']) || '0');
  if (kind !== 'booleanStats' && kind !== 'binaryStats') {
    if (values.length === partitionCount || values.length < 2) {
      if (ndv) { data.numDVs = ndv.estimate; data.bitVectors = ndv.bytes; }
      else if (numeric && data.numDVs !== undefined) {
        const lower = values.reduce((n, v) => n > long(v.data.numDVs) ? n : long(v.data.numDVs), 0n);
        const upper = values.reduce((n, v) => n + long(v.data.numDVs), 0n);
        let estimate = lower;
        if (useDensity) {
          const density = densityEstimate(kind, data, values.map(v => v.data), true);
          if (density !== undefined) estimate = density < lower ? lower : density > upper ? upper : density;
          else {
            const low = point(0, data.lowValue, kind, 'lowValue')?.value;
            const high = point(0, data.highValue, kind, 'highValue')?.value;
            const range = low === undefined || high === undefined ? NaN : Number(high) - Number(low) + 1;
            if (Number.isFinite(range)) {
              const span = BigInt(Math.trunc(range));
              estimate = span < BigInt(partitionCount) ? span : BigInt(partitionCount);
              if (estimate < lower) estimate = lower;
              if (estimate > upper) estimate = upper;
            }
          }
        } else if (tuner > 0 && tuner <= 1) {
          estimate = BigInt(Math.trunc(Number(lower) + Number(upper - lower) * tuner));
        }
        data.numDVs = estimate;
      }
    } else {
      type Group = { index: number; last: number; size: number; data: StructValue; sketches: unknown[] };
      const groups: Group[] = [];
      const ordered = [...values].sort((a, b) => a.partName < b.partName ? -1 : a.partName > b.partName ? 1 : 0);
      for (const value of ordered) {
        const previous = groups[groups.length - 1];
        if (!ndv || !previous || previous.last + 1 !== value.index) {
          groups.push({ index: value.index, last: value.index, size: 1, data: { ...value.data }, sketches: [value.data.bitVectors] });
          continue;
        }
        previous.last = value.index;
        previous.size++;
        previous.sketches.push(value.data.bitVectors);
        for (const field of ['lowValue', 'highValue', 'maxColLen', 'avgColLen']) {
          const a = point(0, previous.data[field], field === 'maxColLen' ? 'longStats' : kind, field);
          const b = point(0, value.data[field], field === 'maxColLen' ? 'longStats' : kind, field);
          if (b && (!a || (field === 'lowValue' ? b.value < a.value : b.value > a.value))) previous.data[field] = value.data[field];
        }
        previous.data.numNulls = long(previous.data.numNulls) + long(value.data.numNulls);
      }
      for (const group of groups) {
        if (ndv) group.data.numDVs = mergeHiveNdv(group.sketches, true)!.estimate;
        group.index = (group.index + group.last) / 2;
      }
      for (const field of ['lowValue', 'highValue', 'maxColLen', 'avgColLen', 'numDVs']) {
        if (data[field] === undefined) continue;
        const fieldKind = field === 'numDVs' || field === 'maxColLen' ? 'longStats' : kind;
        const values = new Map(groups.map(group => [group, point(group.index, group.data[field], fieldKind, field)]));
        const points = [...values.values()].filter(value => value !== undefined);
        if (points.length !== groups.length) continue;
        // Hive sorts one list again for every field, so equal values keep the order that the field before gave them.
        groups.sort((a, b) => {
          const x = values.get(a)!.value, y = values.get(b)!.value;
          return x < y ? -1 : x > y ? 1 : 0;
        });
        data[field] = extrapolate(groups.map(group => values.get(group)!), field === 'lowValue', partitionCount, true);
      }
      data.numNulls = values.reduce((n, value) => n + long(value.data.numNulls), 0n) *
        BigInt(partitionCount) / BigInt(values.length);
      if (useDensity && numeric) {
        const density = densityEstimate(kind, data, groups.map(group => group.data), true);
        if (density !== undefined) {
          const lower = groups.reduce((n, g) => n > long(g.data.numDVs) ? n : long(g.data.numDVs), 0n);
          const upper = groups.reduce((n, g) => n + long(g.data.numDVs), 0n);
          data.numDVs = density < lower ? lower : density > upper ? upper : density;
        }
      }
    }
  }
  if (kind === 'longStats') {
    const low = point(0, data.lowValue, kind, 'lowValue')?.value;
    const high = point(0, data.highValue, kind, 'highValue')?.value;
    if (typeof low === 'bigint' && typeof high === 'bigint') {
      const upper = high - low + 1n + (long(data.numNulls) > 0n ? 1n : 0n);
      if (long(data.numDVs) > upper) data.numDVs = upper;
    }
  }
  if (histogram) data.histogram = histogram;
  return { ...merged, statsData: { [kind]: data } };
}

function difference(high: Point, low: Point): number {
  return typeof high.value === 'bigint' && typeof low.value === 'bigint'
    ? Number(high.value - low.value) : Number(high.value) - Number(low.value);
}

function densityEstimate(kind: string, data: StructValue, values: StructValue[], sketches = false): bigint | undefined {
  const low = point(0, data.lowValue, kind, 'lowValue');
  const high = point(0, data.highValue, kind, 'highValue');
  if (!low || !high) return undefined;
  const densities: number[] = [];
  for (const value of values) {
    const a = point(0, value.lowValue, kind, 'lowValue');
    const b = point(0, value.highValue, kind, 'highValue');
    const ndv = long(value.numDVs);
    if (a && b && ndv > 0n) densities.push(difference(b, a) / Number(ndv));
  }
  const average = densities.reduce((sum, value) => sum + value, 0) / densities.length;
  if (!Number.isFinite(average) || average === 0) return undefined;
  // Only the calculation without sketches reads the bounds of a double column as whole numbers.
  const span = kind === 'doubleStats' && !sketches
    ? Math.trunc(Number(high.value)) - Math.trunc(Number(low.value))
    : kind === 'decimalStats' ? Math.fround(difference(high, low)) : difference(high, low);
  const estimate = Math.trunc(span / average);
  return Number.isFinite(estimate) ? BigInt(estimate) : undefined;
}

export function adjustAggregate(
  merged: StructValue, samples: StatisticsSample[], partitionCount: number, config: Record<string, string>,
): StructValue {
  if (!samples.length) return merged;
  const useSketches = text(config['metastore.stats.fetch.bitvector'] ?? config['hive.stats.fetch.bitvector']).toLowerCase() === 'true' ||
    text(config['metastore.stats.fetch.kll'] ?? config['hive.stats.fetch.kll']).toLowerCase() === 'true';
  if (useSketches) return aggregateWithSketches(merged, samples, partitionCount, config);
  const union = object(merged.statsData);
  const kind = Object.keys(union)[0];
  if (!kind) return merged;
  const data = { ...object(union[kind]) };
  const values = samples.map(sample => ({ index: sample.index, data: object(object(sample.stat.statsData)[kind]) }));
  const partial = values.length >= 2 && values.length < partitionCount;
  const fieldPoints = (field: string, fieldKind = kind): Point[] => values.flatMap(value => {
    const p = point(value.index, value.data[field], fieldKind, field);
    return p ? [p] : [];
  });
  if (partial) {
    for (const field of ['lowValue', 'highValue', 'maxColLen', 'avgColLen', 'numDVs']) {
      if (data[field] === undefined) continue;
      const points = fieldPoints(field, field === 'numDVs' || field === 'maxColLen' ? 'longStats' : kind);
      if (points.length === values.length) data[field] = extrapolate(points, field === 'lowValue', partitionCount - 1);
    }
    for (const field of ['numNulls', 'numTrues', 'numFalses']) {
      if (data[field] !== undefined) {
        const sum = values.reduce((n, value) => n + long(value.data[field]), 0n);
        data[field] = sum / BigInt(values.length) * BigInt(partitionCount);
      }
    }
  }
  if (data.numDVs !== undefined && ['longStats', 'doubleStats', 'dateStats', 'timestampStats', 'decimalStats'].includes(kind)) {
    const lower = long(data.numDVs);
    let upper = values.reduce((n, value) => n + long(value.data.numDVs), 0n);
    if (partial) upper = upper / BigInt(values.length) * BigInt(partitionCount);
    const tuner = Number(text(config['metastore.stats.ndv.tuner']) || text(config['hive.metastore.stats.ndv.tuner']) || '0');
    const useDensity = text(config['metastore.stats.ndv.densityfunction'] ?? config['hive.metastore.stats.ndv.densityfunction']).toLowerCase() === 'true';
    const density = useDensity ? densityEstimate(kind, data, values.map(value => value.data)) : undefined;
    let ndv = lower;
    if (density !== undefined) ndv = density < lower ? lower : density > upper ? upper : density;
    else if (Number.isFinite(tuner) && tuner > 0 && tuner <= 1) ndv = BigInt(Math.trunc(Number(lower) + Number(upper - lower) * tuner));
    const low = point(0, data.lowValue, kind, 'lowValue')?.value;
    const high = point(0, data.highValue, kind, 'highValue')?.value;
    if (typeof low === 'bigint' && typeof high === 'bigint' && ndv > high - low + 1n) ndv = high - low + 1n;
    data.numDVs = ndv;
  }
  return { ...merged, statsData: { [kind]: data } };
}
