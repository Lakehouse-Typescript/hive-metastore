import type { StructValue } from '../protocol/schema-types.js';
import {
  array, fail, key, long, object, register, type Registry, type ServiceContext, text,
} from './common.js';
import { partitionName, partitionSpec } from './warehouse.js';
import { adjustAggregate, type StatisticsSample } from './statistics-aggregate.js';
import { mergeHiveNdv } from './hive-ndv.js';
import { mergeHiveKll } from './hive-kll.js';

function statsKey(catalog: string, db: string, table: string, part: string, engine: string) {
  return key(part ? 'partitionStats' : 'tableStats', catalog, db, table, part || engine);
}

function accuracy(parameters: StructValue): StructValue {
  const raw = text(parameters.COLUMN_STATS_ACCURATE);
  if (!raw) return {};
  try {
    const value: unknown = JSON.parse(raw);
    if (value && typeof value === 'object' && !Array.isArray(value)) return value as StructValue;
    if (value === true) return { BASIC_STATS: 'true' };
  } catch {
    if (raw.toLowerCase() === 'true') return { BASIC_STATS: 'true' };
  }
  return {};
}

function accurateColumns(parameters: StructValue): StructValue {
  const columns = accuracy(parameters).COLUMN_STATS;
  return columns && typeof columns === 'object' && !Array.isArray(columns) ? columns as StructValue : {};
}

export function transactionalStats(table: StructValue): boolean {
  return text((table.parameters as StructValue | undefined)?.transactional).toLowerCase() === 'true';
}

export function validStatsSnapshot(entity: StructValue, snapshot: unknown, writer = false): boolean {
  const writeId = long(entity.writeId, -1n);
  if (writeId < 1n) return true;
  const params = entity.parameters ? object(entity.parameters) : {};
  const basic = accuracy(params).BASIC_STATS;
  if (!writer && basic !== true && text(basic).toLowerCase() !== 'true') return false;
  if (typeof snapshot !== 'string') return false;
  const fields = snapshot.split(':');
  if (fields.length < 3 || !/^\d+$/.test(fields[1] ?? '') || !/^\d+$/.test(fields[2] ?? '')) {
    return fail('MetaException', 'Invalid write id snapshot');
  }
  if (writeId > BigInt(fields[1]!)) return false;
  for (const [index, field] of fields.slice(3, 5).entries()) {
    if (!field) continue;
    for (const id of field.split(',')) {
      if (!/^\d+$/.test(id)) return fail('MetaException', 'Invalid write id snapshot');
      if (BigInt(id) === writeId) return writer && index === 1;
    }
  }
  return true;
}

export function statsWithSnapshot(
  stats: StructValue | undefined, entity: StructValue, table: StructValue, snapshot: unknown, enabled = true,
): StructValue | undefined {
  if (!stats) return undefined;
  const result = { ...stats };
  delete result.isStatsCompliant;
  if (typeof snapshot === 'string') {
    result.isStatsCompliant = !transactionalStats(table) || enabled && validStatsSnapshot(entity, snapshot);
  }
  return result;
}

export function tableAtSnapshot(table: StructValue, snapshot: unknown, enabled: boolean): StructValue {
  if (typeof snapshot !== 'string' || !transactionalStats(table)) return table;
  const result = { ...table };
  if (!enabled || !array(table.partitionKeys).length) {
    const compliant = enabled && validStatsSnapshot(table, snapshot);
    if (enabled) result.isStatsCompliant = compliant;
    if (!compliant) {
      const parameters = table.parameters ? { ...object(table.parameters) } : {};
      delete parameters.COLUMN_STATS_ACCURATE;
      result.parameters = parameters;
    }
  }
  return result;
}

export function withoutColumnStatistics(parameters: unknown): StructValue {
  const result = parameters ? { ...object(parameters) } : {};
  const state = { ...accuracy(result) };
  delete state.COLUMN_STATS;
  if (Object.keys(state).length) result.COLUMN_STATS_ACCURATE = JSON.stringify(state);
  else delete result.COLUMN_STATS_ACCURATE;
  return result;
}

async function updateAccuracy(
  ctx: ServiceContext, catalog: string, db: string, table: string, part: string,
  add: string[], remove: string[] = [],
): Promise<void> {
  const address = key(part ? 'partition' : 'table', catalog, db, table, part);
  const value = await ctx.tx.get<StructValue>(address);
  if (!value) return;
  const parameters = value.parameters ? { ...object(value.parameters) } : {};
  const state = accuracy(parameters);
  const columns = { ...accurateColumns(parameters) };
  for (const name of remove) delete columns[name.toLowerCase()];
  for (const name of add) columns[name.toLowerCase()] = 'true';
  if (Object.keys(columns).length) state.COLUMN_STATS = columns;
  else delete state.COLUMN_STATS;
  if (Object.keys(state).length) parameters.COLUMN_STATS_ACCURATE = JSON.stringify(state);
  else delete parameters.COLUMN_STATS_ACCURATE;
  await ctx.tx.put(address, { ...value, parameters });
}

async function partName(ctx: ServiceContext, catalog: string, db: string, table: string, input: unknown): Promise<string> {
  const name = text(input);
  if (!name) return '';
  const tbl = await ctx.requireTable(catalog, db, table);
  const spec = partitionSpec(name);
  const values = array<StructValue>(tbl.partitionKeys).map(field => spec[text(field.name).toLowerCase()]);
  if (values.some(v => v === undefined)) fail('InvalidObjectException', 'Invalid partition ' + name);
  const normalized = partitionName(array<StructValue>(tbl.partitionKeys), values as string[]);
  if (!await ctx.tx.get(key('partition', catalog, db, table, normalized))) {
    fail('NoSuchObjectException', 'Partition ' + normalized + ' does not exist');
  }
  return normalized;
}

export async function readStats(
  ctx: ServiceContext, catalog: string, db: string, table: string, part: string, engine: string,
): Promise<StructValue | undefined> {
  const stored = await ctx.tx.get<StructValue>(statsKey(catalog, db, table, part, engine));
  if (!part) return stored;
  return stored && Object.hasOwn(stored, engine) ? object(stored[engine]) : undefined;
}

export async function readAccurateStats(
  ctx: ServiceContext, catalog: string, db: string, table: string, part: string, engine: string, parameters: unknown,
): Promise<StructValue | undefined> {
  const columns = new Set(Object.keys(accurateColumns(parameters ? object(parameters) : {})));
  if (!columns.size) return undefined;
  const stats = await readStats(ctx, catalog, db, table, part, engine);
  const selected = array<StructValue>(stats?.statsObj)
    .filter(stat => columns.has(text(stat.colName).toLowerCase()))
    .map(stat => statisticsForResponse(stat, ctx.settings.config));
  return stats && selected.length ? { ...stats, statsObj: selected } : undefined;
}

export async function reconcileStatistics(
  ctx: ServiceContext, catalog: string, db: string, table: string, part: string, fields: unknown,
): Promise<void> {
  const types = new Map(array<StructValue>(fields).map(field =>
    [text(field.name).toLowerCase(), text(field.type).toLowerCase()]));
  const rows = part
    ? await ctx.tx.list<StructValue>({ kind: 'partitionStats', catalog, database: db, table, key: part })
    : await ctx.tx.list<StructValue>({ kind: 'tableStats', catalog, database: db, table });
  const removed = new Set<string>(), retained = new Set<string>();
  const filter = (stats: StructValue): StructValue | undefined => {
    const previous = array<StructValue>(stats.statsObj);
    const current = previous.filter(stat => {
      const name = text(stat.colName).toLowerCase();
      const valid = types.has(name) && types.get(name) === text(stat.colType).toLowerCase();
      (valid ? retained : removed).add(name);
      return valid;
    });
    return current.length ? { ...stats, statsObj: current } : undefined;
  };
  for (const row of rows) {
    if (!part) {
      const value = filter(row.value);
      if (value) await ctx.tx.put(row.key, value);
      else await ctx.tx.delete(row.key);
    } else {
      const engines: StructValue = {};
      for (const [engine, stats] of Object.entries(row.value)) {
        const value = filter(object(stats));
        if (value) engines[engine] = value;
      }
      if (Object.keys(engines).length) await ctx.tx.put(row.key, engines);
      else await ctx.tx.delete(row.key);
    }
  }
  const stale = [...removed].filter(name => !retained.has(name));
  if (stale.length) await updateAccuracy(ctx, catalog, db, table, part, [], stale);
}

async function writeStats(
  ctx: ServiceContext, input: StructValue, engineOverride?: string, merge = false, writeContext?: StructValue,
): Promise<void> {
  const desc = object(input.statsDesc);
  const [catalog, db] = ctx.address(desc.catName, desc.dbName);
  const table = ctx.table(desc.tableName);
  const tbl = await ctx.requireTable(catalog, db, table);
  const part = desc.isTblLevel ? '' : await partName(ctx, catalog, db, table, desc.partName);
  if (!desc.isTblLevel && !part) fail('InvalidObjectException', 'Partition name is required');
  const engine = engineOverride || text(input.engine) || 'hive';
  const address = statsKey(catalog, db, table, part, engine);
  const old = await readStats(ctx, catalog, db, table, part, engine);
  const target = part ? await ctx.tx.get<StructValue>(key('partition', catalog, db, table, part)) : tbl;
  const transactional = transactionalStats(tbl);
  const enabled = text(ctx.settings.config['hive.txn.stats.enabled'], 'true').toLowerCase() !== 'false';
  const snapshot = writeContext?.validWriteIdList;
  const writeId = long(writeContext?.writeId, -1n);
  const parameters = target?.parameters ? object(target.parameters) : {};
  const basic = accuracy(parameters).BASIC_STATS;
  if (transactional && enabled && (basic === true || text(basic).toLowerCase() === 'true') &&
      (typeof snapshot !== 'string' || writeId < 1n)) {
    fail('MetaException', 'A transactional statistics update requires a write id and valid write id list');
  }
  const invalidate = transactional && (!enabled || !validStatsSnapshot(target ?? tbl, snapshot, true));
  const updateState = async (forceInvalid = false): Promise<void> => {
    if (!transactional) return;
    const targetKey = key(part ? 'partition' : 'table', catalog, db, table, part);
    const current = await ctx.tx.get<StructValue>(targetKey);
    if (!current) return;
    const params = current.parameters ? { ...object(current.parameters) } : {};
    if (invalidate || forceInvalid) delete params.COLUMN_STATS_ACCURATE;
    await ctx.tx.put(targetKey, { ...current, parameters: params, ...(enabled ? { writeId } : {}) });
  };
  if (merge && old && transactional && typeof snapshot === 'string' && !validStatsSnapshot(target ?? tbl, snapshot)) {
    await updateState(true);
    return;
  }
  const fields = array<StructValue>(object(target?.sd ?? tbl.sd).cols);
  const valid = new Set(fields.map(f => text(f.name).toLowerCase()));
  const byName = new Map(array<StructValue>(old?.statsObj).map(s => [text(s.colName).toLowerCase(), s]));
  const accurate = accurateColumns(target?.parameters ? object(target.parameters) : {});
  const updated: string[] = [];
  for (const stat of array<StructValue>(input.statsObj)) {
    const name = text(stat.colName).toLowerCase();
    if (!valid.has(name)) fail('InvalidObjectException', 'Unknown statistics column ' + name);
    if (merge && (old?.isStatsCompliant === false || !Object.hasOwn(accurate, name))) continue;
    const next = { ...stat, colName: name };
    const previous = byName.get(name);
    byName.set(name, merge && previous ? mergeStat(next, previous) : next);
    updated.push(name);
  }
  if (!updated.length) return;
  const value: StructValue = {
    ...input, engine, statsDesc: { ...desc, catName: catalog, dbName: db, tableName: table, ...(part ? { partName: part } : {}) },
    statsObj: [...byName.values()],
  };
  delete value.isStatsCompliant;
  if (!part) await ctx.tx.put(address, value);
  else {
    const engines = await ctx.tx.get<StructValue>(address) ?? {};
    await ctx.tx.put(address, { ...engines, [engine]: value });
  }
  await updateAccuracy(ctx, catalog, db, table, part, updated);
  await updateState();
  const changed = part ? await ctx.tx.get<StructValue>(key('partition', catalog, db, table, part)) : await ctx.requireTable(catalog, db, table);
  await ctx.event(part ? 'UPDATE_PART_COL_STAT_EVENT' : 'UPDATE_TBL_COL_STAT_EVENT', catalog, db, table, {
    statistics: { ...value, statsObj: updated.map(name => byName.get(name)!) }, writeId,
    parameters: changed?.parameters, tableObj: part ? tbl : changed, ...(part ? { partVals: array(changed?.values) } : {}),
  });
}

function statisticsForResponse(stat: StructValue, config: Record<string, string>): StructValue {
  const union = object(stat.statsData), kind = Object.keys(union)[0];
  if (!kind) return stat;
  const data = { ...object(union[kind]) };
  const bitVector = text(config['metastore.stats.fetch.bitvector'] ?? config['hive.stats.fetch.bitvector']).toLowerCase() === 'true';
  const histogram = text(config['metastore.stats.fetch.kll'] ?? config['hive.stats.fetch.kll']).toLowerCase() === 'true';
  const bits = data.bitVectors;
  const emptyBitVector = bits instanceof Uint8Array && bits.length === 2 && Buffer.from(bits).equals(Buffer.from('HL'));
  if (!bitVector || kind === 'booleanStats' || kind === 'binaryStats' || emptyBitVector) delete data.bitVectors;
  if (!histogram || data.histogram instanceof Uint8Array && !data.histogram.length) delete data.histogram;
  return { ...stat, statsData: { [kind]: data } };
}

function selectColumns(stats: StructValue | undefined, names: string[], config: Record<string, string>): StructValue[] {
  const wanted = new Set(names.map(name => name.toLowerCase()));
  return array<StructValue>(stats?.statsObj)
    .filter(s => wanted.has(text(s.colName).toLowerCase()))
    .map(stat => statisticsForResponse(stat, config));
}

function scalar(value: unknown): bigint | number | undefined {
  if (typeof value === 'bigint' || typeof value === 'number') return value;
  if (value && typeof value === 'object') {
    const v = value as StructValue;
    if (v.daysSinceEpoch !== undefined) return long(v.daysSinceEpoch);
    if (v.secondsSinceEpoch !== undefined) return long(v.secondsSinceEpoch);
    if (v.unscaled instanceof Uint8Array) {
      const bytes = Buffer.from(v.unscaled);
      if (!bytes.length) return 0n;
      let number = BigInt('0x' + bytes.toString('hex'));
      if (bytes[0]! & 0x80) number -= 1n << BigInt(bytes.length * 8);
      const scale = Number(v.scale ?? 0);
      if (Number.isInteger(scale) && scale >= -1000 && scale <= 1000) {
        return number * 10n ** BigInt(1000 - scale);
      }
    }
  }
  return undefined;
}

function mergeStat(left: StructValue, right: StructValue, sketches = true): StructValue {
  const a = object(left.statsData), b = object(right.statsData);
  const kind = Object.keys(a)[0];
  if (!kind || Object.keys(a).length !== 1 || Object.keys(b).length !== 1 || !b[kind]) {
    return fail('InvalidObjectException', 'Statistics types must match for column ' + text(left.colName));
  }
  const x = { ...object(a[kind]) }, y = object(b[kind]);
  for (const field of Object.keys(y)) {
    const value = y[field];
    if (x[field] === undefined) { x[field] = value; continue; }
    if (['numNulls', 'numTrues', 'numFalses'].includes(field)) x[field] = long(x[field]) + long(value);
    else if (['numDVs', 'maxColLen', 'avgColLen'].includes(field)) {
      const first = scalar(x[field]), second = scalar(value);
      if (first !== undefined && second !== undefined && second > first) x[field] = value;
    } else if (field === 'lowValue' || field === 'highValue') {
      const first = scalar(x[field]), second = scalar(value);
      if (first !== undefined && second !== undefined && (field === 'lowValue' ? second < first : second > first)) x[field] = value;
    }
  }
  if (sketches && object(a[kind]).bitVectors !== undefined && y.bitVectors !== undefined) {
    const merged = mergeHiveNdv([object(a[kind]).bitVectors, y.bitVectors]);
    if (merged) { x.bitVectors = merged.bytes; x.numDVs = merged.estimate; }
    else delete x.bitVectors;
  }
  if (sketches && object(a[kind]).histogram !== undefined && y.histogram !== undefined) {
    const merged = mergeHiveKll([object(a[kind]).histogram, y.histogram], true);
    if (merged) x.histogram = merged;
    else delete x.histogram;
  }
  return { ...left, statsData: { [kind]: x } };
}

function mergeStatistics(newer: StructValue, older: StructValue): StructValue {
  const previous = new Map(array<StructValue>(older.statsObj).map(stat => [text(stat.colName).toLowerCase(), stat]));
  return { ...newer, statsObj: array<StructValue>(newer.statsObj).map(stat => {
    const old = previous.get(text(stat.colName).toLowerCase());
    return old ? mergeStat(stat, old) : stat;
  }) };
}

function statisticsTarget(ctx: ServiceContext, input: StructValue): string[] {
  const desc = object(input.statsDesc);
  const [catalog, db] = ctx.address(desc.catName, desc.dbName);
  return [catalog, db, ctx.table(desc.tableName), String(Boolean(desc.isTblLevel))];
}

export function registerStatistics(registry: Registry): void {
  register(registry, ['update_table_column_statistics', 'update_partition_column_statistics',
    'update_table_column_statistics_req', 'update_partition_column_statistics_req', 'set_aggr_stats_for'], true,
    async (ctx, args) => {
      const input = object(args[0]);
      if (ctx.method.endsWith('_req') || ctx.method === 'set_aggr_stats_for') {
        const stats = array<StructValue>(input.colStats);
        const aggregate = ctx.method === 'set_aggr_stats_for';
        if (!aggregate) {
          if (stats.length !== 1 || input.needMerge === true) {
            fail('InvalidInputException', 'One statistics object is required and merging is only available for aggregate requests');
          }
          const tableLevel = object(stats[0]!.statsDesc).isTblLevel === true;
          if (tableLevel !== (ctx.method === 'update_table_column_statistics_req')) {
            fail('InvalidInputException', 'Statistics level does not match the request');
          }
          await writeStats(ctx, stats[0]!, text(input.engine), false, input);
          return { result: true };
        }
        if (!stats.length) return true;
        const target = statisticsTarget(ctx, stats[0]!);
        if (target[3] === 'true' && stats.length !== 1) {
          fail('MetaException', 'Table-level aggregate requests require one statistics object');
        }
        const grouped = new Map<string, StructValue>();
        for (const stat of stats) {
          if (JSON.stringify(statisticsTarget(ctx, stat)) !== JSON.stringify(target)) {
            fail('InvalidInputException', 'All statistics must belong to the same table and level');
          }
          const part = text(object(stat.statsDesc).partName);
          const previous = grouped.get(part);
          grouped.set(part, previous ? mergeStatistics(stat, previous) : stat);
        }
        for (const stat of grouped.values()) await writeStats(ctx, stat, text(input.engine), input.needMerge === true, input);
        return true;
      }
      if ((object(input.statsDesc).isTblLevel === true) !== (ctx.method === 'update_table_column_statistics')) {
        fail('InvalidObjectException', 'Statistics level does not match the request');
      }
      await writeStats(ctx, input);
      return true;
    });
  register(registry, ['get_table_column_statistics', 'get_partition_column_statistics',
    'get_table_statistics_req', 'get_partitions_statistics_req', 'get_aggr_stats_for'], false, async (ctx, args) => {
    const req = typeof args[0] === 'object' ? object(args[0]) : undefined;
    const [catalog, db] = ctx.address(req?.catName, req?.dbName ?? args[0]);
    const table = ctx.table(req?.tblName ?? args[1]);
    const tbl = await ctx.requireTable(catalog, db, table);
    const engine = text(req?.engine, 'hive');
    if (!req) {
      const part = ctx.method === 'get_partition_column_statistics' ? await partName(ctx, catalog, db, table, args[2]) : '';
      const col = text(part ? args[3] : args[2]);
      const stats = await readStats(ctx, catalog, db, table, part, engine);
      if (!stats) fail('NoSuchObjectException', 'Column statistics do not exist');
      const selected = selectColumns(stats, [col], ctx.settings.config);
      if (!selected.length) fail('NoSuchObjectException', 'Statistics for column ' + col + ' do not exist');
      return { ...stats, statsObj: selected };
    }
    const cols = array<string>(req.colNames);
    const snapshot = req.validWriteIdList;
    const enabled = text(ctx.settings.config['hive.txn.stats.enabled'], 'true').toLowerCase() !== 'false';
    if (ctx.method === 'get_table_statistics_req') {
      const stats = await readStats(ctx, catalog, db, table, '', engine);
      const compliant = statsWithSnapshot(stats, tbl, tbl, snapshot, enabled)?.isStatsCompliant !== false;
      return { tableStats: compliant ? selectColumns(stats, cols, ctx.settings.config) : [] };
    }
    const parts = [...new Set(array<string>(req.partNames))];
    if (ctx.method === 'get_aggr_stats_for' && typeof snapshot === 'string' && !parts.length) return undefined;
    const results: Array<[string, StructValue[]]> = [];
    const aggregates = new Map<string, StructValue>();
    const samples = new Map<string, StatisticsSample[]>();
    const requestedColumns = new Set(cols.map(col => col.toLowerCase()));
    let count = 0;
    for (const [index, part] of (cols.length ? parts : []).entries()) {
      const entity = await ctx.tx.get<StructValue>(key('partition', catalog, db, table, part));
      if (!entity) continue;
      const stats = await readStats(ctx, catalog, db, table, part, engine);
      if (typeof snapshot === 'string' && (!validStatsSnapshot(entity, snapshot) ||
          !enabled && (ctx.method === 'get_partitions_statistics_req' || transactionalStats(tbl)))) {
        if (ctx.method === 'get_aggr_stats_for') return undefined;
        continue;
      }
      const selected = selectColumns(stats, cols, ctx.settings.config);
      if (selected.length) results.push([part, selected]);
      if (selected.length === requestedColumns.size) count++;
      if (ctx.method !== 'get_aggr_stats_for') continue;
      for (const stat of selected) {
        const name = text(stat.colName);
        const old = aggregates.get(name);
        aggregates.set(name, old ? mergeStat(old, stat, false) : stat);
        const column = samples.get(name) ?? [];
        column.push({ index, partName: part, stat });
        samples.set(name, column);
      }
    }
    return ctx.method === 'get_aggr_stats_for'
      ? { colStats: [...aggregates].map(([name, stat]) =>
        adjustAggregate(stat, samples.get(name) ?? [], parts.length, ctx.settings.config)), partsFound: BigInt(count) }
      : { partStats: Object.fromEntries(results) };
  });
  register(registry, ['delete_table_column_statistics', 'delete_partition_column_statistics',
    'delete_column_statistics_req'], true, async (ctx, args) => {
    const req = ctx.method === 'delete_column_statistics_req' ? object(args[0]) : undefined;
    const [catalog, db] = ctx.address(req?.cat_name, req?.db_name ?? args[0]);
    const table = ctx.table(req?.tbl_name ?? args[1]);
    const tbl = await ctx.requireTable(catalog, db, table);
    const partition = ctx.method === 'delete_partition_column_statistics' ||
      Boolean(req && !req.tableLevel && array(tbl.partitionKeys).length);
    let names = req ? (partition ? array<string>(req.part_names) : ['']) : [partition ? text(args[2]) : ''];
    if (req && partition && !names.length) {
      names = (await ctx.tx.list({ kind: 'partition', catalog, database: db, table })).map(row => row.key.key);
    }
    const cols = req ? array<string>(req.col_names) : [text(partition ? args[3] : args[2])].filter(Boolean);
    const engine = text(req?.engine ?? (partition ? args[4] : args[3]), 'hive');
    for (const raw of names) {
      const part = raw ? await partName(ctx, catalog, db, table, raw) : '';
      const address = statsKey(catalog, db, table, part, engine);
      const stats = await readStats(ctx, catalog, db, table, part, engine);
      if (!stats) continue;
      const wanted = new Set(cols.map(c => c.toLowerCase()));
      const previous = array<StructValue>(stats.statsObj);
      const remaining = wanted.size ? previous.filter(s => !wanted.has(text(s.colName).toLowerCase())) : [];
      const removed = previous.filter(s => !remaining.includes(s)).map(s => text(s.colName).toLowerCase());
      if (!remaining.length && !part) await ctx.tx.delete(address);
      else if (!part) await ctx.tx.put(address, { ...stats, statsObj: remaining });
      else {
        const engines = await ctx.tx.get<StructValue>(address) ?? {};
        if (!remaining.length) delete engines[engine];
        else engines[engine] = { ...stats, statsObj: remaining };
        if (Object.keys(engines).length) await ctx.tx.put(address, engines);
        else await ctx.tx.delete(address);
      }
      if (removed.length) {
        const otherStats = part
          ? Object.values(await ctx.tx.get<StructValue>(address) ?? {}).map(value => object(value))
          : (await ctx.tx.list<StructValue>({ kind: 'tableStats', catalog, database: db, table })).map(row => row.value);
        const retained = new Set(otherStats.flatMap(value => array<StructValue>(value.statsObj))
          .map(stat => text(stat.colName).toLowerCase()));
        await updateAccuracy(ctx, catalog, db, table, part, [], removed.filter(name => !retained.has(name)));
        const values = part ? array((await ctx.tx.get<StructValue>(key('partition', catalog, db, table, part)))?.values) : [];
        for (const colName of removed) {
          await ctx.event(part ? 'DELETE_PART_COL_STAT_EVENT' : 'DELETE_TBL_COL_STAT_EVENT', catalog, db, table, {
            database: db, colName, ...(part ? { partName: part, partValues: values } : {}),
          });
        }
      }
    }
    return true;
  });
  register(registry, ['update_transaction_statistics'], true, async (ctx, args) => {
    const req = object(args[0]);
    for (const row of await ctx.tx.list<StructValue>({ kind: 'table' })) {
      const metadata = row.value.creationMetadata;
      if (!metadata) continue;
      const creation = object(metadata), sources = array<StructValue>(creation.sourceTables);
      let changed = false;
      const updated = sources.map(source => {
        if (!source.table || long(object(source.table).id) !== long(req.tableId)) return source;
        changed = true;
        return { ...source, insertedCount: long(source.insertedCount) + long(req.insertCount),
          updatedCount: long(source.updatedCount) + long(req.updatedCount),
          deletedCount: long(source.deletedCount) + long(req.deletedCount) };
      });
      if (changed) await ctx.tx.put(row.key, { ...row.value, creationMetadata: { ...creation, sourceTables: updated } });
    }
  });
}
