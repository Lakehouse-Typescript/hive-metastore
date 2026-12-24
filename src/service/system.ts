import { randomUUID } from 'node:crypto';
import type { StructValue } from '../protocol/schema-types.js';
import { recordAcidWrite } from './acid.js';
import {
  array, fail, integer, key, long, object, register, type Registry, seconds, type ServiceContext, text,
} from './common.js';
import { propertyExpression, propertyPredicate, propertyText } from './property-expression.js';
import { partitionName } from './warehouse.js';

const metaConf = [
  ['metastore.try.direct.sql', 'hive.metastore.try.direct.sql', 'true'],
  ['metastore.try.direct.sql.ddl', 'hive.metastore.try.direct.sql.ddl', 'true'],
  ['metastore.client.socket.timeout', 'hive.metastore.client.socket.timeout', '600'],
  ['metastore.partition.name.whitelist.pattern', 'hive.metastore.partition.name.whitelist.pattern', ''],
  ['metastore.partition.order.expr', 'hive.metastore.partition.order.expr', '"PART_NAME" asc'],
  ['metastore.client.capability.check', 'hive.metastore.client.capability.check', 'true'],
  ['metastore.max.event.response', 'hive.metastore.max.event.response', '1000000'],
  ['metastore.disallow.incompatible.col.type.changes', 'hive.metastore.disallow.incompatible.col.type.changes', 'false'],
  ['metastore.expression.proxy', 'hive.metastore.expression.proxy', 'org.apache.hadoop.hive.ql.optimizer.ppr.PartitionExpressionForMetastore'],
  ['metastore.scheduled.queries.enabled', 'hive.metastore.scheduled.queries.enabled', 'true'],
  ['metastore.scheduled.queries.execution.timeout', 'hive.metastore.scheduled.queries.progress.timeout', '120'],
  ['metastore.scheduled.queries.autodisable.count', 'metastore.scheduled.queries.autodisable.count', '0'],
  ['metastore.scheduled.queries.skip.opportunities.after.failures', 'metastore.scheduled.queries.skip.opportunities.after.failures', '0'],
];

function confEntry(name: string): string[] {
  return metaConf.find(entry => entry[0] === name || entry[1] === name) ??
    fail('MetaException', 'Invalid configuration key ' + name);
}

function safeConfig(name: string): boolean {
  return /^(hive|hdfs|mapred|metastore)[._]/i.test(name) &&
    !/(password|passwd|secret|credential|token|private|keytab|access[._-]?key)/i.test(name);
}

export async function initializeSystem(ctx: ServiceContext): Promise<void> {
  const address = key('system', '', '', '', 'uuid');
  if (!await ctx.tx.get(address)) await ctx.tx.put(address, { value: randomUUID() });
}

async function* notifications(ctx: ServiceContext, after: bigint): AsyncGenerator<StructValue> {
  const scope = { kind: 'notification', catalog: '', database: '', table: '' };
  let cursor = after > 0n ? after.toString().padStart(20, '0') : '';
  for (;;) {
    const rows = await ctx.listAfter<StructValue>(scope, cursor, 256);
    if (!rows.length) return;
    for (const row of rows) yield row.value;
    cursor = rows[rows.length - 1]!.key.key;
  }
}

/** Deletes notification events past their time to live. Returns whether more of them remain. */
export async function pruneNotifications(ctx: ServiceContext, limit = 500): Promise<boolean> {
  const name = 'metastore.event.db.listener.timetolive';
  const configured = ctx.config(name);
  const lifetime = configured === undefined ? 86400 : seconds(configured);
  if (lifetime === undefined) return fail('MetaException', 'Invalid value for ' + name + ': ' + configured);
  const cutoff = Date.now() / 1000 - lifetime;
  const scope = { kind: 'notification', catalog: '', database: '', table: '' };
  const expired = (row: { value: StructValue } | undefined) => row && integer(row.value.eventTime) < cutoff;
  if (!expired((await ctx.listAfter<StructValue>(scope, '', 1))[0])) return false;
  const rows = await ctx.listAfter<StructValue>(scope, '', limit);
  for (const row of rows) {
    if (!expired(row)) return false;
    await ctx.tx.delete(row.key);
  }
  return rows.length === limit;
}

function matchesEvent(event: StructValue, req: StructValue, count: boolean, defaultCatalog: string): boolean {
  const id = long(event.eventId);
  if (id <= long(count ? req.fromEventId : req.lastEvent)) return false;
  if (count && req.toEventId !== undefined && id > long(req.toEventId)) return false;
  const cat = text(req.catName, count ? defaultCatalog : '').toLowerCase(), db = text(req.dbName).toLowerCase();
  if (cat && text(event.catName).toLowerCase() !== cat && !(count && !event.catName)) return false;
  if (db && !(count && db === '*') && text(event.dbName).toLowerCase() !== db && !(count && !event.dbName)) return false;
  const tables = array<string>(req.tableNames).map(n => n.toLowerCase());
  if (tables.length && !tables.includes(text(event.tableName).toLowerCase())) return false;
  const include = array<string>(req.eventTypeList), exclude = array<string>(req.eventTypeSkipList);
  return (!include.length || include.includes(text(event.eventType))) && !exclude.includes(text(event.eventType));
}

async function listenerEvent(
  ctx: ServiceContext, req: StructValue, values: string[], type: 'INSERT' | 'RELOAD', data: StructValue,
): Promise<bigint> {
  const [catalog, db] = ctx.address(req.catName, req.dbName);
  const name = ctx.table(req.tableName);
  const table = await ctx.requireTable(catalog, db, name);
  let partition: StructValue | undefined;
  if (array(table.partitionKeys).length && (type === 'INSERT' || values.length)) {
    const part = partitionName(array<StructValue>(table.partitionKeys), values);
    partition = await ctx.tx.get<StructValue>(key('partition', catalog, db, name, part)) ??
      fail('NoSuchObjectException', 'Partition ' + part + ' does not exist');
  }
  return ctx.event(type, catalog, db, name, { tableObj: table, partitionObj: partition, ...data });
}

async function writeNotification(ctx: ServiceContext, req: StructValue, catalogName?: unknown): Promise<void> {
  const [catalog, db] = ctx.address(catalogName, req.db);
  const name = ctx.table(req.table);
  const table = await ctx.requireTable(catalog, db, name);
  const values = array<string>(req.partitionVals);
  let part = '';
  if (array(table.partitionKeys).length) {
    part = partitionName(array<StructValue>(table.partitionKeys), values);
  }
  const info = object(req.fileInfo), subdirs = array<string>(info.subDirectoryList);
  const files = array<string>(info.filesAdded).map((file, index) => file + '###' + (subdirs[index] ?? ''));
  await recordAcidWrite(ctx, catalog, db, name, part, long(req.txnId), long(req.writeId), files);
}

function propertyMap(input: string): [string, string] {
  const parts = input.split(/(?<!\\)\./);
  if (!input || parts.some(p => !p)) fail('MetaException', 'Invalid property name');
  const count = Math.min(3, parts.length - 1);
  return [parts.slice(0, count).join('.'), parts.slice(count).join('.')];
}

export function registerSystem(registry: Registry): void {
  register(registry, ['getName', 'getVersion', 'getStatus', 'getStatusDetails', 'getCounters', 'getCounter', 'aliveSince'], false,
    (ctx, args) => {
      switch (ctx.method) {
        case 'getName': return 'Hive Metastore';
        case 'getVersion': return '4.1.0';
        case 'getStatus': return 2;
        case 'getStatusDetails': return '';
        case 'aliveSince': return ctx.settings.startedAt;
        case 'getCounters': return Object.fromEntries(ctx.settings.counters);
        default: return ctx.settings.counters.get(text(args[0])) ?? 0n;
      }
    });
  register(registry, ['getMetaConf', 'setMetaConf', 'getOption', 'setOption', 'getOptions', 'get_config_value'], false,
    (ctx, args) => {
      const name = text(args[0]);
      if (ctx.method === 'get_config_value') {
        if (!safeConfig(name)) fail('ConfigValSecurityException', 'Configuration key cannot be accessed');
        if (!Object.hasOwn(ctx.settings.config, name) && /^(hive\.)?metastore\.warehouse\.dir$/.test(name)) {
          return ctx.settings.warehouse;
        }
        return ctx.settings.config[name] ?? text(args[1]);
      }
      if (ctx.method === 'getOptions') {
        return Object.fromEntries(Object.entries(ctx.settings.config).filter(([key]) => safeConfig(key)));
      }
      const entry = confEntry(name);
      const canonical = entry[0]!;
      if (ctx.method === 'getMetaConf' || ctx.method === 'getOption') {
        return ctx.settings.config[name] ?? ctx.settings.config[canonical] ?? entry[2] ?? '';
      }
      const value = text(args[1]);
      if (entry[2] === 'true' && !/^(true|false)$/i.test(value) ||
          canonical.endsWith('socket.timeout') && !/^\d+(ms|s|m|h|d)?$/.test(value)) {
        fail('MetaException', 'Invalid configuration value for ' + name);
      }
      ctx.settings.config[canonical] = value;
      ctx.settings.config[entry[1]!] = value;
    });
  register(registry, ['reinitialize', 'flushCache'], false, () => undefined);
  register(registry, ['shutdown'], false, () => fail('MetaException', 'Remote shutdown is disabled'));
  register(registry, ['get_metastore_db_uuid'], false, async ctx => {
    const value = await ctx.tx.get<StructValue>(key('system', '', '', '', 'uuid'));
    return text(value?.value);
  });
  register(registry, ['get_next_notification', 'get_notification_events_count', 'get_current_notificationEventId'], false,
    async (ctx, args) => {
      if (ctx.method === 'get_current_notificationEventId') return { eventId: await ctx.tx.currentId('notification') };
      const req = object(args[0]);
      const count = ctx.method === 'get_notification_events_count';
      const configured = Number(ctx.config('metastore.max.event.response') ?? 1_000_000);
      const cap = Number.isSafeInteger(configured) && configured > 0 ? configured : 1_000_000;
      const requested = integer(req.maxEvents);
      const max = requested > 0 ? Math.min(requested, cap) : cap;
      const countLimit = req.limit === undefined ? undefined : long(req.limit);
      const events: StructValue[] = [];
      let total = 0n;
      for await (const event of notifications(ctx, long(count ? req.fromEventId : req.lastEvent))) {
        if (!matchesEvent(event, req, count, ctx.catalog())) continue;
        if (count) {
          total++;
          if (countLimit !== undefined && total >= countLimit) break;
        } else {
          events.push(event);
          if (events.length >= max) break;
        }
      }
      if (count) return { eventsCount: countLimit !== undefined && countLimit < total ? countLimit : total };
      return { events };
    });
  register(registry, ['fire_listener_event'], true, async (ctx, args) => {
    const req = object(args[0]), data = object(req.data);
    const inserts = data.insertData ? [object(data.insertData)] : array<StructValue>(data.insertDatas);
    if (data.refreshEvent !== undefined) {
      return { eventIds: [await listenerEvent(ctx, req, array<string>(req.partitionVals), 'RELOAD', { refresh: data.refreshEvent })] };
    }
    if (!data.insertData && !data.insertDatas) fail('MetaException', 'Unsupported listener event');
    const ids: bigint[] = [];
    for (const insert of inserts) {
      if (!data.insertData && !insert.partitionVal) fail('MetaException', 'Partition values are required for bulk events');
      const directories = array<string>(insert.subDirectoryList);
      const files = array<string>(insert.filesAdded).map((file, index) => file + '###' + (directories[index] ?? ''));
      ids.push(await listenerEvent(ctx, req, array<string>(data.insertData ? req.partitionVals : insert.partitionVal), 'INSERT',
        { replace: insert.replace, files }));
    }
    return { eventIds: ids };
  });
  register(registry, ['add_write_notification_log', 'add_write_notification_log_in_batch', 'get_all_write_event_info'], true,
    async (ctx, args) => {
      const req = object(args[0]);
      if (ctx.method === 'add_write_notification_log') await writeNotification(ctx, req);
      else if (ctx.method === 'add_write_notification_log_in_batch') {
        for (const item of array<StructValue>(req.requestList)) {
          await writeNotification(ctx, { ...item, db: req.db, table: req.table }, req.catalog);
        }
      } else {
        const id = long(req.txnId).toString(), rows = [];
        for (const address of await ctx.listKeys({ kind: 'writeNotification', catalog: ctx.catalog() })) {
          if (!address.database && (JSON.parse(address.key) as string[])[0] !== id) continue;
          rows.push({ value: (await ctx.tx.get<StructValue>(address))! });
        }
        return rows.filter(({ value }) => value.txnId === long(req.txnId) &&
          (!req.dbName || req.dbName === '*' || value.database === text(req.dbName).toLowerCase()) &&
          (!req.tableName || req.tableName === '*' || value.table === text(req.tableName).toLowerCase()))
          .sort((a, b) => (text(a.value.database) + '.' + text(a.value.table))
            .localeCompare(text(b.value.database) + '.' + text(b.value.table))).map(({ value }) => {
          const { txnId: _txnId, ...info } = value;
          return info;
        });
      }
      return {};
    });
  register(registry, ['get_file_metadata', 'put_file_metadata', 'clear_file_metadata',
    'get_file_metadata_by_expr', 'cache_file_metadata'], true, async (ctx, args) => {
    const req = object(args[0]);
    if (ctx.method === 'cache_file_metadata') return { isSupported: false };
    if (ctx.method === 'get_file_metadata_by_expr') return { isSupported: false, metadata: new Map() };
    const ids = array<bigint>(req.fileIds);
    const metadata = array<Uint8Array>(req.metadata);
    if (ctx.method === 'put_file_metadata' && ids.length !== metadata.length) fail('MetaException', 'File metadata lengths differ');
    const result = new Map<bigint, Uint8Array>();
    for (let i = 0; i < ids.length; i++) {
      const id = ids[i]!, address = key('fileMetadata', '', '', '', id.toString());
      if (ctx.method === 'put_file_metadata') await ctx.tx.put(address, { value: metadata[i], type: req.type });
      else if (ctx.method === 'clear_file_metadata') await ctx.tx.delete(address);
      else {
        const value = await ctx.tx.get<{ value: Uint8Array }>(address);
        if (value) result.set(id, value.value);
      }
    }
    return ctx.method === 'get_file_metadata' ? { isSupported: true, metadata: result } : {};
  });
  register(registry, ['add_runtime_stats', 'get_runtime_stats'], true, async (ctx, args) => {
    const req = object(args[0]);
    if (ctx.method === 'add_runtime_stats') {
      const id = await ctx.tx.nextId('runtimeStat');
      await ctx.tx.put(key('runtimeStat', '', '', '', id.toString().padStart(20, '0')), {
        ...req, createTime: integer(req.createTime) || ctx.now(),
      });
      return;
    }
    const before = integer(req.maxCreateTime), max = integer(req.maxWeight, -1);
    const stats = (await ctx.tx.list<StructValue>({ kind: 'runtimeStat' })).map(row => row.value)
      .filter(stat => !before || integer(stat.createTime) < before)
      .sort((a, b) => integer(b.createTime) - integer(a.createTime));
    const result: StructValue[] = [];
    let weight = 0;
    for (const stat of stats) {
      result.push(stat);
      weight += integer(stat.weight);
      if (max >= 0 && weight >= max) break;
    }
    return result;
  });
  register(registry, ['add_replication_metrics', 'get_replication_metrics'], true, async (ctx, args) => {
    const req = object(args[0]);
    if (ctx.method === 'add_replication_metrics') {
      for (const metric of array<StructValue>(req.replicationMetricList)) {
        const address = key('replicationMetric', '', '', '', long(metric.scheduledExecutionId).toString());
        const old = await ctx.tx.get<StructValue>(address);
        await ctx.tx.put(address, old ? { ...old, ...metric } : metric);
      }
      return;
    }
    const metrics = (await ctx.tx.list<StructValue>({ kind: 'replicationMetric' })).map(row => row.value)
      .filter(metric => req.policy !== undefined ? metric.policy === req.policy :
        req.scheduledExecutionId !== undefined && metric.scheduledExecutionId === req.scheduledExecutionId)
      .sort((a, b) => long(a.scheduledExecutionId) > long(b.scheduledExecutionId) ? -1 : 1);
    return { replicationMetricList: metrics };
  });
  register(registry, ['set_properties', 'get_properties'], true, async (ctx, args) => {
    const req = object(args[0]);
    if (req.nameSpace !== 'hms') fail('NoSuchObjectException', 'Unknown property namespace');
    if (ctx.method === 'set_properties') {
      for (const [name, value] of Object.entries(object(req.propertyMap))) {
        const [map, property] = propertyMap(name);
        const address = key('property', 'hms', '', '', map);
        const properties = await ctx.tx.get<StructValue>(address) ?? {};
        if (value == null) delete properties[property];
        else Object.defineProperty(properties, property, { value, enumerable: true, writable: true, configurable: true });
        await ctx.tx.put(address, properties);
      }
      return true;
    }
    const predicate = propertyPredicate(text(req.mapPredicate));
    const select = array<string>(req.mapSelection);
    const properties: Record<string, StructValue> = Object.create(null) as Record<string, StructValue>;
    for (const row of await ctx.tx.list<StructValue>({ kind: 'property', catalog: 'hms' })) {
      if (!row.key.key.startsWith(text(req.mapPrefix))) continue;
      if (!predicate(row.value)) continue;
      const entries: Array<[string, unknown]> = [];
      for (const name of select) {
        if (Object.hasOwn(row.value, name)) {
          entries.push([name, row.value[name]]);
          continue;
        }
        try {
          const value = propertyExpression(name)(row.value);
          if (value instanceof Map) {
            for (const [k, v] of value) if (v != null) entries.push([propertyText(k), propertyText(v)]);
          }
        } catch {
          // Hive ignores an invalid projection and continues with the remaining fields.
        }
      }
      const projected = select.length ? Object.fromEntries(entries) : row.value;
      if (Object.keys(projected).length) properties[row.key.key || 'hms'] = projected;
    }
    return { properties };
  });
}
