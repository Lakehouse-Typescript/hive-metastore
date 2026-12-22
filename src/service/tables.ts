import type { StructValue } from '../protocol/schema-types.js';
import {
  array, fail, integer, key, limit, matchesPattern, object, register, type Registry,
  type ServiceContext, text, writeIdSequence,
} from './common.js';
import { childLocation, withinLocation } from './warehouse.js';
import { relocateTableConstraints, storeConstraints } from './objects.js';
import { readAccurateStats, reconcileStatistics, statsWithSnapshot, tableAtSnapshot } from './statistics.js';
import { relocateTablePrivilege } from './authorization.js';
import { relocateTableLocks } from './transactions.js';
import { relocateTableCompactions } from './compactions.js';
import { compileFilter, type FilterField } from './filter.js';
import { projectMetadata } from './projection.js';

function columns(value: unknown): StructValue[] {
  return array<StructValue>(value);
}

function validateColumns(fields: StructValue[], label: string): void {
  const seen = new Set<string>();
  for (const field of fields) {
    const name = text(field.name).toLowerCase();
    if (!name || seen.has(name) || !text(field.type)) {
      fail('InvalidObjectException', 'Invalid ' + label + ' column ' + name);
    }
    seen.add(name);
  }
}

export function external(table: StructValue): boolean {
  return table.tableType === 'EXTERNAL_TABLE' ||
    text((table.parameters as StructValue | undefined)?.EXTERNAL).toUpperCase() === 'TRUE';
}

function tableLocation(database: StructValue, table: StructValue): string {
  const base = external(table)
    ? text(database.locationUri)
    : text(database.managedLocationUri) || text(database.locationUri);
  return childLocation(base, text(table.tableName));
}

export async function prepareTable(ctx: ServiceContext, input: StructValue): Promise<StructValue> {
  const [catalog, database] = ctx.address(input.catName, input.dbName);
  const name = ctx.table(input.tableName);
  const db = await ctx.requireDatabase(catalog, database);
  const table: StructValue = {
    ...input, catName: catalog, dbName: database, tableName: name,
    tableType: text(input.tableType, external(input) ? 'EXTERNAL_TABLE' : 'MANAGED_TABLE'),
    parameters: input.parameters ? { ...object(input.parameters) } : {},
    partitionKeys: array(input.partitionKeys),
  };
  if (!input.sd) fail('InvalidObjectException', 'A storage descriptor is required');
  const sd = { ...object(input.sd) };
  validateColumns(columns(sd.cols), 'table');
  validateColumns(columns(table.partitionKeys), 'partition');
  if (table.tableType !== 'VIRTUAL_VIEW') {
    sd.location = text(sd.location) || tableLocation(db, table);
  }
  table.sd = sd;
  return table;
}

export async function createTable(ctx: ServiceContext, input: StructValue, constraints?: StructValue): Promise<StructValue> {
  const table = await prepareTable(ctx, input);
  const catalog = text(table.catName);
  const database = text(table.dbName);
  const name = text(table.tableName);
  const address = key('table', catalog, database, name);
  if (await ctx.tx.get(address)) fail('AlreadyExistsException', 'Table ' + database + '.' + name + ' already exists');
  const sd = object(table.sd);
  if (table.tableType !== 'VIRTUAL_VIEW' && text(sd.location)) await ctx.mkdir(text(sd.location));
  const time = ctx.now();
  table.createTime = time;
  table.id = await ctx.tx.nextId('table');
  const params = object(table.parameters);
  params.transient_lastDdlTime ??= String(time);
  table.parameters = params;
  await ctx.tx.put(address, table);
  if (constraints) await storeConstraints(ctx, catalog, database, name, constraints);
  await ctx.event('CREATE_TABLE', catalog, database, name, { tableObj: table });
  return table;
}

export async function dropTable(
  ctx: ServiceContext, catalog: string, database: string, name: string, deleteData: boolean,
): Promise<void> {
  const table = await ctx.requireTable(catalog, database, name);
  const params = table.parameters ? object(table.parameters) : {};
  const purge = text(params['external.table.purge']).toUpperCase() === 'TRUE';
  if (deleteData && table.tableType !== 'VIRTUAL_VIEW' && (!external(table) || purge)) {
    const location = text(object(table.sd).location);
    const partitions = await ctx.tx.list<StructValue>({ kind: 'partition', catalog, database, table: name });
    const extraLocations = new Set<string>();
    for (const { value: part } of partitions) {
      const parameters = part.parameters ? object(part.parameters) : {};
      const archived = text(parameters.is_archived).toLowerCase() === 'true';
      const partLocation = archived ? text(parameters.original_location) : part.sd ? text(object(part.sd).location) : '';
      if (archived && !partLocation) fail('MetaException', 'Archived partition has no original location');
      if (!partLocation || withinLocation(location, partLocation)) continue;
      if (withinLocation(partLocation, location)) fail('MetaException', 'Partition location contains the table location');
      extraLocations.add(partLocation);
    }
    for (const partLocation of extraLocations) await ctx.effect('delete', partLocation);
    await ctx.effect('delete', location);
  }
  await ctx.tx.delete({ catalog, database, table: name });
  await ctx.event('DROP_TABLE', catalog, database, name, { tableObj: table });
}

async function alterTable(
  ctx: ServiceContext, catalog: string, database: string, name: string, input: StructValue,
  cascade: boolean, expectedKey?: string, expectedValue?: string,
): Promise<void> {
  const old = await ctx.requireTable(catalog, database, name);
  if (expectedKey && expectedValue !== undefined) {
    if (typeof (input.parameters as StructValue | undefined)?.[expectedKey] !== 'string') {
      fail('MetaException', 'New value for table parameter is required: ' + expectedKey);
    }
    if ((old.parameters as StructValue | undefined)?.[expectedKey] !== expectedValue) {
      fail('MetaException', 'Table parameter changed: ' + expectedKey);
    }
  }
  const updated = await prepareTable(ctx, {
    ...input, catName: input.catName ?? catalog, dbName: input.dbName ?? database,
  });
  const newCatalog = text(updated.catName);
  const newDatabase = text(updated.dbName);
  const newName = text(updated.tableName);
  if (catalog !== newCatalog) fail('InvalidOperationException', 'Tables cannot be moved between catalogs');
  const oldKeys = columns(old.partitionKeys).map(field => text(field.name));
  const newKeys = columns(updated.partitionKeys).map(field => text(field.name));
  if (old.tableType !== 'VIRTUAL_VIEW' && JSON.stringify(oldKeys) !== JSON.stringify(newKeys)) {
    fail('InvalidOperationException', 'Partition keys cannot be changed');
  }
  const renamed = catalog !== newCatalog || database !== newDatabase || name !== newName;
  if (renamed && await ctx.tx.get(key('table', newCatalog, newDatabase, newName))) {
    fail('InvalidOperationException', 'Table ' + newDatabase + '.' + newName + ' already exists');
  }
  updated.id = old.id;
  updated.createTime = old.createTime;
  const params = object(updated.parameters);
  params.transient_lastDdlTime = String(ctx.now());
  updated.parameters = params;
  if (renamed) {
    const oldDb = await ctx.requireDatabase(catalog, database);
    const newDb = await ctx.requireDatabase(newCatalog, newDatabase);
    const oldLocation = text(object(old.sd).location);
    const newSd = object(updated.sd);
    const newLocation = text(newSd.location);
    let movedTo = '';
    if (!external(old) && old.tableType !== 'VIRTUAL_VIEW' &&
        oldLocation === tableLocation(oldDb, old) && newLocation === oldLocation) {
      const destination = tableLocation(newDb, updated);
      if (destination !== oldLocation) {
        movedTo = destination;
        newSd.location = movedTo;
        await ctx.effect('move', oldLocation, movedTo);
      }
    }
    const children = await ctx.tx.list<StructValue>({ catalog, database, table: name });
    await ctx.tx.delete({ catalog, database, table: name });
    await ctx.tx.put(key('table', newCatalog, newDatabase, newName), updated);
    for (const child of children) {
      if (child.key.kind === 'table' || child.key.kind === 'privilege') continue;
      const value = { ...child.value };
      if ('catName' in value) value.catName = newCatalog;
      if ('dbName' in value) value.dbName = newDatabase;
      if ('tableName' in value) value.tableName = newName;
      if (child.key.kind === 'tableStats' || child.key.kind === 'partitionStats') {
        const relocateStats = (stats: StructValue): StructValue => ({
          ...stats, statsDesc: { ...object(stats.statsDesc), catName: newCatalog, dbName: newDatabase, tableName: newName },
        });
        if (child.key.kind === 'tableStats') Object.assign(value, relocateStats(value));
        else for (const [engine, stats] of Object.entries(value)) value[engine] = relocateStats(object(stats));
      }
      if (child.key.kind === 'writeCommit' || child.key.kind === 'dynamicParts') {
        if ('dbname' in value) value.dbname = newDatabase;
        if ('tablename' in value) value.tablename = newName;
      }
      if (movedTo && value.sd) {
        const sd = { ...object(value.sd) };
        const location = text(sd.location);
        if (location.startsWith(oldLocation + '/')) sd.location = movedTo + location.slice(oldLocation.length);
        value.sd = sd;
      }
      if (movedTo && value.parameters) {
        const parameters = { ...object(value.parameters) };
        const location = text(parameters.original_location);
        if (location === oldLocation || location.startsWith(oldLocation + '/')) {
          parameters.original_location = movedTo + location.slice(oldLocation.length);
          value.parameters = parameters;
        }
      }
      await ctx.tx.put({ ...child.key, catalog: newCatalog, database: newDatabase, table: newName }, value);
    }
    for (const child of children) {
      if (child.key.kind === 'privilege') {
        await relocateTablePrivilege(ctx, child.value, newCatalog, newDatabase, newName);
      }
    }
    await relocateTableConstraints(ctx, catalog, database, name, newDatabase, newName);
    await relocateTableLocks(ctx, catalog, database, name, newDatabase, newName);
    if (catalog === ctx.catalog()) await relocateTableCompactions(ctx, database, name, newDatabase, newName);
    await ctx.tx.seedId(writeIdSequence(newCatalog, newDatabase, newName),
      await ctx.tx.currentId(writeIdSequence(catalog, database, name)));
  }
  await ctx.tx.put(key('table', newCatalog, newDatabase, newName), updated);
  const oldColumns = columns(object(old.sd).cols);
  const newColumns = columns(object(updated.sd).cols);
  const prefix = oldColumns.length <= newColumns.length && oldColumns.every((field, index) => {
    const next = newColumns[index]!;
    return text(field.name).toLowerCase() === text(next.name).toLowerCase() &&
      text(field.type).toLowerCase() === text(next.type).toLowerCase() && text(field.comment) === text(next.comment);
  });
  await reconcileStatistics(ctx, newCatalog, newDatabase, newName, '', newColumns);
  if (cascade || !prefix) {
    const retain = text(ctx.settings.config['metastore.colstats.retain.on.column.removal'] ??
      ctx.settings.config['hive.metastore.colstats.retain.on.column.removal'], 'true').toLowerCase() !== 'false';
    for (const part of await ctx.tx.list<StructValue>({ kind: 'partition', catalog: newCatalog, database: newDatabase, table: newName })) {
      if (cascade) {
        const sd = { ...object(part.value.sd), cols: newColumns };
        await ctx.tx.put(part.key, { ...part.value, sd });
      }
      await reconcileStatistics(ctx, newCatalog, newDatabase, newName, part.key.key, cascade || retain ? newColumns : []);
    }
  }
  const finalTable = await ctx.requireTable(newCatalog, newDatabase, newName);
  await ctx.event('ALTER_TABLE', newCatalog, newDatabase, newName, { tableObjBefore: old, tableObjAfter: finalTable });
}

async function tablesIn(ctx: ServiceContext, catalog: string, database: string): Promise<StructValue[]> {
  await ctx.requireDatabase(catalog, database);
  return (await ctx.tx.list<StructValue>({ kind: 'table', catalog, database })).map(row => row.value);
}

export function registerTables(registry: Registry): void {
  register(registry, ['create_table', 'create_table_with_environment_context', 'create_table_with_constraints', 'create_table_req'], true,
    async (ctx, args) => {
      const req = object(args[0]);
      const isRequest = args.length === 1 && 'table' in req;
      const table = isRequest ? object(req.table) : req;
      const constraints = isRequest ? req : {
        primaryKeys: args[1], foreignKeys: args[2], uniqueConstraints: args[3],
        notNullConstraints: args[4], defaultConstraints: args[5], checkConstraints: args[6],
      };
      await createTable(ctx, table, constraints);
    });
  register(registry, ['translate_table_dryrun'], false, async (ctx, args) => prepareTable(ctx, object(object(args[0]).table)));
  register(registry, ['get_table', 'get_table_req'], false, async (ctx, args) => {
    const req = typeof args[0] === 'object' ? object(args[0]) : undefined;
    const [catalog, database] = ctx.address(req?.catName, req?.dbName ?? args[0]);
    const name = ctx.table(req?.tblName ?? args[1]);
    const enabled = text(ctx.settings.config['hive.txn.stats.enabled'], 'true').toLowerCase() !== 'false';
    let table = tableAtSnapshot(await ctx.requireTable(catalog, database, name), req?.validWriteIdList, enabled);
    if (req?.getColumnStats) {
      const stats = await readAccurateStats(ctx, catalog, database, name, '', text(req.engine, 'hive'), table.parameters);
      if (stats) table = { ...table, colStats: statsWithSnapshot(stats, table, table, req.validWriteIdList, enabled) };
    }
    return req ? { table } : table;
  });
  register(registry, ['get_table_objects_by_name', 'get_table_objects_by_name_req'], false, async (ctx, args) => {
    const req = typeof args[0] === 'object' ? object(args[0]) : undefined;
    const [catalog, database] = ctx.address(req?.catName, req?.dbName ?? args[0]);
    const names = array<string>(req?.tblNames ?? args[1]);
    const tables = await tablesIn(ctx, catalog, database);
    const wanted = new Set(names.map(n => n.toLowerCase()));
    const result = tables.filter(t => wanted.has(text(t.tableName)) &&
      (!req?.tablesPattern || matchesPattern(text(t.tableName), text(req.tablesPattern))))
      .map(t => projectMetadata(t, req?.projectionSpec));
    return req ? { tables: result } : result;
  });
  register(registry, ['get_tables', 'get_tables_by_type', 'get_all_tables', 'get_materialized_views_for_rewriting'], false,
    async (ctx, args) => {
      const [catalog, database] = ctx.address(undefined, args[0]);
      let tables = await tablesIn(ctx, catalog, database);
      const pattern = text(args[1], '*');
      if (args[1] !== undefined) tables = tables.filter(t => matchesPattern(text(t.tableName), pattern));
      if (args[2] !== undefined) tables = tables.filter(t => t.tableType === args[2]);
      if (ctx.method === 'get_materialized_views_for_rewriting') {
        tables = tables.filter(t => t.tableType === 'MATERIALIZED_VIEW' && t.rewriteEnabled === true);
      }
      return tables.map(t => text(t.tableName)).sort();
    });
  register(registry, ['get_table_names_by_filter'], false, async (ctx, args) => {
    const [catalog, database] = ctx.address(undefined, args[0]);
    if (!await ctx.tx.get(key('database', catalog, database))) fail('UnknownDBException', 'Unknown database ' + database);
    const filter = text(args[1]);
    const prefix = 'hive_filter_field_params__';
    const allowed = new Set(['hive_filter_field_owner__', 'hive_filter_field_last_access__',
      'hive_filter_field_tablename__', 'hive_filter_field_tabletype__']);
    const parameters = filter.match(/hive_filter_field_params__[a-zA-Z_0-9.]+/gi) ?? [];
    for (const name of parameters) allowed.add(name.toLowerCase());
    const predicate = compileFilter(filter, allowed, true);
    const tables = await tablesIn(ctx, catalog, database);
    return limit(tables.filter(table => {
      const fields: Record<string, FilterField> = {
        hive_filter_field_owner__: { value: text(table.owner) },
        hive_filter_field_last_access__: { value: integer(table.lastAccessTime), numeric: true },
        hive_filter_field_tablename__: { value: text(table.tableName) },
        hive_filter_field_tabletype__: { value: text(table.tableType) },
      };
      const params = table.parameters ? object(table.parameters) : {};
      const normalized = Object.fromEntries(Object.entries(params).map(([name, value]) => [name.toLowerCase(), value]));
      for (const param of parameters) {
        const name = param.toLowerCase();
        const value = normalized[name.slice(prefix.length).replace(/^discover__partitions$/, 'discover.partitions')];
        fields[name] = { value: typeof value === 'string' ? value : null };
      }
      return predicate(fields);
    }).map(table => text(table.tableName)), args[2]);
  });
  register(registry, ['get_table_meta', 'get_all_materialized_view_objects_for_rewriting'], false, async (ctx, args) => {
    const rows = await ctx.tx.list<StructValue>({ kind: 'table', catalog: ctx.catalog() });
    if (!args.length) return rows.map(r => r.value).filter(t => t.tableType === 'MATERIALIZED_VIEW' && t.rewriteEnabled === true);
    const types = array<string>(args[2]);
    return rows.map(r => r.value).filter(t =>
      matchesPattern(text(t.dbName), text(args[0])) && matchesPattern(text(t.tableName), text(args[1])) &&
      (!types.length || types.includes(text(t.tableType))),
    ).map(t => ({
      dbName: t.dbName, tableName: t.tableName, tableType: t.tableType, catName: t.catName,
      ownerName: t.owner, ownerType: t.ownerType, comments: (t.parameters as StructValue | undefined)?.comment,
    }));
  });
  register(registry, ['get_tables_ext'], false, async (ctx, args) => {
    const req = object(args[0]);
    const [catalog, database] = ctx.address(req.catalog, req.database);
    const tables = (await tablesIn(ctx, catalog, database)).filter(t => matchesPattern(text(t.tableName), text(req.tableNamePattern)));
    const max = integer(req.limit), mask = integer(req.requestedFields);
    return (max > 0 ? tables.slice(0, max) : tables).map(t => ({
      tblName: t.tableName,
      ...(mask & 1 ? { accessType: t.accessType } : {}),
      ...(mask & 2 ? { requiredReadCapabilities: t.requiredReadCapabilities,
        requiredWriteCapabilities: t.requiredWriteCapabilities } : {}),
    }));
  });
  register(registry, ['get_fields', 'get_fields_with_environment_context', 'get_fields_req',
    'get_schema', 'get_schema_with_environment_context', 'get_schema_req'], false, async (ctx, args) => {
    const req = typeof args[0] === 'object' ? object(args[0]) : undefined;
    const [catalog, database] = ctx.address(req?.catName, req?.dbName ?? args[0]);
    const name = ctx.table(req?.tblName ?? args[1]);
    if (!await ctx.tx.get(key('database', catalog, database))) fail('UnknownDBException', 'Unknown database ' + database);
    const table = await ctx.tx.get<StructValue>(key('table', catalog, database, name));
    if (!table) fail('UnknownTableException', 'Unknown table ' + name);
    const fields = [...columns(object(table.sd).cols)];
    if (ctx.method.startsWith('get_schema')) fields.push(...columns(table.partitionKeys));
    return req ? { fields } : fields;
  });
  register(registry, ['drop_table', 'drop_table_with_environment_context', 'drop_table_req'], true, async (ctx, args) => {
    const req = typeof args[0] === 'object' ? object(args[0]) : undefined;
    const [catalog, database] = ctx.address(req?.catalogName, req?.dbName ?? args[0]);
    await dropTable(ctx, catalog, database, ctx.table(req?.tableName ?? args[1]), Boolean(req?.deleteData ?? args[2]));
  });
  register(registry, ['alter_table', 'alter_table_with_environment_context', 'alter_table_with_cascade', 'alter_table_req'], true,
    async (ctx, args) => {
      const req = args.length === 1 ? object(args[0]) : undefined;
      const [catalog, database] = ctx.address(req?.catName, req?.dbName ?? args[0]);
      const environment = req?.environmentContext ?? (ctx.method === 'alter_table_with_environment_context' ? args[3] : undefined);
      const properties = environment ? object(environment).properties : undefined;
      const values = properties ? object(properties) : {};
      const expectedKey = text(req?.expectedParameterKey ?? values.expected_parameter_key);
      const expectedValue = req?.expectedParameterValue ?? values.expected_parameter_value;
      await alterTable(ctx, catalog, database, ctx.table(req?.tableName ?? args[1]),
        object(req?.table ?? args[2]), Boolean((typeof args[3] === 'boolean' && args[3]) || values.CASCADE === 'true'),
        expectedKey, typeof expectedValue === 'string' ? expectedValue : undefined);
      return req ? {} : undefined;
    });
  register(registry, ['update_creation_metadata'], true, async (ctx, args) => {
    const catalog = ctx.catalog(args[0]), database = ctx.database(args[1]), table = ctx.table(args[2]);
    const value = await ctx.requireTable(catalog, database, table);
    value.creationMetadata = args[3];
    await ctx.tx.put(key('table', catalog, database, table), value);
  });
}
