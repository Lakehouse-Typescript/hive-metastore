import type { StructValue } from '../protocol/schema-types.js';
import {
  array, fail, integer, key, long, limit, matchesPattern, object, objectName, register, type Registry,
  type ServiceContext, text, writeIdSequence,
} from './common.js';
import { childLocation, tableDirectory, warehouseLocation, withinLocation } from './warehouse.js';
import { relocateTableConstraints, storeConstraints } from './objects.js';
import { readAccurateStats, reconcileStatistics, statsWithSnapshot, tableAtSnapshot } from './statistics.js';
import { relocateTablePrivilege } from './authorization.js';
import { relocateTableLocks } from './transactions.js';
import { relocateTableCompactions, removeTableCompactions } from './compactions.js';
import { compileFilter, type FilterField } from './filter.js';
import { metadataProjector } from './projection.js';

function columns(value: unknown): StructValue[] {
  return array<StructValue>(value);
}

const columnTypes = new Set([
  'void', 'boolean', 'tinyint', 'smallint', 'int', 'bigint', 'float', 'double', 'decimal', 'string', 'varchar', 'char',
  'binary', 'date', 'datetime', 'timestamp', 'interval_year_month', 'interval_day_time',
  'array', 'map', 'struct', 'uniontype',
]);

function validateColumns(fields: StructValue[], label: string, error: string): void {
  const seen = new Set<string>();
  for (const field of fields) {
    const name = text(field.name).toLowerCase(), type = text(field.type);
    if (!name || seen.has(name)) fail(error, 'Invalid ' + label + ' column ' + name);
    // Hive checks the outermost type name and leaves nested types to the SerDe.
    if (type !== '<derived from deserializer>' && !columnTypes.has(/^\w*/.exec(type)![0].toLowerCase())) {
      fail(error, 'Invalid column type: ' + type);
    }
    seen.add(name);
  }
}

/** Fills the collections that Hive always returns, so that clients can read them without null checks. */
export function storageDescriptor(input: StructValue): StructValue {
  const serde = input.serdeInfo ? object(input.serdeInfo) : {};
  const skewed = input.skewedInfo ? object(input.skewedInfo) : {};
  return {
    ...input, cols: array(input.cols), bucketCols: array(input.bucketCols), sortCols: array(input.sortCols),
    compressed: input.compressed ?? false, numBuckets: input.numBuckets ?? 0, parameters: input.parameters ?? {},
    storedAsSubDirectories: input.storedAsSubDirectories ?? false,
    serdeInfo: { ...serde, parameters: serde.parameters ?? {} },
    skewedInfo: {
      skewedColNames: array(skewed.skewedColNames), skewedColValues: array(skewed.skewedColValues),
      skewedColValueLocationMaps: skewed.skewedColValueLocationMaps ?? new Map(),
    },
  };
}

export function external(table: StructValue): boolean {
  return table.tableType === 'EXTERNAL_TABLE' ||
    text((table.parameters as StructValue | undefined)?.EXTERNAL).toUpperCase() === 'TRUE';
}

/** Whether Hive owns the table's files, so that it can move or remove them. */
export function ownsFiles(table: StructValue): boolean {
  return table.tableType !== 'VIRTUAL_VIEW' && (!external(table) ||
    text((table.parameters as StructValue | undefined)?.['external.table.purge']).toUpperCase() === 'TRUE');
}

function tableLocation(database: StructValue, table: StructValue): string {
  const base = external(table)
    ? text(database.locationUri)
    : text(database.managedLocationUri) || text(database.locationUri);
  return childLocation(base, tableDirectory(text(table.tableName)));
}

// Hive stores Iceberg markers in upper case. Older stores may still have mixed-case values.
function tableParameters(input: unknown): StructValue {
  const params = input ? { ...object(input) } : {};
  const marker = text(params.table_type).toUpperCase();
  if (marker === 'ICEBERG' || marker === 'ICEBERG_VIEW') { params.table_type = marker; }
  return params;
}

export async function prepareTable(ctx: ServiceContext, input: StructValue, previous?: StructValue): Promise<StructValue> {
  const error = previous ? 'InvalidOperationException' : 'InvalidObjectException';
  const [catalog, database] = ctx.address(input.catName, input.dbName);
  const name = ctx.table(input.tableName);
  if (name !== previous?.tableName) objectName(input.tableName, 'table', error);
  const db = await ctx.tx.get<StructValue>(key('database', catalog, database));
  if (!db) return fail(error, 'Database ' + database + ' does not exist');
  const table: StructValue = {
    ...input, catName: catalog, dbName: database, tableName: name,
    tableType: text(input.tableType, external(input) ? 'EXTERNAL_TABLE' : 'MANAGED_TABLE'),
    parameters: tableParameters(input.parameters),
    partitionKeys: array(input.partitionKeys), retention: input.retention ?? 0,
    lastAccessTime: input.lastAccessTime ?? 0, rewriteEnabled: input.rewriteEnabled ?? false,
    writeId: long(input.writeId) > 0n ? input.writeId : previous?.writeId ?? 0n,
  };
  if (!input.sd) fail(error, 'A storage descriptor is required');
  const sd = storageDescriptor(object(input.sd));
  validateColumns(columns(sd.cols), 'table', error);
  validateColumns(columns(table.partitionKeys), 'partition', error);
  if (table.tableType !== 'VIRTUAL_VIEW') {
    sd.location = ctx.location(sd.location) || tableLocation(db, table);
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
  const time = ctx.now();
  table.createTime = time;
  table.id = await ctx.tx.nextId('table');
  const params = object(table.parameters);
  params.transient_lastDdlTime ??= String(time);
  table.parameters = params;
  await ctx.tx.put(address, table);
  await ctx.event('CREATE_TABLE', catalog, database, name, { tableObj: table });
  if (constraints) await storeConstraints(ctx, catalog, database, name, constraints);
  if (table.tableType !== 'VIRTUAL_VIEW') await ctx.mkdir(text(object(table.sd).location));
  return table;
}

export async function dropTable(
  ctx: ServiceContext, catalog: string, database: string, name: string, deleteData: boolean,
): Promise<void> {
  const table = await ctx.requireTable(catalog, database, name);
  if (deleteData && ownsFiles(table)) {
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
    for (const partLocation of extraLocations) await ctx.remove(partLocation);
    await ctx.remove(location);
  }
  await ctx.tx.delete({ catalog, database, table: name });
  if (catalog === ctx.catalog()) await removeTableCompactions(ctx, database, name);
  await ctx.event('DROP_TABLE', catalog, database, name, { tableObj: table });
}

const numericOrder = ['tinyint', 'smallint', 'int', 'bigint', 'decimal', 'float', 'double'];
const stringTypes = ['string', 'varchar', 'char'];

/** Whether Hive can read data of one column type as another. It compares outer types only. */
function compatibleTypes(from: string, to: string): boolean {
  const [before, after] = [from, to].map(type => /^[^(<]*/.exec(type.trim().toLowerCase())![0].trim()) as [string, string];
  if (before === after) return true;
  const order = numericOrder.indexOf(before);
  if (before === 'void') return !['array', 'map', 'struct', 'uniontype'].includes(after);
  if (stringTypes.includes(after)) {
    return order >= 0 || stringTypes.includes(before) || before === 'date' || before === 'timestamp';
  }
  return order >= 0 && order < numericOrder.indexOf(after);
}

function checkTypeChanges(ctx: ServiceContext, old: StructValue, updated: StructValue): void {
  if (text(ctx.config('metastore.disallow.incompatible.col.type.changes')).toLowerCase() !== 'true' ||
      updated.tableType === 'VIRTUAL_VIEW') return;
  const next = columns(object(updated.sd).cols);
  const changed = columns(object(old.sd).cols).flatMap((field, index) => {
    const replacement = next[index];
    return !replacement || compatibleTypes(text(field.type), text(replacement.type)) ? [] : [text(replacement.name)];
  });
  if (changed.length) fail('InvalidOperationException', 'Incompatible column type changes: ' + changed.join(', '));
}

async function alterTable(
  ctx: ServiceContext, catalog: string, database: string, name: string, input: StructValue,
  cascade: boolean, expectedKey?: string, expectedValue?: string,
): Promise<void> {
  const old = await ctx.tx.get<StructValue>(key('table', catalog, database, name)) ??
    fail('InvalidOperationException', database + '.' + name + ' table not found');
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
  }, old);
  const newCatalog = text(updated.catName);
  const newDatabase = text(updated.dbName);
  const newName = text(updated.tableName);
  if (catalog !== newCatalog) fail('InvalidOperationException', 'Tables cannot be moved between catalogs');
  const oldKeys = columns(old.partitionKeys).map(field => text(field.name));
  const newKeys = columns(updated.partitionKeys).map(field => text(field.name));
  if (old.tableType !== 'VIRTUAL_VIEW' && JSON.stringify(oldKeys) !== JSON.stringify(newKeys)) {
    fail('InvalidOperationException', 'Partition keys cannot be changed');
  }
  checkTypeChanges(ctx, old, updated);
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
    if (ownsFiles(old) && warehouseLocation(oldLocation) === tableLocation(oldDb, old) &&
        newLocation === warehouseLocation(oldLocation)) {
      const destination = tableLocation(newDb, updated);
      if (destination !== newLocation && await ctx.move(newLocation, destination)) {
        movedTo = destination;
        newSd.location = movedTo;
      }
    }
    const relocate = (location: string): string => movedTo && location && withinLocation(oldLocation, location)
      ? movedTo + warehouseLocation(location).slice(newLocation.length) : location;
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
        sd.location = relocate(text(sd.location));
        value.sd = sd;
      }
      if (movedTo && value.parameters) {
        const parameters = { ...object(value.parameters) };
        if (text(parameters.original_location)) {
          parameters.original_location = relocate(text(parameters.original_location));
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
    if (!database) fail('UnknownDBException', 'A database name is required');
    const names = req?.tblNames ?? args[1];
    if (names === undefined && typeof req?.tablesPattern !== 'string') fail('InvalidOperationException', 'Table names are required');
    const wanted = names === undefined
      ? (await ctx.listKeys({ kind: 'table', catalog, database })).map(address => address.table)
      : [...new Set(array<string>(names).map(name => ctx.table(name)))];
    const result: StructValue[] = [];
    const project = metadataProjector(req?.projectionSpec);
    const selected = req?.tablesPattern ? wanted.filter(name => matchesPattern(name, req.tablesPattern)) : wanted;
    if (ctx.tx.getTables) {
      // Project each page before reading the next one. A query may only need
      // the storage locations of tables with very wide schemas.
      for (let start = 0; start < selected.length; start += 500) {
        const page = selected.slice(start, start + 500);
        const objects = await ctx.tx.getTables<StructValue>(catalog, database, page);
        const byName = new Map(objects.map(row => [row.key.table, row.value]));
        for (const name of page) {
          const table = byName.get(name);
          if (table) result.push(project(table));
        }
      }
    } else {
      for (const name of selected) {
        const table = await ctx.tx.get<StructValue>(key('table', catalog, database, name));
        if (table) result.push(project(table));
      }
    }
    return req ? { tables: result } : result;
  });
  register(registry, ['get_tables', 'get_tables_by_type', 'get_all_tables', 'get_materialized_views_for_rewriting'], false,
    async (ctx, args) => {
      const [catalog, database] = ctx.address(undefined, args[0]);
      if (ctx.method === 'get_tables' || ctx.method === 'get_all_tables') {
        return (await ctx.listKeys({ kind: 'table', catalog, database }))
          .map(address => address.table).filter(name => matchesPattern(name, args[1])).sort();
      }
      let tables = (await tablesIn(ctx, catalog, database)).filter(t => matchesPattern(text(t.tableName), args[1]));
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
    const used = new Set<string>();
    const predicate = compileFilter(filter, allowed, true, used);
    const onlyParams = [...used].every(name => name.startsWith(prefix) || name === 'hive_filter_field_tablename__');
    const tables: StructValue[] = onlyParams && ctx.tx.listTableParameters
      ? await ctx.tx.listTableParameters(catalog, database)
      : await tablesIn(ctx, catalog, database);
    return limit(tables.filter(table => {
      const fields: Record<string, FilterField> = {
        hive_filter_field_owner__: { value: text(table.owner) },
        hive_filter_field_last_access__: { value: integer(table.lastAccessTime), numeric: true },
        hive_filter_field_tablename__: { value: text(table.tableName) },
        hive_filter_field_tabletype__: { value: text(table.tableType) },
      };
      const params = tableParameters(table.parameters);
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
      matchesPattern(text(t.dbName), args[0]) && matchesPattern(text(t.tableName), args[1]) &&
      (!types.length || types.includes(text(t.tableType))),
    ).map(t => ({
      dbName: t.dbName, tableName: t.tableName, tableType: t.tableType, catName: t.catName,
      ownerName: t.owner, ownerType: t.ownerType, comments: (t.parameters as StructValue | undefined)?.comment,
    }));
  });
  register(registry, ['get_tables_ext'], false, async (ctx, args) => {
    const req = object(args[0]);
    const [catalog, database] = ctx.address(req.catalog, req.database);
    const tables = (await tablesIn(ctx, catalog, database)).filter(t => matchesPattern(text(t.tableName), req.tableNamePattern));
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
    const table = await ctx.tx.get<StructValue>(key('table', catalog, database, name));
    if (!table) fail('UnknownTableException', 'Unknown table ' + database + '.' + name);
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
