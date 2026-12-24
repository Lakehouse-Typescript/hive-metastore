import type { StructValue } from '../protocol/schema-types.js';
import {
  array, fail, key, matchesPattern, normalized, object, objectName, register, type Registry, type ServiceContext, text,
} from './common.js';
import { dropTable, external } from './tables.js';

async function createDatabase(ctx: ServiceContext, input: StructValue): Promise<void> {
  const catalog = ctx.catalog(input.catalogName);
  const name = objectName(input.name, 'database');
  const cat = await ctx.requireCatalog(catalog);
  const address = key('database', catalog, name);
  if (await ctx.tx.get(address)) fail('AlreadyExistsException', 'Database ' + name + ' already exists');
  const location = ctx.location(input.locationUri) || ctx.databaseLocation(cat, name);
  const managedLocation = ctx.location(input.managedLocationUri);
  const db: StructValue = {
    ...input, name, catalogName: catalog, locationUri: location,
    parameters: input.parameters ?? {}, createTime: ctx.now(), type: input.type ?? 1,
    ...(managedLocation ? { managedLocationUri: managedLocation } : {}),
  };
  await ctx.tx.put(address, db);
  await ctx.event('CREATE_DATABASE', catalog, name, '', { dbObj: db });
  await ctx.mkdir(location);
  await ctx.mkdir(managedLocation);
}

async function dropDatabase(
  ctx: ServiceContext, catalog: string, name: string, cascade: boolean, deleteData: boolean, ignoreUnknown = false,
): Promise<void> {
  const db = await ctx.tx.get<StructValue>(key('database', catalog, name));
  if (catalog === ctx.catalog() && name === 'default') fail('MetaException', 'The default database cannot be dropped');
  if (!db) {
    if (ignoreUnknown) return;
    fail('NoSuchObjectException', 'Database ' + name + ' does not exist');
  }
  const children = await ctx.tx.list<StructValue>({ catalog, database: name });
  const tables = children.filter(row => row.key.kind === 'table');
  const objects = children.filter(row => ['table', 'function', 'procedure', 'package'].includes(row.key.kind));
  if (!cascade && objects.length) fail('InvalidOperationException', 'Database ' + name + ' is not empty');
  for (const row of tables) await dropTable(ctx, catalog, name, row.key.table, deleteData);
  await ctx.tx.delete({ catalog, database: name });
  if (deleteData && name !== 'default') {
    // External table locations may be inside the database directory.
    const location = text(db.locationUri);
    const hasExternal = tables.some(row => external(row.value));
    if (!hasExternal) {
      await ctx.remove(location);
      const managed = text(db.managedLocationUri);
      if (managed !== location) await ctx.remove(managed);
    }
  }
  await ctx.event('DROP_DATABASE', catalog, name, '', { dbObj: db });
}

function patternAddress(ctx: ServiceContext, input: unknown): [string, unknown] {
  const pattern = text(input, '*');
  if (!pattern.startsWith('@')) return [ctx.catalog(), pattern];
  const separator = pattern.indexOf('#');
  if (separator < 2) return fail('MetaException', 'Invalid catalog-qualified database pattern');
  return [ctx.catalog(pattern.slice(1, separator)), pattern.slice(separator + 1) || '*'];
}

export async function initializeCatalog(ctx: ServiceContext): Promise<void> {
  const catalog = ctx.catalog();
  if (!await ctx.tx.get(key('catalog', catalog))) {
    await ctx.tx.put(key('catalog', catalog), {
      name: catalog, locationUri: ctx.settings.warehouse, description: 'Default catalog', createTime: ctx.now(),
    });
  }
  if (!await ctx.tx.get(key('database', catalog, 'default'))) {
    const cat = await ctx.requireCatalog(catalog);
    const location = text(cat.locationUri);
    await ctx.mkdir(location);
    await ctx.tx.put(key('database', catalog, 'default'), {
      name: 'default', catalogName: catalog, description: 'Default database for catalog ' + catalog,
      locationUri: location, parameters: {}, createTime: ctx.now(), type: 1,
    });
  }
}

export function registerCatalogs(registry: Registry): void {
  register(registry, ['create_catalog'], true, async (ctx, args) => {
    const catalog = { ...object(object(args[0]).catalog) };
    const name = normalized(catalog.name, 'catalog');
    if (await ctx.tx.get(key('catalog', name))) fail('AlreadyExistsException', 'Catalog ' + name + ' already exists');
    const location = ctx.location(catalog.locationUri);
    if (!location) fail('InvalidObjectException', 'A catalog location is required');
    catalog.name = name;
    catalog.locationUri = location;
    catalog.createTime = ctx.now();
    await ctx.tx.put(key('catalog', name), catalog);
    await ctx.tx.put(key('database', name, 'default'), {
      name: 'default', catalogName: name, locationUri: location, parameters: {},
      description: 'Default database for catalog ' + name, createTime: ctx.now(), type: 1,
    });
    await ctx.event('CREATE_CATALOG', name, '', '', { catalogObj: catalog });
    await ctx.mkdir(location);
  });
  register(registry, ['get_catalog'], false, async (ctx, args) => ({
    catalog: await ctx.requireCatalog(ctx.catalog(object(args[0]).name)),
  }));
  register(registry, ['get_catalogs'], false, async ctx => ({
    names: (await ctx.tx.list<StructValue>({ kind: 'catalog' })).map(row => text(row.value.name)).sort(),
  }));
  register(registry, ['alter_catalog'], true, async (ctx, args) => {
    const req = object(args[0]);
    const name = ctx.catalog(req.name);
    const old = await ctx.requireCatalog(name);
    const updated = object(req.newCat);
    if (ctx.catalog(updated.name) !== name) fail('InvalidOperationException', "A catalog's name cannot be changed");
    const catalog = { ...old };
    for (const field of ['description', 'locationUri']) {
      if (text(updated[field])) catalog[field] = field === 'locationUri' ? ctx.location(updated[field]) : updated[field];
    }
    await ctx.tx.put(key('catalog', name), catalog);
    await ctx.event('ALTER_CATALOG', name, '', '', { oldCatalog: old, newCatalog: catalog });
  });
  register(registry, ['drop_catalog'], true, async (ctx, args) => {
    const req = object(args[0]);
    const name = ctx.catalog(req.name);
    if (name === ctx.catalog()) fail('MetaException', 'The default catalog cannot be dropped');
    const catalog = await ctx.tx.get<StructValue>(key('catalog', name));
    if (!catalog) {
      if (req.ifExists !== false) return;
      fail('NoSuchObjectException', 'Catalog ' + name + ' does not exist');
    }
    const databases = await ctx.tx.list<StructValue>({ kind: 'database', catalog: name });
    if (databases.some(row => row.key.database !== 'default')) {
      fail('InvalidOperationException', 'Catalog ' + name + ' contains databases');
    }
    const contents = await ctx.tx.list({ catalog: name, database: 'default' });
    if (contents.some(row => row.key.kind !== 'database')) {
      fail('InvalidOperationException', 'The default database contains objects');
    }
    await ctx.tx.delete({ catalog: name });
    await ctx.remove(text(catalog.locationUri));
    await ctx.event('DROP_CATALOG', name, '', '', { catalogObj: catalog });
  });
  register(registry, ['create_database', 'create_database_req'], true, async (ctx, args) => {
    const req = object(args[0]);
    if (ctx.method === 'create_database_req') {
      await createDatabase(ctx, {
        ...req, name: req.databaseName, connector_name: req.dataConnectorName,
      });
    } else await createDatabase(ctx, req);
  });
  register(registry, ['get_database', 'get_database_req'], false, async (ctx, args) => {
    const req = typeof args[0] === 'object' ? object(args[0]) : undefined;
    const [catalog, database] = ctx.address(req?.catalogName, req?.name ?? args[0]);
    return ctx.requireDatabase(catalog, database);
  });
  register(registry, ['get_databases', 'get_all_databases', 'get_databases_req'], false, async (ctx, args) => {
    const req = typeof args[0] === 'object' ? object(args[0]) : undefined;
    const [catalog, pattern] = req
      ? [ctx.catalog(req.catalogName), req.pattern]
      : patternAddress(ctx, args[0]);
    await ctx.requireCatalog(catalog);
    const rows = await ctx.tx.list<StructValue>({ kind: 'database', catalog });
    const databases = rows.map(row => row.value).filter(db => matchesPattern(text(db.name), pattern));
    return req ? { databases } : databases.map(db => text(db.name)).sort();
  });
  register(registry, ['drop_database', 'drop_database_req'], true, async (ctx, args) => {
    const req = typeof args[0] === 'object' ? object(args[0]) : undefined;
    const [catalog, database] = ctx.address(req?.catalogName, req?.name ?? args[0]);
    await dropDatabase(ctx, catalog, database, Boolean(req?.cascade ?? args[2]),
      Boolean(req?.deleteData ?? args[1]), Boolean(req?.ignoreUnknownDb));
  });
  register(registry, ['alter_database', 'alter_database_req'], true, async (ctx, args) => {
    const req = args.length === 1 ? object(args[0]) : undefined;
    const updated = object(req?.newDb ?? args[1]);
    const [catalog, database] = ctx.address(updated.catalogName, req?.oldDbName ?? args[0]);
    const old = await ctx.requireDatabase(catalog, database);
    const db = { ...old, parameters: updated.parameters ?? {}, ownerName: updated.ownerName };
    for (const field of ['description', 'locationUri', 'managedLocationUri', 'ownerType']) {
      if (updated[field] === undefined || updated[field] === '') continue;
      (db as StructValue)[field] = field.endsWith('LocationUri') || field === 'locationUri' ? ctx.location(updated[field]) : updated[field];
    }
    await ctx.tx.put(key('database', catalog, database), db);
    await ctx.event('ALTER_DATABASE', catalog, database, '', { dbObjBefore: old, dbObjAfter: db });
  });
  register(registry, ['create_dataconnector_req', 'get_dataconnector_req', 'alter_dataconnector_req',
    'drop_dataconnector_req', 'get_dataconnectors'], true, async (ctx, args) => {
    const req = args[0] ? object(args[0]) : {};
    const catalog = ctx.catalog();
    if (ctx.method === 'get_dataconnectors') {
      return (await ctx.tx.list<StructValue>({ kind: 'connector', catalog })).map(row => text(row.value.name));
    }
    const connector = req.connector ?? req.newConnector;
    const name = normalized(req.name ?? req.connectorName ?? (connector ? object(connector).name : undefined), 'connector');
    const address = key('connector', catalog, '', '', name);
    const old = await ctx.tx.get<StructValue>(address);
    if (ctx.method === 'create_dataconnector_req') {
      if (old) fail('AlreadyExistsException', 'Data connector ' + name + ' already exists');
      await ctx.tx.put(address, { ...object(connector), name, createTime: ctx.now() });
    } else {
      if (!old && ctx.method === 'drop_dataconnector_req' && req.ifNotExists) return;
      if (!old) fail('NoSuchObjectException', 'Data connector ' + name + ' does not exist');
      if (ctx.method === 'get_dataconnector_req') return old;
      if (ctx.method === 'drop_dataconnector_req') {
        if (req.checkReferences !== false && (await ctx.tx.list<StructValue>({ kind: 'database', catalog }))
          .some(row => text(row.value.connector_name).toLowerCase() === name)) {
          fail('InvalidOperationException', 'Data connector is in use');
        }
        await ctx.tx.delete(address);
      } else {
        if (ctx.database(object(connector).name) !== name) fail('InvalidOperationException', 'Connector name cannot be changed');
        await ctx.tx.put(address, { ...old, ...object(connector), name });
      }
    }
  });
}
