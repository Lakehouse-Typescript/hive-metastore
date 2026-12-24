import type { StructValue } from '../protocol/schema-types.js';
import type { ObjectKey } from '../storage/store.js';
import { array, fail, identifier, integer, key, object, register, type Registry, type ServiceContext, text } from './common.js';

function schemaAddress(ctx: ServiceContext, name: StructValue): ObjectKey {
  const [catalog, db] = ctx.address(name.catName, name.dbName);
  const schema = identifier(name.schemaName ?? name.name);
  if (!schema) fail('InvalidObjectException', 'A schema name is required');
  return key('schema', catalog, db, '', schema);
}

function versionAddress(ctx: ServiceContext, descriptor: StructValue): ObjectKey {
  const schema = schemaAddress(ctx, object(descriptor.schema));
  const version = integer(descriptor.version, -1);
  if (version < 0) fail('InvalidObjectException', 'Invalid schema version');
  return key('schemaVersion', schema.catalog, schema.database, schema.key, String(version).padStart(10, '0'));
}

async function required(ctx: ServiceContext, address: ObjectKey): Promise<StructValue> {
  return await ctx.tx.get<StructValue>(address) ?? fail('NoSuchObjectException', address.kind + ' ' + address.key + ' does not exist');
}

export function registerSchemas(registry: Registry): void {
  register(registry, ['create_ischema'], true, async (ctx, args) => {
    const schema = object(args[0]);
    const address = schemaAddress(ctx, schema);
    await ctx.requireDatabase(address.catalog, address.database);
    if (await ctx.tx.get(address)) fail('AlreadyExistsException', 'Schema ' + address.key + ' already exists');
    await ctx.tx.put(address, { ...schema, catName: address.catalog, dbName: address.database, name: address.key });
  });
  register(registry, ['get_ischema', 'drop_ischema', 'alter_ischema'], true, async (ctx, args) => {
    const request = object(args[0]);
    const address = schemaAddress(ctx, ctx.method === 'alter_ischema' ? object(request.name) : request);
    const old = await required(ctx, address);
    if (ctx.method === 'get_ischema') return old;
    if (ctx.method === 'drop_ischema') {
      if ((await ctx.tx.list({ kind: 'schemaVersion', catalog: address.catalog,
        database: address.database, table: address.key })).length) {
        fail('InvalidObjectException', 'Schema ' + address.key + ' has versions');
      }
      await ctx.tx.delete(address);
    } else {
      const next = object(request.newSchema);
      const result: StructValue = { ...old, compatibility: next.compatibility, validationLevel: next.validationLevel, canEvolve: next.canEvolve };
      for (const field of ['schemaGroup', 'description']) if (next[field] !== undefined) result[field] = next[field];
      await ctx.tx.put(address, result);
    }
  });
  register(registry, ['add_schema_version'], true, async (ctx, args) => {
    const version = object(args[0]);
    const schema = schemaAddress(ctx, object(version.schema));
    await required(ctx, schema);
    const address = versionAddress(ctx, version);
    if (await ctx.tx.get(address)) fail('AlreadyExistsException', 'Schema version already exists');
    await ctx.tx.put(address, { ...version, schema: {
      catName: schema.catalog, dbName: schema.database, schemaName: schema.key,
    } });
  });
  register(registry, ['get_schema_version', 'drop_schema_version', 'map_schema_version_to_serde', 'set_schema_version_state'],
    true, async (ctx, args) => {
      const request = object(args[0]);
      const descriptor = ctx.method === 'map_schema_version_to_serde' || ctx.method === 'set_schema_version_state'
        ? object(request.schemaVersion) : request;
      const address = versionAddress(ctx, descriptor);
      const version = await required(ctx, address);
      if (ctx.method === 'get_schema_version') return version;
      if (ctx.method === 'drop_schema_version') return ctx.tx.delete(address).then(() => undefined);
      if (ctx.method === 'map_schema_version_to_serde') {
        const serde = await required(ctx, key('serde', '', '', '', text(request.serdeName)));
        await ctx.tx.put(address, { ...version, serDe: serde });
      } else {
        const state = integer(request.state);
        if (state < 1 || state > 8) fail('InvalidObjectException', 'Invalid schema version state');
        await ctx.tx.put(address, { ...version, state });
      }
    });
  register(registry, ['get_schema_latest_version', 'get_schema_all_versions'], false, async (ctx, args) => {
    const schema = schemaAddress(ctx, object(args[0]));
    await required(ctx, schema);
    const versions = (await ctx.tx.list<StructValue>({ kind: 'schemaVersion', catalog: schema.catalog,
      database: schema.database, table: schema.key })).map(row => row.value)
      .sort((a, b) => integer(b.version) - integer(a.version));
    if (!versions.length) fail('NoSuchObjectException', 'Schema has no versions');
    return ctx.method === 'get_schema_latest_version' ? versions[0] : versions;
  });
  register(registry, ['get_schemas_by_cols'], false, async (ctx, args) => {
    const request = object(args[0]);
    if (request.colName === undefined && request.colNamespace === undefined) {
      fail('MetaException', 'A column name or namespace is required');
    }
    const rows = await ctx.tx.list<StructValue>({ kind: 'schemaVersion' });
    return { schemaVersions: rows.map(row => row.value).filter(version =>
      array<StructValue>(version.cols).some(col =>
        (request.colName === undefined || text(col.name).toLowerCase() === text(request.colName).toLowerCase()) &&
        (request.colNamespace === undefined || col.comment === request.colNamespace) &&
        (request.type === undefined || text(col.type).toLowerCase() === text(request.type).toLowerCase()),
      ),
    ).map(version => ({ schema: version.schema, version: version.version })) };
  });
  register(registry, ['add_serde', 'get_serde'], true, async (ctx, args) => {
    const request = object(args[0]);
    const name = text(ctx.method === 'add_serde' ? request.name : request.serdeName);
    if (!name) fail('InvalidObjectException', 'A SerDe name is required');
    const address = key('serde', '', '', '', name);
    const old = await ctx.tx.get<StructValue>(address);
    if (ctx.method === 'get_serde') return old ?? fail('NoSuchObjectException', 'SerDe ' + name + ' does not exist');
    if (old) fail('AlreadyExistsException', 'SerDe ' + name + ' already exists');
    await ctx.tx.put(address, request);
  });
}

export function registerProcedures(registry: Registry): void {
  register(registry, ['create_stored_procedure', 'get_stored_procedure', 'drop_stored_procedure',
    'get_all_stored_procedures', 'add_package', 'find_package', 'drop_package', 'get_all_packages'], true,
  async (ctx, args) => {
    const request = object(args[0]);
    const catalog = ctx.catalog(request.catName);
    const database = request.dbName ? ctx.database(request.dbName) : undefined;
    const pkg = ctx.method.includes('package');
    const kind = pkg ? 'package' : 'procedure';
    if (ctx.method === 'get_all_packages' || ctx.method === 'get_all_stored_procedures') {
      return (await ctx.tx.list<StructValue>({ kind, catalog, ...(database ? { database } : {}) }))
        .map(row => row.key.key).sort();
    }
    if (!database) fail('InvalidObjectException', 'A database name is required');
    // Names of procedures and packages are case-sensitive.
    const name = text(pkg ? request.packageName : request.name ?? request.procName);
    if (!name) fail('InvalidObjectException', 'A ' + kind + ' name is required');
    const address = key(kind, catalog, database, '', name);
    const old = await ctx.tx.get<StructValue>(address);
    if (ctx.method === 'add_package' || ctx.method === 'create_stored_procedure') {
      await ctx.requireDatabase(catalog, database);
      await ctx.tx.put(address, { ...request, catName: catalog, dbName: database, ...(pkg ? { packageName: name } : { name }) });
    } else if (ctx.method === 'drop_package' || ctx.method === 'drop_stored_procedure') {
      await ctx.tx.delete(address);
    } else return old ?? fail('NoSuchObjectException', kind + ' ' + name + ' does not exist');
  });
}
