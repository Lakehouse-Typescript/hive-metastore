import type { StructValue } from '../protocol/schema-types.js';
import {
  array, fail, identifier, key, matchesPattern, normalized, object, register, type Handler, type Registry, type ServiceContext, text,
} from './common.js';

export async function initializeObjects(ctx: ServiceContext): Promise<void> {
  for (const row of await ctx.tx.list<StructValue>({ kind: 'type' })) {
    const name = text(row.value.name).trim();
    if (!/^[A-Za-z0-9_]+$/.test(name)) continue;
    if (name === row.key.key) {
      if (row.value.name !== name) await ctx.tx.put(row.key, { ...row.value, name });
      continue;
    }
    const address = { ...row.key, key: name };
    if (await ctx.tx.get(address)) throw new Error('Conflicting stored type name: ' + name);
    await ctx.tx.delete(row.key);
    await ctx.tx.put(address, { ...row.value, name });
  }
}

async function functionAddress(ctx: ServiceContext, catalog: unknown, database: unknown, name: unknown) {
  const [cat, db] = ctx.address(catalog, database);
  await ctx.requireDatabase(cat, db);
  return key('function', cat, db, '', identifier(name));
}

export function registerObjects(registry: Registry): void {
  register(registry, ['create_function'], true, async (ctx, args) => {
    const input = object(args[0]);
    normalized(input.functionName, 'function');
    const address = await functionAddress(ctx, input.catName, input.dbName, input.functionName);
    if (await ctx.tx.get(address)) fail('AlreadyExistsException', 'Function ' + address.key + ' already exists');
    if (!text(input.className)) fail('InvalidObjectException', 'Function class name is required');
    const fn = { ...input, functionName: address.key, dbName: address.database, catName: address.catalog, createTime: ctx.now() };
    await ctx.tx.put(address, fn);
    await ctx.event('CREATE_FUNCTION', address.catalog, address.database, '', { functionObj: fn });
  });
  register(registry, ['get_function', 'drop_function', 'alter_function'], true, async (ctx, args) => {
    const address = await functionAddress(ctx, undefined, args[0], args[1]);
    const old = await ctx.tx.get<StructValue>(address);
    if (!old) fail('NoSuchObjectException', 'Function ' + address.key + ' does not exist');
    if (ctx.method === 'get_function') return old;
    if (ctx.method === 'drop_function') {
      await ctx.tx.delete(address);
      await ctx.event('DROP_FUNCTION', address.catalog, address.database, '', { functionObj: old });
    } else {
      const updated = object(args[2]);
      normalized(updated.functionName, 'function');
      const next = await functionAddress(ctx, updated.catName ?? address.catalog, updated.dbName ?? address.database, updated.functionName);
      if (next.key !== address.key || next.database !== address.database || next.catalog !== address.catalog) {
        if (await ctx.tx.get(next)) fail('InvalidOperationException', 'Function already exists');
        await ctx.tx.delete(address);
      }
      await ctx.tx.put(next, { ...updated, functionName: next.key, dbName: next.database, catName: next.catalog });
      await ctx.event('ALTER_FUNCTION', next.catalog, next.database, '', { functionObjBefore: old, functionObjAfter: updated });
    }
  });
  register(registry, ['get_functions', 'get_functions_req', 'get_all_functions'], false, async (ctx, args) => {
    const req = ctx.method === 'get_functions_req' ? object(args[0]) : undefined;
    const catalog = ctx.catalog(req?.catalogName);
    const dbName = req?.dbName ?? (ctx.method === 'get_functions' ? args[0] : undefined);
    const [cat, db] = dbName ? ctx.address(catalog, dbName) : [catalog, undefined];
    const rows = await ctx.tx.list<StructValue>({ kind: 'function', catalog: cat, ...(db ? { database: db } : {}) });
    const functions = rows.map(row => row.value).filter(fn => matchesPattern(text(fn.functionName), req?.pattern ?? args[1]));
    if (ctx.method === 'get_all_functions') return { functions };
    if (req) return req.returnNames ? { function_names: functions.map(fn => fn.functionName) } : { functions };
    return functions.map(fn => fn.functionName);
  });
  const handleType: Handler = async (ctx, args) => {
    const catalog = ctx.catalog();
    const input = ctx.method === 'create_type' ? object(args[0]) : undefined;
    const name = input ? text(input.name) : text(args[0]).replace(/^[\x00-\x20]+|[\x00-\x20]+$/g, '');
    if (input && !/^[A-Za-z0-9_]+$/.test(name)) fail('InvalidObjectException', 'Invalid type name');
    const address = key('type', catalog, '', '', name);
    const old = await ctx.tx.get<StructValue>(address);
    switch (ctx.method) {
      case 'create_type':
        if (old) fail('AlreadyExistsException', 'Type ' + name + ' already exists');
        await ctx.tx.put(address, { ...input, fields: array(input?.fields) });
        return true;
      case 'get_type':
        return old ? { ...old, fields: array(old.fields) }
          : fail('NoSuchObjectException', 'Type "' + text(args[0]) + '" not found.');
      case 'drop_type':
        if (old) await ctx.tx.delete(address);
        return true;
    }
  };
  register(registry, ['create_type', 'drop_type'], true, handleType);
  register(registry, ['get_type'], false, handleType);
  // Hive returns this response for the legacy get_type_all method.
  register(registry, ['get_type_all'], false, async () => fail('MetaException', 'Not yet implemented'));
  registerConstraints(registry);
}

const constraintKinds = [
  'primaryKeys', 'foreignKeys', 'uniqueConstraints', 'notNullConstraints', 'defaultConstraints', 'checkConstraints',
] as const;
type ConstraintKind = typeof constraintKinds[number];

const constraintInfo: Record<ConstraintKind, { name: string; db: string; table: string; request: string; event: string }> = {
  primaryKeys: { name: 'pk_name', db: 'table_db', table: 'table_name', request: 'primaryKeyCols', event: 'ADD_PRIMARYKEY' },
  foreignKeys: {
    name: 'fk_name', db: 'fktable_db', table: 'fktable_name', request: 'foreignKeyCols', event: 'ADD_FOREIGNKEY',
  },
  uniqueConstraints: {
    name: 'uk_name', db: 'table_db', table: 'table_name', request: 'uniqueConstraintCols', event: 'ADD_UNIQUECONSTRAINT',
  },
  notNullConstraints: {
    name: 'nn_name', db: 'table_db', table: 'table_name', request: 'notNullConstraintCols', event: 'ADD_NOTNULLCONSTRAINT',
  },
  defaultConstraints: {
    name: 'dc_name', db: 'table_db', table: 'table_name', request: 'defaultConstraintCols', event: 'ADD_DEFAULTCONSTRAINT',
  },
  checkConstraints: {
    name: 'dc_name', db: 'table_db', table: 'table_name', request: 'checkConstraintCols', event: 'ADD_CHECKCONSTRAINT',
  },
};

export async function relocateTableConstraints(
  ctx: ServiceContext, catalog: string, db: string, table: string, nextDb: string, nextTable: string,
): Promise<void> {
  for (const row of await ctx.tx.list<StructValue>({ kind: 'constraint', catalog })) {
    const value = { ...row.value };
    let changed = false;
    for (const [dbField, tableField] of [
      ['table_db', 'table_name'], ['fktable_db', 'fktable_name'], ['pktable_db', 'pktable_name'],
    ]) {
      if (text(value[dbField!]).toLowerCase() === db && text(value[tableField!]).toLowerCase() === table) {
        value[dbField!] = nextDb;
        value[tableField!] = nextTable;
        changed = true;
      }
    }
    if (changed) await ctx.tx.put(row.key, value);
  }
}

export async function storeConstraints(
  ctx: ServiceContext, catalog: string, database: string, table: string, input: StructValue,
): Promise<void> {
  const definition = await ctx.tx.get<StructValue>(key('table', catalog, database, table));
  const requireColumn = (target: StructValue | undefined, name: unknown, label: string): void => {
    const fields = target ? [...array<StructValue>(object(target.sd).cols), ...array<StructValue>(target.partitionKeys)] : [];
    if (!fields.some(field => text(field.name).toLowerCase() === text(name).toLowerCase())) {
      fail('InvalidObjectException', label + ' column not found: ' + text(name));
    }
  };
  for (const kind of constraintKinds) {
    const info = constraintInfo[kind];
    const items = array<StructValue>(input[kind]);
    if (!items.length) continue;
    const existing = await ctx.tx.list<StructValue>({ kind: 'constraint', catalog, database, table });
    const used = new Set(existing.filter(row => row.key.key.startsWith(kind + ':'))
      .map(row => text(row.value[info.name])).filter(Boolean));
    if (kind === 'primaryKeys' && existing.some(row => row.key.key.startsWith(kind + ':'))) {
      fail('MetaException', 'Primary key already exists for ' + database + '.' + table);
    }
    let generated = '';
    const stored: StructValue[] = [];
    for (const item of items) {
      requireColumn(definition, item[kind === 'foreignKeys' ? 'fkcolumn_name' : 'column_name'], 'Child');
      if (kind === 'foreignKeys') {
        const [parentCatalog, parentDb] = ctx.address(item.catName ?? catalog, item.pktable_db);
        const parent = await ctx.tx.get<StructValue>(key('table', parentCatalog, parentDb, ctx.table(item.pktable_name)));
        if (!parent) fail('InvalidObjectException', 'Parent table not found: ' + text(item.pktable_name));
        requireColumn(parent, item.pkcolumn_name, 'Parent');
      }
      const id = await ctx.tx.nextId('constraint');
      if (!generated) generated = table + '_' + kind + '_' + id;
      const name = text(item[info.name]) || generated;
      if (used.has(name)) fail('InvalidObjectException', 'Constraint ' + name + ' already exists');
      const value = { ...item, [info.name]: name, catName: catalog };
      value[info.db] = database;
      value[info.table] = table;
      await ctx.tx.put(key('constraint', catalog, database, table, kind + ':' + id), value);
      stored.push(value);
    }
    // Hive files a foreign key event under the table that the key refers to.
    const [eventDb, eventTable] = kind === 'foreignKeys'
      ? [ctx.database(stored[0]!.pktable_db), ctx.table(stored[0]!.pktable_name)] : [database, table];
    await ctx.event(info.event, catalog, eventDb, eventTable, { constraints: stored });
  }
}

function registerConstraints(registry: Registry): void {
  const addMethods: Record<string, ConstraintKind> = {
    add_primary_key: 'primaryKeys', add_foreign_key: 'foreignKeys', add_unique_constraint: 'uniqueConstraints',
    add_not_null_constraint: 'notNullConstraints', add_default_constraint: 'defaultConstraints', add_check_constraint: 'checkConstraints',
  };
  register(registry, Object.keys(addMethods), true, async (ctx, args) => {
    const kind = addMethods[ctx.method]!;
    const info = constraintInfo[kind];
    const req = object(args[0]);
    const items = array<StructValue>(req[info.request]);
    if (!items.length) return;
    const first = items[0]!;
    const [catalog, db] = ctx.address(first.catName, first[info.db]);
    const table = ctx.table(first[info.table]);
    await ctx.requireTable(catalog, db, table);
    await storeConstraints(ctx, catalog, db, table, { [kind]: items });
  });
  register(registry, ['drop_constraint'], true, async (ctx, args) => {
    const req = object(args[0]);
    const [catalog, db] = ctx.address(req.catName, req.dbname);
    const table = ctx.table(req.tablename);
    await ctx.requireTable(catalog, db, table);
    const name = text(req.constraintname);
    const rows = await ctx.tx.list<StructValue>({ kind: 'constraint', catalog, database: db, table });
    const matches = rows.filter(row => {
      const kind = row.key.key.split(':')[0] as ConstraintKind;
      return text(row.value[constraintInfo[kind].name]) === name;
    });
    if (!matches.length) fail('NoSuchObjectException', 'Constraint ' + name + ' does not exist');
    for (const row of matches) await ctx.tx.delete(row.key);
    await ctx.event('DROP_CONSTRAINT', catalog, db, table, { dbName: db, tableName: table, constraintName: name });
  });
  const gets: Record<string, ConstraintKind> = {
    get_primary_keys: 'primaryKeys', get_foreign_keys: 'foreignKeys', get_unique_constraints: 'uniqueConstraints',
    get_not_null_constraints: 'notNullConstraints', get_default_constraints: 'defaultConstraints', get_check_constraints: 'checkConstraints',
  };
  register(registry, [...Object.keys(gets), 'get_all_table_constraints'], false, async (ctx, args) => {
    const req = object(args[0]);
    const catalog = ctx.catalog(req.catName);
    const kind = gets[ctx.method];
    const dbName = req.dbName ?? req.db_name ?? req.foreign_db_name;
    const tableName = req.tblName ?? req.tbl_name ?? req.foreign_tbl_name;
    const db = dbName ? ctx.database(dbName) : undefined;
    const table = tableName ? ctx.table(tableName) : undefined;
    const rows = await ctx.tx.list<StructValue>({
      kind: 'constraint', catalog, ...(db ? { database: db } : {}), ...(table ? { table } : {}),
    });
    const all: Record<string, StructValue[]> = Object.fromEntries(constraintKinds.map(k => [k, []]));
    for (const row of rows) {
      const keyKind = row.key.key.split(':')[0] as ConstraintKind;
      if (!all[keyKind]) continue;
      if (keyKind === 'foreignKeys' && (
        req.parent_db_name && text(row.value.pktable_db) !== text(req.parent_db_name).toLowerCase() ||
        req.parent_tbl_name && text(row.value.pktable_name) !== text(req.parent_tbl_name).toLowerCase()
      )) continue;
      all[keyKind]!.push(row.value);
    }
    return kind ? { [kind]: all[kind] } : { allTableConstraints: all };
  });
}
