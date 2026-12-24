import type { StructValue } from '../protocol/schema-types.js';
import {
  array, fail, integer, key, normalized, object, register, type Registry, type ServiceContext, text,
} from './common.js';
import { partitionName } from './warehouse.js';

function roleName(value: unknown): string { return normalized(value, 'role'); }

async function role(ctx: ServiceContext, name: string): Promise<StructValue> {
  return await ctx.tx.get<StructValue>(key('role', ctx.catalog(), '', '', name)) ??
    fail('MetaException', 'Role ' + name + ' does not exist');
}

async function roleGrants(ctx: ServiceContext): Promise<StructValue[]> {
  return (await ctx.tx.list<StructValue>({ kind: 'roleGrant', catalog: ctx.catalog() })).map(row => row.value);
}

async function grantRole(ctx: ServiceContext, input: StructValue, grant: boolean): Promise<boolean> {
  const name = roleName(input.roleName);
  await role(ctx, name);
  const principal = text(input.principalName);
  const type = integer(input.principalType);
  if (!principal || ![1, 2, 3].includes(type)) fail('MetaException', 'Invalid principal');
  if (type === 2) {
    const target = roleName(principal);
    await role(ctx, target);
    const grants = await roleGrants(ctx);
    const visited = new Set<string>();
    const visit = (current: string): boolean => {
      if (current === target) return true;
      if (visited.has(current)) return false;
      visited.add(current);
      return grants.some(g => g.principalType === 2 && text(g.principalName).toLowerCase() === current &&
        visit(text(g.roleName)));
    };
    if (grant && visit(name)) fail('MetaException', 'Role grant would create a cycle');
  }
  const address = key('roleGrant', ctx.catalog(), '', '', JSON.stringify([name, type, principal]));
  const old = await ctx.tx.get<StructValue>(address);
  if (grant) {
    if (old) fail('MetaException', 'Principal ' + principal + ' already has the role ' + name);
    await ctx.tx.put(address, {
      roleName: name, principalName: principal, principalType: type,
      grantOption: Boolean(input.grantOption), grantTime: ctx.now(),
      grantorName: input.grantor, grantorPrincipalType: input.grantorType,
    });
    return true;
  }
  if (!old) return fail('MetaException', 'Principal ' + principal + ' does not have the role ' + name);
  if (input.grantOption) {
    if (!old.grantOption) fail('MetaException', 'Principal ' + principal + ' cannot grant the role ' + name);
    await ctx.tx.put(address, { ...old, grantOption: false });
  } else await ctx.tx.delete(address);
  return true;
}

async function privilegeAddress(ctx: ServiceContext, ref: StructValue): Promise<{
  catalog: string; database: string; table: string; objectId: string;
}> {
  const catalog = ctx.catalog(ref.catName);
  const type = integer(ref.objectType);
  const database = type === 1 || !ref.dbName ? '' : ctx.database(ref.dbName);
  const table = type >= 3 && type <= 5 && ref.objectName ? ctx.table(ref.objectName) : '';
  let part = '';
  if (array(ref.partValues).length && table) {
    const tbl = await ctx.requireTable(catalog, database, table);
    part = partitionName(array<StructValue>(tbl.partitionKeys), array<string>(ref.partValues));
  }
  return { catalog, database, table, objectId: JSON.stringify([type, part, text(ref.columnName).toLowerCase(), text(ref.objectName).toLowerCase()]) };
}

function privilegeKey(scope: Awaited<ReturnType<typeof privilegeAddress>>, privilege: StructValue) {
  const info = object(privilege.grantInfo);
  return key('privilege', scope.catalog, scope.database, scope.table,
    JSON.stringify([scope.objectId, privilege.principalType, privilege.principalName,
      text(info.privilege).toUpperCase(), text(privilege.authorizer)]));
}

export async function rewritePartitionPrivileges(
  ctx: ServiceContext, catalog: string, database: string, table: string, previous: string[], next?: string[],
): Promise<void> {
  const rows = await ctx.tx.list<StructValue>({ kind: 'privilege', catalog, database, table });
  for (const row of rows) {
    const ref = object(row.value.hiveObject), values = array<string>(ref.partValues);
    if (JSON.stringify(values) !== JSON.stringify(previous)) continue;
    await ctx.tx.delete(row.key);
    if (next) {
      const updated = { ...row.value, hiveObject: { ...ref, partValues: next } };
      await ctx.tx.put(privilegeKey(await privilegeAddress(ctx, updated.hiveObject), updated), updated);
    }
  }
}

export async function inheritPartitionPrivileges(
  ctx: ServiceContext, catalog: string, database: string, table: string, partitions: string[][], target: StructValue,
): Promise<void> {
  if (text((target.parameters as StructValue | undefined)?.PARTITION_LEVEL_PRIVILEGE).toUpperCase() !== 'TRUE') return;
  const rows = await ctx.tx.list<StructValue>({ kind: 'privilege', catalog, database, table });
  const fields = array<StructValue>(target.partitionKeys);
  for (const { value } of rows) {
    const ref = object(value.hiveObject);
    if ((ref.objectType !== 3 && ref.objectType !== 5) || array(ref.partValues).length) continue;
    for (const values of partitions) {
      const objectType = ref.objectType === 3 ? 4 : 5;
      const updated = {
        ...value, hiveObject: { ...ref, objectType, partValues: values },
        grantInfo: { ...object(value.grantInfo), createTime: ctx.now() },
      };
      const objectId = JSON.stringify([objectType, partitionName(fields, values),
        text(ref.columnName).toLowerCase(), text(ref.objectName).toLowerCase()]);
      await ctx.tx.put(privilegeKey({ catalog, database, table, objectId }, updated), updated);
    }
  }
}

export async function removePartitionPrivileges(
  ctx: ServiceContext, catalog: string, database: string, table: string, partitions: string[][],
): Promise<void> {
  const wanted = new Set(partitions.map(values => JSON.stringify(values)));
  const rows = await ctx.tx.list<StructValue>({ kind: 'privilege', catalog, database, table });
  for (const row of rows) {
    const values = array<string>(object(row.value.hiveObject).partValues);
    if (values.length && wanted.has(JSON.stringify(values))) await ctx.tx.delete(row.key);
  }
}

export async function relocateTablePrivilege(
  ctx: ServiceContext, value: StructValue, catalog: string, database: string, table: string,
): Promise<void> {
  const ref = object(value.hiveObject);
  const updated = { ...value, hiveObject: { ...ref, catName: catalog, dbName: database, objectName: table } };
  await ctx.tx.put(privilegeKey(await privilegeAddress(ctx, updated.hiveObject), updated), updated);
}

async function changePrivileges(ctx: ServiceContext, bag: StructValue, grant: boolean, optionOnly = false): Promise<boolean> {
  let changed = false;
  for (const privilege of array<StructValue>(bag.privileges)) {
    const ref = object(privilege.hiveObject);
    const scope = await privilegeAddress(ctx, ref);
    const info = object(privilege.grantInfo);
    const address = privilegeKey(scope, privilege);
    const old = await ctx.tx.get<StructValue>(address);
    if (grant) {
      if (old) fail('InvalidObjectException', text(info.privilege) + ' is already granted by ' + text(info.grantor));
      await ctx.tx.put(address, {
        ...privilege, grantInfo: { ...info, createTime: info.createTime || ctx.now() },
      });
      changed = true;
    } else if (old) {
      if (optionOnly) {
        const previous = object(old.grantInfo);
        if (!previous.grantOption) fail('InvalidObjectException', text(info.privilege) + ' has no grant option');
        await ctx.tx.put(address, { ...old, grantInfo: { ...previous, grantOption: false } });
      } else await ctx.tx.delete(address);
      changed = true;
    } else fail('InvalidObjectException', 'No privilege ' + text(info.privilege) + ' was granted to ' + text(privilege.principalName));
  }
  return changed;
}

async function matchingPrivileges(ctx: ServiceContext, ref?: StructValue): Promise<StructValue[]> {
  const scope = ref ? await privilegeAddress(ctx, ref) : undefined;
  const rows = await ctx.tx.list<StructValue>({
    kind: 'privilege', catalog: scope?.catalog ?? ctx.catalog(),
    ...(scope ? { database: scope.database, table: scope.table } : {}),
  });
  const selected: StructValue[] = [];
  for (const row of rows) {
    if (!scope || (await privilegeAddress(ctx, object(row.value.hiveObject))).objectId === scope.objectId) {
      selected.push(row.value);
    }
  }
  return selected;
}

export async function privilegeSet(ctx: ServiceContext, ref: StructValue, user: string, groups: Set<string>): Promise<StructValue> {
  const selected = await matchingPrivileges(ctx, ref);
  const grants = await roleGrants(ctx);
  const roles = new Set<string>(['public']);
  for (const g of grants) {
    if (g.principalType === 1 && g.principalName === user || g.principalType === 3 && groups.has(text(g.principalName))) {
      roles.add(text(g.roleName));
    }
  }
  for (let i = 0; i < grants.length; i++) {
    for (const g of grants) if (g.principalType === 2 && roles.has(text(g.principalName).toLowerCase())) roles.add(text(g.roleName));
  }
  // Hive lists each role and group of the user, including those without a privilege on this object.
  const maps: Record<string, Record<string, unknown[]>> = {
    userPrivileges: {}, rolePrivileges: Object.fromEntries([...roles].map(name => [name, []])),
    ...(groups.size ? { groupPrivileges: Object.fromEntries([...groups].map(name => [name, []])) } : {}),
  };
  for (const p of selected) {
    const name = text(p.principalName), type = integer(p.principalType);
    const target = type === 1 && name === user ? maps.userPrivileges
      : type === 3 && groups.has(name) ? maps.groupPrivileges
      : type === 2 && roles.has(name.toLowerCase()) ? maps.rolePrivileges : undefined;
    if (target) Object.defineProperty(target, name, {
      value: [...(Object.hasOwn(target, name) ? target[name]! : []), p.grantInfo],
      enumerable: true, writable: true, configurable: true,
    });
  }
  return maps;
}

export function registerAuthorization(registry: Registry): void {
  register(registry, ['create_role'], true, async (ctx, args) => {
    const input = object(args[0]);
    const name = roleName(input.roleName);
    const address = key('role', ctx.catalog(), '', '', name);
    if (await ctx.tx.get(address)) fail('MetaException', 'Role ' + name + ' already exists');
    await ctx.tx.put(address, { ...input, roleName: name, createTime: ctx.now() });
    return true;
  });
  register(registry, ['drop_role'], true, async (ctx, args) => {
    const name = roleName(args[0]);
    if (['public', 'admin'].includes(name)) fail('MetaException', 'Cannot drop a built-in role');
    const address = key('role', ctx.catalog(), '', '', name);
    if (!await ctx.tx.get(address)) return true;
    await ctx.tx.delete(address);
    for (const row of await ctx.tx.list<StructValue>({ kind: 'roleGrant', catalog: ctx.catalog() })) {
      if (row.value.roleName === name || row.value.principalType === 2 && text(row.value.principalName).toLowerCase() === name) {
        await ctx.tx.delete(row.key);
      }
    }
    for (const row of await ctx.tx.list<StructValue>({ kind: 'privilege', catalog: ctx.catalog() })) {
      if (row.value.principalType === 2 && text(row.value.principalName).toLowerCase() === name) await ctx.tx.delete(row.key);
    }
    return true;
  });
  register(registry, ['get_role_names'], false, async ctx =>
    (await ctx.tx.list<StructValue>({ kind: 'role', catalog: ctx.catalog() })).map(row => text(row.value.roleName)).sort());
  register(registry, ['grant_role', 'revoke_role', 'grant_revoke_role'], true, async (ctx, args) => {
    const req = ctx.method === 'grant_revoke_role' ? object(args[0]) : {
      roleName: args[0], principalName: args[1], principalType: args[2],
      grantor: args[3], grantorType: args[4], grantOption: args[5],
    };
    const grant = ctx.method === 'grant_role' || ctx.method === 'grant_revoke_role' && req.requestType === 1;
    if (ctx.method === 'grant_revoke_role' && req.requestType !== 1 && req.requestType !== 2) {
      fail('MetaException', 'Unknown role request type');
    }
    const changed = await grantRole(ctx, req, grant);
    return ctx.method === 'grant_revoke_role' ? { success: changed } : changed;
  });
  register(registry, ['list_roles', 'get_principals_in_role', 'get_role_grants_for_principal'], false, async (ctx, args) => {
    const req = ctx.method === 'list_roles' ? undefined : object(args[0]);
    const grants = await roleGrants(ctx);
    if (ctx.method === 'get_principals_in_role') {
      const name = roleName(req?.roleName);
      await role(ctx, name);
      return { principalGrants: grants.filter(g => g.roleName === name) };
    }
    const principal = text(req?.principal_name ?? args[0]);
    const type = integer(req?.principal_type ?? args[1]);
    const selected = grants.filter(g => g.principalName === principal && g.principalType === type);
    if (type === 1) {
      // Every user has the public role.
      const everyone = await role(ctx, 'public');
      selected.push({ roleName: 'public', principalName: principal, principalType: 1, grantOption: false,
        grantTime: 0 });
      if (!req) {
        return [...await Promise.all(selected.slice(0, -1).map(g => role(ctx, text(g.roleName)))),
          { ...everyone, createTime: 0 }];
      }
    }
    if (req) return { principalGrants: selected };
    return Promise.all(selected.map(g => role(ctx, text(g.roleName))));
  });
  register(registry, ['grant_privileges', 'revoke_privileges', 'grant_revoke_privileges', 'refresh_privileges'], true,
    async (ctx, args) => {
      const request = ctx.method === 'grant_revoke_privileges' ? object(args[0])
        : ctx.method === 'refresh_privileges' ? object(args[2]) : undefined;
      if (ctx.method === 'refresh_privileges') {
        const scope = await privilegeAddress(ctx, object(args[0]));
        for (const row of await ctx.tx.list<StructValue>({ kind: 'privilege', catalog: scope.catalog,
          database: scope.database, table: scope.table })) {
          const ref = object(row.value.hiveObject);
          if (text(row.value.authorizer) === text(args[1]) && (await privilegeAddress(ctx, ref)).objectId === scope.objectId) {
            await ctx.tx.delete(row.key);
          }
        }
      }
      const grant = request ? request.requestType === 1 : ctx.method === 'grant_privileges';
      if (request && request.requestType !== 1 && request.requestType !== 2) fail('MetaException', 'Unknown privilege request type');
      const changed = await changePrivileges(ctx, object(request?.privileges ?? args[0]), grant, Boolean(request?.revokeGrantOption));
      return request ? { success: changed } : changed;
    });
  register(registry, ['list_privileges', 'get_privilege_set'], false, async (ctx, args) => {
    if (ctx.method === 'get_privilege_set') {
      return privilegeSet(ctx, object(args[0]), text(args[1]), new Set(array<string>(args[2])));
    }
    const selected = await matchingPrivileges(ctx, args[2] ? object(args[2]) : undefined);
    return selected.filter(p => (!args[0] || p.principalName === args[0]) && (!args[1] || p.principalType === args[1]));
  });
  register(registry, ['set_ugi'], false, (_ctx, args) => array<string>(args[1]));
  register(registry, ['add_token', 'get_token', 'remove_token', 'get_all_token_identifiers'], true, async (ctx, args) => {
    const catalog = ctx.catalog();
    if (ctx.method === 'get_all_token_identifiers') {
      return (await ctx.tx.list<StructValue>({ kind: 'token', catalog })).map(row => row.key.key);
    }
    const address = key('token', catalog, '', '', text(args[0]));
    const old = await ctx.tx.get<StructValue>(address);
    if (ctx.method === 'get_token') return old ? text(old.value) : '';
    if (ctx.method === 'remove_token') { if (old) await ctx.tx.delete(address); return Boolean(old); }
    if (old) return false;
    await ctx.tx.put(address, { value: text(args[1]) });
    return true;
  });
  register(registry, ['add_master_key', 'update_master_key', 'remove_master_key', 'get_master_keys'], true, async (ctx, args) => {
    if (ctx.method === 'get_master_keys') {
      return (await ctx.tx.list<StructValue>({ kind: 'masterKey', catalog: ctx.catalog() })).map(row => text(row.value.value));
    }
    const id = ctx.method === 'add_master_key' ? Number(await ctx.tx.nextId('masterKey')) : integer(args[0]);
    const address = key('masterKey', ctx.catalog(), '', '', String(id).padStart(10, '0'));
    const old = await ctx.tx.get(address);
    if (ctx.method === 'remove_master_key') { if (old) await ctx.tx.delete(address); return Boolean(old); }
    if (ctx.method === 'update_master_key' && !old) fail('NoSuchObjectException', 'Master key not found');
    await ctx.tx.put(address, { value: text(ctx.method === 'add_master_key' ? args[0] : args[1]) });
    return ctx.method === 'add_master_key' ? id : undefined;
  });
}

export async function initializeRoles(ctx: ServiceContext): Promise<void> {
  for (const name of ['public', 'admin']) {
    const address = key('role', ctx.catalog(), '', '', name);
    if (!await ctx.tx.get(address)) await ctx.tx.put(address, { roleName: name, createTime: ctx.now(), ownerName: 'public' });
  }
}
