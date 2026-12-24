import type { StructValue } from '../protocol/schema-types.js';
import { inheritPartitionPrivileges, privilegeSet, removePartitionPrivileges, rewritePartitionPrivileges } from './authorization.js';
import {
  array, fail, integer, key, limit, matchesPattern, object, register, type Registry,
  type ServiceContext, text,
} from './common.js';
import { compileFilter, type FilterField } from './filter.js';
import { compileHiveExpression } from './hive-expression.js';
import { projectMetadata } from './projection.js';
import { regularExpression } from './regular-expression.js';
import { ownsFiles, storageDescriptor } from './tables.js';
import { readAccurateStats, reconcileStatistics, withoutColumnStatistics } from './statistics.js';
import {
  childLocation, partitionName, partitionSpec, unescapePartitionValue, warehouseLocation, withinLocation,
} from './warehouse.js';

/** A partition known by its name and values, before its full metadata is read. */
type Candidate = { name: string; values: string[] };

function keys(table: StructValue): StructValue[] { return array<StructValue>(table.partitionKeys); }

function nameOf(table: StructValue, values: string[]): string {
  try { return partitionName(keys(table), values); }
  catch {
    return fail('MetaException', 'Incorrect number of partition values. Expected ' + keys(table).length + ', got ' + values.length);
  }
}

function valuesFromName(
  table: StructValue, name: string, error = 'NoSuchObjectException',
): string[] {
  let spec: Record<string, string>;
  try { spec = partitionSpec(name); }
  catch { return fail(error, 'Invalid partition name ' + name); }
  const values = keys(table).map(field => spec[text(field.name).toLowerCase()]);
  if (values.some(value => value === undefined) || Object.keys(spec).length !== values.length) {
    return fail(error, 'Partition name does not match the table keys: ' + name);
  }
  return values as string[];
}

function rowFor(table: StructValue, part: { values?: unknown }): Record<string, FilterField> {
  const values = array<string>(part.values);
  return Object.fromEntries(keys(table).map((field, index) => {
    const type = text(field.type).toLowerCase();
    const numeric = /^(tinyint|smallint|int|bigint|float|double|decimal)(\b|\()/.test(type);
    return [text(field.name).toLowerCase(), { value: values[index] ?? null, numeric }];
  }));
}

function defaultPartitionName(ctx: ServiceContext, requested?: unknown): string {
  return text(requested) || text(ctx.settings.config['metastore.default.partition.name']) ||
    text(ctx.settings.config['hive.exec.default.partition.name']) || '__HIVE_DEFAULT_PARTITION__';
}

function orderPartitions(table: StructValue, parts: Candidate[], order: string, defaultName: string): Candidate[] {
  const sections = order.split(':');
  if (!order.trim() || sections.length !== 2) return parts;
  const positions = sections[0]!.split(','), directions = sections[1]!;
  if (positions.length !== directions.length) fail('MetaException', 'Partition order positions and directions do not match');
  const fields = keys(table);
  const specs = positions.map((position, index) => {
    if (!/^[+-]?\d+$/.test(position)) fail('MetaException', 'Invalid partition order position');
    const keyIndex = Number(position);
    if (!Number.isSafeInteger(keyIndex) || keyIndex < 0 || keyIndex >= fields.length) {
      fail('MetaException', 'Partition order position is out of range');
    }
    return { keyIndex, ascending: directions[index] === '+', integral: /^(tinyint|smallint|int|bigint)$/i.test(text(fields[keyIndex]?.type)) };
  });
  return [...parts].sort((a, b) => {
    const first = a.values, second = b.values;
    for (const spec of specs) {
      const x = first[spec.keyIndex] ?? '', y = second[spec.keyIndex] ?? '';
      if (x === y) continue;
      let comparison: number;
      if (x === defaultName || y === defaultName) comparison = x === defaultName ? 1 : -1;
      else if (spec.integral && /^[+-]?\d+$/.test(x) && /^[+-]?\d+$/.test(y)) {
        const left = BigInt(x), right = BigInt(y);
        comparison = left < right ? -1 : left > right ? 1 : 0;
      } else comparison = x < y ? -1 : 1;
      if (comparison) return spec.ascending ? comparison : -comparison;
    }
    return 0;
  });
}

async function allPartitions(ctx: ServiceContext, catalog: string, db: string, name: string): Promise<StructValue[]> {
  await ctx.requireTable(catalog, db, name);
  return (await ctx.tx.list<StructValue>({ kind: 'partition', catalog, database: db, table: name })).map(row => row.value);
}

/** Lists partition names and values without reading each partition's descriptor. */
async function candidates(ctx: ServiceContext, catalog: string, db: string, name: string): Promise<Candidate[]> {
  const scope = { kind: 'partition', catalog, database: db, table: name };
  const found = (await ctx.listKeys(scope)).map(address => ({
    name: address.key,
    values: address.key.split('/').map(part => unescapePartitionValue(part.slice(part.indexOf('=') + 1))),
  }));
  // An empty value and the default partition share a name, so only the stored values tell them apart.
  const ambiguous = found.filter(part => part.values.includes('__HIVE_DEFAULT_PARTITION__'));
  if (ambiguous.length) {
    const stored = await ctx.getMany<StructValue>(scope, ambiguous.map(part => part.name));
    ambiguous.forEach((part, index) => { part.values = array<string>(stored[index]?.values); });
  }
  return found;
}

async function getPartition(
  ctx: ServiceContext, catalog: string, db: string, name: string, values: string[],
): Promise<StructValue> {
  const table = await ctx.requireTable(catalog, db, name);
  const partName = nameOf(table, values);
  const part = await ctx.tx.get<StructValue>(key('partition', catalog, db, name, partName));
  return part ?? fail('NoSuchObjectException', 'Partition ' + partName + ' does not exist');
}

async function withAuth(
  ctx: ServiceContext, table: StructValue, part: StructValue, catalog: string, db: string, name: string,
  user: unknown, groups: unknown,
): Promise<StructValue> {
  const parameters = table.parameters ? object(table.parameters) : {};
  if (text(parameters.PARTITION_LEVEL_PRIVILEGE).toUpperCase() !== 'TRUE') return part;
  const privileges = await privilegeSet(ctx, {
    objectType: 4, catName: catalog, dbName: db, objectName: name, partValues: part.values,
  }, text(user), new Set(array<string>(groups)));
  return { ...part, privileges };
}

function validateValues(ctx: ServiceContext, values: string[]): boolean {
  const pattern = ctx.config('metastore.partition.name.whitelist.pattern');
  return !pattern || values.every(regularExpression(pattern));
}

async function addPartitions(
  ctx: ServiceContext, catalog: string, db: string, name: string, inputs: StructValue[], ifNotExists: boolean,
): Promise<StructValue[]> {
  const table = await ctx.tx.get<StructValue>(key('table', catalog, db, name));
  if (!table) return fail('InvalidObjectException', 'Table ' + db + '.' + name + ' does not exist');
  if (!keys(table).length) fail('MetaException', 'Table ' + name + ' is not partitioned');
  const tableSd = object(table.sd), view = table.tableType === 'VIRTUAL_VIEW', time = ctx.now();
  const added: StructValue[] = [], names = new Set<string>();
  for (const input of inputs) {
    const values = array<string>(input.values), partName = nameOf(table, values);
    if (!validateValues(ctx, values)) fail('MetaException', 'Partition value contains a character that is not allowed: ' + partName);
    if (names.has(partName)) fail('MetaException', 'Duplicate partition in the request: ' + partName);
    names.add(partName);
    const address = key('partition', catalog, db, name, partName);
    if (await ctx.tx.get(address)) {
      if (ifNotExists) continue;
      fail('AlreadyExistsException', 'Partition ' + partName + ' already exists');
    }
    const inputSd = input.sd ? object(input.sd) : {};
    const sd = storageDescriptor({ ...tableSd, ...inputSd });
    if (view) delete sd.location;
    else sd.location = ctx.location(inputSd.location) || childLocation(text(tableSd.location), partName);
    const parameters = input.parameters ? { ...object(input.parameters) } : {};
    parameters.transient_lastDdlTime ??= String(time);
    const part: StructValue = {
      ...input, values, sd, catName: catalog, dbName: db, tableName: name,
      createTime: time, lastAccessTime: integer(input.lastAccessTime), parameters,
    };
    await ctx.tx.put(address, part);
    added.push(part);
  }
  if (!added.length) return added;
  await inheritPartitionPrivileges(ctx, catalog, db, name, added.map(part => array<string>(part.values)), table);
  await ctx.event('ADD_PARTITION', catalog, db, name, { tableObj: table, partitions: added });
  await ctx.mkdir(...added.map(part => text(object(part.sd).location)));
  return added;
}

async function removePartitions(
  ctx: ServiceContext, catalog: string, db: string, name: string, table: StructValue, names: Iterable<string>,
  deleteData: boolean, ignoreMissing = false,
): Promise<StructValue[]> {
  const removed: StructValue[] = [];
  for (const partName of new Set(names)) {
    const address = key('partition', catalog, db, name, partName);
    const part = await ctx.tx.get<StructValue>(address);
    if (!part) {
      if (ignoreMissing) continue;
      return fail('NoSuchObjectException', 'Partition ' + partName + ' does not exist');
    }
    if (deleteData && ownsFiles(table)) {
      const parameters = part.parameters ? object(part.parameters) : {};
      const archived = text(parameters.is_archived).toLowerCase() === 'true';
      const location = archived ? text(parameters.original_location) : part.sd ? text(object(part.sd).location) : '';
      if (archived && !location) fail('MetaException', 'Archived partition has no original location');
      await ctx.remove(location);
    }
    await ctx.tx.delete(address);
    await ctx.tx.delete(key('partitionStats', catalog, db, name, partName));
    await ctx.tx.delete(key('partitionEvent', catalog, db, name, JSON.stringify([partName, 1])));
    removed.push(part);
  }
  if (!removed.length) return removed;
  await removePartitionPrivileges(ctx, catalog, db, name, removed.map(part => array<string>(part.values)));
  await ctx.event('DROP_PARTITION', catalog, db, name, { tableObj: table, partitions: removed });
  return removed;
}

function partial(table: StructValue, part: Candidate, values: string[]): boolean {
  if (values.length > keys(table).length) fail('MetaException', 'Incorrect number of partition values');
  return values.every((value, index) => value === '' || value === part.values[index]);
}

function partitionSpecs(catalog: string, db: string, name: string, table: StructValue, partitions: StructValue[]): StructValue[] {
  const tablePath = text(object(table.sd).location);
  const firstBuckets = integer((partitions[0]?.sd as StructValue | undefined)?.numBuckets);
  const groups = new Map<string, { sd: StructValue; partitions: StructValue[] }>();
  const outside: StructValue[] = [];
  const identity = { catName: catalog, dbName: db, tableName: name };
  for (const part of partitions) {
    const sd = part.sd ? object(part.sd) : undefined;
    const location = typeof sd?.location === 'string' ? sd.location : undefined;
    const skewed = sd?.skewedInfo ? array(object(sd.skewedInfo).skewedColNames).length > 0 : false;
    const separate = skewed || (sd && integer(sd.numBuckets) !== firstBuckets);
    const base = !separate && location?.startsWith(tablePath) ? tablePath : location;
    if (base !== undefined && base !== tablePath) { outside.push(part); continue; }
    const descriptor = sd ? [sd.cols, sd.inputFormat, sd.outputFormat, sd.serdeInfo] : null;
    const groupKey = JSON.stringify([base, descriptor], (_key, value: unknown) => {
      if (!value || typeof value !== 'object' || Array.isArray(value)) return value;
      return Object.fromEntries(Object.entries(value).sort(([a], [b]) => a.localeCompare(b)));
    });
    let group = groups.get(groupKey);
    if (!group) {
      group = { sd: sd ? { ...sd, ...(base === undefined ? {} : { location: base }) } : {}, partitions: [] };
      groups.set(groupKey, group);
    }
    group.partitions.push({
      values: part.values, createTime: part.createTime, lastAccessTime: part.lastAccessTime,
      parameters: part.parameters, ...(location === undefined ? {} : { relativePath: location.slice(tablePath.length) }),
    });
  }
  const specs = [...groups.values()].map(group => ({
    ...identity, ...(group.sd.location === undefined ? {} : { rootPath: group.sd.location }),
    sharedSDPartitionSpec: group,
  }));
  return outside.length ? [...specs, { ...identity, partitionList: { partitions: outside } }] : specs;
}

async function expression<T extends { values?: unknown }>(
  ctx: ServiceContext, expr: unknown, parts: T[], table: StructValue, requestedDefault?: unknown,
): Promise<{ partitions: T[]; hasUnknownPartitions: boolean }> {
  if (!(expr instanceof Uint8Array) || !expr.length) return { partitions: parts, hasUnknownPartitions: false };
  const defaultName = defaultPartitionName(ctx, requestedDefault);
  const evaluate = compileHiveExpression(expr, keys(table), defaultName);
  if (!evaluate) return { partitions: parts, hasUnknownPartitions: true };
  let hasUnknownPartitions = false;
  const partitions = parts.filter(part => {
    const values = array<string>(part.values);
    const result = evaluate(values);
    if (result === undefined) {
      hasUnknownPartitions = true;
      return true;
    }
    if (result !== null) return result;
    if (values.includes(defaultName)) return false;
    hasUnknownPartitions = true;
    return true;
  });
  return { partitions, hasUnknownPartitions };
}

/** Evaluates an expression with the configured evaluator, which reads complete partitions. */
async function evaluate(
  ctx: ServiceContext, expr: unknown, parts: StructValue[], table: StructValue, requestedDefault?: unknown,
): Promise<{ partitions: StructValue[]; hasUnknownPartitions: boolean }> {
  if (ctx.settings.evaluatePartitionExpression && expr instanceof Uint8Array && expr.length) {
    return ctx.settings.evaluatePartitionExpression(expr, parts, table, {
      defaultPartitionName: defaultPartitionName(ctx, requestedDefault),
    });
  }
  return expression(ctx, expr, parts, table, requestedDefault);
}

function filterParts<T extends { values?: unknown }>(table: StructValue, parts: T[], filter: string): T[] {
  const allowed = new Set(keys(table).map(field => text(field.name).toLowerCase()));
  const predicate = compileFilter(filter, allowed);
  return parts.filter(part => predicate(rowFor(table, part)));
}

async function alterPartition(
  ctx: ServiceContext, catalog: string, db: string, name: string, input: StructValue, oldValues?: string[],
): Promise<void> {
  const table = await ctx.requireTable(catalog, db, name);
  const values = array<string>(input.values);
  const previous = nameOf(table, oldValues ?? values), next = nameOf(table, values), renamed = previous !== next;
  const old = await ctx.tx.get<StructValue>(key('partition', catalog, db, name, previous));
  if (!old) return fail('InvalidOperationException', 'Partition ' + previous + ' does not exist');
  const oldLocation = text(object(old.sd).location);
  const sd = storageDescriptor(input.sd ? object(input.sd) : object(old.sd));
  if (table.tableType === 'VIRTUAL_VIEW') delete sd.location;
  else sd.location = ctx.location(sd.location) || oldLocation;
  if (renamed) {
    if (await ctx.tx.get(key('partition', catalog, db, name, next))) {
      fail('InvalidOperationException', 'Partition ' + next + ' already exists');
    }
    if (!validateValues(ctx, values)) fail('MetaException', 'Partition value contains a character that is not allowed: ' + next);
    if (oldLocation && !ownsFiles(table)) sd.location = oldLocation;
    else if (oldLocation) {
      const base = text(object(table.sd).location), source = childLocation(base, previous);
      const destination = childLocation(base, next);
      if (warehouseLocation(oldLocation) === source && sd.location === source && await ctx.move(source, destination)) {
        sd.location = destination;
      }
    }
    await ctx.tx.delete(key('partition', catalog, db, name, previous));
    const stats = await ctx.tx.get<StructValue>(key('partitionStats', catalog, db, name, previous));
    if (stats) {
      await ctx.tx.delete(key('partitionStats', catalog, db, name, previous));
      const moved = Object.fromEntries(Object.entries(stats).map(([engine, value]) => {
        const entry = object(value);
        return [engine, { ...entry, statsDesc: { ...object(entry.statsDesc), partName: next } }];
      }));
      await ctx.tx.put(key('partitionStats', catalog, db, name, next), moved);
    }
    const eventKey = key('partitionEvent', catalog, db, name, JSON.stringify([previous, 1]));
    const event = await ctx.tx.get(eventKey);
    if (event) {
      await ctx.tx.delete(eventKey);
      await ctx.tx.put(key('partitionEvent', catalog, db, name, JSON.stringify([next, 1])), event);
    }
    await rewritePartitionPrivileges(ctx, catalog, db, name, oldValues ?? values, values);
  }
  const parameters = { ...object(input.parameters ?? old.parameters ?? {}) };
  if (!Number(parameters.transient_lastDdlTime)) parameters.transient_lastDdlTime = String(ctx.now());
  const updated: StructValue = {
    ...old, ...input, sd, parameters, createTime: integer(input.createTime) || old.createTime,
    catName: catalog, dbName: db, tableName: name,
  };
  await ctx.tx.put(key('partition', catalog, db, name, next), updated);
  await reconcileStatistics(ctx, catalog, db, name, next, sd.cols);
  await ctx.event('ALTER_PARTITION', catalog, db, name, { tableObj: table, partitionObjBefore: old, partitionObjAfter: updated });
}

function validateExchangeLocations(existing: string[], moves: Array<{ source: string; destination: string }>): void {
  const normalize = (location: string) => warehouseLocation(location);
  const counts = new Map<string, number>();
  for (const location of [...existing, ...moves.map(move => move.destination)]) {
    if (!location) continue;
    const path = normalize(location);
    counts.set(path, (counts.get(path) ?? 0) + 1);
  }
  const paths = [...counts.keys()].sort();
  const overlaps = (location: string): boolean => {
    const path = normalize(location);
    if ((counts.get(path) ?? 0) > 1) return true;
    for (let index = path.lastIndexOf('/'); index >= 0; index = path.lastIndexOf('/', index - 1)) {
      if (counts.has(path.slice(0, index))) return true;
      if (index === 0) break;
    }
    const prefix = path + '/';
    let low = 0, high = paths.length;
    while (low < high) {
      const middle = Math.floor((low + high) / 2);
      if (paths[middle]! < prefix) low = middle + 1;
      else high = middle;
    }
    return paths[low]?.startsWith(prefix) ?? false;
  };
  if (moves.some(move => overlaps(move.source) || overlaps(move.destination))) {
    fail('MetaException', 'Partition exchange locations overlap');
  }
}

export function registerPartitions(registry: Registry): void {
  register(registry, ['add_partition', 'add_partition_with_environment_context', 'add_partitions',
    'add_partitions_req', 'add_partitions_pspec'], true, async (ctx, args) => {
    const req = ctx.method === 'add_partitions_req' ? object(args[0]) : undefined;
    if (ctx.method === 'add_partitions_pspec') {
      const specs = array<StructValue>(args[0]);
      let count = 0;
      for (const spec of specs) {
        const [catalog, db] = ctx.address(spec.catName, spec.dbName);
        const name = ctx.table(spec.tableName);
        let parts = array<StructValue>((spec.partitionList as StructValue | undefined)?.partitions);
        if (spec.sharedSDPartitionSpec) {
          const shared = object(spec.sharedSDPartitionSpec);
          const sd = object(shared.sd);
          const root = text(spec.rootPath) || text(sd.location);
          parts = array<StructValue>(shared.partitions).map(part => {
            const { relativePath, ...fields } = part;
            let location = root;
            if (relativePath) {
              try { location = childLocation(root, text(relativePath)); }
              catch { return fail('InvalidObjectException', 'Invalid partition relative path'); }
            }
            return { ...fields, sd: { ...sd, location } };
          });
        }
        count += (await addPartitions(ctx, catalog, db, name, parts, false)).length;
      }
      return count;
    }
    const parts = req ? array<StructValue>(req.parts)
      : ctx.method === 'add_partitions' ? array<StructValue>(args[0]) : [object(args[0])];
    if (!parts.length) return req ? { partitions: [] } : 0;
    const first = parts[0]!;
    const [catalog, db] = ctx.address(req?.catName ?? first.catName, req?.dbName ?? first.dbName);
    const name = ctx.table(req?.tblName ?? first.tableName);
    for (const part of parts) {
      const [partCatalog, partDb] = part.dbName ? ctx.address(part.catName ?? catalog, part.dbName) : [catalog, db];
      if (partCatalog !== catalog || partDb !== db || part.tableName && ctx.table(part.tableName) !== name) {
        fail('MetaException', 'All partitions must belong to the same table');
      }
    }
    const added = await addPartitions(ctx, catalog, db, name, parts, Boolean(req?.ifNotExists));
    if (req) return req.needResult === false ? {} : { partitions: added };
    return ctx.method === 'add_partitions' ? added.length : added[0];
  });
  register(registry, ['append_partition', 'append_partition_with_environment_context', 'append_partition_by_name',
    'append_partition_by_name_with_environment_context', 'append_partition_req'], true, async (ctx, args) => {
    const req = ctx.method === 'append_partition_req' ? object(args[0]) : undefined;
    const [catalog, db] = ctx.address(req?.catalogName, req?.dbName ?? args[0]);
    const name = ctx.table(req?.tableName ?? args[1]);
    const table = await ctx.requireTable(catalog, db, name);
    const partName = text(req?.name ?? (typeof args[2] === 'string' ? args[2] : undefined));
    const values = partName ? valuesFromName(table, partName, 'InvalidObjectException') : array<string>(req?.partVals ?? args[2]);
    if (table.tableType === 'VIRTUAL_VIEW') fail('MetaException', 'Cannot append a partition to a view');
    return (await addPartitions(ctx, catalog, db, name, [{ values }], false))[0];
  });
  register(registry, ['get_partition', 'get_partition_with_auth', 'get_partition_by_name', 'get_partition_req'], false,
    async (ctx, args) => {
      const req = ctx.method === 'get_partition_req' ? object(args[0]) : undefined;
      const [catalog, db] = ctx.address(req?.catName, req?.dbName ?? args[0]);
      const name = ctx.table(req?.tblName ?? args[1]);
      const table = await ctx.requireTable(catalog, db, name);
      const raw = req?.partVals ?? args[2];
      const values = typeof raw === 'string' ? valuesFromName(table, raw) : array<string>(raw);
      const part = await getPartition(ctx, catalog, db, name, values);
      if (ctx.method === 'get_partition_with_auth') return withAuth(ctx, table, part, catalog, db, name, args[3], args[4]);
      return req ? { partition: part } : part;
    });
  register(registry, ['drop_partition', 'drop_partition_with_environment_context', 'drop_partition_by_name',
    'drop_partition_by_name_with_environment_context', 'drop_partition_req'], true, async (ctx, args) => {
    const req = ctx.method === 'drop_partition_req' ? object(args[0]) : undefined;
    const [catalog, db] = ctx.address(req?.catName, req?.dbName ?? args[0]);
    const name = ctx.table(req?.tblName ?? args[1]);
    const table = await ctx.requireTable(catalog, db, name);
    const raw = req?.partName || req?.partVals || args[2];
    const values = typeof raw === 'string' ? valuesFromName(table, raw) : array<string>(raw);
    await removePartitions(ctx, catalog, db, name, table, [nameOf(table, values)], Boolean(req?.deleteData ?? args[3]));
    return true;
  });
  register(registry, ['drop_partitions_req'], true, async (ctx, args) => {
    const req = object(args[0]);
    const [catalog, db] = ctx.address(req.catName, req.dbName);
    const name = ctx.table(req.tblName);
    const table = await ctx.requireTable(catalog, db, name);
    const spec = object(req.parts);
    let names = array<string>(spec.names).map(partName => nameOf(table, valuesFromName(table, partName)));
    if (spec.exprs !== undefined) {
      names = [];
      const existing = await allPartitions(ctx, catalog, db, name);
      for (const item of array<StructValue>(spec.exprs)) {
        if (!(item.expr instanceof Uint8Array) || !item.expr.length) fail('MetaException', 'A partition expression is required');
        const result = await evaluate(ctx, item.expr, existing, table);
        if (result.hasUnknownPartitions) fail('MetaException', 'Unexpected unknown partitions to drop');
        if (!result.partitions.length && req.ifExists === false) {
          fail('NoSuchObjectException', 'Some partitions to drop are missing');
        }
        for (const part of result.partitions) {
          const parameters = part.parameters ? object(part.parameters) : {};
          if (!req.ignoreProtection && item.partArchiveLevel !== undefined &&
              text(parameters.is_archived).toLowerCase() === 'true') {
            const level = parameters.archiving_level === undefined ? keys(table).length : Number(parameters.archiving_level);
            if (!Number.isInteger(level) || level < Number(item.partArchiveLevel)) {
              fail('MetaException', 'Cannot drop a subset of an archived partition');
            }
          }
          names.push(nameOf(table, array<string>(part.values)));
        }
      }
    } else if (spec.names === undefined) fail('MetaException', 'Partition spec is not set');
    const parts = await removePartitions(ctx, catalog, db, name, table, names, Boolean(req.deleteData), req.ifExists !== false);
    return req.needResult === false ? {} : { partitions: req.skipColumnSchemaForPartition
      ? parts.map(part => projectMetadata(part, undefined, { skipColumns: true })) : parts };
  });
  const listMethods = [
    'get_partitions', 'get_partitions_with_auth', 'get_partitions_req', 'get_partitions_pspec',
    'get_partition_names', 'fetch_partition_names_req', 'get_partitions_ps', 'get_partitions_ps_with_auth',
    'get_partitions_ps_with_auth_req', 'get_partition_names_ps', 'get_partition_names_ps_req',
    'get_partitions_by_filter', 'get_partitions_by_filter_req', 'get_part_specs_by_filter',
    'get_num_partitions_by_filter', 'get_partitions_by_names', 'get_partitions_by_names_req',
    'get_partitions_by_expr', 'get_partitions_spec_by_expr', 'get_partition_names_req', 'get_partitions_with_specs',
  ];
  register(registry, listMethods, false, async (ctx, args) => {
    const req = args[0] && typeof args[0] === 'object' ? object(args[0]) : undefined;
    const [catalog, db] = ctx.address(req?.catName, req?.dbName ?? req?.db_name ?? args[0]);
    const name = ctx.table(req?.tblName ?? req?.tbl_name ?? args[1]);
    const method = ctx.method, scope = { kind: 'partition', catalog, database: db, table: name };
    const table = await ctx.tx.get<StructValue>(key('table', catalog, db, name));
    if (!table) {
      if (['get_partitions', 'get_partition_names', 'fetch_partition_names_req'].includes(method)) return [];
      return fail('NoSuchObjectException', db + '.' + name + ' table not found');
    }
    let max: unknown = req?.maxParts ?? (req ? -1 : args[2]);
    let found = method.includes('by_names')
      ? array<string>(req?.names ?? args[2]).map(partName => {
        try { return { name: nameOf(table, valuesFromName(table, partName)), values: [] }; }
        catch { return { name: partName, values: [] }; }
      })
      : await candidates(ctx, catalog, db, name);
    const total = method.includes('by_names') ? -1 : found.length;
    if (method.includes('by_names')) max = -1;
    if (['get_partitions_ps', 'get_partitions_ps_with_auth', 'get_partitions_ps_with_auth_req',
      'get_partition_names_ps', 'get_partition_names_ps_req'].includes(method)) {
      const values = array<string>(req?.partVals ?? req?.partValues ?? args[2]);
      if (!values.length) fail('MetaException', 'Partition values are required');
      found = found.filter(part => partial(table, part, values));
      max = req?.maxParts ?? args[3];
      if (req?.partNames) {
        const names = new Set(array<string>(req.partNames));
        found = found.filter(part => names.has(part.name));
      }
    }
    if (method.includes('by_filter') || method === 'get_part_specs_by_filter' || method === 'get_num_partitions_by_filter') {
      found = filterParts(table, found, text(req?.filter ?? args[2]));
      max = req?.maxParts ?? args[3];
    }
    if (method === 'get_partitions_with_specs' && req?.filterSpec) {
      const spec = object(req.filterSpec);
      const filters = array<string>(spec.filters);
      if (spec.filterMode === 0) {
        const names = new Set(filters);
        found = found.filter(part => names.has(part.name));
      } else if (spec.filterMode === 1) {
        found = found.filter(part => partial(table, part, filters));
      } else if (spec.filterMode === 2) {
        for (const filter of filters) found = filterParts(table, found, filter);
      } else if (spec.filterMode !== undefined) fail('MetaException', 'Unsupported partition filter mode');
    }
    const read = async (selected: Candidate[]): Promise<StructValue[]> => selected.length === total
      ? (await ctx.tx.list<StructValue>(scope)).map(row => row.value)
      : ctx.getMany<StructValue>(scope, selected.map(part => part.name));
    let unknown = false;
    if (method.includes('by_expr') || method === 'get_partition_names_req') {
      const expr = req?.expr;
      const emptyNamesFilter = method === 'get_partition_names_req' && expr instanceof Uint8Array &&
        expr.length === 1 && expr[0] === 255;
      if (!emptyNamesFilter && ctx.settings.evaluatePartitionExpression && expr instanceof Uint8Array && expr.length) {
        const result = await evaluate(ctx, expr, await read(found), table, req?.defaultPartitionName);
        found = result.partitions.map(part => {
          const values = array<string>(part.values);
          return { name: nameOf(table, values), values };
        });
        unknown = result.hasUnknownPartitions;
      } else {
        const result = await expression(ctx, emptyNamesFilter ? undefined : expr, found, table, req?.defaultPartitionName);
        found = result.partitions;
        unknown = result.hasUnknownPartitions;
      }
    }
    if (method === 'get_partition_names_req') {
      found = orderPartitions(table, found, text(req?.order), defaultPartitionName(ctx, req?.defaultPartitionName));
    }
    if (method === 'get_num_partitions_by_filter') return found.length;
    found = limit(found, max);
    if (method.includes('names') && !method.includes('by_names')) {
      if (unknown) fail('MetaException', 'Serialized partition expressions require an expression evaluator');
      const names = found.map(part => part.name);
      return method.endsWith('_req') && method.includes('_ps_') ? { names } : names;
    }
    let parts = await read(found);
    if (method === 'get_partitions_with_auth' || method === 'get_partitions_ps_with_auth' ||
        method === 'get_partitions_ps_with_auth_req' || method === 'get_partitions_with_specs' && req?.withAuth) {
      const user = req?.userName ?? req?.user ?? args[method === 'get_partitions_with_auth' ? 3 : 4];
      const groups = req?.groupNames ?? args[method === 'get_partitions_with_auth' ? 4 : 5];
      parts = await Promise.all(parts.map(part => withAuth(ctx, table, part, catalog, db, name, user, groups)));
    }
    if (method === 'get_partitions_by_names_req' && req?.get_col_stats) {
      const engine = text(req.engine, 'hive');
      parts = await Promise.all(parts.map(async part => {
        const partName = nameOf(table, array<string>(part.values));
        const stats = await readAccurateStats(ctx, catalog, db, name, partName, engine, part.parameters);
        return stats ? { ...part, colStats: stats } : part;
      }));
    }
    if (req) {
      parts = parts.map(part => projectMetadata(part, req.projectionSpec, {
        include: req.includeParamKeyPattern, exclude: req.excludeParamKeyPattern,
        skipColumns: req.skipColumnSchemaForPartition === true,
      }));
    }
    if (method === 'get_partitions_by_expr') return { partitions: parts, hasUnknownPartitions: unknown };
    if (method === 'get_partitions_spec_by_expr') {
      return { partitionsSpec: partitionSpecs(catalog, db, name, table, parts), hasUnknownPartitions: unknown };
    }
    if (method === 'get_partitions_with_specs') {
      return { partitionSpec: partitionSpecs(catalog, db, name, table, parts) };
    }
    if (method === 'get_partitions_pspec' || method === 'get_part_specs_by_filter') {
      return partitionSpecs(catalog, db, name, table, parts);
    }
    if (method === 'get_partitions_req' || method === 'get_partitions_ps_with_auth_req' || method === 'get_partitions_by_names_req') {
      return { partitions: parts };
    }
    return parts;
  });
  register(registry, ['get_partition_values'], false, async (ctx, args) => {
    const req = object(args[0]);
    const [catalog, db] = ctx.address(req.catName, req.dbName);
    const name = ctx.table(req.tblName);
    const table = await ctx.requireTable(catalog, db, name);
    const fields = keys(table).map(field => text(field.name).toLowerCase());
    const select = (values: unknown): number[] => array<StructValue>(values).map(field => {
      const index = fields.indexOf(text(field.name).toLowerCase());
      return index < 0 ? fail('MetaException', 'Unknown partition key ' + text(field.name)) : index;
    });
    const selected = select(req.partitionKeys);
    if (!selected.length) fail('MetaException', 'At least one partition key is required');
    const order = req.partitionOrder ? select(req.partitionOrder) : fields.map((_, index) => index);
    const parts = filterParts(table, await candidates(ctx, catalog, db, name), text(req.filter));
    const direction = req.ascending === false ? -1 : 1;
    // Hive reads these values from the partition name, so they stay escaped.
    const values = parts.map(part => part.name.split('/').map(value => value.slice(value.indexOf('=') + 1))).sort((a, b) => {
      for (const index of order) {
        const x = a[index] ?? '', y = b[index] ?? '';
        if (x !== y) return direction * (x < y ? -1 : 1);
      }
      return 0;
    }).map(part => selected.map(index => part[index] ?? ''));
    const rows = req.applyDistinct === false ? values :
      [...new Map(values.map(row => [JSON.stringify(row), row])).values()];
    const max = typeof req.maxParts === 'bigint' ? req.maxParts : BigInt(integer(req.maxParts, -1));
    return { partitionValues: (max > 0n ? rows.slice(0, Number(max > BigInt(rows.length) ? BigInt(rows.length) : max)) : rows)
      .map(row => ({ row })) };
  });
  register(registry, ['markPartitionForEvent', 'isPartitionMarkedForEvent'], true, async (ctx, args) => {
    const [catalog, db] = ctx.address(undefined, args[0]);
    const name = ctx.table(args[1]);
    const table = await ctx.tx.get<StructValue>(key('table', catalog, db, name));
    if (!table) {
      if (ctx.method === 'isPartitionMarkedForEvent') return false;
      return fail('UnknownTableException', 'Unknown table ' + db + '.' + name);
    }
    const spec = object(args[2]);
    const values = keys(table).map(field => text(spec[text(field.name).toLowerCase()]));
    const partName = nameOf(table, values);
    if (integer(args[3]) !== 1) fail('MetaException', 'Unsupported partition event type');
    const address = key('partitionEvent', catalog, db, name, JSON.stringify([partName, args[3]]));
    if (ctx.method === 'isPartitionMarkedForEvent') return Boolean(await ctx.tx.get(address));
    await ctx.tx.put(address, { time: ctx.now() });
  });
  register(registry, ['alter_partition', 'alter_partition_with_environment_context', 'alter_partitions',
    'alter_partitions_with_environment_context', 'alter_partitions_req', 'rename_partition', 'rename_partition_req'], true,
    async (ctx, args) => {
      const req = args.length === 1 ? object(args[0]) : undefined;
      const [catalog, db] = ctx.address(req?.catName, req?.dbName ?? args[0]);
      const name = ctx.table(req?.tableName ?? args[1]);
      const rename = ctx.method.startsWith('rename_');
      const parts = req ? (req.partitions ? array<StructValue>(req.partitions) : [object(req.newPart)])
        : Array.isArray(args[2]) && !rename ? array<StructValue>(args[2])
        : [object(rename ? args[3] : args[2])];
      for (const part of parts) {
        await alterPartition(ctx, catalog, db, name, part, rename ? array<string>(req?.partVals ?? args[2]) : undefined);
      }
      return req ? {} : undefined;
    });
  register(registry, ['exchange_partition', 'exchange_partitions'], true, async (ctx, args) => {
    const spec = object(args[0]);
    const [sourceCat, sourceDb] = ctx.address(undefined, args[1]);
    const source = ctx.table(args[2]);
    const [destCat, destDb] = ctx.address(undefined, args[3]);
    const dest = ctx.table(args[4]);
    if (sourceCat !== destCat) fail('MetaException', 'Partitions cannot be exchanged across catalogs');
    if (sourceDb === destDb && source === dest) fail('MetaException', 'Source and destination tables must differ');
    const from = await ctx.requireTable(sourceCat, sourceDb, source);
    const to = await ctx.requireTable(destCat, destDb, dest);
    const schema = (fields: unknown) => array<StructValue>(fields).map(field => [field.name, field.type]);
    if (!keys(from).length || JSON.stringify(schema(keys(from))) !== JSON.stringify(schema(keys(to))) ||
        JSON.stringify(schema(object(from.sd).cols)) !== JSON.stringify(schema(object(to.sd).cols))) {
      fail('MetaException', 'The tables have different schemas');
    }
    const keyNames = keys(from).map(field => text(field.name).toLowerCase());
    const filters = new Map<string, string>();
    for (const [field, value] of Object.entries(spec)) {
      const name = field.toLowerCase();
      if (!keyNames.includes(name) || filters.has(name) || typeof value !== 'string') {
        fail('MetaException', 'Invalid partition specification');
      }
      filters.set(name, value);
    }
    const sourceParts = await allPartitions(ctx, sourceCat, sourceDb, source);
    const destParts = await allPartitions(ctx, destCat, destDb, dest);
    const selected = sourceParts.filter(part => {
      const values = array<string>(part.values);
      return keyNames.every((name, index) => !filters.get(name) || filters.get(name) === values[index]);
    });
    if (!selected.length) fail('MetaException', 'No matching partitions were found');
    const sourceRoot = text(object(from.sd).location), destRoot = text(object(to.sd).location);
    if (!sourceRoot || !destRoot || withinLocation(sourceRoot, destRoot) || withinLocation(destRoot, sourceRoot)) {
      fail('MetaException', 'Table locations must be distinct and separate');
    }
    const destNames = new Set(destParts.map(part => nameOf(to, array<string>(part.values))));
    const moves = selected.map(part => {
      const values = array<string>(part.values), name = nameOf(from, values);
      if (destNames.has(name)) fail('MetaException', 'Destination partition already exists: ' + name);
      const parameters = part.parameters ? object(part.parameters) : {};
      const location = text(object(part.sd).location);
      if (text(parameters.is_archived).toLowerCase() === 'true' || !location ||
          withinLocation(location, sourceRoot) || withinLocation(location, destRoot) || withinLocation(destRoot, location)) {
        fail('MetaException', 'Partition location cannot be exchanged: ' + name);
      }
      return { part, values, name, source: location, destination: childLocation(destRoot, name) };
    });
    const locations = [...sourceParts, ...destParts].map(part => part.sd ? text(object(part.sd).location) : '');
    validateExchangeLocations(locations, moves);
    const result: StructValue[] = [];
    for (const move of moves) {
      const { part, name, values } = move;
      const moved: StructValue = { ...part, catName: destCat, dbName: destDb, tableName: dest,
        sd: { ...object(part.sd), location: move.destination }, parameters: withoutColumnStatistics(part.parameters) };
      delete moved.colStats;
      delete moved.privileges;
      delete moved.isStatsCompliant;
      await ctx.move(warehouseLocation(move.source), move.destination, true);
      await ctx.tx.delete(key('partition', sourceCat, sourceDb, source, name));
      await ctx.tx.delete(key('partitionStats', sourceCat, sourceDb, source, name));
      await ctx.tx.delete(key('partitionEvent', sourceCat, sourceDb, source, JSON.stringify([name, 1])));
      await ctx.tx.put(key('partition', destCat, destDb, dest, name), moved);
      result.push(moved);
    }
    await removePartitionPrivileges(ctx, sourceCat, sourceDb, source, moves.map(move => move.values));
    await inheritPartitionPrivileges(ctx, destCat, destDb, dest, moves.map(move => move.values), to);
    await ctx.event('ADD_PARTITION', destCat, destDb, dest, { tableObj: to, partitions: result });
    for (const move of moves) {
      await ctx.event('DROP_PARTITION', sourceCat, sourceDb, source, { tableObj: from, partitions: [move.part] });
    }
    return ctx.method === 'exchange_partition' ? {} : result;
  });
  register(registry, ['partition_name_to_vals', 'partition_name_to_spec', 'partition_name_has_valid_characters'], false,
    (ctx, args) => {
      if (ctx.method === 'partition_name_has_valid_characters') {
        const valid = validateValues(ctx, array<string>(args[0]));
        if (!valid && args[1]) fail('MetaException', 'Invalid partition name characters');
        return valid;
      }
      const name = text(args[0]);
      if (ctx.method === 'partition_name_to_vals') {
        return name.split('/').filter(part => part.includes('='))
          .map(part => unescapePartitionValue(part.slice(part.indexOf('=') + 1)));
      }
      try { return partitionSpec(name); }
      catch { return fail('MetaException', 'Invalid partition name'); }
    });
  register(registry, ['truncate_table', 'truncate_table_req'], true, async (ctx, args) => {
    const req = ctx.method === 'truncate_table_req' ? object(args[0]) : undefined;
    const [catalog, db] = ctx.address(req?.catName, req?.dbName ?? args[0]);
    const name = ctx.table(req?.tableName ?? args[1]);
    const table = await ctx.requireTable(catalog, db, name);
    if (!ownsFiles(table)) fail('MetaException', 'Only managed tables and external tables with external.table.purge can be truncated');
    const parameters = table.parameters ? object(table.parameters) : {};
    const acid = text(parameters.transactional).toLowerCase() === 'true';
    const writeId = typeof req?.writeId === 'bigint' ? req.writeId : -1n;
    const environment = req?.environmentContext ?? args[3];
    const properties = environment ? (object(environment).properties ?? {}) as StructValue : {};
    const skipDeletion = text(properties.truncateSkipDataDeletion).toLowerCase() === 'true';
    if (acid && skipDeletion && writeId < 1n) fail('MetaException', 'An ACID write id is required to truncate this table');
    const requested = req?.partNames ?? args[2];
    const targets = keys(table).length
      ? Array.isArray(requested)
        ? await Promise.all(array<string>(requested).map(part => getPartition(ctx, catalog, db, name, valuesFromName(table, part))))
        : await allPartitions(ctx, catalog, db, name)
      : [table];
    const reset = (value: StructValue): StructValue => {
      const params = value.parameters ? { ...object(value.parameters) } : {};
      for (const stat of ['numFiles', 'numRows', 'totalSize', 'rawDataSize', 'numFilesErasureCoded']) {
        if (params[stat] !== undefined) params[stat] = '0';
      }
      params.COLUMN_STATS_ACCURATE = '{"BASIC_STATS":"true"}';
      params.transient_lastDdlTime = String(ctx.now());
      return { ...value, parameters: params, ...(writeId > 0n ? { writeId } : {}) };
    };
    for (const target of targets) {
      const location = text(object(target.sd).location);
      if (acid && skipDeletion) await ctx.acidTruncate(location, writeId);
      else if (!skipDeletion) await ctx.truncate(location);
      const updated = reset(target);
      if (target === table) {
        await ctx.tx.put(key('table', catalog, db, name), updated);
        await ctx.tx.delete({ kind: 'tableStats', catalog, database: db, table: name });
        await ctx.event('ALTER_TABLE', catalog, db, name, { tableObjBefore: table, tableObjAfter: updated, truncate: true });
      } else {
        const part = nameOf(table, array<string>(target.values));
        await ctx.tx.put(key('partition', catalog, db, name, part), updated);
        await ctx.tx.delete({ kind: 'partitionStats', catalog, database: db, table: name, key: part });
        await ctx.event('ALTER_PARTITION', catalog, db, name, {
          tableObj: table, partitionObjBefore: target, partitionObjAfter: updated, truncate: true,
        });
      }
    }
    return req ? {} : undefined;
  });
}
