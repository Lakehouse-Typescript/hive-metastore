import type { StructValue } from '../protocol/schema-types.js';
import { array, fail, integer, key, long, object, register, type Registry, type ServiceContext, text } from './common.js';
import { readStats } from './statistics.js';
import { pruneCompactedWrites } from './compaction-cleanup.js';

const states: Record<string, string> = {
  i: 'initiated', w: 'working', r: 'ready for cleaning', s: 'succeeded',
  f: 'failed', a: 'did not initiate', c: 'refused', x: 'aborted',
};

function address(id: bigint) { return key('compaction', '', '', '', id.toString().padStart(20, '0')); }

function properties(value: unknown): string | undefined {
  if (!value) return undefined;
  const entries = Object.entries(object(value));
  return entries.length + ':' + entries.map(([k, v]) => {
    const s = String(v);
    return k.length + ':' + k + s.length + ':' + s;
  }).join('');
}

async function all(ctx: ServiceContext): Promise<StructValue[]> {
  return (await ctx.tx.list<StructValue>({ kind: 'compaction' })).map(row => row.value);
}

const compactionTypes = ['', 'MINOR', 'MAJOR', 'REBALANCE', 'ABORT_TXN_CLEANUP', 'SMART_OPTIMIZE'];

/** Reports that the transaction of a compaction has committed, so that caches read its new files. */
export async function commitCompactionEvent(ctx: ServiceContext, txnId: bigint): Promise<void> {
  const ci = (await all(ctx)).find(item => item.txnId === txnId);
  if (!ci) return;
  await ctx.event('COMMIT_COMPACTION_EVENT', ctx.catalog(), text(ci.dbname), text(ci.tablename), {
    txnid: txnId, compactionId: ci.id, type: compactionTypes[integer(ci.type)], dbname: ci.dbname, tableName: ci.tablename,
    ...(ci.partitionname ? { partName: ci.partitionname } : {}),
  });
}

/** Forgets the compactions of a dropped table, so that no worker picks them up. */
export async function removeTableCompactions(ctx: ServiceContext, db: string, table: string): Promise<void> {
  for (const row of await ctx.tx.list<StructValue>({ kind: 'compaction' })) {
    if (row.value.dbname === db && row.value.tablename === table) await ctx.tx.delete(row.key);
  }
}

export async function relocateTableCompactions(
  ctx: ServiceContext, db: string, table: string, nextDb: string, nextTable: string,
): Promise<void> {
  for (const row of await ctx.tx.list<StructValue>({ kind: 'compaction' })) {
    if (row.value.dbname === db && row.value.tablename === table) {
      await ctx.tx.put(row.key, { ...row.value, dbname: nextDb, tablename: nextTable });
    }
  }
  for (const row of await ctx.tx.list<StructValue>({ kind: 'compactionMetric' })) {
    const parts = JSON.parse(row.key.key) as unknown[];
    if (parts[0] !== db || parts[1] !== table) continue;
    await ctx.tx.delete(row.key);
    parts[0] = nextDb;
    parts[1] = nextTable;
    await ctx.tx.put({ ...row.key, key: JSON.stringify(parts) }, { ...row.value, dbname: nextDb, tblname: nextTable });
  }
}

export async function enqueueCompaction(ctx: ServiceContext, request: StructValue, cleaning?: {
  highestWriteId: bigint; txnId: bigint;
}): Promise<StructValue> {
  const db = ctx.database(request.dbname), table = ctx.table(request.tablename);
  const part = text(request.partitionname);
  const type = integer(request.type);
  if (type < 1 || type > 5) fail('MetaException', 'Invalid compaction type');
  const existing = (await all(ctx)).find(ci => ci.dbname === db && ci.tablename === table &&
    text(ci.partitionname) === part && ['i', 'w'].includes(text(ci.state)));
  if (existing && !cleaning) return { id: -1n, state: 'refused', accepted: false,
    errormessage: "Compaction is already scheduled with state='" + states[text(existing.state)] + "' and id=" + long(existing.id) };
  const id = await ctx.tx.nextId('compaction');
  const ci: StructValue = {
    id, dbname: db, tablename: table, type, state: cleaning ? 'r' : 'i', enqueueTime: BigInt(Date.now()),
    ...(part ? { partitionname: part } : {}),
    ...(request.runas ? { runas: request.runas } : {}),
    ...(request.properties ? { properties: properties(request.properties) } : {}),
    ...(request.initiatorId ? { initiatorId: request.initiatorId } : {}),
    ...(request.initiatorVersion ? { initiatorVersion: request.initiatorVersion } : {}),
    ...(request.poolName ? { poolname: request.poolName } : {}),
    ...(request.numberOfBuckets !== undefined ? { numberOfBuckets: request.numberOfBuckets } : {}),
    ...(request.orderByClause ? { orderByClause: request.orderByClause } : {}),
    ...(cleaning ?? {}),
  };
  await ctx.tx.put(address(id), ci);
  return { id, state: states[text(ci.state)], accepted: true };
}

// Hive keeps this many finished compactions of each table or partition.
const history: Record<string, number> = { s: 3, f: 3, a: 2, c: 2, x: 2 };

async function finish(ctx: ServiceContext, ci: StructValue): Promise<void> {
  await ctx.tx.put(address(long(ci.id)), ci);
  const state = text(ci.state), limit = history[state];
  if (limit === undefined) return;
  const older = (await all(ctx)).filter(item => item.state === state && item.dbname === ci.dbname &&
    item.tablename === ci.tablename && text(item.partitionname) === text(ci.partitionname))
    .sort((a, b) => long(a.id) > long(b.id) ? -1 : 1).slice(limit);
  for (const item of older) await ctx.tx.delete(address(long(item.id)));
}

function show(ci: StructValue): StructValue {
  return {
    id: ci.id, dbname: ci.dbname, tablename: ci.tablename, partitionname: ci.partitionname,
    type: ci.type, state: states[text(ci.state)] ?? text(ci.state), workerid: ci.workerId,
    start: ci.start, runAs: ci.runas, errorMessage: ci.errorMessage, enqueueTime: ci.enqueueTime,
    hadoopJobId: ci.hadoopJobId ?? 'None', workerVersion: ci.workerVersion, initiatorId: ci.initiatorId,
    initiatorVersion: ci.initiatorVersion, poolName: ci.poolname ?? 'default',
    txnId: ci.txnId, hightestWriteId: ci.highestWriteId, endTime: ci.endTime,
  };
}

function metricAddress(req: StructValue, request: boolean) {
  return key('compactionMetric', '', '', '', JSON.stringify([
    text(request ? req.dbName : req.dbname).toLowerCase(),
    text(request ? req.tblName : req.tblname).toLowerCase(),
    text(request ? req.partitionName : req.partitionname), integer(req.type, -1),
  ]));
}

export function registerCompactions(registry: Registry): void {
  register(registry, ['compact', 'compact2', 'submit_for_cleanup'], true, async (ctx, args) => {
    const req = object(args[0]);
    if (ctx.method === 'submit_for_cleanup') {
      await enqueueCompaction(ctx, req, { highestWriteId: long(args[1]), txnId: long(args[2]) });
      return true;
    }
    const result = await enqueueCompaction(ctx, req);
    return ctx.method === 'compact2' ? result : undefined;
  });
  register(registry, ['find_next_compact', 'find_next_compact2'], true, async (ctx, args) => {
    const req: StructValue = ctx.method === 'find_next_compact2' ? object(args[0]) : { workerId: args[0] };
    const pool = text(req.poolName), now = BigInt(Date.now());
    const ci = (await all(ctx)).find(item => text(item.state) === 'i' &&
      (pool ? item.poolname === pool : !item.poolname || now - long(item.enqueueTime) > 300_000n));
    if (!ci) return {};
    const next = { ...ci, state: 'w', workerId: req.workerId, workerVersion: req.workerVersion, start: now };
    await ctx.tx.put(address(long(ci.id)), next);
    return { ci: next };
  });
  register(registry, ['show_compact'], false, async (ctx, args) => {
    const req = object(args[0]);
    const selected = (await all(ctx)).filter(ci =>
      (!req.id || long(req.id) <= 0n || ci.id === req.id) &&
      (!req.dbName || ci.dbname === text(req.dbName).toLowerCase()) &&
      (!req.tbName || ci.tablename === text(req.tbName).toLowerCase()) &&
      (!req.partName || ci.partitionname === req.partName) &&
      (!req.poolName || ci.poolname === req.poolName) &&
      (req.type === undefined || ci.type === req.type) &&
      (!req.state || ci.state === req.state || states[text(ci.state)] === req.state),
    ).sort((a, b) => {
      const x = long(a.endTime ?? a.start ?? a.enqueueTime), y = long(b.endTime ?? b.start ?? b.enqueueTime);
      return x > y ? -1 : x < y ? 1 : 0;
    });
    const max = long(req.limit, -1n);
    return { compacts: (max > 0n && max < BigInt(selected.length) ? selected.slice(0, Number(max)) : selected).map(show) };
  });
  register(registry, ['mark_compacted', 'mark_cleaned', 'mark_failed', 'mark_refused', 'update_compactor_state'], true,
    async (ctx, args) => {
      const req = object(args[0]), id = long(req.id);
      const old = await ctx.tx.get<StructValue>(address(id));
      if (!old) fail('MetaException', 'Compaction ' + id + ' does not exist');
      const state: Record<string, string> = {
        mark_compacted: 'r', mark_cleaned: 's', mark_failed: 'f', mark_refused: 'c',
      };
      const next: StructValue = { ...old, ...req, ...(state[ctx.method] ? { state: state[ctx.method] } : {}) };
      if (ctx.method === 'update_compactor_state') next.txnId = long(args[1]);
      if (['mark_cleaned', 'mark_failed', 'mark_refused'].includes(ctx.method)) next.endTime = BigInt(Date.now());
      await finish(ctx, next);
      if (ctx.method === 'mark_cleaned' && next.highestWriteId !== undefined) {
        const [catalog, db] = ctx.address(undefined, next.dbname);
        await pruneCompactedWrites(ctx, catalog, db, ctx.table(next.tablename), text(next.partitionname), long(next.highestWriteId));
      }
    });
  register(registry, ['set_hadoop_jobid'], true, async (ctx, args) => {
    const id = long(args[1]), address_ = address(id);
    const ci = await ctx.tx.get<StructValue>(address_);
    if (!ci) fail('MetaException', 'Compaction ' + id + ' does not exist');
    await ctx.tx.put(address_, { ...ci, hadoopJobId: args[0] });
  });
  register(registry, ['abort_Compactions'], true, async (ctx, args) => {
    const ids = array<bigint>(object(args[0]).compactionIds);
    if (!ids.length) fail('NoSuchCompactionException', 'Compaction IDs are required');
    const result = new Map<bigint, StructValue>();
    for (const id of ids) {
      const ci = await ctx.tx.get<StructValue>(address(id));
      if (!ci) result.set(id, { compactionId: id, status: 'Error', message: 'No Such Compaction Id Available' });
      else if (ci.state !== 'i') result.set(id, { compactionId: id, status: 'Error',
        message: 'Error while aborting compaction as compaction is in state-' + text(states[text(ci.state)]) });
      else {
        await finish(ctx, { ...ci, state: 'x', endTime: BigInt(Date.now()), errorMessage: 'Compaction aborted by request' });
        result.set(id, { compactionId: id, status: 'Success', message: 'Successfully aborted compaction' });
      }
    }
    return { abortedcompacts: result };
  });
  register(registry, ['get_latest_committed_compaction_info'], false, async (ctx, args) => {
    const req = object(args[0]), parts = array<string>(req.partitionnames);
    const matches = (await all(ctx)).filter(ci => ['s', 'r'].includes(text(ci.state)) &&
      ci.dbname === text(req.dbname).toLowerCase() && ci.tablename === text(req.tablename).toLowerCase() &&
      (!parts.length || parts.includes(text(ci.partitionname))) && long(ci.id) > long(req.lastCompactionId))
      .sort((a, b) => long(a.id) > long(b.id) ? -1 : 1);
    const seen = new Set<string>();
    return { compactions: matches.filter(ci => {
      const part = text(ci.partitionname);
      if (seen.has(part)) return false;
      seen.add(part);
      return true;
    }).map(ci => ({ id: ci.id, dbname: ci.dbname, tablename: ci.tablename, partitionname: ci.partitionname, type: ci.type })) };
  });
  register(registry, ['find_columns_with_stats'], false, async (ctx, args) => {
    const ci = object(args[0]), [catalog, db] = ctx.address(undefined, ci.dbname), table = ctx.table(ci.tablename);
    await ctx.requireTable(catalog, db, table);
    const stats = await readStats(ctx, catalog, db, table, text(ci.partitionname), 'hive');
    return array<StructValue>(stats?.statsObj).map(stat => text(stat.colName));
  });
  register(registry, ['update_compaction_metrics_data', 'remove_compaction_metrics_data'], true, async (ctx, args) => {
    const req = object(args[0]), address_ = metricAddress(req, ctx.method === 'remove_compaction_metrics_data');
    const old = await ctx.tx.get<StructValue>(address_);
    if (ctx.method === 'remove_compaction_metrics_data') { await ctx.tx.delete(address_); return; }
    if (integer(req.metricvalue) < integer(req.threshold)) await ctx.tx.delete(address_);
    else await ctx.tx.put(address_, { ...req, version: old ? integer(old.version) + 1 : 1 });
    return true;
  });
}
