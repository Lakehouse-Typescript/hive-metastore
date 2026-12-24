import type { StructValue } from '../protocol/schema-types.js';
import { wasOmitted } from '../protocol/thrift.js';
import { commitCompactionEvent, enqueueCompaction } from './compactions.js';
import { childLocation } from './warehouse.js';
import { recordAcidWrite } from './acid.js';
import {
  array, CommittedFailure, fail, integer, key, long, object, register, type Registry,
  type ServiceContext, text, writeIdSequence,
} from './common.js';

type Txn = {
  id: bigint; state: number; user: string; hostname: string; agentInfo: string;
  startedTime: bigint; lastHeartbeatTime: bigint; heartbeatCount: number;
  snapshotCommit: bigint; conflictTxn?: bigint; txnType: number;
  replPolicy?: string; sourceTxnId?: bigint;
  /** The lowest open transaction when this one began, which bounds what its snapshot can ask about. */
  minOpen?: bigint;
  closedTime?: bigint;
  /** An aborted transaction that wrote nothing, so no reader needs to know about it. */
  empty?: boolean;
};
type Committed = { closedTime: bigint };
type Component = {
  catalog: string; dbname: string; tablename?: string; partitionname?: string;
  type: number; level: number; operationType?: number;
  /** The client names the partitions it writes later, with add_dynamic_partitions. */
  dynamic?: boolean;
};
type Lock = {
  id: bigint; txnid: bigint; state: number; components: Component[];
  user: string; hostname: string; agentInfo: string; lastheartbeat: bigint; acquiredat?: bigint;
  /** The component that has to wait, and the lock and component that hold it up. */
  blockedBy?: { component: number; lock: bigint; by: number };
};
type Mapping = { txnId: bigint; writeId: bigint };
type Write = Component & { txnId: bigint; commitId: bigint; writeId?: bigint };

function idKey(id: bigint): string { return id.toString().padStart(20, '0'); }
function txnKey(id: bigint) { return key('txn', '', '', '', idKey(id)); }
function abortedKey(id: bigint) { return key('abortedTxn', '', '', '', idKey(id)); }
function committedKey(id: bigint) { return key('committedTxn', '', '', '', idKey(id)); }
function lockKey(id: bigint) { return key('lock', '', '', '', idKey(id)); }
function replayKey(policy: string, source: bigint) {
  return key('replTxn', '', '', '', JSON.stringify([policy, source.toString()]));
}

async function replayTarget(ctx: ServiceContext, policy: string, source: bigint): Promise<bigint | undefined> {
  return (await ctx.tx.get<{ txnId: bigint }>(replayKey(policy, source)))?.txnId;
}

async function commitMetadata(ctx: ServiceContext, request: StructValue): Promise<void> {
  if (request.replLastIdInfo) {
    const info = object(request.replLastIdInfo);
    const [catalog, db] = ctx.address(info.catalog, info.database);
    const value = long(info.lastReplId).toString();
    const update = async (address: ReturnType<typeof key>): Promise<void> => {
      const entity = await ctx.tx.get<StructValue>(address);
      if (!entity) fail('MetaException', 'Replication target does not exist: ' + address.key);
      await ctx.tx.put(address, { ...entity, parameters: {
        ...(entity.parameters ? object(entity.parameters) : {}), 'repl.last.id': value,
      } });
    };
    await update(key('database', catalog, db));
    if (info.table) {
      const table = ctx.table(info.table);
      await update(key('table', catalog, db, table));
      for (const part of array<string>(info.partitionList)) await update(key('partition', catalog, db, table, part));
    }
  }
  if (request.keyValue) {
    const entry = object(request.keyValue), name = text(entry.key);
    if (!name.startsWith('_meta')) fail('MetaException', 'Transaction parameter key must start with _meta');
    const table = (await ctx.tx.list<StructValue>({ kind: 'table' })).find(row => long(row.value.id) === long(entry.tableId));
    const parameters = table?.value.parameters ? object(table.value.parameters) : {};
    if (!table || !Object.hasOwn(parameters, name)) fail('MetaException', 'Transaction parameter does not exist: ' + name);
    await ctx.tx.put(table.key, { ...table.value, parameters: { ...parameters, [name]: text(entry.value) } });
  }
}

async function transactionEvent(ctx: ServiceContext, type: 'COMMIT_TXN' | 'ABORT_TXN', value: Txn): Promise<void> {
  if (value.txnType === 2) return;
  const writes = await ctx.tx.list<Mapping>({ kind: 'writeMapping', key: idKey(value.id) });
  await ctx.event(type, '', '', '', {
    txnid: value.id,
    [type === 'COMMIT_TXN' ? 'databases' : 'dbsUpdated']: writes.map(row => row.key.database),
    writeIds: writes.map(row => row.value.writeId),
  });
}

async function allocationEvent(
  ctx: ServiceContext, catalog: string, db: string, table: string, mappings: Mapping[],
): Promise<void> {
  if (!mappings.length) return;
  await ctx.event('ALLOC_WRITE_ID_EVENT', catalog, db, table, {
    dbName: db, tableName: table, txnIdList: mappings.map(mapping => mapping.txnId),
    writeIdList: mappings.map(mapping => mapping.writeId),
  });
}

export async function relocateTableLocks(
  ctx: ServiceContext, catalog: string, database: string, table: string, nextDatabase: string, nextTable: string,
): Promise<void> {
  for (const row of await ctx.tx.list<Lock>({ kind: 'lock' })) {
    let changed = false;
    const components = row.value.components.map(component => {
      if (component.catalog !== catalog || component.dbname !== database || component.tablename !== table) return component;
      changed = true;
      return { ...component, dbname: nextDatabase, tablename: nextTable };
    });
    if (changed) await ctx.tx.put(row.key, { ...row.value, components });
  }
}

async function txn(ctx: ServiceContext, id: bigint, requireOpen = true): Promise<Txn> {
  let value = await ctx.tx.get<Txn>(txnKey(id)) ?? await ctx.tx.get<Txn>(abortedKey(id));
  if (!value) {
    const committed = await ctx.tx.get<Committed>(committedKey(id));
    if (!committed) return fail('NoSuchTxnException', 'Transaction ' + id + ' does not exist');
    value = {
      id, state: 1, user: '', hostname: '', agentInfo: '', startedTime: 0n, lastHeartbeatTime: 0n,
      heartbeatCount: 0, snapshotCommit: 0n, txnType: 0, closedTime: committed.closedTime,
    };
  }
  if (requireOpen && value.state === 1) fail('NoSuchTxnException', 'Transaction ' + id + ' is already committed');
  if (requireOpen && value.state !== 3) fail('TxnAbortedException', 'Transaction ' + id + ' is already aborted');
  return value;
}

async function markAborted(ctx: ServiceContext, value: Txn): Promise<void> {
  const writes = await ctx.listKeys({ kind: 'writeMapping', key: idKey(value.id) });
  await ctx.tx.delete(txnKey(value.id));
  await ctx.tx.put(abortedKey(value.id), { ...value, state: 2, closedTime: BigInt(Date.now()), empty: !writes.length });
}

/** Keeps open, aborted and committed transactions apart, so that no request reads the whole history. */
export async function initializeTransactions(ctx: ServiceContext): Promise<void> {
  const layout = key('system', '', '', '', 'transactionLayout');
  if (await ctx.tx.get(layout)) return;
  for (const { key: address, value } of await ctx.tx.list<Txn>({ kind: 'txn' })) {
    if (value.state === 1) {
      await ctx.tx.delete(address);
      await ctx.tx.put(committedKey(value.id), { closedTime: value.lastHeartbeatTime });
    } else if (value.state === 2) await markAborted(ctx, value);
  }
  for (const row of await ctx.tx.list<Write>({ kind: 'writeCommit' })) {
    if (row.value.operationType === 2) await ctx.tx.delete(row.key);
  }
  await ctx.tx.put(layout, { version: 1 });
}

const retention = 86_400_000n;

/**
 * Forgets transactions that closed over a day ago and that no open transaction can still ask about.
 * Returns whether more of them remain.
 */
export async function pruneTransactions(ctx: ServiceContext, limit = 100): Promise<boolean> {
  const cutoff = BigInt(Date.now()) - retention;
  let bound: bigint | undefined;
  for (const { value } of await ctx.tx.list<Txn>({ kind: 'txn' })) {
    const first = value.minOpen ?? 0n;
    if (bound === undefined || first < bound) bound = first;
  }
  for (const { key: address, value } of await ctx.tx.list<Txn>({ kind: 'abortedTxn' })) {
    if (value.empty && (value.closedTime ?? value.lastHeartbeatTime) < cutoff) await ctx.tx.delete(address);
  }
  const scope = { kind: 'committedTxn', catalog: '', database: '', table: '' }, pruned = new Set<string>();
  for (const { key: address, value } of await ctx.listAfter<Committed>(scope, '', limit)) {
    const id = BigInt(address.key);
    if (value.closedTime >= cutoff || bound !== undefined && id >= bound) break;
    for (const row of await ctx.tx.list<Mapping>({ kind: 'writeMapping', key: address.key })) {
      const highest = key('writePruned', row.key.catalog, row.key.database, row.key.table);
      const previous = (await ctx.tx.get<{ writeId: bigint }>(highest))?.writeId ?? 0n;
      if (row.value.writeId > previous) await ctx.tx.put(highest, { writeId: row.value.writeId });
      await ctx.tx.delete(row.key);
    }
    await ctx.tx.delete(address);
    pruned.add(id.toString());
  }
  if (pruned.size) {
    for (const address of await ctx.listKeys({ kind: 'writeNotification' })) {
      if (!address.database && pruned.has((JSON.parse(address.key) as string[])[0]!)) await ctx.tx.delete(address);
    }
  }
  return pruned.size === limit;
}

/** Forgets the writes a finished compaction has merged. */
export async function pruneCompactedWrites(
  ctx: ServiceContext, catalog: string, database: string, table: string, partition: string, highest: bigint,
): Promise<void> {
  const open = (await ctx.tx.list<Txn>({ kind: 'txn' })).map(row => row.value);
  for (const row of await ctx.tx.list<Write>({ kind: 'writeCommit', catalog, database, table })) {
    const write = row.value;
    if ((write.partitionname ?? '') === partition && write.writeId !== undefined && write.writeId <= highest &&
        open.every(value => write.commitId <= value.snapshotCommit)) await ctx.tx.delete(row.key);
  }
  const definition = await ctx.tx.get<StructValue>(key('table', catalog, database, table));
  // An aborted transaction can have written to other partitions, whose files this compaction did not clean.
  if (!definition || array(definition.partitionKeys).length) return;
  for (const row of await ctx.tx.list<Mapping>({ kind: 'writeMapping', catalog, database, table })) {
    const value = await ctx.tx.get<Txn>(abortedKey(row.value.txnId));
    if (!value || row.value.writeId > highest) continue;
    await ctx.tx.delete(row.key);
    if (!(await ctx.listKeys({ kind: 'writeMapping', key: row.key.key })).length) {
      await ctx.tx.put(abortedKey(value.id), { ...value, empty: true });
    }
  }
}

async function release(ctx: ServiceContext, values: Txn[], abortedOutsideReplay = false): Promise<void> {
  if (!values.length) return;
  const ids = new Set(values.map(value => value.id));
  for (const value of values) {
    if (value.replPolicy && value.sourceTxnId !== undefined) {
      await ctx.tx.delete(replayKey(value.replPolicy, value.sourceTxnId));
      if (abortedOutsideReplay) {
        const db = value.replPolicy.split('.')[0]!.toLowerCase();
        const address = key('database', ctx.catalog(), db);
        const database = await ctx.tx.get<StructValue>(address);
        if (database) await ctx.tx.put(address, {
          ...database, parameters: { ...(database.parameters ? object(database.parameters) : {}), 'repl.incompatible': 'true' },
        });
      }
    }
    await ctx.tx.delete({ kind: 'dynamicParts', key: idKey(value.id) });
    await ctx.tx.delete({ kind: 'writeHistory', key: idKey(value.id) });
  }
  for (const row of await ctx.tx.list<Lock>({ kind: 'lock' })) {
    if (ids.has(row.value.txnid)) await ctx.tx.delete(row.key);
  }
  for (const row of await ctx.tx.list<{ txnId: bigint }>({ kind: 'rebuildLock' })) {
    if (ids.has(row.value.txnId)) await ctx.tx.delete(row.key);
  }
}

/** Aborts transactions and locks without a recent heartbeat, and returns the lowest open transaction. */
export async function expireTransactions(ctx: ServiceContext): Promise<bigint | undefined> {
  const now = BigInt(Date.now());
  const timeout = BigInt(ctx.settings.transactionTimeoutMs);
  const expired: Txn[] = [];
  let first: bigint | undefined;
  for (const { value } of await ctx.tx.list<Txn>({ kind: 'txn' })) {
    if (now - value.lastHeartbeatTime > timeout) {
      await markAborted(ctx, value);
      expired.push(value);
    } else if (first === undefined || value.id < first) first = value.id;
  }
  await release(ctx, expired, true);
  for (const row of await ctx.tx.list<Lock>({ kind: 'lock' })) {
    if (row.value.txnid === 0n && now / 1000n - row.value.lastheartbeat > timeout / 1000n) {
      await ctx.tx.delete(row.key);
    }
  }
  for (const row of await ctx.tx.list<{ lastHeartbeat: bigint }>({ kind: 'rebuildLock' })) {
    if (now - row.value.lastHeartbeat > timeout) await ctx.tx.delete(row.key);
  }
  return first;
}

function bits(flags: boolean[]): Buffer {
  const bytes = Buffer.alloc(Math.ceil(flags.length / 8));
  for (let i = 0; i < flags.length; i++) if (flags[i]) bytes[i >> 3] = bytes[i >> 3]! | (1 << (i & 7));
  let end = bytes.length;
  while (end && bytes[end - 1] === 0) end--;
  return bytes.subarray(0, end);
}

function overlap(a: Component, b: Component): boolean {
  return a.catalog === b.catalog && a.dbname === b.dbname &&
    (!a.tablename || !b.tablename || a.tablename === b.tablename) &&
    (!a.partitionname || !b.partitionname || a.partitionname === b.partitionname);
}

function conflicts(request: Component, existing: Component): boolean {
  if (!overlap(request, existing)) return false;
  switch (request.type) {
    case 1: return existing.type === 3 && !(!request.tablename && existing.tablename);
    case 2: return existing.type === 3 || existing.type === 4;
    case 3: return !(existing.type === 1 && !existing.tablename && request.tablename);
    case 4: return existing.type !== 1;
    default: return true;
  }
}

type Blocker = { requested: Component; lock: Lock; component: Component };

async function findBlocker(ctx: ServiceContext, lock: Lock): Promise<Blocker | undefined> {
  for (const row of await ctx.tx.list<Lock>({ kind: 'lock' })) {
    const other = row.value;
    if (other.id >= lock.id || (lock.txnid !== 0n && other.txnid === lock.txnid)) continue;
    for (const requested of lock.components) {
      const found = other.components.find(existing => conflicts(requested, existing));
      if (found) return { requested, lock: other, component: found };
    }
  }
  return undefined;
}

const lockTypes = ['', 'SHARED_READ', 'SHARED_WRITE', 'EXCLUSIVE', 'EXCL_WRITE'];

/** Returns why a request that must not wait is refused. */
function refusal(request: StructValue, blocker: Blocker): string | undefined {
  const { requested, lock, component: held } = blocker;
  const holder = 'lockid:' + lock.id + ' intLockId:' + (lock.components.indexOf(held) + 1) + ' txnid:' + lock.txnid +
    ' db:' + held.dbname + ' table:' + (held.tablename ?? null) + ' partition:' + (held.partitionname ?? null) +
    ' state:' + (lock.state === 1 ? 'ACQUIRED' : 'WAITING') + ' type:' + lockTypes[held.type];
  if (request.zeroWaitReadEnabled && requested.type === 1) {
    return 'Unable to acquire read lock due to an existing exclusive lock {' + holder + '}';
  }
  if (request.exclusiveCTAS && requested.type === 4) {
    return 'Failed to initiate a concurrent CTAS operation with the same table name, lockInfo : ' + holder;
  }
  return undefined;
}

async function acquire(ctx: ServiceContext, lock: Lock, request: StructValue = {}): Promise<StructValue> {
  const blocker = await findBlocker(ctx, lock);
  if (blocker) {
    const errorMessage = lock.txnid ? refusal(request, blocker) : undefined;
    if (errorMessage) return { lockid: lock.id, state: 4, errorMessage };
    lock.state = 2;
    lock.blockedBy = {
      component: lock.components.indexOf(blocker.requested), lock: blocker.lock.id,
      by: blocker.lock.components.indexOf(blocker.component),
    };
  } else {
    lock.state = 1;
    delete lock.blockedBy;
    lock.acquiredat ??= BigInt(Math.floor(Date.now() / 1000));
  }
  await ctx.tx.put(lockKey(lock.id), lock);
  return { lockid: lock.id, state: lock.state };
}

function component(ctx: ServiceContext, input: StructValue): Component {
  const [catalog, db] = ctx.address(undefined, input.dbname);
  const type = integer(input.type), level = integer(input.level);
  if (![1, 2, 3, 4].includes(type) || ![1, 2, 3].includes(level)) fail('MetaException', 'Invalid lock component');
  const table = text(input.tablename).toLowerCase();
  const part = text(input.partitionname);
  if (level >= 2 && !table || level === 3 && !part) fail('MetaException', 'Incomplete lock component');
  // Older clients do not say whether a table is transactional.
  const tracked = input.operationType !== undefined &&
    (input.isTransactional !== false || wasOmitted(input, 'isTransactional'));
  return {
    catalog, dbname: db, type, level, ...(table ? { tablename: table } : {}),
    ...(part ? { partitionname: part } : {}), ...(tracked ? { operationType: integer(input.operationType) } : {}),
    ...(input.isDynamicPartitionWrite ? { dynamic: true } : {}),
  };
}

function tableAddress(ctx: ServiceContext, db: unknown, table: unknown): [string, string, string] {
  const [catalog, database] = ctx.address(undefined, db);
  return [catalog, database, ctx.table(table)];
}

function snapshot(value: unknown): { high: bigint; open: Array<[bigint, bigint]>; aborted: Array<[bigint, bigint]> } | undefined {
  if (typeof value !== 'string' || !value) return undefined;
  const parts = value.split(':');
  const range = (part: string | undefined): Array<[bigint, bigint]> => (part ? part.split(',') : []).map(item => {
    const [a, b] = item.split('-');
    if (!a || !/^\d+$/.test(a) || b !== undefined && !/^\d+$/.test(b)) fail('MetaException', 'Invalid transaction snapshot');
    const first = BigInt(a), last = BigInt(b ?? a);
    if (last < first) fail('MetaException', 'Invalid transaction range');
    return [first, last] as [bigint, bigint];
  }).sort((a, b) => a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0);
  if (!parts[0] || !/^\d+$/.test(parts[0])) return fail('MetaException', 'Invalid transaction snapshot');
  return { high: BigInt(parts[0]), open: range(parts[2]), aborted: range(parts[3]) };
}

function inRanges(id: bigint, ranges: Array<[bigint, bigint]>): boolean {
  let low = 0, high = ranges.length - 1;
  while (low <= high) {
    const middle = (low + high) >> 1, [first, last] = ranges[middle]!;
    if (id < first) high = middle - 1;
    else if (id > last) low = middle + 1;
    else return true;
  }
  return false;
}

function writeSnapshot(value: string): { high: bigint; minOpen?: bigint; invalid: Set<bigint>; aborted: Set<bigint> } {
  const parts = value.split(':');
  if (parts.length < 3 || !/^\d+$/.test(parts[1] ?? '') || !/^\d+$/.test(parts[2] ?? '')) {
    return fail('MetaException', 'Invalid write id snapshot');
  }
  const ids = (part: string | undefined): Set<bigint> => {
    const result = new Set<bigint>();
    for (const id of part ? part.split(',') : []) {
      if (!/^\d+$/.test(id)) fail('MetaException', 'Invalid write id snapshot');
      result.add(BigInt(id));
      if (result.size > 100_000) fail('MetaException', 'Write id snapshot is too large');
    }
    return result;
  };
  const high = BigInt(parts[1]!), min = BigInt(parts[2]!);
  const open = ids(parts[3]), aborted = ids(parts[4]);
  return { high, ...(min === 9223372036854775807n ? {} : { minOpen: min }),
    invalid: new Set([...open, ...aborted]), aborted };
}

async function materialization(ctx: ServiceContext, metadata: StructValue, current: string): Promise<unknown> {
  const names = metadata.tablesUsed instanceof Set ? [...metadata.tablesUsed] as string[] : array<string>(metadata.tablesUsed);
  if (!names.length) return undefined;
  let saved = text(metadata.validTxnList);
  if (saved.startsWith('{')) {
    try {
      const parsed = JSON.parse(saved) as StructValue;
      if (parsed.tableSnapshots && Object.keys(object(parsed.tableSnapshots)).length) return undefined;
      saved = text(parsed.validTxnList);
    } catch { return undefined; }
  }
  const tables = new Map(saved.split('$').slice(1).map(entry => [entry.split(':')[0]!.toLowerCase(), writeSnapshot(entry)]));
  const latest = snapshot(current);
  const valid = await validWrites(ctx, { fullTableNames: names, ...(current ? { validTxnList: current } : {}) });
  const currentTables = array<StructValue>(valid.tblValidWriteIds);
  let updated = false, compacted = false;
  for (let i = 0; i < names.length; i++) {
    const name = names[i]!, old = tables.get(name.toLowerCase()), now = currentTables[i]!;
    if (!old || (now.minOpenWriteId === undefined ? undefined : long(now.minOpenWriteId)) !== old.minOpen) return undefined;
    const split = name.lastIndexOf('.');
    if (split < 1) fail('MetaException', 'Invalid table name ' + name);
    const [catalog, db, table] = tableAddress(ctx, name.slice(0, split), name.slice(split + 1));
    const changed = (id: bigint) => id > old.high || old.invalid.has(id);
    for (const row of await ctx.tx.list<Write>({ kind: 'writeCommit', catalog, database: db, table })) {
      const w = row.value;
      if ((w.operationType === 3 || w.operationType === 4) && w.writeId !== undefined && changed(w.writeId) &&
          (!latest || w.txnId <= latest.high && !inRanges(w.txnId, latest.open) && !inRanges(w.txnId, latest.aborted))) updated = true;
    }
    for (const row of await ctx.tx.list<StructValue>({ kind: 'compaction' })) {
      const c = row.value;
      if (c.dbname === db && c.tablename === table && c.highestWriteId !== undefined && changed(long(c.highestWriteId))) {
        compacted = true;
      }
    }
  }
  return { sourceTablesUpdateDeleteModified: updated, sourceTablesCompacted: compacted };
}

async function openTransactions(ctx: ServiceContext, info: boolean, exclude: number[] = []): Promise<StructValue> {
  await expireTransactions(ctx);
  const high = await ctx.tx.currentId('txn');
  const txns = [...await ctx.tx.list<Txn>({ kind: 'txn' }), ...await ctx.tx.list<Txn>({ kind: 'abortedTxn' })]
    .map(row => row.value).filter(t => !exclude.includes(t.txnType)).sort((a, b) => a.id < b.id ? -1 : 1);
  if (info) return {
    txn_high_water_mark: high,
    open_txns: txns.map(({ id, state, user, hostname, agentInfo, heartbeatCount, startedTime, lastHeartbeatTime }) =>
      ({ id, state, user, hostname, agentInfo, heartbeatCount, startedTime, lastHeartbeatTime })),
  };
  const first = txns.find(t => t.state === 3);
  return {
    txn_high_water_mark: high, open_txns: txns.map(t => t.id), abortedBits: bits(txns.map(t => t.state === 2)),
    ...(first ? { min_open_txn: first.id } : {}),
  };
}

async function validWrites(ctx: ServiceContext, req: StructValue): Promise<StructValue> {
  let view = snapshot(req.validTxnList);
  // Without a snapshot from the client, a transaction that is neither open nor aborted has committed.
  const ids = async (kind: string) => new Set((await ctx.listKeys({ kind })).map(address => BigInt(address.key)));
  const open = await ids('txn'), abandoned = await ids('abortedTxn');
  if (!view && req.writeId !== undefined) {
    const first = array<string>(req.fullTableNames)[0] ?? '';
    const split = first.lastIndexOf('.');
    if (split < 1) fail('MetaException', 'Invalid table name ' + first);
    const [catalog, db, table] = tableAddress(ctx, first.slice(0, split), first.slice(split + 1));
    const mapping = (await ctx.tx.list<Mapping>({ kind: 'writeMapping', catalog, database: db, table }))
      .find(row => row.value.writeId === long(req.writeId));
    if (!mapping) fail('MetaException', 'Invalid write id ' + long(req.writeId) + ' for table ' + first);
    const high = mapping.value.txnId;
    const prior = (ids: Set<bigint>) => [...ids].filter(id => id < high).map((id): [bigint, bigint] => [id, id]);
    view = { high, open: prior(open), aborted: prior(abandoned) };
  }
  const result: StructValue[] = [];
  for (const full of array<string>(req.fullTableNames)) {
    const split = full.lastIndexOf('.');
    if (split < 1) fail('MetaException', 'Invalid table name ' + full);
    const [catalog, db, table] = tableAddress(ctx, full.slice(0, split), full.slice(split + 1));
    const rows = (await ctx.tx.list<Mapping>({ kind: 'writeMapping', catalog, database: db, table })).map(r => r.value)
      .sort((a, b) => a.writeId < b.writeId ? -1 : a.writeId > b.writeId ? 1 : 0);
    let high = 0n;
    for (const row of rows) if (!view || row.txnId <= view.high) high = row.writeId > high ? row.writeId : high;
    const pruned = (await ctx.tx.get<{ writeId: bigint }>(key('writePruned', catalog, db, table)))?.writeId ?? 0n;
    if (high && pruned > high) high = pruned;
    if (!high) high = await ctx.tx.currentId(writeIdSequence(catalog, db, table));
    const invalid: bigint[] = [], aborted: boolean[] = [];
    let minOpen: bigint | undefined;
    let foundValid = pruned > 0n;
    for (const row of rows) {
      if (row.writeId > high) continue;
      const state = view ? (row.txnId > view.high || inRanges(row.txnId, view.open) ? 3
        : inRanges(row.txnId, view.aborted) ? 2 : 1) : open.has(row.txnId) ? 3 : abandoned.has(row.txnId) ? 2 : 1;
      if (state === 1) { foundValid = true; continue; }
      invalid.push(row.writeId);
      aborted.push(state === 2);
      if (state !== 2 && (minOpen === undefined || row.writeId < minOpen)) minOpen = row.writeId;
    }
    if (!foundValid && invalid.length) {
      high = invalid[0]!;
      invalid.splice(1);
      aborted.splice(1);
    }
    result.push({
      fullTableName: full, writeIdHighWaterMark: high, invalidWriteIds: invalid, abortedBits: bits(aborted),
      ...(minOpen !== undefined ? { minOpenWriteId: minOpen } : {}),
    });
  }
  return { tblValidWriteIds: result };
}

/** Lists the tables and partitions that an open transaction has said it writes. */
async function plannedWrites(ctx: ServiceContext, id: bigint): Promise<Component[]> {
  const locks = (await ctx.tx.list<Lock>({ kind: 'lock' })).filter(row => row.value.txnid === id);
  const dynamic = (await ctx.tx.list<StructValue>({ kind: 'dynamicParts', key: idKey(id) }))
    .flatMap(row => array<string>(row.value.partitionnames).map((partitionname): Component => ({
      catalog: row.key.catalog, dbname: row.key.database, tablename: row.key.table, partitionname,
      type: 3, level: 3, operationType: integer(row.value.operationType),
    })));
  return [...locks.flatMap(row => row.value.components).filter(c => !c.dynamic), ...dynamic]
    .filter(c => c.operationType === 2 || c.operationType === 3 || c.operationType === 4);
}

/** Finds the latest update or delete that committed after this transaction began and touched the same rows. */
async function conflictingWrite(ctx: ServiceContext, value: Txn, components: Component[]): Promise<Write | undefined> {
  const writes = components.filter(c => c.operationType !== 2);
  const scopes = new Map<string, { catalog: string; database: string; table?: string }>();
  for (const write of writes) {
    const scope = { catalog: write.catalog, database: write.dbname };
    // A write to a whole database overlaps each of its tables, and the reverse.
    for (const table of write.tablename ? [write.tablename, ''] : [undefined]) {
      scopes.set(JSON.stringify([scope.catalog, scope.database, table]), { ...scope, ...(table === undefined ? {} : { table }) });
    }
  }
  const after = idKey(value.snapshotCommit + 1n);
  let latest: Write | undefined;
  for (const { catalog, database, table } of scopes.values()) {
    const rows = table === undefined ? await ctx.tx.list<Write>({ kind: 'writeCommit', catalog, database })
      : await ctx.listAfter<Write>({ kind: 'writeCommit', catalog, database, table }, after, 1_000_000);
    for (const { value: write } of rows) {
      if (write.commitId > value.snapshotCommit && write.operationType !== 2 && (!latest || write.txnId > latest.txnId) &&
          writes.some(planned => overlap(planned, write))) latest = write;
    }
  }
  return latest;
}

export function registerTransactions(registry: Registry): void {
  register(registry, ['open_txns'], true, async (ctx, args) => {
    const lowest = await expireTransactions(ctx);
    const req = object(args[0]);
    const count = integer(req.num_txns);
    if (count < 1 || count > 100_000) fail('MetaException', 'Invalid transaction count');
    const replay = integer(req.txn_type) === 1;
    const policy = text(req.replPolicy), sources = array<bigint>(req.replSrcTxnIds);
    if (replay) {
      if (!policy || sources.length !== count || new Set(sources).size !== count || sources.some(id => long(id) < 1n)) {
        fail('MetaException', 'Replay transactions require a policy and distinct source transaction ids');
      }
      const existing: bigint[] = [];
      for (const source of sources) {
        const target = await replayTarget(ctx, policy, source);
        if (target !== undefined) existing.push(target);
      }
      if (existing.length) return { txn_ids: existing };
    }
    const first = await ctx.tx.nextId('txn', count);
    const snapshotCommit = await ctx.tx.currentId('commit');
    const now = BigInt(Date.now());
    const ids: bigint[] = [];
    for (let i = 0; i < count; i++) {
      const id = first + BigInt(i);
      ids.push(id);
      await ctx.tx.put(txnKey(id), {
        id, state: 3, user: text(req.user), hostname: text(req.hostname),
        agentInfo: text(req.agentInfo, 'Unknown'), startedTime: now, lastHeartbeatTime: now,
        heartbeatCount: 0, snapshotCommit, minOpen: lowest ?? first, txnType: integer(req.txn_type),
        ...(replay ? { replPolicy: policy, sourceTxnId: sources[i]! } : {}),
      });
      if (replay) await ctx.tx.put(replayKey(policy, sources[i]!), { txnId: id });
    }
    if (integer(req.txn_type) !== 2 && !(policy && integer(req.txn_type) === 0)) {
      await ctx.event('OPEN_TXN', '', '', '', { fromTxnId: ids[0], toTxnId: ids[ids.length - 1] });
    }
    return { txn_ids: ids };
  });
  register(registry, ['get_open_txns', 'get_open_txns_info', 'get_open_txns_req'], true, async (ctx, args) => {
    const excluded = ctx.method === 'get_open_txns_req' ? array<number>(object(args[0]).excludeTxnTypes) : [];
    return openTransactions(ctx, ctx.method === 'get_open_txns_info', excluded);
  });
  register(registry, ['abort_txn', 'abort_txns', 'commit_txn'], true, async (ctx, args) => {
    const req = object(args[0]);
    const replay = ctx.method !== 'abort_txns' && integer(req.txn_type) === 1;
    let ids = ctx.method === 'abort_txns' ? array<bigint>(req.txn_ids) : [long(req.txnid)];
    if (replay) {
      const policy = text(req.replPolicy);
      if (!policy) fail('MetaException', 'A replay policy is required');
      const target = await replayTarget(ctx, policy, ids[0]!);
      if (target === undefined) return;
      ids = [target];
    }
    const values: Txn[] = [];
    for (const id of new Set(ids)) {
      if (ctx.method === 'abort_txns') {
        const open = await ctx.tx.get<Txn>(txnKey(id));
        if (open) values.push(open);
        continue;
      }
      const value = await txn(ctx, id, false);
      if (value.state === (ctx.method === 'commit_txn' ? 1 : 2)) continue;
      if (value.state !== 3) await txn(ctx, id);
      values.push(value);
    }
    for (const value of values) {
      if (ctx.method === 'commit_txn') {
        const writes = await plannedWrites(ctx, value.id);
        // A client with exclusive write locks has already asked for conflicts after it got them. Clients from before
        // Hive 4 do not send this field and rely on the check.
        const exclusive = req.exclWriteEnabled === true && !wasOmitted(req, 'exclWriteEnabled');
        const conflict = replay || exclusive ? undefined : await conflictingWrite(ctx, value, writes);
        if (conflict) {
          await markAborted(ctx, { ...value, conflictTxn: conflict.txnId });
          await transactionEvent(ctx, 'ABORT_TXN', value);
          await release(ctx, [value], true);
          return new CommittedFailure('TxnAbortedException', 'Transaction conflicts with ' + conflict.txnId);
        }
        const commitId = await ctx.tx.nextId('commit');
        await commitMetadata(ctx, req);
        if (replay) {
          for (const info of array<StructValue>(req.writeEventInfos)) {
            const [catalog, db] = ctx.address(undefined, info.database);
            const table = ctx.table(info.table), part = text(info.partition);
            const tbl = await ctx.requireTable(catalog, db, table);
            const partition = part ? await ctx.tx.get<StructValue>(key('partition', catalog, db, table, part)) : undefined;
            if (part && !partition) fail('MetaException', 'Partition ' + part + ' does not exist');
            const root = text(object(partition?.sd ?? tbl.sd).location);
            const files = text(info.files).split(/\s*\]\s*/).filter(Boolean).map(file => {
              const [source, , , subdir] = file.split('#');
              const filename = text(source).split('/').pop() ?? '';
              const location = childLocation(root, subdir ? subdir + '/' + filename : filename);
              return location + '###' + (subdir ?? '');
            });
            await recordAcidWrite(ctx, catalog, db, table, part, value.id, long(info.writeId), files);
          }
        }
        for (const c of writes) {
          // Inserts never conflict and never change the rows a materialized view read.
          if (c.operationType === 2) continue;
          const mapping = c.tablename ? await ctx.tx.get<Mapping>(
            key('writeMapping', c.catalog, c.dbname, c.tablename, idKey(value.id)),
          ) : undefined;
          await ctx.tx.put(key('writeCommit', c.catalog, c.dbname, c.tablename ?? '',
            idKey(commitId) + ':' + await ctx.tx.nextId('writeCommitEntry')), {
            ...c, txnId: value.id, commitId, ...(mapping ? { writeId: mapping.writeId } : {}),
          });
        }
        await ctx.tx.delete(txnKey(value.id));
        await ctx.tx.put(committedKey(value.id), { closedTime: BigInt(Date.now()) });
        if (!(text(req.replPolicy) && integer(req.txn_type) === 0)) await transactionEvent(ctx, 'COMMIT_TXN', value);
        if (value.txnType === 3 || value.txnType === 6) await commitCompactionEvent(ctx, value.id);
      } else {
        await markAborted(ctx, value);
        if (!(text(req.replPolicy) && integer(req.txn_type) === 0)) await transactionEvent(ctx, 'ABORT_TXN', value);
      }
    }
    await release(ctx, values, ctx.method !== 'commit_txn' && !replay);
  });
  register(registry, ['lock'], true, async (ctx, args) => {
    await expireTransactions(ctx);
    const req = object(args[0]), id = long(req.txnid);
    if (id) await txn(ctx, id);
    const components = array<StructValue>(req.component).map(c => component(ctx, c));
    if (!components.length) fail('MetaException', 'A lock requires at least one component');
    const lock: Lock = {
      id: await ctx.tx.nextId('lock'), txnid: id, state: 2, components,
      user: text(req.user), hostname: text(req.hostname), agentInfo: text(req.agentInfo),
      lastheartbeat: BigInt(Math.floor(Date.now() / 1000)),
    };
    return acquire(ctx, lock, req);
  });
  register(registry, ['check_lock', 'unlock', 'heartbeat'], true, async (ctx, args) => {
    await expireTransactions(ctx);
    const req = object(args[0]);
    const id = long(req.lockid), txnId = long(req.txnid);
    if (ctx.method === 'heartbeat' && txnId) {
      const t = await txn(ctx, txnId);
      await ctx.tx.put(txnKey(txnId), { ...t, lastHeartbeatTime: BigInt(Date.now()), heartbeatCount: t.heartbeatCount + 1 });
    }
    if (!id && ctx.method === 'heartbeat') return;
    const address = lockKey(id);
    const lock = await ctx.tx.get<Lock>(address);
    // A lock can expire before its owner releases it.
    if (!lock && ctx.method === 'unlock') return;
    if (!lock) fail('NoSuchLockException', 'Lock ' + id + ' does not exist');
    if (ctx.method === 'unlock') {
      if (lock.txnid && lock.state === 1) fail('TxnOpenException', 'Lock belongs to an open transaction');
      await ctx.tx.delete(address);
      return;
    }
    if (txnId && lock.txnid !== txnId) fail('NoSuchLockException', 'Lock does not belong to transaction');
    if (lock.txnid) await txn(ctx, lock.txnid);
    else lock.lastheartbeat = BigInt(Math.floor(Date.now() / 1000));
    if (ctx.method === 'heartbeat') { await ctx.tx.put(address, lock); return; }
    return lock.state === 1 ? { lockid: id, state: 1 } : acquire(ctx, lock);
  });
  register(registry, ['show_locks'], false, async (ctx, args) => {
    const req = object(args[0]);
    const locks: StructValue[] = [];
    for (const row of await ctx.tx.list<Lock>({ kind: 'lock' })) {
      const lock = row.value;
      if (long(req.txnid) && long(req.txnid) !== lock.txnid) continue;
      for (const [index, c] of lock.components.entries()) {
        if (req.dbname && text(req.dbname).toLowerCase() !== c.dbname ||
            req.tablename && text(req.tablename).toLowerCase() !== c.tablename ||
            req.partname && req.partname !== c.partitionname) continue;
        locks.push({
          lockid: lock.id, dbname: c.dbname, tablename: c.tablename, partname: c.partitionname,
          state: lock.state, type: c.type, txnid: lock.txnid, lastheartbeat: lock.lastheartbeat,
          acquiredat: lock.acquiredat, user: lock.user, hostname: lock.hostname, agentInfo: lock.agentInfo,
          heartbeatCount: 0, lockIdInternal: BigInt(index + 1),
          ...(lock.blockedBy?.component === index
            ? { blockedByExtId: lock.blockedBy.lock, blockedByIntId: BigInt(lock.blockedBy.by + 1) } : {}),
        });
      }
    }
    return { locks };
  });
  register(registry, ['heartbeat_txn_range'], true, async (ctx, args) => {
    await expireTransactions(ctx);
    const req = object(args[0]), min = long(req.min), max = long(req.max);
    if (max < min || max - min > 1_000_000n) fail('MetaException', 'Invalid transaction range');
    const aborted = new Set<bigint>(), nosuch = new Set<bigint>();
    for (let id = min; id <= max; id++) {
      const value = await ctx.tx.get<Txn>(txnKey(id));
      if (!value) (await ctx.tx.get(abortedKey(id)) ? aborted : nosuch).add(id);
      else await ctx.tx.put(txnKey(id), { ...value, lastHeartbeatTime: BigInt(Date.now()), heartbeatCount: value.heartbeatCount + 1 });
    }
    return { aborted, nosuch };
  });
  register(registry, ['allocate_table_write_ids'], true, async (ctx, args) => {
    await expireTransactions(ctx);
    const req = object(args[0]);
    // Hive allocates the write id of CREATE TABLE AS SELECT before it creates the table.
    const [catalog, db, table] = tableAddress(ctx, req.dbName, req.tableName);
    const policy = text(req.replPolicy);
    let ids = array<bigint>(req.txnIds);
    let firstSourceWriteId = 0n;
    if (policy) {
      const sources = array<StructValue>(req.srcTxnToWriteIdList);
      if (!sources.length || ids.length) fail('MetaException', 'Replay allocation requires source write ids');
      const targets: bigint[] = [];
      let previousTxn = 0n, previousWrite = 0n;
      for (const source of sources) {
        const sourceTxn = long(source.txnId), write = long(source.writeId);
        if (sourceTxn <= previousTxn || write < 1n || previousWrite && write !== previousWrite + 1n) {
          fail('MetaException', 'Replay write ids must be ordered and contiguous');
        }
        previousTxn = sourceTxn;
        previousWrite = write;
        if (!firstSourceWriteId) firstSourceWriteId = write;
        const target = await replayTarget(ctx, policy, sourceTxn);
        if (target === undefined) return { txnToWriteIds: [] };
        targets.push(target);
      }
      ids = targets;
    } else if (array(req.srcTxnToWriteIdList).length) fail('MetaException', 'A replay policy is required');
    if (new Set(ids).size !== ids.length) fail('MetaException', 'Transaction ids must be distinct');
    ids = [...ids].sort((a, b) => a < b ? -1 : a > b ? 1 : 0);
    for (const id of ids) {
      if ((await txn(ctx, id)).txnType === 2) fail('MetaException', 'Read-only transactions cannot allocate write ids');
    }
    if (policy && ids.length && !req.reallocate) {
      const existing = await Promise.all(ids.map(id => ctx.tx.get<Mapping>(key('writeMapping', catalog, db, table, idKey(id)))));
      if (existing.every((mapping): mapping is Mapping => mapping !== undefined)) {
        await allocationEvent(ctx, catalog, db, table, existing);
        return { txnToWriteIds: existing };
      }
      if (existing.some(Boolean)) fail('MetaException', 'Replay write ids must be allocated together');
    }
    if (policy && ids.length) {
      const seq = writeIdSequence(catalog, db, table);
      const current = await ctx.tx.currentId(seq);
      if (firstSourceWriteId !== current + 1n) {
        const next = firstSourceWriteId - 1n;
        if (next < current && !ctx.tx.setId) fail('MetaException', 'The metadata store must support replaying older write ids');
        await ctx.tx.delete({ kind: 'writeMapping', catalog, database: db, table });
        await ctx.tx.delete({ kind: 'writePruned', catalog, database: db, table });
        if (next < current) await ctx.tx.setId!(seq, next);
        else await ctx.tx.seedId(seq, next);
      }
    }
    const result: Mapping[] = [];
    for (const id of ids) {
      const address = key('writeMapping', catalog, db, table, idKey(id));
      let mapping = await ctx.tx.get<Mapping>(address);
      if (!mapping || req.reallocate) {
        mapping = { txnId: id, writeId: await ctx.tx.nextId(writeIdSequence(catalog, db, table)) };
        await ctx.tx.put(address, mapping);
      }
      result.push(mapping);
    }
    await allocationEvent(ctx, catalog, db, table, result);
    return { txnToWriteIds: result };
  });
  register(registry, ['get_valid_write_ids'], false, async (ctx, args) => validWrites(ctx, object(args[0])));
  register(registry, ['get_max_allocated_table_write_id', 'seed_write_id', 'seed_txn_id'], true, async (ctx, args) => {
    const req = object(args[0]);
    if (ctx.method === 'seed_txn_id') { await ctx.tx.seedId('txn', long(req.seedTxnId)); return; }
    const [catalog, db, table] = tableAddress(ctx, req.dbName, req.tableName);
    const seq = writeIdSequence(catalog, db, table);
    if (ctx.method === 'seed_write_id') { await ctx.tx.seedId(seq, long(req.seedWriteId)); return; }
    return { maxWriteId: await ctx.tx.currentId(seq) };
  });
  register(registry, ['get_latest_txnid_in_conflict'], false, async (ctx, args) => {
    const id = long(args[0]), open = await ctx.tx.get<Txn>(txnKey(id));
    if (open) return (await conflictingWrite(ctx, open, await plannedWrites(ctx, id)))?.txnId ?? 0n;
    return (await ctx.tx.get<Txn>(abortedKey(id)))?.conflictTxn ?? 0n;
  });
  register(registry, ['add_dynamic_partitions'], true, async (ctx, args) => {
    const req = object(args[0]);
    const id = long(req.txnid);
    await txn(ctx, id);
    const [catalog, db, table] = tableAddress(ctx, req.dbname, req.tablename);
    const address = key('dynamicParts', catalog, db, table, idKey(id));
    const previous = await ctx.tx.get<StructValue>(address);
    await ctx.tx.put(address, { ...req,
      partitionnames: [...new Set([...array<string>(previous?.partitionnames), ...array<string>(req.partitionnames)])],
    });
  });
  register(registry, ['add_write_ids_to_min_history'], true, async (ctx, args) => {
    const id = long(args[0]);
    await txn(ctx, id);
    await ctx.tx.put(key('writeHistory', '', '', '', idKey(id)), args[1]);
  });
  register(registry, ['get_lock_materialization_rebuild', 'heartbeat_lock_materialization_rebuild'], true, async (ctx, args) => {
    const [catalog, db, table] = tableAddress(ctx, args[0], args[1]), id = long(args[2]);
    const address = key('rebuildLock', catalog, db, table);
    const old = await ctx.tx.get<{ txnId: bigint; lastHeartbeat: bigint }>(address);
    if (ctx.method === 'heartbeat_lock_materialization_rebuild') {
      if (!old || old.txnId !== id) return false;
      await ctx.tx.put(address, { ...old, lastHeartbeat: BigInt(Date.now()) });
      return true;
    }
    if (old) return { lockid: id, state: 4 };
    await ctx.tx.put(address, { txnId: id, lastHeartbeat: BigInt(Date.now()) });
    return { lockid: id, state: 1 };
  });
  register(registry, ['repl_tbl_writeid_state'], true, async (ctx, args) => {
    const req = object(args[0]), [catalog, db, table] = tableAddress(ctx, req.dbName, req.tableName);
    const seq = writeIdSequence(catalog, db, table), marker = key('writeState', catalog, db, table);
    if (await ctx.tx.get(marker) || (await ctx.listKeys({ kind: 'writeMapping', catalog, database: db, table })).length ||
        await ctx.tx.get(key('writePruned', catalog, db, table))) return;
    const state = writeSnapshot(text(req.validWriteIdlist)), aborted = [...state.aborted].sort((a, b) => a < b ? -1 : a > b ? 1 : 0);
    if (aborted.length) {
      const first = await ctx.tx.nextId('txn', aborted.length);
      const now = BigInt(Date.now()), commit = await ctx.tx.currentId('commit');
      for (let i = 0; i < aborted.length; i++) {
        const id = first + BigInt(i);
        await ctx.tx.put(abortedKey(id), { id, state: 2, user: text(req.user), hostname: text(req.hostName),
          agentInfo: 'Replication', startedTime: now, lastHeartbeatTime: now, heartbeatCount: 0, snapshotCommit: commit,
          txnType: 1, closedTime: now, empty: false });
        await ctx.tx.put(key('writeMapping', catalog, db, table, idKey(id)), { txnId: id, writeId: aborted[i] });
      }
    }
    // A dropped table with this name can have used higher ids.
    if (ctx.tx.setId && state.high < await ctx.tx.currentId(seq)) await ctx.tx.setId(seq, state.high);
    else await ctx.tx.seedId(seq, state.high);
    await ctx.tx.put(marker, { high: state.high });
    if (aborted.length) {
      const parts = req.partNames === undefined ? [''] : array<string>(req.partNames);
      for (const part of parts) await enqueueCompaction(ctx, { dbname: db, tablename: table, partitionname: part, type: 2 });
    }
  });
  register(registry, ['get_materialization_invalidation_info'], false, async (ctx, args) =>
    materialization(ctx, object(args[0]), text(args[1])));
}
