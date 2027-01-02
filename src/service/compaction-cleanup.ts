import type { StructValue } from '../protocol/schema-types.js';
import { array, key, type ServiceContext } from './common.js';

export type Txn = {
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

export type Component = {
  catalog: string; dbname: string; tablename?: string; partitionname?: string;
  type: number; level: number; operationType?: number;
  /** The client names the partitions it writes later, with add_dynamic_partitions. */
  dynamic?: boolean;
};

export type Mapping = { txnId: bigint; writeId: bigint };

export type Write = Component & { txnId: bigint; commitId: bigint; writeId?: bigint };

export function idKey(id: bigint): string { return id.toString().padStart(20, '0'); }

export function abortedKey(id: bigint) { return key('abortedTxn', '', '', '', idKey(id)); }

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
