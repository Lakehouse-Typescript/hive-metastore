import type { StructValue } from '../protocol/schema-types.js';
import { thriftJson } from '../protocol/thrift-json.js';
import { fail, key, type ServiceContext } from './common.js';

export async function recordAcidWrite(
  ctx: ServiceContext, catalog: string, db: string, name: string, part: string,
  txnId: bigint, writeId: bigint, files: string[],
): Promise<void> {
  const table = await ctx.requireTable(catalog, db, name);
  const partition = part ? await ctx.tx.get<StructValue>(key('partition', catalog, db, name, part)) : undefined;
  if (part && !partition) fail('NoSuchObjectException', 'Partition ' + part + ' does not exist');
  const address = key('writeNotification', catalog, '', '', JSON.stringify([txnId.toString(), db, name, part]));
  let existing = await ctx.tx.get<StructValue>(address);
  if (!existing) {
    const legacy = (await ctx.tx.list<StructValue>({ kind: 'writeNotification', catalog, database: db, table: name }))
      .find(row => row.value.txnId === txnId && (row.value.partition ?? '') === part);
    if (legacy) {
      existing = legacy.value;
      await ctx.tx.delete(legacy.key);
      await ctx.tx.put(address, existing);
    }
  }
  const previous = existing && typeof existing.files === 'string' ? existing.files.split(']').filter(Boolean) : [];
  const merged = [...new Set([...files, ...previous])];
  if (existing && merged.length === previous.length) return;
  const tableObj = thriftJson('Table', table);
  const partitionObj = partition ? thriftJson('Partition', partition) : undefined;
  await ctx.tx.put(address, {
    txnId, writeId, database: db, table: name, ...(part ? { partition: part } : {}),
    files: merged.join(']'), tableObj, ...(partitionObj ? { partitionObj } : {}),
  });
  await ctx.event('ACID_WRITE', catalog, db, name, {
    txnid: txnId, writeId, database: db, ...(part ? { partition: part } : {}),
    tableObjJson: tableObj, ...(partitionObj ? { partitionObjJson: partitionObj } : {}), files,
  });
}
