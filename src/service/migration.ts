import type { StructValue } from '../protocol/schema-types.js';
import type { ObjectKey } from '../storage/store.js';
import { key, object, type ServiceContext, text } from './common.js';

/**
 * Version 0.1.0 stored locations as URLs, in which a space is %20. Hadoop and Hive use the plain path. A stored
 * location is decoded once when only the decoded directory exists.
 */
async function decodeLocations(ctx: ServiceContext): Promise<void> {
  const { fileIO } = ctx.settings;
  const decode = async (value: unknown): Promise<string | undefined> => {
    const location = text(value);
    if (!location.includes('%') || !fileIO.exists || !ctx.manages(location)) return undefined;
    let decoded: string;
    try { decoded = ctx.location(decodeURIComponent(location)); } catch { return undefined; }
    return !await fileIO.exists(location) && await fileIO.exists(decoded) ? decoded : undefined;
  };
  const update = async (address: ObjectKey, holder: StructValue, value: StructValue, fields: string[]): Promise<void> => {
    let changed = false;
    for (const field of fields) {
      const decoded = await decode(holder[field]);
      if (decoded !== undefined) { holder[field] = decoded; changed = true; }
    }
    if (changed) await ctx.tx.put(address, value);
  };
  for (const kind of ['catalog', 'database']) {
    for (const { key: address, value } of await ctx.tx.list<StructValue>({ kind })) {
      await update(address, value, value, ['locationUri', 'managedLocationUri']);
    }
  }
  for (const { key: table, value } of await ctx.tx.list<StructValue>({ kind: 'table' })) {
    if (value.sd) await update(table, object(value.sd), value, ['location']);
    const scope = { kind: 'partition', catalog: table.catalog, database: table.database, table: table.table };
    for (const { key: address, value: partition } of await ctx.tx.list<StructValue>(scope)) {
      if (partition.sd) await update(address, object(partition.sd), partition, ['location']);
    }
  }
}

export async function migrateLocations(ctx: ServiceContext): Promise<void> {
  const layout = key('system', '', '', '', 'locationLayout');
  if (await ctx.tx.get(layout)) return;
  try { await decodeLocations(ctx); }
  catch (error) {
    // The next start tries again when the warehouse cannot be reached now.
    ctx.settings.log?.({ level: 'warn', event: 'location-migration', error: String(error) });
    return;
  }
  await ctx.tx.put(layout, { version: 1 });
}
