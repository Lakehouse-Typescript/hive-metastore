import type { MetadataTransaction } from '../storage/store.js';
import { warehouseLocation, type WarehouseFileIO, withinLocation } from './warehouse.js';

export type Effect = {
  operation: 'mkdir' | 'delete' | 'move' | 'truncate' | 'acidTruncate';
  location: string; destination?: string; writeId?: bigint;
};

function locations(effect: Effect): string[] {
  return [effect.location, effect.destination]
    .filter((location): location is string => Boolean(location)).map(warehouseLocation);
}

export function effectTouches(effect: Effect, paths: string[]): boolean {
  return locations(effect).some(a => paths.some(b => withinLocation(a, b) || withinLocation(b, a)));
}

export function overlappingEffects(first: Effect, second: Effect): boolean {
  return effectTouches(first, locations(second));
}

export async function pendingEffects(tx: MetadataTransaction): Promise<Map<string, Effect>> {
  const rows = await tx.list<Effect>({ kind: 'effect' });
  return new Map(rows.map(row => [row.key.key, row.value] as const).sort(([a], [b]) => a < b ? -1 : 1));
}

export async function performEffect(fileIO: WarehouseFileIO, effect: Effect): Promise<void> {
  switch (effect.operation) {
    case 'mkdir': return fileIO.mkdir(effect.location);
    case 'acidTruncate':
      if (!fileIO.truncateAcid || !effect.writeId) throw new Error('ACID truncation adapter is required');
      return fileIO.truncateAcid(effect.location, effect.writeId);
    case 'move':
      if (!effect.destination) throw new Error('Missing destination for warehouse move');
      return fileIO.move(effect.location, effect.destination);
    default:
      await fileIO.delete(effect.location);
      if (effect.operation === 'truncate') await fileIO.mkdir(effect.location);
  }
}
