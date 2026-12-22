import type { StructValue } from '../protocol/schema-types.js';
import { thriftJson } from '../protocol/thrift-json.js';
import { array, object, text } from './common.js';

function jsonObject(type: string, value: unknown): string | undefined {
  return value ? thriftJson(type, object(value)) : undefined;
}

function partitionValues(table: StructValue, part: StructValue): StructValue {
  const keys = array<StructValue>(table.partitionKeys);
  const values = array<string>(part.values);
  return Object.fromEntries(keys.map((field, index) => [text(field.name), values[index] ?? '']));
}

export function notificationMessage(
  type: string, db: string, table: string, timestamp: number, data: StructValue,
): string {
  const base: StructValue = { server: '', servicePrincipal: '', db, ...(table ? { table } : {}), timestamp };
  if (type === 'CREATE_DATABASE' || type === 'DROP_DATABASE') {
    base.dbJson = jsonObject('Database', data.dbObj);
  } else if (type === 'ALTER_DATABASE') {
    base.dbObjBeforeJson = jsonObject('Database', data.dbObjBefore);
    base.dbObjAfterJson = jsonObject('Database', data.dbObjAfter);
  } else if (type === 'CREATE_TABLE' || type === 'DROP_TABLE') {
    const tbl = object(data.tableObj);
    base.tableType = tbl.tableType;
    base.tableObjJson = jsonObject('Table', tbl);
    if (type === 'CREATE_TABLE') base.files = [];
  } else if (type === 'ALTER_TABLE') {
    const after = object(data.tableObjAfter);
    base.tableType = after.tableType;
    base.tableObjBeforeJson = jsonObject('Table', data.tableObjBefore);
    base.tableObjAfterJson = jsonObject('Table', after);
  } else if (type === 'ADD_PARTITION' || type === 'DROP_PARTITION' || type === 'ALTER_PARTITION') {
    const tbl = object(data.tableObj);
    base.tableType = tbl.tableType;
    base.tableObjJson = jsonObject('Table', tbl);
    const parts = array<StructValue>(data.partitions);
    if (type === 'ALTER_PARTITION') {
      const after = object(data.partitionObjAfter);
      base.keyValues = partitionValues(tbl, after);
      base.partitionObjBeforeJson = jsonObject('Partition', data.partitionObjBefore);
      base.partitionObjAfterJson = jsonObject('Partition', after);
    } else {
      base.partitions = parts.map(p => partitionValues(tbl, p));
      if (type === 'ADD_PARTITION') {
        base.partitionListJson = parts.map(p => jsonObject('Partition', p));
        base.partitionFiles = [];
      }
    }
  } else if (type === 'CREATE_FUNCTION') {
    base.functionObjJson = jsonObject('Function', data.functionObj);
  } else if (type === 'DROP_FUNCTION') {
    base.functionName = object(data.functionObj).functionName;
  } else if (type === 'INSERT') {
    const tbl = object(data.tableObj);
    base.tableType = tbl.tableType;
    base.tableObjJson = jsonObject('Table', tbl);
    base.ptnObjJson = jsonObject('Partition', data.partitionObj);
    base.replace = String(Boolean(data.replace));
    base.files = data.files ?? [];
  } else if (type === 'ACID_WRITE') {
    Object.assign(base, data);
  } else {
    Object.assign(base, data);
  }
  const rawNumber = (JSON as typeof JSON & { rawJSON(value: string): unknown }).rawJSON;
  return JSON.stringify(base, (_, value: unknown) => typeof value === 'bigint' ? rawNumber(value.toString()) : value);
}
