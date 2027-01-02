import type { StructValue } from '../protocol/schema-types.js';
import { thriftJson } from '../protocol/thrift-json.js';
import { array, long, object, text } from './message-values.js';

function jsonObject(type: string, value: unknown): string | undefined {
  return value ? thriftJson(type, object(value)) : undefined;
}

function partitionValues(table: StructValue, part: StructValue): StructValue {
  const keys = array<StructValue>(table.partitionKeys);
  const values = array<string>(part.values);
  return Object.fromEntries(keys.map((field, index) => [text(field.name), values[index] ?? '']));
}

/** The constraint structure and the list that carries it for each type of constraint event. */
const constraintEvents: Record<string, [struct: string, field: string]> = {
  ADD_PRIMARYKEY: ['SQLPrimaryKey', 'primaryKeyListJson'],
  ADD_FOREIGNKEY: ['SQLForeignKey', 'foreignKeyListJson'],
  ADD_UNIQUECONSTRAINT: ['SQLUniqueConstraint', 'uniqueConstraintListJson'],
  ADD_NOTNULLCONSTRAINT: ['SQLNotNullConstraint', 'notNullConstraintListJson'],
  ADD_DEFAULTCONSTRAINT: ['SQLDefaultConstraint', 'defaultConstraintListJson'],
  ADD_CHECKCONSTRAINT: ['SQLCheckConstraint', 'checkConstraintListJson'],
};

/** Returns the fields of an event message in the json-0.2 format of Hive. */
function messageFields(type: string, db: string, table: string, data: StructValue): StructValue {
  const target = { db, ...(table ? { table } : {}) };
  const tableFields = (): StructValue => {
    const definition = object(data.tableObj);
    return { ...target, tableType: definition.tableType, tableObjJson: jsonObject('Table', definition) };
  };
  const change = (after: StructValue): StructValue =>
    ({ isTruncateOp: String(Boolean(data.truncate)), writeId: long(after.writeId, -1n) });
  const constraints = constraintEvents[type];
  if (constraints) {
    return { [constraints[1]]: array<StructValue>(data.constraints).map(item => jsonObject(constraints[0], item)) };
  }
  switch (type) {
    case 'CREATE_DATABASE': case 'DROP_DATABASE':
      return { ...target, dbJson: jsonObject('Database', data.dbObj) };
    case 'ALTER_DATABASE':
      return { ...target, dbObjBeforeJson: jsonObject('Database', data.dbObjBefore), dbObjAfterJson: jsonObject('Database', data.dbObjAfter) };
    case 'CREATE_TABLE':
      return { ...tableFields(), files: [] };
    case 'DROP_TABLE':
      return tableFields();
    case 'ALTER_TABLE': {
      // The message names the table as it was before a rename.
      const before = object(data.tableObjBefore), after = object(data.tableObjAfter);
      return {
        db: before.dbName, table: before.tableName, tableType: before.tableType,
        tableObjBeforeJson: jsonObject('Table', before), tableObjAfterJson: jsonObject('Table', after), ...change(after),
      };
    }
    case 'ADD_PARTITION': case 'DROP_PARTITION': {
      const definition = object(data.tableObj), parts = array<StructValue>(data.partitions);
      return {
        ...tableFields(), partitions: parts.map(part => partitionValues(definition, part)),
        ...(type === 'ADD_PARTITION' ? { partitionListJson: parts.map(part => jsonObject('Partition', part)), partitionFiles: [] } : {}),
      };
    }
    case 'ALTER_PARTITION': {
      const before = object(data.partitionObjBefore), after = object(data.partitionObjAfter);
      return {
        ...tableFields(), keyValues: partitionValues(object(data.tableObj), before),
        partitionObjBeforeJson: jsonObject('Partition', before), partitionObjAfterJson: jsonObject('Partition', after), ...change(after),
      };
    }
    case 'INSERT':
      return {
        ...tableFields(), ptnObjJson: jsonObject('Partition', data.partitionObj),
        replace: String(Boolean(data.replace)), files: data.files ?? [],
      };
    case 'RELOAD':
      return {
        ...target, tableObjJson: jsonObject('Table', data.tableObj), ptnObjJson: jsonObject('Partition', data.partitionObj),
        refreshEvent: String(Boolean(data.refresh)),
      };
    case 'CREATE_FUNCTION':
      return { ...target, functionObjJson: jsonObject('Function', data.functionObj) };
    case 'DROP_FUNCTION':
      return { ...target, functionName: object(data.functionObj).functionName };
    case 'CREATE_CATALOG': case 'DROP_CATALOG':
      return { catalog: object(data.catalogObj).name };
    case 'ALTER_CATALOG':
      return { catObjBeforeJson: jsonObject('Catalog', data.oldCatalog), catObjAfterJson: jsonObject('Catalog', data.newCatalog) };
    case 'UPDATE_TBL_COL_STAT_EVENT': case 'UPDATE_PART_COL_STAT_EVENT':
      return {
        writeId: data.writeId, database: db, colStatsJson: jsonObject('ColumnStatistics', data.statistics),
        parameters: data.parameters ?? {}, ...(data.partVals ? { partVals: data.partVals } : {}),
        tableObjJson: jsonObject('Table', data.tableObj),
      };
    default:
      return data;
  }
}

export function notificationMessage(
  type: string, db: string, table: string, timestamp: number, data: StructValue,
): string {
  const message = { server: '', servicePrincipal: '', ...messageFields(type, db, table, data), timestamp };
  const rawNumber = (JSON as typeof JSON & { rawJSON(value: string): unknown }).rawJSON;
  return JSON.stringify(message, (_, value: unknown) => typeof value === 'bigint' ? rawNumber(value.toString()) : value);
}
