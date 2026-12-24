import type { StructValue } from '../protocol/schema-types.js';
import { text } from './common.js';
import { sqlLike } from './filter.js';
import {
  charType, decimalType, hiveCharValue, hiveDate, hiveTimestamp,
  parseHiveDecimal, parseHiveTemporal, scaledHiveDecimal,
} from './hive-primitives.js';

type Scalar = string | number | bigint | boolean | null;
type Expression =
  | { kind: 'column'; name: string; type: string }
  | { kind: 'constant'; value: Scalar; type: string }
  | { kind: 'call'; op: string; args: Expression[]; type: string; inSet?: boolean };
type Type = { kind: 'type'; name: string };
type Udf = { kind: 'udf'; op: string; inSet?: boolean };
type TypedValue = { kind: 'typed'; type: string; value: string | bigint };
type Inspector = { kind: 'inspector' };
type Value = Expression | Type | Udf | TypedValue | Inspector | Scalar | Expression[] | undefined;
type Converted = Scalar | undefined;
const normalizeType = (type: string) => type.toLowerCase().replace(/\s/g, '');

const plan = 'org.apache.hadoop.hive.ql.plan.';
const udf = 'org.apache.hadoop.hive.ql.udf.generic.';
const primitive = 'org.apache.hadoop.hive.serde2.typeinfo.PrimitiveTypeInfo';
const typeInfo = 'org.apache.hadoop.hive.serde2.typeinfo.';
const decimalInfo = typeInfo + 'DecimalTypeInfo', charInfo = typeInfo + 'CharTypeInfo', varcharInfo = typeInfo + 'VarcharTypeInfo';
const hiveType = 'org.apache.hadoop.hive.common.type.';
const hiveDateClass = hiveType + 'Date', hiveTimestampClass = hiveType + 'Timestamp', hiveDecimalClass = hiveType + 'HiveDecimal';
const hiveCharClass = hiveType + 'HiveChar', hiveVarcharClass = hiveType + 'HiveVarchar';
const localDate = 'java.time.LocalDate', localTime = 'java.time.LocalTime', localDateTime = 'java.time.LocalDateTime';
const column = plan + 'ExprNodeColumnDesc', constant = plan + 'ExprNodeConstantDesc';
const call = plan + 'ExprNodeGenericFuncDesc', desc = plan + 'ExprNodeDesc';
const writableBoolean = 'org.apache.hadoop.io.BooleanWritable';
const udfBridge = udf + 'GenericUDFBridge';
const likeClass = 'org.apache.hadoop.hive.ql.udf.UDFLike';
const byteArray = '[B', longArray = '[J';
const inspectorArray = '[Lorg.apache.hadoop.hive.serde2.objectinspector.ObjectInspector;';
const inspectorPrefix = 'org.apache.hadoop.hive.serde2.objectinspector.primitive.Writable';
const hiveWritable = 'org.apache.hadoop.hive.serde2.io.';
const inspectorWritables: Record<string, string> = {
  Boolean: writableBoolean, Int: 'org.apache.hadoop.io.IntWritable', Long: 'org.apache.hadoop.io.LongWritable',
  Float: 'org.apache.hadoop.io.FloatWritable', Double: hiveWritable + 'DoubleWritable', String: 'org.apache.hadoop.io.Text',
  Date: hiveWritable + 'DateWritableV2', Byte: hiveWritable + 'ByteWritable', Short: hiveWritable + 'ShortWritable',
  Timestamp: hiveWritable + 'TimestampWritableV2', HiveDecimal: hiveWritable + 'HiveDecimalWritable',
  HiveChar: hiveWritable + 'HiveCharWritable', HiveVarchar: hiveWritable + 'HiveVarcharWritable',
};
const inspectors = new Set(Object.keys(inspectorWritables).flatMap(kind => [
  inspectorPrefix + kind + 'ObjectInspector', inspectorPrefix + 'Constant' + kind + 'ObjectInspector',
]));
const compareType = udf + 'GenericUDFBaseCompare$CompareType';
const arraysList = 'java.util.Arrays$ArrayList', arrayList = 'java.util.ArrayList';
const stringClass = 'java.lang.String';
const operators: Record<string, string> = {
  GenericUDFOPEqual: 'eq', GenericUDFOPNotEqual: 'ne',
  GenericUDFOPEqualNS: 'eqNullSafe', GenericUDFOPNotEqualNS: 'neNullSafe',
  GenericUDFOPLessThan: 'lt', GenericUDFOPEqualOrLessThan: 'le',
  GenericUDFOPGreaterThan: 'gt', GenericUDFOPEqualOrGreaterThan: 'ge',
  GenericUDFOPAnd: 'and', GenericUDFOPOr: 'or', GenericUDFOPNot: 'not',
  GenericUDFOPNull: 'isNull', GenericUDFOPNotNull: 'isNotNull', GenericUDFIn: 'in',
  GenericUDFBetween: 'between',
};
const registered: Record<number, string> = {
  2: 'java.lang.Integer', 3: stringClass, 4: 'java.lang.Float', 5: 'java.lang.Boolean',
  6: 'java.lang.Byte', 7: 'java.lang.Character', 8: 'java.lang.Short',
  9: 'java.lang.Long', 10: 'java.lang.Double', 15: arraysList,
};
const allowed = new Set([column, constant, call, desc, primitive, writableBoolean, arrayList, arraysList, udfBridge,
  decimalInfo, charInfo, varcharInfo, hiveDateClass, hiveTimestampClass, hiveDecimalClass, hiveCharClass, hiveVarcharClass,
  byteArray, longArray, inspectorArray, ...inspectors, ...Object.values(inspectorWritables),
  ...Object.values(registered), ...Object.keys(operators).map(name => udf + name)]);

function invalid(): never { throw new Error('Unsupported Hive expression'); }
function isNode(value: Value): value is Expression {
  return !!value && typeof value === 'object' && !Array.isArray(value) &&
    (value.kind === 'column' || value.kind === 'constant' || value.kind === 'call');
}

// Read only the Hive expression classes and fields used here. Class names are
// data, and never cause class loading or execution.
class KryoExpressionReader {
  private position = 0;
  private readonly names: string[] = [];
  private readonly references: Array<{ type: string; value?: Value }> = [];
  private nodes = 0;
  constructor(private readonly bytes: Buffer, private readonly version: 3 | 5) {}

  private byte(): number {
    if (this.position >= this.bytes.length) return invalid();
    return this.bytes[this.position++]!;
  }
  private variable(): number {
    let result = 0;
    for (let shift = 0; shift <= 28; shift += 7) {
      const byte = this.byte();
      if (shift === 28 && byte > 15) return invalid();
      result += (byte & 127) * 2 ** shift;
      if (!(byte & 128)) return result;
    }
    return invalid();
  }
  private signedLong(): bigint {
    let result = 0n;
    for (let i = 0; i < 9; i++) {
      const byte = this.byte();
      result |= BigInt(i === 8 ? byte : byte & 127) << BigInt(i * 7);
      if (!(byte & 128) || i === 8) return (result >> 1n) ^ -(result & 1n);
    }
    return invalid();
  }
  private signedInt(): number {
    const raw = this.variable();
    return (raw >>> 1) ^ -(raw & 1);
  }
  private short(): number {
    const first = this.byte(), second = this.byte();
    const [lo, hi] = this.version === 3 ? [second, first] : [first, second];
    return ((lo | hi << 8) << 16) >> 16;
  }
  private dateParts(): string {
    let year: number, month: number, day: number;
    if (this.version === 3) { day = this.short(); month = this.short(); year = this.signedInt(); }
    else { year = this.variable() | 0; month = this.byte(); day = this.byte(); }
    return hiveDate(year, month, day) ?? invalid();
  }
  private timeParts(): [number, number, number, number] {
    if (this.version === 3) {
      const hour = this.byte(), minute = this.byte(), nano = this.signedInt(), second = this.byte();
      return [hour, minute, second, nano];
    }
    let hour = this.byte(), minute = 0, second = 0, nano = 0;
    if (hour & 128) hour = ~hour & 255;
    else {
      minute = this.byte();
      if (minute & 128) minute = ~minute & 255;
      else {
        second = this.byte();
        if (second & 128) second = ~second & 255;
        else nano = this.variable();
      }
    }
    return [hour, minute, second, nano];
  }
  private decimalValue(): TypedValue {
    const a = this.signedLong(), b = this.signedLong(), c = this.signedLong();
    const integerDigits = this.signedInt(), scale = this.signedInt(), serializationScale = this.signedInt(), sign = this.signedInt();
    const base = 10n ** 16n;
    if (a < 0n || a >= base || b < 0n || b >= base || c < 0n || c >= 10n ** 6n ||
        integerDigits < 0 || integerDigits > 38 || serializationScale < -1 || serializationScale > 38) return invalid();
    const value = scaledHiveDecimal(a + b * base + c * base * base, scale, sign);
    return value === undefined ? invalid() : { kind: 'typed', type: 'decimal', value };
  }
  private arrayField(type: string, depth: number): void {
    const value = this.read(type, true, depth + 1);
    if (value !== null && (!value || typeof value !== 'object' || Array.isArray(value) || value.kind !== 'inspector')) invalid();
  }
  private flagLength(first: number): number {
    let length = first & 63;
    if (!(first & 64)) return length;
    for (let shift = 6; shift <= 27; shift += 7) {
      const byte = this.byte();
      length += (byte & 127) * 2 ** shift;
      if (!(byte & 128)) return length;
    }
    return invalid();
  }
  private string(): string | null {
    const first = this.byte();
    if (!(first & 128)) {
      let result = String.fromCharCode(first);
      for (let i = 0; i < 65536; i++) {
        const byte = this.byte();
        result += String.fromCharCode(byte & 127);
        if (byte & 128) return result;
      }
      return invalid();
    }
    const length = this.flagLength(first);
    if (length === 0) return null;
    if (length === 1) return '';
    if (length > 65537) return invalid();
    const chars: number[] = [];
    for (let i = 1; i < length; i++) {
      const a = this.byte();
      if (a < 128) chars.push(a);
      else if ((a & 224) === 192) {
        const b = this.byte();
        if ((b & 192) !== 128) return invalid();
        chars.push(((a & 31) << 6) | (b & 63));
      } else if ((a & 240) === 224) {
        const b = this.byte(), c = this.byte();
        if ((b & 192) !== 128 || (c & 192) !== 128) return invalid();
        chars.push(((a & 15) << 12) | ((b & 63) << 6) | (c & 63));
      } else return invalid();
    }
    let result = '';
    for (let i = 0; i < chars.length; i += 1024) result += String.fromCharCode(...chars.slice(i, i + 1024));
    return result;
  }
  private className(): string | null {
    const id = this.variable();
    if (!id) return null;
    if (id !== 1) {
      if (this.version === 3 && id === 16) return arraysList;
      if (this.version === 3 && id === 15) return invalid();
      return registered[id] ?? invalid();
    }
    const nameId = this.variable();
    if (nameId < this.names.length) return this.names[nameId]!;
    if (nameId !== this.names.length || nameId > 256) return invalid();
    const name = this.string();
    if (!name || !allowed.has(name)) return invalid();
    this.names.push(name);
    return name;
  }
  private dynamic(depth: number): Value {
    const type = this.className();
    return type === null ? null : this.read(type, false, depth + 1);
  }
  private boolean(): boolean {
    const byte = this.byte();
    if (byte > 1) return invalid();
    return !!byte;
  }
  private read(type: string, nullable: boolean, depth: number): Value {
    if (depth > 64 || this.references.length > 8192) return invalid();
    const wrapper = type.startsWith('java.lang.') && type !== stringClass;
    let slot: { type: string; value?: Value } | undefined;
    if (!wrapper) {
      const ref = this.variable();
      if (!ref) return nullable ? null : invalid();
      if (ref > 1) {
        const previous = this.references[ref - 2];
        if (!previous || previous.type !== type || !('value' in previous)) return invalid();
        return previous.value;
      }
      slot = { type }; this.references.push(slot);
    }
    const value = this.body(type, depth);
    if (slot) slot.value = value;
    return value;
  }
  private type(depth: number): string {
    const value = this.dynamic(depth);
    if (!value || typeof value !== 'object' || Array.isArray(value) || value.kind !== 'type') return invalid();
    return value.name;
  }
  private stringField(depth: number): string | null {
    const value = this.read(stringClass, true, depth + 1);
    return value === null || typeof value === 'string' ? value : invalid();
  }
  private list(type: string, depth: number): Expression[] {
    const items: Expression[] = [];
    const add = (value: Value) => { if (!isNode(value) || ++this.nodes > 4096) return invalid(); items.push(value); };
    if (type === arraysList) {
      const size = this.variable(), component = this.className();
      if (size > 4096 || !component || ![desc, column, constant, call].includes(component)) return invalid();
      for (let i = 0; i < size; i++) add(this.dynamic(depth));
    } else if (this.version === 3) {
      const size = this.variable();
      if (size > 4096) return invalid();
      for (let i = 0; i < size; i++) add(this.dynamic(depth));
    } else {
      const first = this.byte(), same = !!(first & 128), size = this.flagLength(first) - 1;
      if (size < 0 || size > 4096) return invalid();
      if (!size) return items;
      let element: string | null = null, nullable = false;
      if (same) { element = this.className(); if (!element) return invalid(); nullable = this.boolean(); }
      for (let i = 0; i < size; i++) add(element ? this.read(element, nullable, depth + 1) : this.dynamic(depth));
    }
    return items;
  }
  private body(type: string, depth: number): Value {
    if (type === stringClass) return this.string();
    if (type === byteArray) {
      const size = this.variable() - 1;
      if (size < 0 || size > 65536 || this.position + size > this.bytes.length) return invalid();
      this.position += size;
      return { kind: 'inspector' };
    }
    if (type === longArray) {
      const size = this.variable() - 1;
      if (size < 0 || size > 8192) return invalid();
      for (let i = 0; i < size; i++) this.signedLong();
      return { kind: 'inspector' };
    }
    if (type === inspectorArray) {
      const size = this.variable() - 1;
      if (size < 0 || size > 4096) return invalid();
      for (let i = 0; i < size; i++) {
        const inspector = this.dynamic(depth);
        if (!inspector || typeof inspector !== 'object' || Array.isArray(inspector) || inspector.kind !== 'inspector') return invalid();
      }
      return { kind: 'inspector' };
    }
    if (inspectors.has(type)) {
      const info = this.dynamic(depth);
      if (!info || typeof info !== 'object' || Array.isArray(info) || info.kind !== 'type') return invalid();
      const kind = type.slice(inspectorPrefix.length).replace(/ObjectInspector$/, '');
      if (kind.startsWith('Constant')) {
        const value = kind === 'ConstantHiveDecimal'
          ? this.read(hiveWritable + 'HiveDecimalWritable', true, depth + 1) : this.dynamic(depth);
        if (value === undefined) return invalid();
      }
      return { kind: 'inspector' };
    }
    if (type === arraysList || type === arrayList) return this.list(type, depth);
    if (type === primitive) {
      const name = this.stringField(depth);
      return name ? { kind: 'type', name } : invalid();
    }
    if (type === decimalInfo) {
      const precision = this.signedInt(), scale = this.signedInt(), name = this.stringField(depth);
      const full = 'decimal(' + precision + ',' + scale + ')';
      return name === 'decimal' && decimalType(full) ? { kind: 'type', name: full } : invalid();
    }
    if (type === charInfo || type === varcharInfo) {
      const length = this.signedInt(), name = this.stringField(depth);
      const kind = type === charInfo ? 'char' : 'varchar', full = kind + '(' + length + ')';
      return name === kind && charType(full) ? { kind: 'type', name: full } : invalid();
    }
    if (type === localDate) return this.dateParts();
    if (type === localTime) {
      const parts = this.timeParts();
      return hiveTimestamp('0000-01-01', ...parts)?.slice(11) ?? invalid();
    }
    if (type === localDateTime) {
      if (this.version === 3) {
        const date = this.read(localDate, false, depth + 1), time = this.read(localTime, false, depth + 1);
        return typeof date === 'string' && typeof time === 'string' ? date + ' ' + time : invalid();
      }
      const date = this.dateParts(), parts = this.timeParts();
      return hiveTimestamp(date, ...parts) ?? invalid();
    }
    if (type === hiveDateClass || type === hiveTimestampClass) {
      const value = this.read(type === hiveDateClass ? localDate : localDateTime, false, depth + 1);
      return typeof value === 'string' ? { kind: 'typed', type: type === hiveDateClass ? 'date' : 'timestamp', value } : invalid();
    }
    if (type === hiveCharClass || type === hiveVarcharClass) {
      const value = this.stringField(depth);
      return value === null ? invalid() : { kind: 'typed', type: type === hiveCharClass ? 'char' : 'varchar', value };
    }
    if (type === hiveDecimalClass) return this.decimalValue();
    if (type === column) {
      const name = this.stringField(depth);
      this.boolean(); this.boolean();
      this.stringField(depth); const fieldType = this.type(depth);
      return name ? { kind: 'column', name, type: fieldType } : invalid();
    }
    if (type === constant) {
      const fieldType = this.type(depth);
      let value = this.dynamic(depth);
      if (value && typeof value === 'object' && !Array.isArray(value) && value.kind === 'typed') {
        const chars = charType(fieldType);
        if (value.type !== fieldType.split('(')[0]) return invalid();
        value = chars && typeof value.value === 'string' ? hiveCharValue(value.value, chars.kind, chars.length) : value.value;
      }
      if (value === undefined || typeof value === 'object' && value !== null) return invalid();
      return { kind: 'constant', type: fieldType, value };
    }
    if (type === call) {
      const children = this.dynamic(depth), func = this.dynamic(depth);
      this.boolean();
      const fieldType = this.type(depth);
      if (!Array.isArray(children) || !func || typeof func !== 'object' || Array.isArray(func) || func.kind !== 'udf') return invalid();
      return { kind: 'call', op: func.op, args: children, type: fieldType,
        ...(func.inSet === undefined ? {} : { inSet: func.inSet }) };
    }
    if (type === udfBridge) {
      const operator = this.boolean(), implementation = this.stringField(depth), name = this.stringField(depth);
      return operator && implementation === likeClass && name?.toLowerCase() === 'like' ? { kind: 'udf', op: 'like' } : invalid();
    }
    if (type === compareType) {
      const ordinal = this.variable();
      return ordinal > 0 && ordinal <= 8 ? ordinal : invalid();
    }
    if (type.startsWith(udf)) {
      const name = type.slice(udf.length), op = operators[name];
      if (!op) return invalid();
      if (op === 'between') {
        const argumentInspectors = this.dynamic(depth);
        if (argumentInspectors !== null && (!argumentInspectors || typeof argumentInspectors !== 'object' || Array.isArray(argumentInspectors) ||
            argumentInspectors.kind !== 'inspector')) return invalid();
        const lower = this.dynamic(depth), upper = this.dynamic(depth), result = this.dynamic(depth);
        if (!lower || typeof lower !== 'object' || Array.isArray(lower) || lower.kind !== 'udf' || lower.op !== 'ge' ||
            !upper || typeof upper !== 'object' || Array.isArray(upper) || upper.kind !== 'udf' || upper.op !== 'le' ||
            typeof result !== 'boolean') return invalid();
      } else if (['eq', 'ne', 'eqNullSafe', 'neNullSafe', 'lt', 'le', 'gt', 'ge'].includes(op)) {
        if (this.dynamic(depth) !== null) return invalid(); // Comparison inspectors require another format.
        if (this.version === 3) this.read(compareType, true, depth + 1);
        else {
          const present = this.byte();
          if (present > 1 || present && this.variable() > 8) return invalid();
        }
        this.stringField(depth); this.stringField(depth);
        this.dynamic(depth);
      } else {
        this.dynamic(depth);
        if (op === 'in') return { kind: 'udf', op, inSet: this.boolean() };
      }
      return { kind: 'udf', op };
    }
    if (type === writableBoolean) return this.boolean();
    if (type === 'org.apache.hadoop.io.IntWritable') return this.signedInt();
    if (type === 'org.apache.hadoop.io.LongWritable') return this.signedLong();
    if (type === hiveWritable + 'ByteWritable') return (this.byte() << 24) >> 24;
    if (type === hiveWritable + 'ShortWritable') return this.short();
    if (type === hiveWritable + 'DateWritableV2') {
      const value = this.dynamic(depth);
      return value && typeof value === 'object' && !Array.isArray(value) && value.kind === 'typed' && value.type === 'date'
        ? value : invalid();
    }
    if (type === hiveWritable + 'HiveDecimalWritable') {
      const value = this.decimalValue();
      this.arrayField(byteArray, depth); this.arrayField(longArray, depth);
      return this.boolean() ? value : null;
    }
    if (type === hiveWritable + 'HiveCharWritable' || type === hiveWritable + 'HiveVarcharWritable') {
      // Hive 3's writable has no cached character length.
      const length = this.version === 3 ? -1 : this.signedInt(), textValue = this.dynamic(depth);
      if (length < -1 || textValue !== null && (!textValue || typeof textValue !== 'object' || Array.isArray(textValue) || textValue.kind !== 'inspector')) return invalid();
      return { kind: 'inspector' };
    }
    if (type === hiveWritable + 'TimestampWritableV2') {
      this.boolean();
      this.arrayField(byteArray, depth); this.arrayField(byteArray, depth); this.arrayField(byteArray, depth);
      this.signedInt();
      const value = this.dynamic(depth);
      if (value !== null && (!value || typeof value !== 'object' || Array.isArray(value) || value.kind !== 'typed' || value.type !== 'timestamp')) return invalid();
      this.boolean();
      return { kind: 'inspector' };
    }
    if (type === 'org.apache.hadoop.io.Text') {
      this.arrayField(byteArray, depth);
      this.signedInt(); this.signedInt();
      return { kind: 'inspector' };
    }
    if (type === 'org.apache.hadoop.io.FloatWritable' || type === hiveWritable + 'DoubleWritable') {
      const size = type.endsWith('FloatWritable') ? 4 : 8;
      if (this.position + size > this.bytes.length) return invalid();
      const value = size === 4
        ? this.version === 3 ? this.bytes.readFloatBE(this.position) : this.bytes.readFloatLE(this.position)
        : this.version === 3 ? this.bytes.readDoubleBE(this.position) : this.bytes.readDoubleLE(this.position);
      this.position += size;
      return value;
    }
    if (type === 'java.lang.Boolean') return this.boolean();
    if (type === 'java.lang.Integer' || type === 'java.lang.Short' || type === 'java.lang.Byte') {
      if (type === 'java.lang.Byte') return (this.byte() << 24) >> 24;
      if (type === 'java.lang.Short') {
        return this.short();
      }
      return this.signedInt();
    }
    if (type === 'java.lang.Long') return this.signedLong();
    if (type === 'java.lang.Float' || type === 'java.lang.Double') {
      const size = type === 'java.lang.Float' ? 4 : 8;
      if (this.position + size > this.bytes.length) return invalid();
      const value = size === 4
        ? this.version === 3 ? this.bytes.readFloatBE(this.position) : this.bytes.readFloatLE(this.position)
        : this.version === 3 ? this.bytes.readDoubleBE(this.position) : this.bytes.readDoubleLE(this.position);
      this.position += size;
      return value;
    }
    return invalid();
  }
  parse(): Expression {
    const result = this.version === 5 && this.bytes[0] === 1 && this.bytes[1] === 0
      ? this.dynamic(0) : this.read(call, false, 0);
    if (!isNode(result) || result.kind !== 'call' || this.position !== this.bytes.length) return invalid();
    return result;
  }
}

function convert(value: string, type: string): Converted {
  const name = normalizeType(type);
  if (name === 'string') return value;
  if (name === 'date' || name === 'timestamp') return parseHiveTemporal(value, name === 'timestamp');
  if (decimalType(name)) return parseHiveDecimal(value, name);
  const chars = charType(name);
  if (chars) return hiveCharValue(value, chars.kind, chars.length);
  if (name === 'boolean') {
    // Java's case folding differs for some non-ASCII characters.
    if (/[^\x00-\x7f]/.test(value)) return undefined;
    return !['false', 'off', 'no', '0', ''].includes(value.toLowerCase());
  }
  if (['tinyint', 'smallint', 'int', 'bigint'].includes(name)) {
    // Java also accepts Unicode digits. Leave those values for the caller.
    if (/[^\x00-\x7f]/.test(value)) return undefined;
    if (!/^[+-]?\d+$/.test(value)) return null;
    if (value.length > 128) return null;
    try {
      const n = BigInt(value), bits = name === 'bigint' ? 64 : 32;
      if (BigInt.asIntN(bits, n) !== n) return null;
      // Hive narrows strings through an int for tinyint and smallint.
      return BigInt.asIntN(name === 'tinyint' ? 8 : name === 'smallint' ? 16 : bits, n);
    } catch { return null; }
  }
  if (name === 'float' || name === 'double') {
    if (value.length > 1024 || /[^\x00-\x7f]/.test(value)) return undefined;
    const input = value.replace(/^[\x00-\x20]+|[\x00-\x20]+$/g, '');
    if (/^[+-]?0x/i.test(input)) return undefined; // Java hexadecimal floats.
    if (!/^[+-]?(?:NaN|Infinity|(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?[fFdD]?)$/.test(input)) return null;
    const n = Number(input.replace(/[fFdD]$/, ''));
    return name === 'float' ? Math.fround(n) : n;
  }
  return undefined;
}

type Truth = boolean | null;
function hiveLike(value: string, pattern: string): boolean {
  // Hive escapes only its two wildcards with a backslash.
  let normalized = '';
  for (let i = 0; i < pattern.length; i++) {
    const char = pattern[i]!;
    if (char === '\\') {
      if (pattern[i + 1] === '%' || pattern[i + 1] === '_') normalized += char + pattern[++i]!;
      else normalized += '\\\\';
    } else normalized += char;
  }
  return sqlLike(value, normalized);
}
function compareScalars(op: string, a: NonNullable<Scalar>, b: NonNullable<Scalar>, constant: boolean): Truth {
  let order: number;
  if (typeof a === 'string' && typeof b === 'string' && constant) {
    // Hive compares writable strings as UTF-8 bytes when a constant is involved.
    order = Buffer.compare(Buffer.from(a), Buffer.from(b));
  } else if (typeof a === 'number' && typeof b === 'number' && (Number.isNaN(a) || Number.isNaN(b))) {
    order = Number.isNaN(a) ? Number.isNaN(b) ? 0 : 1 : -1;
  } else order = a < b ? -1 : a > b ? 1 : 0;
  switch (op) {
    case 'eq': case 'eqNullSafe': return order === 0;
    case 'ne': case 'neNullSafe': return order !== 0;
    case 'lt': return order < 0;
    case 'le': return order <= 0;
    case 'gt': return order > 0;
    case 'ge': return order >= 0;
    default: return null;
  }
}

function evaluate(node: Expression, row: Map<string, Scalar>, defaultName: string): Scalar {
  if (node.kind === 'constant') return node.value;
  if (node.kind === 'column') return row.get(node.name.toLowerCase()) ?? null;
  const { op, args } = node;
  const truth = (value: Scalar): Truth => typeof value === 'boolean' ? value : null;
  if (op === 'and' || op === 'or') {
    let unknown = false;
    for (const arg of args) {
      const value = truth(evaluate(arg, row, defaultName));
      if (op === 'and' && value === false || op === 'or' && value === true) return value;
      if (value === null) unknown = true;
    }
    return unknown ? null : op === 'and';
  }
  if (op === 'not' && args.length === 1) {
    const value = truth(evaluate(args[0]!, row, defaultName));
    return value === null ? null : !value;
  }
  if ((op === 'isNull' || op === 'isNotNull') && args.length === 1) {
    return (evaluate(args[0]!, row, defaultName) === null) === (op === 'isNull');
  }
  if ((op === 'eq' || op === 'ne') && args.length === 2) {
    const [a, b] = args;
    const field = a?.kind === 'column' && b?.kind === 'constant' && b.type === 'string' && b.value === defaultName ? a
      : b?.kind === 'column' && a?.kind === 'constant' && a.type === 'string' && a.value === defaultName ? b : undefined;
    if (field) return (evaluate(field, row, defaultName) === null) === (op === 'eq');
  }
  if (op === 'between' && args.length === 4) {
    const invert = truth(evaluate(args[0]!, row, defaultName));
    if (invert === null) return null;
    const value = evaluate(args[1]!, row, defaultName);
    const compare = (operator: string, bound: Expression): Truth => {
      const limit = evaluate(bound, row, defaultName);
      return value === null || limit === null ? null
        : compareScalars(operator, value, limit, args[1]!.kind === 'constant' || bound.kind === 'constant');
    };
    const lower = compare('ge', args[2]!);
    if (lower === null) return null;
    if (!invert && !lower) return false;
    const upper = compare('le', args[3]!);
    return upper === null ? null : invert ? !(lower && upper) : lower && upper;
  }
  if (op === 'like' && args.length === 2) {
    const value = evaluate(args[0]!, row, defaultName), pattern = evaluate(args[1]!, row, defaultName);
    return typeof value === 'string' && typeof pattern === 'string' ? hiveLike(value, pattern) : null;
  }
  if (op === 'in' && args.length >= 2) {
    const value = evaluate(args[0]!, row, defaultName);
    if (value === null) return null;
    let unknown = false;
    for (const arg of args.slice(1)) {
      const candidate = evaluate(arg, row, defaultName);
      if (candidate === null) unknown = true;
      else if (typeof value === 'number' && typeof candidate === 'number') {
        if (node.inSet ? Object.is(value, candidate) : value === candidate || Number.isNaN(value) && Number.isNaN(candidate)) return true;
      } else if (value === candidate ||
        typeof value === 'bigint' && typeof candidate === 'number' && Number.isSafeInteger(candidate) && value === BigInt(candidate) ||
        typeof candidate === 'bigint' && typeof value === 'number' && Number.isSafeInteger(value) && candidate === BigInt(value)) return true;
    }
    return unknown ? null : false;
  }
  if (args.length !== 2) return null;
  const a = evaluate(args[0]!, row, defaultName), b = evaluate(args[1]!, row, defaultName);
  if (a === null || b === null) {
    if (op === 'eqNullSafe' || op === 'neNullSafe') return (a === b) === (op === 'eqNullSafe');
    return null;
  }
  return compareScalars(op, a, b, args[0]!.kind === 'constant' || args[1]!.kind === 'constant');
}

/** Compile supported Hive Kryo expressions. An unrecognized graph stays unknown. */
export function compileHiveExpression(
  bytes: Uint8Array, fields: StructValue[], defaultName: string,
): ((values: string[]) => Truth | undefined) | undefined {
  if (bytes.length > 256 * 1024) return undefined;
  try {
    const data = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    let expression: Expression;
    try { expression = new KryoExpressionReader(data, 5).parse(); }
    catch { expression = new KryoExpressionReader(data, 3).parse(); }
    const types = new Map(fields.map(field => [text(field.name).toLowerCase(), normalizeType(text(field.type))]));
    const supported = (type: string) => /^(string|boolean|tinyint|smallint|int|bigint|float|double|date|timestamp)$/.test(type) ||
      !!decimalType(type) || !!charType(type);
    const referenced = new Set<string>();
    const likeValues = new Set<string>(), likePatterns = new Set<string>();
    // Hive versions differ on line breaks and supplementary characters in patterns.
    // Bound matching work and leave those cases to the caller.
    const safeLikeValue = (value: string) => value.length <= 8192 && !/[\n\r\u0085\u2028\u2029\ud800-\udfff]/u.test(value);
    const safeLikePattern = (value: string) => value.length <= 256 &&
      /^[\x20-\x7e\u00a0-\ud7ff\ue000-\uffff]*$/u.test(value) && !/[\u2028\u2029]/.test(value);
    let visits = 0;
    const validate = (node: Expression, depth: number): boolean => {
      // References can form a compact graph with a much larger expanded tree.
      if (++visits > 8192 || depth > 64) return false;
      const type = normalizeType(node.type);
      if (node.kind === 'column') {
        const name = node.name.toLowerCase();
        referenced.add(name);
        return types.get(name) === type && supported(type);
      }
      if (node.kind === 'constant') {
        if (node.value === null) return supported(type) || type === 'void';
        if (type === 'string') return typeof node.value === 'string';
        if (type === 'date' || type === 'timestamp' || charType(type)) return typeof node.value === 'string';
        if (decimalType(type)) return typeof node.value === 'bigint';
        if (type === 'boolean') return typeof node.value === 'boolean';
        if (type === 'bigint') return typeof node.value === 'bigint';
        if (['tinyint', 'smallint', 'int'].includes(type)) return typeof node.value === 'number' && Number.isInteger(node.value);
        return (type === 'float' || type === 'double') && typeof node.value === 'number';
      }
      if (type !== 'boolean' || !node.args.every(arg => validate(arg, depth + 1))) return false;
      if (node.op === 'and' || node.op === 'or') {
        return node.args.length >= 2 && node.args.every(arg => arg.type.toLowerCase() === 'boolean');
      }
      if (node.op === 'not') return node.args.length === 1 && node.args[0]!.type.toLowerCase() === 'boolean';
      if (node.op === 'isNull' || node.op === 'isNotNull') return node.args.length === 1;
      if (node.op === 'between') return node.args.length === 4 && node.args[0]!.type.toLowerCase() === 'boolean' &&
        node.args.slice(2).every(arg => arg.type.toLowerCase() === node.args[1]!.type.toLowerCase());
      if (node.op === 'like') {
        if (node.args.length !== 2) return false;
        return node.args.every((arg, index) => {
          if (arg.type.toLowerCase() !== 'string' || arg.kind === 'call') return false;
          if (arg.kind === 'column') (index ? likePatterns : likeValues).add(arg.name.toLowerCase());
          else if (typeof arg.value === 'string' && !(index ? safeLikePattern(arg.value) : safeLikeValue(arg.value))) return false;
          return true;
        });
      }
      if (node.op === 'in' ? node.args.length < 2 : node.args.length !== 2) return false;
      const first = node.args[0]!, rest = node.args.slice(1);
      if (rest.every(arg => arg.type.toLowerCase() === first.type.toLowerCase())) return true;
      // Hive rewrites equality against the default marker as a null check.
      return (node.op === 'eq' || node.op === 'ne') && rest.length === 1 &&
        (first.kind === 'column' && rest[0]!.kind === 'constant' && rest[0]!.value === defaultName ||
         first.kind === 'constant' && first.value === defaultName && rest[0]!.kind === 'column');
    };
    if (!validate(expression, 0)) return undefined;
    return values => {
      const row = new Map<string, Scalar>();
      fields.forEach((field, index) => {
        const value = values[index], name = text(field.name).toLowerCase();
        if (!referenced.has(name)) return;
        const converted = value === undefined || value === defaultName ? null : convert(value, text(field.type));
        if (converted === undefined) { row.delete(name); return; }
        row.set(name, converted);
      });
      if (row.size !== referenced.size) return undefined;
      for (const name of likeValues) {
        const value = row.get(name);
        if (typeof value === 'string' && !safeLikeValue(value)) return undefined;
      }
      for (const name of likePatterns) {
        const value = row.get(name);
        if (typeof value === 'string' && !safeLikePattern(value)) return undefined;
      }
      const result = evaluate(expression, row, defaultName);
      return typeof result === 'boolean' ? result : null;
    };
  } catch { return undefined; }
}
