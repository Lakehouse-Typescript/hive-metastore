import { execFileSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

// Run with Apache Thrift 0.22.0. Generated files are checked in.
const root = resolve(fileURLToPath(new URL('..', import.meta.url)));
const work = mkdtempSync(join(tmpdir(), 'hms-schema-'));
const compiler = process.env.THRIFT ?? 'thrift';
const idl = join(root, 'idl');

function compile(name, source) {
  const output = join(work, name);
  mkdirSync(output);
  execFileSync(compiler, ['-I', idl, '--gen', 'json', '-out', output, source]);
  const filename = source.split('/').at(-1).replace(/\.thrift$/, '.json');
  return JSON.parse(readFileSync(join(output, filename), 'utf8'));
}

function type(id, detail = {}) {
  if (id === 'exception' || id === 'union') id = 'struct';
  if (id === 'struct' || id === 'enum') return { kind: id, name: detail.class };
  if (id === 'list' || id === 'set') {
    return { kind: id, element: type(detail.elemTypeId, detail.elemType) };
  }
  if (id === 'map') {
    return {
      kind: id,
      key: type(detail.keyTypeId, detail.keyType),
      value: type(detail.valueTypeId, detail.valueType),
    };
  }
  return { kind: id };
}

function field(f) {
  const result = { id: f.key, name: f.name, type: type(f.typeId, f.type) };
  if (f.required === 'required') result.required = true;
  if (f.default !== undefined && ['string', 'number', 'boolean'].includes(typeof f.default)) {
    result.default = f.typeId === 'bool' ? Boolean(f.default) : f.default;
  }
  return result;
}

function method(f) {
  return {
    name: f.name,
    returns: type(f.returnTypeId, f.returnType),
    args: f.arguments.map(field),
    throws: f.exceptions.map(field),
    oneway: f.oneway,
  };
}

function tsType(t) {
  switch (t.kind) {
    case 'void': return 'void';
    case 'bool': return 'boolean';
    case 'i8': case 'i16': case 'i32': case 'double': return 'number';
    case 'i64': return 'bigint';
    case 'string': return 'string';
    case 'binary': return 'Uint8Array';
    case 'struct': case 'enum': return t.name;
    case 'list': return `Array<${tsType(t.element)}>`;
    case 'set': return `Set<${tsType(t.element)}>`;
    case 'map': return t.key.kind === 'string'
      ? `Record<string, ${tsType(t.value)}>`
      : `Map<${tsType(t.key)}, ${tsType(t.value)}>`;
    default: throw new Error(`Unknown type ${t.kind}`);
  }
}

try {
  const current = compile('current', join(idl, 'hive_metastore.thrift'));
  const previous = compile('previous', join(idl, 'hive-3.1', 'hive_metastore.thrift'));
  const base = compile('base', join(idl, 'share', 'fb303', 'if', 'fb303.thrift'));
  const structs = Object.fromEntries(current.structs.map(s => [s.name, s.fields.map(field)]));
  const methods = Object.fromEntries([
    ...base.services[0].functions,
    ...previous.services[0].functions,
    ...current.services[0].functions,
  ].map(f => [f.name, method(f)]));
  const enums = [...current.enums, ...base.enums];
  const generated = '// Generated from the Apache Hive and Thrift IDL. Run npm run generate.\n';
  const schema = generated +
    "import type { FieldDefinition, MethodDefinition } from '../protocol/schema-types.js';\n\n" +
    'export const structs: Record<string, FieldDefinition[]> = {\n' +
    Object.entries(structs).map(([name, fields]) => `  ${name}: ${JSON.stringify(fields)},\n`).join('') +
    '};\n\nexport const methods: Record<string, MethodDefinition> = {\n' +
    Object.entries(methods).map(([name, m]) => `  ${name}: ${JSON.stringify(m)},\n`).join('') + '};\n';
  let types = generated;
  for (const e of enums) {
    types += `export enum ${e.name} {\n` +
      e.members.map(m => `  ${m.name} = ${m.value},\n`).join('') + '}\n\n';
  }
  for (const [name, fields] of Object.entries(structs)) {
    types += `export interface ${name} {\n` + fields.map(f =>
      `  ${f.name}${f.required ? '' : '?'}: ${tsType(f.type)};\n`).join('') + '}\n\n';
  }
  types += 'export interface MetastoreMethods {\n';
  for (const [name, m] of Object.entries(methods)) {
    types += `  ${name}: { args: [${m.args.map(f => `${f.name}: ${tsType(f.type)}`).join(', ')}]; result: ${tsType(m.returns)} };\n`;
  }
  types += '}\n';
  writeFileSync(join(root, 'src/generated/schema.ts'), schema);
  writeFileSync(join(root, 'src/generated/types.ts'), types);
} finally {
  rmSync(work, { recursive: true, force: true });
}
