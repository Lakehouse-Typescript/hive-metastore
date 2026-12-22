import { readFile, writeFile } from 'node:fs/promises';

const source = process.argv[2];
if (!source) throw new Error('Pass the path to Hive 4.1.0 HLLConstants.java');
const java = await readFile(source, 'utf8');
const license = java.match(/^\/\*[\s\S]*?\*\//)?.[0];
if (!license) throw new Error('Missing source license');

function table(name) {
  const match = java.match(new RegExp('public static final double\\[\\]\\[\\] ' + name + '\\s*=\\s*\\{([\\s\\S]*?)\\};'));
  if (!match) throw new Error('Missing table ' + name);
  const body = match[1].replace(/\/\/[^\n]*/g, '');
  const rows = [...body.matchAll(/\{([^{}]*)\}/g)].map(row =>
    [...row[1].matchAll(/-?\d+(?:\.\d+)?(?:e[-+]?\d+)?/gi)].map(value => Number(value[0])));
  if (rows.length < 12 || rows.some(row => row.length < 6)) throw new Error('Invalid table ' + name);
  return `export const ${name}: readonly (readonly number[])[] = [\n` +
    rows.map(row => '  [' + row.join(', ') + '],').join('\n') + '\n];\n';
}

await writeFile(new URL('../src/service/hive-hll-bias.ts', import.meta.url),
  license + '\n\n// Generated from Hive 4.1.0 HLLConstants.java.\n' + table('rawEstimateData') + '\n' + table('biasData'));
