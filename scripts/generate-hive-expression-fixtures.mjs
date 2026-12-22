import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const classpath = process.env.HMS_HIVE_CLASSPATH;
if (!classpath) throw new Error('Set HMS_HIVE_CLASSPATH to the Hive Java classpath');
const version = process.env.HMS_HIVE_VERSION ?? '4.1.0';
if (!['3.1.3', '4.1.0'].includes(version)) throw new Error('Set HMS_HIVE_VERSION to 3.1.3 or 4.1.0');
const directory = mkdtempSync(join(tmpdir(), 'hive-expression-oracle-'));
try {
  const source = fileURLToPath(new URL('../test/java/ExpressionOracle.java', import.meta.url));
  execFileSync(process.env.JAVAC ?? 'javac', ['-source', '8', '-target', '8', '-cp', classpath, '-sourcepath', '', '-d', directory, source]);
  const result = spawnSync(process.env.JAVA ?? 'java', [
    ...(version === '4.1.0' ? ['java.net', 'java.util', 'java.lang', 'java.nio']
      .map(p => '--add-opens=java.base/' + p + '=ALL-UNNAMED') : []),
    '-cp', directory + delimiter + classpath, 'ExpressionOracle',
  ], { encoding: 'utf8', maxBuffer: 16 * 1024 * 1024 });
  if (result.error || result.status !== 0) throw result.error ?? new Error(result.stderr);
  const output = result.stdout;
  const fields = [], rows = [], expressions = {};
  for (const line of output.split('\n')) {
    const [kind, ...values] = line.split('\t');
    if (kind === 'FIELD') fields.push({ name: values[0], type: values[1] });
    if (kind === 'ROW') rows.push({ name: values[0], values: values.slice(1) });
    if (kind === 'EXPR') {
      const [name, legacy, typed, unknown, retained] = values;
      expressions[name] = { legacy, ...(typed ? { typed } : {}), unknown: unknown === 'true', retained: retained ? retained.split(',') : [] };
    }
  }
  if (!fields.length || !rows.length || !Object.keys(expressions).length) throw new Error('Expression generation failed');
  const filename = version === '3.1.3' ? 'hive-expressions-3.json' : 'hive-expressions.json';
  writeFileSync(new URL('../test/fixtures/' + filename, import.meta.url),
    JSON.stringify({ source: 'Apache Hive ' + version, fields, rows, expressions }, null, 2) + '\n');
} finally { rmSync(directory, { recursive: true, force: true }); }
