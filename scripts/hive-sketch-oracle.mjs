import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, join } from 'node:path';
import { fileURLToPath } from 'node:url';

export function hiveSketchOracle() {
  const classpath = process.env.HMS_HIVE_CLASSPATH;
  if (!classpath) throw new Error('Set HMS_HIVE_CLASSPATH to the Hive and DataSketches Java classpath');
  const directory = mkdtempSync(join(tmpdir(), 'hive-sketch-oracle-'));
  const source = fileURLToPath(new URL('../test/java/SketchOracle.java', import.meta.url));
  const close = () => rmSync(directory, { recursive: true, force: true });
  try {
    execFileSync(process.env.JAVAC ?? 'javac', ['-cp', classpath, '-d', directory, source]);
  } catch (error) { close(); throw error; }
  return {
    close,
    run(lines) {
      const result = spawnSync(process.env.JAVA ?? 'java', ['-cp', directory + delimiter + classpath, 'SketchOracle'], {
        input: lines.join('\n') + '\n', encoding: 'utf8', maxBuffer: 32 * 1024 * 1024,
      });
      if (result.error || result.status !== 0) throw result.error ?? new Error(result.stderr);
      return result.stdout.trimEnd().split('\n');
    },
  };
}
