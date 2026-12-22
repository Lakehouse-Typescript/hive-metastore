import { mkdirSync, writeFileSync } from 'node:fs';
import { hiveSketchOracle } from './hive-sketch-oracle.mjs';

const definitions = {
  h10empty: ['hll', 10, 0, 0],
  h10a: ['hll', 10, 0, 100],
  h10b: ['hll', 10, 50, 100],
  h10c: ['hll', 10, 100, 100],
  h10denseA: ['hll', 10, 0, 1000],
  h10denseB: ['hll', 10, 500, 5000],
  h12a: ['hll', 12, 0, 100],
  h12dense: ['hll', 12, 1000, 10000],
  h8a: ['hll', 8, 0, 10],
  f16a: ['fm', 16, 0, 100],
  f16b: ['fm', 16, 50, 1000],
  f32a: ['fm', 32, 0, 100],
  k8a: ['kll', 8, 0, 1000],
  k8b: ['kll', 8, 500, 1000],
  k20a: ['kll', 20, 0, 5],
  k200a: ['kll', 200, 0, 1000],
  k200b: ['kll', 200, 500, 1000],
  k200single: ['kll', 200, 17, 1],
  k200empty: ['kll', 200, 0, 0],
};
const combinations = [
  ['direct', 'h10a', 'h10b'], ['aggregate', 'h10a', 'h10b', 'h10c'],
  ['aggregate', 'h10denseA', 'h10denseB'], ['aggregate', 'h10a', 'h12dense'],
  ['direct', 'h10a', 'h12a'], ['aggregate', 'f16a', 'f16b'],
];
const oracle = hiveSketchOracle();
try {
  const entries = Object.entries(definitions);
  const generated = oracle.run(entries.map(([, args]) => args.join('\t')));
  if (generated.length !== entries.length || generated.some(line => line.startsWith('ERROR'))) throw new Error('Sketch generation failed');
  const sketches = Object.fromEntries(entries.map(([name], i) => [name, generated[i]]));
  const results = oracle.run(combinations.map(([mode, ...names]) =>
    ['ndv', mode, ...names.map(name => sketches[name])].join('\t')));
  const ndv = combinations.map(([mode, ...names], i) => {
    const [estimate, bytes] = results[i].split('\t');
    if (!/^\d+$/.test(estimate) || !bytes) throw new Error('NDV merge failed for ' + names.join(', '));
    return { mode, names, estimate, bytes };
  });
  mkdirSync(new URL('../test/fixtures/', import.meta.url), { recursive: true });
  writeFileSync(new URL('../test/fixtures/hive-sketches.json', import.meta.url),
    JSON.stringify({ source: 'Apache Hive 4.1.0 and Apache DataSketches Java 6.0.0', sketches, ndv }, null, 2) + '\n');
} finally { oracle.close(); }
