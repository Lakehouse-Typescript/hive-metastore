import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { compileHiveExpression } from '../dist/service/hive-expression.js';
import { fixture, hasType, table } from './support.mjs';

const data = JSON.parse(readFileSync(new URL('./fixtures/hive-expressions.json', import.meta.url)));
const data3 = JSON.parse(readFileSync(new URL('./fixtures/hive-expressions-3.json', import.meta.url)));
const defaultName = '__HIVE_DEFAULT_PARTITION__';
const bytes = (name, format = 'typed') => Buffer.from(data.expressions[name][format], 'base64');

test('Hive serialized expressions match the Java partition evaluator', () => {
  for (const fixture of [data3, data]) {
    for (const [name, expected] of Object.entries(fixture.expressions)) {
      for (const format of ['legacy', 'typed'].filter(format => expected[format])) {
        const label = fixture.source + ' ' + name + ' ' + format;
        const evaluate = compileHiveExpression(Buffer.from(expected[format], 'base64'), fixture.fields, defaultName);
        if (name === 'likeSupplementary') {
          assert.equal(evaluate, undefined, label);
          continue;
        }
        if (name === 'likeDynamic') continue;
        assert.ok(evaluate, label);
        let unknown = false;
        const retained = fixture.rows.filter(row => {
          const result = evaluate(row.values);
          assert.notEqual(result, undefined, label);
          if (result !== null) return result;
          if (row.values.includes(defaultName)) return false;
          unknown = true;
          return true;
        }).map(row => row.name);
        assert.equal(unknown, expected.unknown, label);
        assert.deepEqual(retained, expected.retained, label);
      }
    }
  }
});

test('unrecognized or incomplete expressions remain unknown', () => {
  const expression = bytes('nested');
  for (let length = 0; length < expression.length; length++) {
    assert.equal(compileHiveExpression(expression.subarray(0, length), data.fields, defaultName), undefined);
  }
  const between = bytes('between');
  for (let length = 0; length < between.length; length += 17) {
    assert.equal(compileHiveExpression(between.subarray(0, length), data.fields, defaultName), undefined);
  }
  assert.equal(compileHiveExpression(Buffer.concat([expression, Buffer.from([0])]), data.fields, defaultName), undefined);
  assert.equal(compileHiveExpression(Buffer.alloc(256 * 1024 + 1), data.fields, defaultName), undefined);
  const changed = Buffer.from(bytes('eq'));
  const name = changed.indexOf('ExprNodeColumnDes');
  assert.ok(name > 0);
  changed[name] = 0x78;
  assert.equal(compileHiveExpression(changed, data.fields, defaultName), undefined);
  const bridge = Buffer.from(bytes('likePrefix'));
  const implementation = bridge.indexOf('UDFLik');
  assert.ok(implementation > 0);
  bridge[implementation] = 0x78;
  assert.equal(compileHiveExpression(bridge, data.fields, defaultName), undefined);
  assert.equal(compileHiveExpression(bytes('gt'), [{ name: 'n', type: 'string' }], defaultName), undefined);
  const evaluate = compileHiveExpression(bytes('float'), data.fields, defaultName);
  const row = [...data.rows[0].values];
  row[6] = '0x1.0p0';
  assert.equal(evaluate(row), undefined);
});

test('ambiguous primitive values remain unknown across Hive versions', () => {
  for (const fixture of [data3, data]) {
    const evaluate = name => {
      const expression = fixture.expressions[name];
      return compileHiveExpression(Buffer.from(expression.typed || expression.legacy, 'base64'), fixture.fields, defaultName);
    };
    const row = [...fixture.rows[0].values];
    const date = evaluate('date'), timestamp = evaluate('timestamp'), decimal = evaluate('decimal');
    for (const value of ['0000-01-01', '\u00a02024-02-29\u00a0']) {
      row[8] = value;
      assert.equal(date(row), undefined);
    }
    row[9] = '\u20032024-02-29 12:34:56\u2003';
    assert.equal(timestamp(row), undefined);
    row[10] = '\n123.4567\n';
    assert.equal(decimal(row), undefined);
    row[10] = ' 123.4567 ';
    assert.equal(decimal(row), true);
    row[2] = 'falſe';
    assert.equal(evaluate('bool')(row), undefined);
  }
});

test('LIKE keeps ambiguous or expensive matches unknown across Hive versions', () => {
  for (const fixture of [data3, data]) {
    const evaluate = name => {
      const expression = fixture.expressions[name];
      return compileHiveExpression(Buffer.from(expression.typed || expression.legacy, 'base64'), fixture.fields, defaultName);
    };
    const row = [...fixture.rows[0].values];
    const prefix = evaluate('likePrefix'), negated = evaluate('notLike');
    row[0] = 'a😀';
    assert.equal(prefix(row), true);
    for (const value of ['a\n', 'a\r', 'a\u0085', 'a\u2028', 'a\u2029', 'a\ud800', 'a'.repeat(8193)]) {
      row[0] = value;
      assert.equal(prefix(row), undefined);
      assert.equal(negated(row), undefined);
    }
    row[0] = 'a%';
    assert.equal(evaluate('likeEscaped')(row), true);
    row[13] = 'a\\b';
    assert.equal(evaluate('likeSlash')(row), true);
    row[0] = 'café😀';
    assert.equal(evaluate('likeUnicode')(row), true);
    row[0] = 'café_';
    assert.equal(evaluate('likeUnicodeEscaped')(row), true);
    const expression = fixture.expressions.likeDynamic;
    for (const format of ['legacy', 'typed'].filter(format => expression[format])) {
      const dynamic = compileHiveExpression(Buffer.from(expression[format], 'base64'), fixture.fields, defaultName);
      assert.ok(dynamic);
      row[0] = 'café😀';
      row[13] = 'café_';
      assert.equal(dynamic(row), true);
      for (const pattern of ['😀%', 'a\n', 'a'.repeat(257), '\udfff']) {
        row[13] = pattern;
        assert.equal(dynamic(row), undefined);
      }
      for (const original of fixture.rows) {
        const pattern = original.values[13];
        const result = dynamic(original.values);
        if (/[\u{10000}-\u{10ffff}]/u.test(pattern)) assert.equal(result, undefined);
        else if (result !== null) assert.equal(result, expression.retained.includes(original.name));
      }
    }
  }
});

test('partition requests evaluate Hive expressions and drops stay atomic', async t => {
  const { server: c } = await fixture(t);
  await c.call('create_database', { name: 'analytics' });
  await c.call('create_table', { ...table(), partitionKeys: data.fields });
  for (const row of data.rows) await c.call('append_partition', 'analytics', 'events', row.values);
  const request = { dbName: 'analytics', tblName: 'events' };
  const matches = await c.call('get_partitions_by_expr', { ...request, expr: bytes('inNumbers') });
  assert.equal(matches.hasUnknownPartitions, data.expressions.inNumbers.unknown);
  assert.deepEqual(matches.partitions.map(p => p.values).sort(), data.rows
    .filter(row => data.expressions.inNumbers.retained.includes(row.name)).map(row => row.values).sort());
  const range = await c.call('get_partitions_by_expr', { ...request, expr: bytes('between') });
  assert.equal(range.hasUnknownPartitions, data.expressions.between.unknown);
  assert.deepEqual(range.partitions.map(p => p.values).sort(), data.rows
    .filter(row => data.expressions.between.retained.includes(row.name)).map(row => row.values).sort());
  const like = await c.call('get_partitions_by_expr', { ...request, expr: bytes('likePrefix') });
  assert.equal(like.hasUnknownPartitions, data.expressions.likePrefix.unknown);
  assert.deepEqual(like.partitions.map(p => p.values).sort(), data.rows
    .filter(row => data.expressions.likePrefix.retained.includes(row.name)).map(row => row.values).sort());
  const unknown = await c.call('get_partitions_by_expr', { ...request, expr: Buffer.from([255]) });
  assert.equal(unknown.hasUnknownPartitions, true);
  assert.equal(unknown.partitions.length, data.rows.length);
  const drop = exprs => c.call('drop_partitions_req', { ...request, parts: { exprs }, ifExists: false });
  await assert.rejects(drop([{ expr: bytes('eq') }, { expr: Buffer.from([255]) }]), hasType('MetaException'));
  assert.equal((await c.call('get_partitions', 'analytics', 'events', -1)).length, data.rows.length);
  const dropped = await drop([{ expr: bytes('eq', 'legacy') }]);
  assert.deepEqual(dropped.partitions.map(p => p.values).sort(), data.rows
    .filter(row => data.expressions.eq.retained.includes(row.name)).map(row => row.values).sort());
});
