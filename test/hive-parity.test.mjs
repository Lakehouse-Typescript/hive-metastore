import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, mkdir, readFile, readdir, rm, stat, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { inflateSync } from 'node:zlib';
import { createMetastoreServer, SQLiteMetadataStore } from '../dist/index.js';
import { compileHiveExpression } from '../dist/service/hive-expression.js';
import { expressionBudget, regularExpression } from '../dist/service/regular-expression.js';
import { fixture, hasType, seed, table } from './support.mjs';

// The expected results were recorded from Hive Metastore 4.1.0.

async function local(t, options = {}) {
  const work = await mkdtemp(join(process.cwd(), '.test-parity-')), root = join(work, 'warehouse');
  const outside = join(work, 'outside');
  await mkdir(outside);
  const server = await createMetastoreServer({ sqlitePath: ':memory:', warehouse: root, ...options, ...(options.managedRoots ? { managedRoots: [outside] } : {}) });
  t.after(async () => { await server.close(); await rm(work, { recursive: true, force: true }); });
  return { server, call: server.call.bind(server), root, outside };
}
const exists = path => stat(path).then(() => true, () => false);

test('locations are Hadoop paths that keep special characters', async t => {
  const { server } = await fixture(t, { warehouse: '/warehouse' });
  const call = server.call.bind(server);
  await seed(server);
  assert.equal((await call('get_database', 'analytics')).locationUri, 'file:/warehouse/analytics.db');
  for (const [index, [input, expected]] of [
    ['file:///data/x', 'file:/data/x'], ['/data//x/', 'file:/data/x'], ['file:/data/a/../b', 'file:/data/b'],
    ['file:/data/a%20b', 'file:/data/a%20b'], ['file:/data/a b#c?d', 'file:/data/a b#c?d'],
    ['s3a://bucket/x/', 's3a://bucket/x'], ['HDFS://nn:8020/x', 'hdfs://nn:8020/x'],
  ].entries()) {
    const name = 'loc' + index, definition = table('analytics', name);
    await call('create_table', { ...definition, sd: { ...definition.sd, location: input } });
    assert.equal((await call('get_table', 'analytics', name)).sd.location, expected);
  }
  const definition = table('analytics', 'relative');
  await assert.rejects(call('create_table', { ...definition, sd: { ...definition.sd, location: 'data/x' } }), hasType('MetaException'));
  const part = await call('append_partition', 'analytics', 'events', ['a/b c%:é']);
  assert.equal(part.sd.location, 'file:/warehouse/analytics.db/events/day=a%2Fb c%25%3Aé');
  const partitions = { dbName: 'analytics', tblName: 'events', maxParts: -1 };
  assert.deepEqual((await call('get_partitions_req', partitions)).partitions[0].values, ['a/b c%:é']);
});

test('names follow the rules of Hive', async t => {
  const { call, root } = await local(t);
  await call('create_database', { name: ' Analytics ' });
  await call('create_table', table('ANALYTICS', ' Odd-Name/x '));
  assert.deepEqual(await call('get_all_tables', 'analytics'), ['odd-name/x']);
  const stored = await call('get_table', 'Analytics', 'ODD-NAME/X');
  assert.equal(stored.sd.location, 'file:' + join(root, 'analytics.db', 'odd-45-name-47-x'));
  assert.equal(await exists(join(root, 'analytics.db', 'odd-45-name-47-x')), true);
  for (const name of ['', 'a\\b', 'é', 'a\nb']) {
    await assert.rejects(call('create_table', table('analytics', name)), hasType('InvalidObjectException'));
  }
  await assert.rejects(call('get_table', 'analytics', 'a\\b'), hasType('NoSuchObjectException'));
  await assert.rejects(call('create_table', table('missing', 'x')), hasType('InvalidObjectException'));
  const odd = table('analytics', 'types');
  odd.sd = { ...odd.sd, cols: [{ name: 'a', type: 'struct<x:int,y:array<string>>' }, { name: 'b', type: 'decimal(10,2)' }] };
  await call('create_table', odd);
  odd.sd = { ...odd.sd, cols: [{ name: 'a', type: 'json' }] };
  await assert.rejects(call('create_table', { ...odd, tableName: 'types2' }), hasType('InvalidObjectException'));
});

test('name patterns support alternatives and single characters', async t => {
  const { server } = await fixture(t);
  const call = server.call.bind(server);
  await seed(server);
  for (const name of ['l1', 'l2', 'long']) await call('create_table', table('analytics', name));
  for (const [pattern, expected] of [
    ['*', ['events', 'l1', 'l2', 'long']], ['L.', ['l1', 'l2']], ['l1|ev*', ['events', 'l1']], ['l.*', ['l1', 'l2', 'long']],
    ['', []], ['l%', []], ['l_', []],
  ]) assert.deepEqual((await call('get_tables', 'analytics', pattern)).sort(), expected, pattern);
  assert.deepEqual(await call('get_tables', 'missing', '*'), []);
  assert.deepEqual(await call('get_databases', 'ana*|zzz'), ['analytics']);
});

test('partition filters accept the forms that Hive and Spark send', async t => {
  const { server } = await fixture(t);
  const call = server.call.bind(server);
  await call('create_database', { name: 'analytics' });
  await call('create_table', { ...table(), partitionKeys: [
    { name: 's', type: 'string' }, { name: 'i', type: 'int' }, { name: 'd', type: 'date' }, { name: 'ts', type: 'timestamp' },
  ] });
  const rows = [
    ['plain', '1', '2020-01-01', '2020-01-01 10:00:00'], ['pl%', '2', '2020-01-02', '2020-01-02 00:00:00.5'],
    ['a\\b', '3', '2021-01-01', '2021-01-01 00:00:00'], ['a/b', '4', '2022-01-01', '2022-01-01 00:00:00'],
  ];
  for (const values of rows) await call('append_partition', 'analytics', 'events', values);
  const select = async filter => (await call('get_partitions_by_filter', 'analytics', 'events', filter, -1))
    .map(part => Number(part.values[1])).sort();
  for (const [filter, expected] of [
    ['s like "pl%"', [1, 2]], ['s like "pl.*"', [1, 2]], ['s like "pl_in"', [1]], ['s not like "pl.*"', [3, 4]],
    ['"plain" = s', [1]], ['3 <= i', [3, 4]], ['2 > i', [1]], ['`i` = 2', [2]], ['(s) in ("a/b", "plain")', [1, 4]],
    ['(s, i) in (("a/b", 4), ("plain", 2))', [4]], ['((s = "a/b") or (s = "plain"))', [1, 4]],
    ['s = "a\\b"', [3]], ['d = 2020-01-01', [1]], ["d > DATE '2020-01-01'", [2, 3, 4]],
    ['ts = 2020-01-01 10:00:00', [1]], ["ts >= TIMESTAMP '2021-01-01 00:00:00'", [3, 4]], ['i between 2 and 3', [2, 3]],
  ]) assert.deepEqual(await select(filter), expected, filter);
  for (const filter of ['zz = 1', 's = "a" and', '= 1', '"a" = "b"', '`s = 1']) {
    await assert.rejects(select(filter), hasType('MetaException'), filter);
  }
});

test('partition errors use the types of Hive', async t => {
  const { server } = await fixture(t);
  const call = server.call.bind(server);
  await seed(server);
  await call('create_table', table('analytics', 'flat', false));
  const part = await call('append_partition', 'analytics', 'events', ['a']);
  await call('append_partition', 'analytics', 'events', ['b']);
  for (const [type, method, ...args] of [
    ['MetaException', 'append_partition', 'analytics', 'events', ['a', 'b']],
    ['MetaException', 'append_partition', 'analytics', 'flat', ['a']],
    ['AlreadyExistsException', 'append_partition', 'analytics', 'events', ['a']],
    ['InvalidObjectException', 'append_partition_by_name', 'analytics', 'events', 'zz=1'],
    ['NoSuchObjectException', 'get_partition_by_name', 'analytics', 'events', 'junk'],
    ['MetaException', 'get_partition_names_ps', 'analytics', 'events', [], -1],
    ['InvalidOperationException', 'rename_partition', 'analytics', 'events', ['a'], { ...part, values: ['b'] }],
    ['InvalidOperationException', 'rename_partition', 'analytics', 'events', ['zz'], { ...part, values: ['c'] }],
    ['InvalidOperationException', 'alter_partition', 'analytics', 'events', { ...part, values: ['zz'] }],
  ]) await assert.rejects(call(method, ...args), hasType(type), method + ' ' + JSON.stringify(args[2]));
  assert.deepEqual(await call('get_partition_names', 'analytics', 'missing', -1), []);
  assert.deepEqual(await call('get_partitions', 'analytics', 'missing', -1), []);
  assert.deepEqual(await call('partition_name_to_vals', 'junk'), []);
  assert.deepEqual(await call('partition_name_to_vals', 'day=a%2Fb/hr=1'), ['a/b', '1']);
  await call('append_partition', 'analytics', 'events', ['x/y']);
  assert.deepEqual((await call('get_partition_values', {
    dbName: 'analytics', tblName: 'events', partitionKeys: [{ name: 'day', type: 'string' }],
  })).partitionValues.map(value => value.row), [['a'], ['b'], ['x%2Fy']]);
});

test('an empty value and the default partition stay distinct', async t => {
  const { server } = await fixture(t);
  const call = server.call.bind(server);
  await seed(server);
  await call('append_partition', 'analytics', 'events', ['']);
  assert.deepEqual(await call('get_partition_names', 'analytics', 'events', -1), ['day=__HIVE_DEFAULT_PARTITION__']);
  assert.deepEqual((await call('get_partitions_by_filter', 'analytics', 'events', 'day = ""', -1)).map(p => p.values), [['']]);
  assert.deepEqual((await call('get_partitions_ps', 'analytics', 'events', [''], -1)).map(p => p.values), [['']]);
});

test('renames keep the files of external tables and move owned ones', async t => {
  const { call, root } = await local(t);
  await call('create_database', { name: 'analytics' });
  const cases = [['managed', {}, 'MANAGED_TABLE', true], ['external', { EXTERNAL: 'TRUE' }, 'EXTERNAL_TABLE', false],
    ['purged', { EXTERNAL: 'TRUE', 'external.table.purge': 'true' }, 'EXTERNAL_TABLE', true]];
  for (const [name, parameters, tableType, moves] of cases) {
    // Clients often add slashes that Hive does not store.
    const definition = table('analytics', name);
    await call('create_table', { ...definition, parameters, tableType,
      sd: { ...definition.sd, location: 'file://' + join(root, 'analytics.db', name) + '/' } });
    const part = await call('append_partition', 'analytics', name, ['x y']);
    const before = join(root, 'analytics.db', name, 'day=x y');
    await writeFile(join(before, 'data'), name);
    await call('rename_partition', 'analytics', name, ['x y'], { ...part, values: ['z'] });
    const partPath = moves ? join(root, 'analytics.db', name, 'day=z') : before;
    assert.equal((await call('get_partition', 'analytics', name, ['z'])).sd.location, 'file:' + partPath);
    assert.equal(await readFile(join(partPath, 'data'), 'utf8'), name);
    const current = await call('get_table', 'analytics', name);
    await call('alter_table', 'analytics', name, { ...current, tableName: name + '2' });
    const tablePath = join(root, 'analytics.db', moves ? name + '2' : name);
    assert.equal((await call('get_table', 'analytics', name + '2')).sd.location, 'file:' + tablePath);
    const moved = (await call('get_partition', 'analytics', name + '2', ['z'])).sd.location.slice(5);
    assert.equal(moved, partPath.replace(join(root, 'analytics.db', name), tablePath));
    assert.equal(await readFile(join(moved, 'data'), 'utf8'), name);
  }
  const current = await call('get_table', 'analytics', 'managed2');
  for (const change of [{ tableName: 'purged2' }, { tableName: 'a\\b' }, { dbName: 'missing' }]) {
    await assert.rejects(call('alter_table', 'analytics', 'managed2', { ...current, ...change }), hasType('InvalidOperationException'));
  }
  assert.equal(await exists(join(root, 'analytics.db', 'managed2', 'day=z', 'data')), true);
});

test('only owned files are deleted or truncated', async t => {
  const { call, root } = await local(t);
  await call('create_database', { name: 'analytics' });
  for (const [name, parameters, owned] of [['kept', { EXTERNAL: 'TRUE' }, false],
    ['purged', { EXTERNAL: 'TRUE', 'external.table.purge': 'TRUE' }, true]]) {
    await call('create_table', { ...table('analytics', name), tableType: 'EXTERNAL_TABLE', parameters });
    await call('append_partition', 'analytics', name, ['a']);
    const data = join(root, 'analytics.db', name, 'day=a', 'data');
    await writeFile(data, 'x');
    if (owned) await call('truncate_table', 'analytics', name);
    else await assert.rejects(call('truncate_table', 'analytics', name), hasType('MetaException'));
    assert.equal(await exists(data), !owned);
    await writeFile(data, 'x');
    if (owned) await call('truncate_table', 'analytics', name, []);
    assert.equal(await exists(data), true, 'an empty list names no partitions');
    await call('drop_partition', 'analytics', name, ['a'], true);
    assert.equal(await exists(data), !owned);
    await call('drop_table', 'analytics', name, true);
    assert.equal(await exists(join(root, 'analytics.db', name)), !owned);
  }
});

test('locations outside the warehouse need a managed root', async t => {
  const strict = await local(t), open = await local(t, { managedRoots: true });
  for (const { call, outside } of [strict, open]) {
    await call('create_database', { name: 'analytics' });
    const definition = table('analytics', 'away', false);
    await call('create_table', { ...definition, sd: { ...definition.sd, location: join(outside, 'away') } });
    const managed = outside === open.outside;
    assert.equal(await exists(join(outside, 'away')), managed);
    await mkdir(join(outside, 'away'), { recursive: true });
    await writeFile(join(outside, 'away', 'data'), 'x');
    if (managed) await call('truncate_table', 'analytics', 'away', []);
    else await assert.rejects(call('truncate_table', 'analytics', 'away', []), hasType('MetaException'));
    assert.deepEqual(await readdir(join(outside, 'away')), managed ? [] : ['data']);
    // The metadata goes either way, but files in other places stay.
    await call('drop_table', 'analytics', 'away', true);
    assert.equal(await exists(join(outside, 'away')), !managed);
  }
  await assert.rejects(createMetastoreServer({ sqlitePath: ':memory:', manageDirectories: false, managedRoots: ['/x'] }), /Managed roots/);
});

test('constraints, roles and settings report the results of Hive', async t => {
  const { server } = await fixture(t, { warehouse: '/warehouse' });
  const call = server.call.bind(server);
  await seed(server);
  const primary = column => ({ primaryKeyCols: [{
    table_db: 'analytics', table_name: 'events', column_name: column, key_seq: 1, pk_name: 'pk_' + column,
  }] });
  await assert.rejects(call('add_primary_key', primary('missing')), error => /column not found/.test(error.message));
  await call('add_primary_key', primary('id'));
  await assert.rejects(call('add_primary_key', primary('value')), hasType('MetaException'));
  await call('create_role', { roleName: 'reader', ownerName: 'user03' });
  await call('grant_role', 'reader', 'user06', 1, 'user03', 1, false);
  await assert.rejects(call('grant_role', 'reader', 'user06', 1, 'user03', 1, false), hasType('MetaException'));
  assert.deepEqual((await call('list_roles', 'user06', 1)).map(role => role.roleName), ['reader', 'public']);
  await call('revoke_role', 'reader', 'user06', 1);
  await assert.rejects(call('revoke_role', 'reader', 'user06', 1), hasType('MetaException'));
  assert.equal(await call('drop_role', 'nobody'), true);
  assert.deepEqual(await call('set_ugi', 'user06', ['staff']), ['staff']);
  assert.equal(await call('get_config_value', 'hive.metastore.warehouse.dir', ''), 'file:/warehouse');
  assert.equal(await call('get_config_value', 'hive.unknown', 'fallback'), 'fallback');
  await assert.rejects(call('get_config_value', '', 'x'), hasType('ConfigValSecurityException'));
  assert.equal(await call('delete_table_column_statistics', 'analytics', 'events', 'id', 'hive'), true);
});

test('incompatible column types are refused when the setting asks for it', async t => {
  const { server, connect } = await fixture(t);
  await seed(server);
  const name = 'metastore.disallow.incompatible.col.type.changes', strict = await connect(), lenient = await connect();
  await strict.call('setMetaConf', name, 'true');
  assert.equal(await strict.call('getMetaConf', name), 'true');
  assert.equal(await lenient.call('getMetaConf', name), 'false');
  const change = async (from, to) => {
    const definition = await server.call('get_table', 'analytics', 'events');
    const alter = (client, type) => client.call('alter_table', 'analytics', 'events',
      { ...definition, sd: { ...definition.sd, cols: [{ name: 'id', type }] } });
    await alter(lenient, from);
    return alter(strict, to).then(() => true, error => error.type);
  };
  for (const [from, to, allowed] of [
    ['int', 'bigint', true], ['bigint', 'int', false], ['bigint', 'decimal(10,2)', true], ['float', 'decimal(10,2)', false],
    ['decimal(5,1)', 'decimal(10,2)', true], ['int', 'varchar(5)', true], ['string', 'int', false], ['date', 'string', true],
    ['date', 'timestamp', false], ['boolean', 'string', false], ['binary', 'string', false], ['void', 'date', true],
    ['array<string>', 'array<int>', true], ['struct<a:int>', 'map<string,int>', false],
  ]) assert.equal(await change(from, to), allowed || 'InvalidOperationException', from + ' to ' + to);
  await assert.rejects(server.call('alter_table', 'analytics', 'missing', table('analytics', 'missing')), hasType('InvalidOperationException'));
});

test('property predicates follow JEXL', async t => {
  const { server } = await fixture(t);
  await server.call('set_properties', { nameSpace: 'hms', propertyMap: {
    'db.one.flag': 'true', 'db.one.n': '10', 'db.one.total': '9007199254740993', 'db.one.name': 'abc',
    'db.two.flag': 'false', 'db.two.n': '9', 'db.two.total': '9007199254740992', 'db.two.name': '',
  } });
  const select = async mapPredicate => Object.keys(
    (await server.call('get_properties', { nameSpace: 'hms', mapPrefix: 'db', mapPredicate })).properties).map(name => name.slice(3));
  for (const [predicate, expected] of [
    ['flag == true', ['one']], ['!flag', ['two']], ['flag && true', ['one']], ['flag', []],
    ['n / 4 == 2', ['one', 'two']], ['n / 4 == 2.5', []], ['n / 4.0 == 2.5', ['one']], ['n + 1 == "101"', ['one']], ['n - 1 == 9', ['one']],
    ["n =~ ['10', '20']", ['one']], ['n =~ [10, 20]', []], ['n > 9', ['one']], ["n > '9'", []],
    ["total == '9007199254740993'", ['one']], ['total - 0 == 9007199254740993', ['one']],
    ['9007199254740993 == 9007199254740992', []], ['10 / 4 == 2', ['one', 'two']], ['1 / 0 == 1', []],
    ['empty name', ['two']], ['size(name) == 3', ['one']], ["name =~ 'a.c'", ['one']], ["name =^ 'ab'", ['one']],
    ['flag ? n == 10 : n == 9', ['one', 'two']], ['unset == null', ['one', 'two']], ['unset < 1', []], ["(unset ?? 'x') == 'x'", ['one', 'two']],
    ["'' + 1e10 == '1.0E10'", ['one', 'two']], ["name > 5", ['one']],
  ]) assert.deepEqual(await select(predicate), expected, predicate);
  await assert.rejects(select("name =~ '('"), hasType('MetaException'));
  await assert.rejects(select('flag =='), hasType('MetaException'));
});

test('regular expressions match like Java in bounded time', () => {
  for (const [pattern, value, expected] of [
    ['.*x.*y.*', 'v'.repeat(100_000) + 'x-y', true], ['.', '😀', true], ['[😀-😂]+', '😁😁', true], ['\\s', '\u00a0', false],
    ['\\s', '\v', true], ['a|bc|', '', true], ['(?:ab?){2,3}', 'aaba', true], ['(a*)*b', 'a'.repeat(50) + 'b', true], ['[]a]+', 'a]', true],
    ['a$.', 'a\n', false], ['a$\\s', 'a\n', true], ['', 'a', false],
  ]) assert.equal(regularExpression(pattern)(value), expected, pattern);
  for (const pattern of ['[a&&b]', '[a[b]]', '(', 'a{2,1}', '((a{1000}){1000}){1000}']) {
    assert.throws(() => regularExpression(pattern), hasType('MetaException'), pattern);
  }
  const started = performance.now(), budget = expressionBudget();
  assert.throws(() => {
    for (let i = 0; i < 100; i++) regularExpression('(.*){1000}', budget)('a'.repeat(5000));
  }, hasType('MetaException'));
  assert.ok(performance.now() - started < 10_000);
});

test('nested BETWEEN expressions take linear time', () => {
  // Hive's form of flag BETWEEN false AND true, nested 31 times.
  const expression = inflateSync(Buffer.from('eNrt00tKBDEQBuDUaOttauEN1HkgDM4sxgOU3dXdkUySyaO1DyB4AE8igroVvJc0rfhiYMadkix/yFeVwA8gbi+oIYxBKjx0jtqp9AEygHvjKiRLec1YU2GMxVo2jCuFVpHG0ZV1p6bgY6N9IB2G7HOAwdOaa55dwQcYWstSlwbnTi5lkA0vWssnujQAN+fGKCadCdh52HD6hDU7mY+jzvsFRLc7wOArl/KU/8F8927jEqq41H0DrktFlRDis/WT/hYAZI/rZ8WixKpvGr417mw4PuJwyaxBwN4LbHt5Nh+tIqmZmzimwG5RkwbRHdh//r02Ze8/qAy2/oXuNe97JCQhCUlIQhKSkP+KvAKUqVk1', 'base64'));
  const matches = compileHiveExpression(expression, [{ name: 'flag', type: 'boolean' }], '__HIVE_DEFAULT_PARTITION__');
  assert.equal(matches(['true']), true);
});

test('extrapolated statistics stay within 64 bits', async t => {
  const { server, connect } = await fixture(t);
  await seed(server);
  const client = await connect(), values = ['a', 'b', 'c', 'd'], partNames = values.map(value => 'day=' + value);
  for (const [index, value] of values.entries()) {
    await client.call('append_partition', 'analytics', 'events', [value]);
    if (index > 1) continue;
    const highValue = 9_100_000_000_000_000_000n + BigInt(index) * 100_000_000_000_000_000n;
    await client.call('update_partition_column_statistics', {
      statsDesc: { isTblLevel: false, dbName: 'analytics', tableName: 'events', partName: 'day=' + value },
      statsObj: [{ colName: 'id', colType: 'bigint', statsData: { longStats: { lowValue: -highValue, highValue, numNulls: 0n, numDVs: 5n } } }],
    });
  }
  const result = await client.call('get_aggr_stats_for', { dbName: 'analytics', tblName: 'events', colNames: ['id'], partNames });
  const { lowValue, highValue } = result.colStats[0].statsData.longStats;
  assert.deepEqual([lowValue, highValue], [-(1n << 63n), (1n << 63n) - 1n]);
});

test('names of schemas and procedures follow Hive', async t => {
  const { server } = await fixture(t);
  const call = server.call.bind(server), scope = { catName: 'hive', dbName: 'default' };
  for (const name of ['com.acme.Order', 'orders-value']) {
    await call('create_ischema', { ...scope, name, schemaType: 1, compatibility: 1, validationLevel: 1, canEvolve: true });
    assert.equal((await call('get_ischema', { ...scope, schemaName: name })).name, name.toLowerCase());
  }
  for (const name of ['P1', 'p1', 'a-b']) await call('create_stored_procedure', { ...scope, name, ownerName: 'o', source: name, language: 'HPLSQL' });
  await call('drop_stored_procedure', { ...scope, procName: 'P1' });
  assert.deepEqual(await call('get_all_stored_procedures', scope), ['a-b', 'p1']);
  assert.equal((await call('get_stored_procedure', { ...scope, procName: 'p1' })).source, 'p1');
  assert.deepEqual(await call('get_all_packages', { ...scope, dbName: 'missing' }), []);
  await assert.rejects(call('add_package', { ...scope, dbName: 'missing', packageName: 'p', ownerName: 'o', header: '', body: '' }),
    hasType('NoSuchObjectException'));
});

test('resource pools follow Hive', async t => {
  const { server } = await fixture(t);
  const call = server.call.bind(server), plan = { resourcePlanName: 'plan', ns: 'default' };
  const pool = (poolPath, extra) => call('create_wm_pool', { pool: { ...plan, poolPath, allocFraction: 0, queryParallelism: 1, ...extra } });
  await call('create_resource_plan', { resourcePlan: { name: 'plan', ns: 'default' } });
  await pool('bad-name!');
  await assert.rejects(pool('missing.child'), hasType('NoSuchObjectException'));
  await assert.rejects(pool('other', { schedulingPolicy: 'bogus' }), hasType('InvalidOperationException'));
  const alter = (resourcePlan, extra) => call('alter_resource_plan', { ...plan, resourcePlan, ...extra });
  await alter({ isSetDefaultPoolPath: true });
  for (const poolPath of ['default', 'bad-name!']) await call('drop_wm_pool', { ...plan, poolPath });
  assert.deepEqual((await call('validate_resource_plan', plan)).errors, []);
  await alter({ status: 2 });
  assert.equal((await alter({ status: 1 })).fullResourcePlan.plan.status, 1);
  assert.deepEqual(await alter({ status: 1 }), {});
});

test('locations of version 0.1.0 are converted when their directory has the decoded name', async t => {
  const work = await mkdtemp(join(process.cwd(), '.test-parity-'));
  t.after(() => rm(work, { recursive: true, force: true }));
  const store = new SQLiteMetadataStore(join(work, 'metadata.sqlite')), warehouse = join(work, 'warehouse');
  let server = await createMetastoreServer({ store, warehouse });
  await seed(server);
  const expected = {};
  for (const [value, literal] of [['a b', false], ['c d', true], ['e', false]]) {
    const { location } = (await server.call('append_partition', 'analytics', 'events', [value])).sd;
    const encoded = location.replaceAll('%', '%25').replaceAll(' ', '%20');
    // A client that read the encoded location wrote its files to a directory with that name.
    if (literal) await mkdir(encoded.slice('file:'.length), { recursive: true });
    expected[value] = literal ? encoded : location;
  }
  await server.close();
  await store.transaction(true, async tx => {
    for (const { key, value } of await tx.list({ kind: 'partition' })) {
      await tx.put(key, { ...value, sd: { ...value.sd, location: value.sd.location.replaceAll('%', '%25').replaceAll(' ', '%20') } });
    }
    await tx.delete({ kind: 'system', catalog: '', database: '', table: '', key: 'locationLayout' });
  });
  server = await createMetastoreServer({ store, warehouse });
  try {
    const parts = await server.call('get_partitions', 'analytics', 'events', -1);
    assert.deepEqual(Object.fromEntries(parts.map(part => [part.values[0], part.sd.location])), expected);
  } finally { await server.close(); await store.close(); }
});

test('event messages carry the names and fields that Hive reads', async t => {
  const { server } = await fixture(t);
  const call = server.call.bind(server);
  await seed(server);
  await call('append_partition', 'analytics', 'events', ['a']);
  await call('create_table', table('analytics', 'plain', false));
  const lastEvent = (await call('get_current_notificationEventId')).eventId;
  const column = { catName: 'hive', table_db: 'analytics', enable_cstr: false, validate_cstr: false, rely_cstr: false };
  await call('add_primary_key', { primaryKeyCols: [
    { ...column, table_name: 'events', column_name: 'id', key_seq: 1, pk_name: 'pk' }] });
  await call('add_foreign_key', { foreignKeyCols: [{
    pktable_db: 'analytics', pktable_name: 'events', pkcolumn_name: 'id', fktable_db: 'analytics', fktable_name: 'plain',
    fkcolumn_name: 'id', key_seq: 1, update_rule: 0, delete_rule: 0, fk_name: 'fk', pk_name: 'pk',
    enable_cstr: false, validate_cstr: false, rely_cstr: false, catName: 'hive' }] });
  await call('drop_constraint', { dbname: 'analytics', tablename: 'plain', constraintname: 'fk' });
  const statistics = desc => ({ statsDesc: { dbName: 'analytics', ...desc }, engine: 'hive',
    statsObj: [{ colName: 'id', colType: 'bigint', statsData: { longStats: { numNulls: 0n, numDVs: 5n } } }] });
  await call('update_table_column_statistics', statistics({ isTblLevel: true, tableName: 'plain' }));
  await call('update_partition_column_statistics', statistics({ isTblLevel: false, tableName: 'events', partName: 'day=a' }));
  await call('delete_partition_column_statistics', 'analytics', 'events', 'day=a', 'id', 'hive');
  await call('truncate_table', 'analytics', 'events', ['day=a']);
  await call('fire_listener_event', { successful: true, dbName: 'analytics', tableName: 'events', partitionVals: ['a'],
    data: { insertData: { replace: true, filesAdded: ['file:/x/1', 'file:/x/2'], subDirectoryList: ['', 'delta_1'] } } });
  await call('fire_listener_event', { successful: true, dbName: 'analytics', tableName: 'events', data: { refreshEvent: true } });
  const renamed = await call('get_table', 'analytics', 'plain');
  await call('alter_table', 'analytics', 'plain', { ...renamed, tableName: 'renamed' });
  await call('create_catalog', { catalog: { name: 'other', locationUri: '/other' } });
  await call('drop_catalog', { name: 'other' });

  const { events } = await call('get_next_notification', { lastEvent });
  const found = type => {
    const event = events.find(item => item.eventType === type);
    assert.ok(event, type);
    return { place: [event.dbName, event.tableName].join('.'), message: JSON.parse(event.message) };
  };
  assert.deepEqual(events.map(event => event.eventType), [
    'ADD_PRIMARYKEY', 'ADD_FOREIGNKEY', 'DROP_CONSTRAINT', 'UPDATE_TBL_COL_STAT_EVENT', 'UPDATE_PART_COL_STAT_EVENT',
    'DELETE_PART_COL_STAT_EVENT', 'ALTER_PARTITION', 'INSERT', 'RELOAD', 'ALTER_TABLE',
    'CREATE_CATALOG', 'DROP_CATALOG']);

  assert.equal(JSON.parse(found('ADD_PRIMARYKEY').message.primaryKeyListJson[0])[5].str, 'pk');
  assert.equal(found('ADD_FOREIGNKEY').place, 'analytics.events');
  assert.equal(found('DROP_CONSTRAINT').message.constraintName, 'fk');
  const update = found('UPDATE_PART_COL_STAT_EVENT').message;
  assert.deepEqual([update.database, update.partVals, update.writeId], ['analytics', ['a'], -1]);
  assert.equal(JSON.parse(update.colStatsJson)[2].lst[2][1].str, 'id');
  const removed = found('DELETE_PART_COL_STAT_EVENT').message;
  assert.deepEqual([removed.colName, removed.partName, removed.partValues], ['id', 'day=a', ['a']]);
  assert.equal(found('ALTER_PARTITION').message.isTruncateOp, 'true');
  assert.deepEqual(found('INSERT').message.files, ['file:/x/1###', 'file:/x/2###delta_1']);
  assert.equal(found('RELOAD').message.refreshEvent, 'true');
  // The event is filed under the new name, and its message names the table as it was before.
  assert.equal(found('ALTER_TABLE').place, 'analytics.renamed');
  assert.deepEqual([found('ALTER_TABLE').message.table, found('ALTER_TABLE').message.isTruncateOp], ['plain', 'false']);
  assert.equal(found('CREATE_CATALOG').message.catalog, 'other');
});
