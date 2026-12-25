import test from 'node:test';
import assert from 'node:assert/strict';
import { decodeMessage, defaultProtocolLimits, encodeMessage, ProtocolError } from '../dist/protocol/thrift.js';
import { MessageReceiver } from '../dist/protocol/receiver.js';
import { frame } from '../dist/protocol/transport.js';
import { fixture, hasType, seed, table } from './support.mjs';

const fields = [
  { id: 1, name: 'prefix', type: { kind: 'string' } },
  { id: 2, name: 'byte', type: { kind: 'i8' } },
  { id: 3, name: 'short', type: { kind: 'i16' } },
  { id: 4, name: 'integer', type: { kind: 'i32' } },
  { id: 5, name: 'long', type: { kind: 'i64' } },
  { id: 6, name: 'double', type: { kind: 'double' } },
  { id: 7, name: 'flag', type: { kind: 'bool' } },
  { id: 22, name: 'binary', type: { kind: 'binary' } },
];

for (const protocol of ['binary', 'compact']) {
  test('Thrift ' + protocol + ' writes values across buffer boundaries', () => {
    for (const boundary of [1024, 2048, 4096, 8192]) {
      for (let length = boundary - 64; length <= boundary + 8; length++) {
        const value = { prefix: 'x'.repeat(length), byte: -93, short: -12345, integer: -123456789,
          long: -9007199254740999n, double: 123.25, flag: false, binary: Buffer.from([0, 255, 128]) };
        const encoded = encodeMessage({ name: 'test', type: 1, sequence: 42, value }, fields, protocol);
        const decoded = decodeMessage(encoded, () => fields, protocol);
        assert.equal(decoded.bytes, encoded.length);
        assert.deepEqual(decoded.message, { name: 'test', type: 1, sequence: 42, value });
      }
    }
    assert.throws(() => encodeMessage({ name: 'test', type: 1, sequence: 1, value: { prefix: 'x'.repeat(1024) } },
      fields, protocol, { ...defaultProtocolLimits, maxMessageBytes: 1024 }), ProtocolError);
  });
}

const nested = [
  { id: 1, name: 'name', type: { kind: 'string' } },
  { id: 2, name: 'flags', type: { kind: 'list', element: { kind: 'bool' } } },
  { id: 3, name: 'names', type: { kind: 'set', element: { kind: 'string' } } },
  { id: 4, name: 'parameters', type: { kind: 'map', key: { kind: 'string' }, value: { kind: 'string' } } },
  { id: 5, name: 'longs', type: { kind: 'list', element: { kind: 'i64' } } },
  { id: 6, name: 'empty', type: { kind: 'map', key: { kind: 'i32' }, value: { kind: 'i64' } } },
  ...fields.slice(1).map(field => ({ ...field, id: field.id + 10 })),
];
const sample = { name: 'é'.repeat(100), flags: [true, false, true], names: new Set(['a', 'b']),
  parameters: { a: '1', b: '' }, longs: Array.from({ length: 40 }, (_, i) => BigInt(i) ** 9n), empty: new Map(),
  byte: -93, short: -12345, integer: -123456789, long: -9007199254740999n, double: 123.25, flag: false,
  binary: Buffer.from([0, 255, 128]) };

for (const protocol of ['binary', 'compact']) for (const transport of ['buffered', 'framed']) {
  test('messages over ' + protocol + '/' + transport + ' survive any split between packets', () => {
    const encoded = encodeMessage({ name: 'test', type: 1, sequence: 7, value: sample }, nested, protocol);
    const one = transport === 'framed' ? frame(encoded) : encoded, stream = Buffer.concat([one, one, one]);
    const expected = decodeMessage(encoded, () => nested, protocol).message;
    const receive = cuts => {
      const receiver = new MessageReceiver(() => nested, defaultProtocolLimits), received = [];
      let start = 0;
      for (const end of [...cuts, stream.length]) {
        receiver.raw.push(Buffer.from(stream.subarray(start, end)));
        start = end;
        for (let next; (next = receiver.next());) received.push(next);
      }
      assert.equal(receiver.length, 0);
      assert.deepEqual(received, Array(3).fill({ message: expected, protocol }));
    };
    for (let cut = 1; cut < stream.length; cut++) receive([cut]);
    receive(Array.from({ length: stream.length - 1 }, (_, i) => i + 1));
  });
}

test('a large message costs time in proportion to its size', () => {
  const values = { name: 'x', longs: Array.from({ length: 1_000_000 }, (_, i) => BigInt(i)) };
  const encoded = encodeMessage({ name: 'test', type: 2, sequence: 1, value: values }, nested, 'binary');
  const receiver = new MessageReceiver(() => nested, defaultProtocolLimits);
  const started = performance.now();
  let received;
  // Decoding again from the start for each packet would take minutes.
  for (let start = 0; start < encoded.length; start += 16384) {
    receiver.raw.push(encoded.subarray(start, start + 16384));
    received = receiver.next();
  }
  assert.equal(received.message.value.longs.length, 1_000_000);
  assert.ok(performance.now() - started < 10_000);
});

test('truncated and oversized messages are refused', () => {
  const limits = { ...defaultProtocolLimits, maxMessageBytes: 4096, maxCollectionSize: 100 };
  for (const bytes of [
    Buffer.from('80010001000000047465737400000001' + '0b0001' + '7fffffff', 'hex'),
    Buffer.from('80010001000000047465737400000001' + '0f0005' + '0a' + '7fffffff', 'hex'),
    Buffer.from('80010001000000047465737400000001' + '630001', 'hex'),
  ]) {
    const receiver = new MessageReceiver(() => nested, limits);
    assert.throws(() => { for (const byte of bytes) { receiver.raw.push(Buffer.from([byte])); receiver.next(); } }, ProtocolError);
  }
});

test('a response over the size limit is an error on a connection that keeps working', async t => {
  const { connect } = await fixture(t, { limits: { maxMessageBytes: 16384 } });
  const c = await connect();
  await seed(c);
  const parameters = { text: 'x'.repeat(5000) };
  for (const name of ['a', 'b', 'c', 'd']) await c.call('create_table', { ...table('analytics', name), parameters });
  const request = tblNames => ({ dbName: 'analytics', tblNames });
  await assert.rejects(c.call('get_table_objects_by_name_req', request(['a', 'b', 'c', 'd'])), /Cannot send the .* response/);
  assert.equal((await c.call('get_table_objects_by_name_req', request(['a', 'b']))).tables.length, 2);
});

test('messages over the previous 16 MiB limit work by default', async t => {
  const { connect } = await fixture(t);
  const c = await connect();
  const text = 'x'.repeat(20 * 1024 * 1024);
  await c.call('create_database', { name: 'large', parameters: { text } });
  assert.equal((await c.call('get_database', 'large')).parameters.text.length, text.length);
  await assert.rejects(c.call('get_database', 'missing'), hasType('NoSuchObjectException'));
});

test('the first exceeded protocol budget is available to clients', async () => {
  const { ProtocolLimitError } = await import('../dist/index.js');
  const values = [{ id: 1, name: 'ids', type: { kind: 'list', element: { kind: 'i32' } } }];
  const request = { name: 'test', type: 1, sequence: 1, value: { ids: [1, 2] } };
  for (const protocol of ['compact', 'binary']) {
    const bytes = encodeMessage(request, values, protocol);
    const limits = { ...defaultProtocolLimits, maxCollectionSize: 1 };
    for (const operation of [
      () => encodeMessage(request, values, protocol, limits),
      () => decodeMessage(bytes, () => values, protocol, limits),
    ]) {
      assert.throws(operation, (error) => error instanceof ProtocolLimitError &&
        error instanceof ProtocolError && error.limit === 'maxCollectionSize' &&
        error.maximum === 1 && error.observed === 2);
    }
  }
});
