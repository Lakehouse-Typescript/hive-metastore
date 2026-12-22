import test from 'node:test';
import assert from 'node:assert/strict';
import { decodeMessage, defaultProtocolLimits, encodeMessage, ProtocolError } from '../dist/protocol/thrift.js';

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
