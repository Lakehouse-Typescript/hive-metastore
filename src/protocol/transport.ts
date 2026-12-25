import type { Socket } from 'node:net';
import { NeedMoreData, ProtocolError, ProtocolLimitError, type ThriftProtocol } from './thrift.js';

export type ThriftTransport = 'buffered' | 'framed';

export function frame(data: Buffer): Buffer {
  const header = Buffer.allocUnsafe(4);
  header.writeUInt32BE(data.length);
  return Buffer.concat([header, data]);
}

export function saslPacket(status: number, data: Buffer = Buffer.alloc(0)): Buffer {
  const header = Buffer.allocUnsafe(5);
  header.writeUInt8(status);
  header.writeUInt32BE(data.length, 1);
  return Buffer.concat([header, data]);
}

export function readSaslPacket(data: Buffer): { status: number; value: Buffer; bytes: number } {
  if (data.length < 5) throw new NeedMoreData();
  const size = data.readUInt32BE(1);
  if (size > 65536) throw new ProtocolError('SASL handshake is too large');
  if (data.length < size + 5) throw new NeedMoreData();
  return { status: data[0]!, value: data.subarray(5, size + 5), bytes: size + 5 };
}

export function readFrame(data: Buffer, maximum: number): { value: Buffer; bytes: number } {
  if (data.length < 4) throw new NeedMoreData();
  const size = data.readUInt32BE(0);
  if (size > maximum) throw new ProtocolLimitError('maxMessageBytes', maximum, size);
  if (size === 0) throw new ProtocolError('Invalid Thrift frame size');
  if (data.length < size + 4) throw new NeedMoreData();
  return { value: data.subarray(4, size + 4), bytes: size + 4 };
}

export function detectProtocol(data: Buffer): ThriftProtocol {
  if (!data.length) throw new NeedMoreData();
  return data[0] === 0x82 ? 'compact' : 'binary';
}

export function detectTransport(data: Buffer): ThriftTransport {
  if (data.length < 1) throw new NeedMoreData();
  if (data[0] === 0x80 || data[0] === 0x82) return 'buffered';
  if (data.length < 5) throw new NeedMoreData();
  // Versioned messages inside a frame begin immediately after the length.
  return data[4] === 0x80 || data[4] === 0x82 ? 'framed' : 'buffered';
}

export async function writeSocket(socket: Socket, data: Buffer): Promise<void> {
  if (socket.destroyed) throw new Error('Connection is closed');
  await new Promise<void>((resolve, reject) => {
    socket.write(data, error => error ? reject(error) : resolve());
  });
}
