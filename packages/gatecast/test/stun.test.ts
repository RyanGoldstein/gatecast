import { describe, it, expect, afterEach } from 'vitest';
import { createSocket } from 'node:dgram';

import { stunBindingResponse, startStunServer, STUN_MAGIC_COOKIE, type StunServer } from '../src/stun.js';

/** RFC 5769 §2.2/§2.3 sample transaction id. */
const TXID = Buffer.from('b7e7a701bc34d686fa87dfae', 'hex');

function bindingRequest(txid = TXID, extra = Buffer.alloc(0)): Buffer {
  const header = Buffer.alloc(20);
  header.writeUInt16BE(0x0001, 0);
  header.writeUInt16BE(extra.length, 2);
  header.writeUInt32BE(STUN_MAGIC_COOKIE, 4);
  txid.copy(header, 8);
  return Buffer.concat([header, extra]);
}

/** The XOR-MAPPED-ADDRESS value bytes of a response (after the 4-byte attribute header). */
const xorValue = (res: Buffer) => res.subarray(24).toString('hex');

describe('stunBindingResponse — RFC 5769 test vectors', () => {
  it('IPv4: 192.0.2.1:32853 encodes exactly as §2.2', () => {
    const res = stunBindingResponse(bindingRequest(), '192.0.2.1', 32853)!;
    expect(res.readUInt16BE(0)).toBe(0x0101);
    expect(res.readUInt32BE(4)).toBe(STUN_MAGIC_COOKIE);
    expect(res.subarray(8, 20)).toEqual(TXID);
    expect(res.readUInt16BE(20)).toBe(0x0020);
    // family 0x01, port 0xa147, address 0xe112a643 — the §2.2 bytes.
    expect(xorValue(res)).toBe('0001a147e112a643');
    expect(res.readUInt16BE(2)).toBe(res.length - 20);
  });

  it('IPv6: 2001:db8:1234:5678:11:2233:4455:6677 port 32853 encodes exactly as §2.3', () => {
    const res = stunBindingResponse(bindingRequest(), '2001:db8:1234:5678:11:2233:4455:6677', 32853)!;
    expect(xorValue(res)).toBe('0002a1470113a9faa5d3f179bc25f4b5bed2b9d9');
  });

  it('an IPv4-mapped IPv6 source (dual-stack socket) is reported as IPv4', () => {
    const res = stunBindingResponse(bindingRequest(), '::ffff:192.0.2.1', 32853)!;
    expect(xorValue(res)).toBe('0001a147e112a643');
  });

  it('attributes in the request are tolerated', () => {
    const software = Buffer.from('80220004' + '74657374', 'hex'); // SOFTWARE "test"
    expect(stunBindingResponse(bindingRequest(TXID, software), '192.0.2.1', 1)).not.toBeNull();
  });

  it.each([
    ['too short', Buffer.alloc(19)],
    ['no magic cookie (RFC 3489)', (() => { const b = bindingRequest(); b.writeUInt32BE(0, 4); return b; })()],
    ['not a Binding request', (() => { const b = bindingRequest(); b.writeUInt16BE(0x0003, 0); return b; })()],
    ['a Binding response (no reflection loops)', (() => { const b = bindingRequest(); b.writeUInt16BE(0x0101, 0); return b; })()],
    ['top bits set (another protocol)', (() => { const b = bindingRequest(); b.writeUInt16BE(0x4001, 0); return b; })()],
    ['length field disagrees with the datagram', (() => { const b = bindingRequest(); b.writeUInt16BE(8, 2); return b; })()],
  ])('no response to %s', (_label, packet) => {
    expect(stunBindingResponse(packet, '192.0.2.1', 1)).toBeNull();
  });
});

describe('startStunServer — over a real UDP socket', () => {
  let server: StunServer | undefined;
  afterEach(async () => { await server?.stop(); server = undefined; });

  it('answers a Binding request with the address it saw the client at', async () => {
    server = await startStunServer({ port: 0, host: '127.0.0.1' });
    const client = createSocket('udp4');
    await new Promise<void>((resolve) => client.bind(0, '127.0.0.1', resolve));
    const clientPort = client.address().port;
    const reply = new Promise<Buffer>((resolve) => client.once('message', resolve));
    client.send(bindingRequest(), server.port, '127.0.0.1');
    const res = await reply;
    client.close();

    expect(res.readUInt16BE(0)).toBe(0x0101);
    const xport = res.readUInt16BE(26) ^ (STUN_MAGIC_COOKIE >>> 16);
    const xaddr = (res.readUInt32BE(28) ^ STUN_MAGIC_COOKIE) >>> 0;
    expect(xport).toBe(clientPort);
    expect([xaddr >>> 24, (xaddr >>> 16) & 255, (xaddr >>> 8) & 255, xaddr & 255].join('.')).toBe('127.0.0.1');
  });
});
