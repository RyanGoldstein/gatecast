import { createSocket, type Socket } from 'node:dgram';
import { isIPv4, isIPv6 } from 'node:net';

import { debug } from './debug.js';
import { getInstruments } from './telemetry.js';

/**
 * A STUN server (RFC 5389 / 8489) — Binding requests only.
 *
 * WebRTC peers need to learn the address the internet sees them at (their
 * "server-reflexive" candidate) before two browsers behind different NATs can
 * attempt a direct connection. That is the whole job: a client sends a 20-byte
 * Binding request, the server answers with the source address and port it
 * observed, XOR-obfuscated so a NAT that rewrites addresses in payloads leaves
 * it alone. Browsers send nothing else to a `stun:` URL.
 *
 * Deliberately NOT here:
 * - TURN (relaying media/data through the server). The proxy's own peer-mesh
 *   relay (see peer-mesh.ts) covers the fallback for data, over the connection
 *   the client already holds — no second protocol, no long-term credentials.
 * - Authentication / MESSAGE-INTEGRITY. A Binding response reveals only the
 *   caller's own address to the caller; RFC 8489 §9 lets it be unauthenticated.
 *
 * Rust twin: `gatecast_core::stun::binding_response`, served by gatecast-server's `stun`
 * listener and held byte-for-byte to this one by
 * test/conformance/stun.conformance.test.ts. This listener stays JavaScript —
 * a response is twenty bytes of arithmetic and the cost is the datagram
 * syscall — so the twin exists for the all-Rust server, not for speed.
 *
 * Amplification: a response is 32 bytes (IPv4) or 44 (IPv6) for a request of
 * at least 20, and a malformed request gets no response at all, so the server
 * is a poor reflector.
 *
 * ⚠ The address it reports is only right if packets arrive with the client's
 * real source address. Behind an AWS NLB that holds for UDP target groups
 * (client IP preservation cannot be disabled for UDP); behind anything that
 * SNATs UDP, every client would learn the SNAT address and direct connections
 * would fail in a way that looks like "P2P just doesn't work here".
 */

/** The fixed value in every RFC 5389 message; its absence means a pre-5389 or non-STUN packet. */
export const STUN_MAGIC_COOKIE = 0x2112a442;
const HEADER_LENGTH = 20;
const BINDING_REQUEST = 0x0001;
const BINDING_SUCCESS = 0x0101;
const ATTR_XOR_MAPPED_ADDRESS = 0x0020;

/**
 * The Binding success response for `request` as received from `address:port`,
 * or `null` when `request` is not a well-formed RFC 5389 Binding request (no
 * response is the correct answer to anything else).
 *
 * Pure: no socket, so it is tested byte-for-byte.
 */
export function stunBindingResponse(request: Buffer, address: string, port: number): Buffer | null {
  if (request.length < HEADER_LENGTH) return null;
  const type = request.readUInt16BE(0);
  // The top two bits of every STUN message are zero; that is how STUN is told
  // apart from other protocols multiplexed on the same port.
  if ((type & 0xc000) !== 0) return null;
  if (type !== BINDING_REQUEST) return null;
  const bodyLength = request.readUInt16BE(2);
  if (bodyLength % 4 !== 0 || bodyLength !== request.length - HEADER_LENGTH) return null;
  if (request.readUInt32BE(4) !== STUN_MAGIC_COOKIE) return null;
  const transactionId = request.subarray(8, 20);

  const ip = unmapIPv4(address);
  let value: Buffer;
  if (isIPv4(ip)) {
    value = Buffer.alloc(8);
    value.writeUInt8(0x01, 1); // family: IPv4
    value.writeUInt16BE(port ^ (STUN_MAGIC_COOKIE >>> 16), 2);
    const octets = ip.split('.').map(Number);
    const raw = ((octets[0] << 24) | (octets[1] << 16) | (octets[2] << 8) | octets[3]) >>> 0;
    value.writeUInt32BE((raw ^ STUN_MAGIC_COOKIE) >>> 0, 4);
  } else if (isIPv6(ip)) {
    value = Buffer.alloc(20);
    value.writeUInt8(0x02, 1); // family: IPv6
    value.writeUInt16BE(port ^ (STUN_MAGIC_COOKIE >>> 16), 2);
    // IPv6 is XORed with the cookie followed by the transaction id.
    const mask = Buffer.alloc(16);
    mask.writeUInt32BE(STUN_MAGIC_COOKIE, 0);
    transactionId.copy(mask, 4);
    const raw = ipv6Bytes(ip);
    for (let i = 0; i < 16; i += 1) value[4 + i] = raw[i] ^ mask[i];
  } else {
    return null;
  }

  const attribute = Buffer.alloc(4 + value.length);
  attribute.writeUInt16BE(ATTR_XOR_MAPPED_ADDRESS, 0);
  attribute.writeUInt16BE(value.length, 2);
  value.copy(attribute, 4);

  const header = Buffer.alloc(HEADER_LENGTH);
  header.writeUInt16BE(BINDING_SUCCESS, 0);
  header.writeUInt16BE(attribute.length, 2);
  header.writeUInt32BE(STUN_MAGIC_COOKIE, 4);
  transactionId.copy(header, 8);
  return Buffer.concat([header, attribute]);
}

/** A dual-stack socket reports IPv4 peers as `::ffff:a.b.c.d`; STUN wants the IPv4 family. */
function unmapIPv4(address: string): string {
  const mapped = /^::ffff:(\d+\.\d+\.\d+\.\d+)$/i.exec(address);
  return mapped ? mapped[1] : address;
}

function ipv6Bytes(address: string): Buffer {
  const [head, tail = ''] = address.split('::');
  const parse = (part: string) => (part === '' ? [] : part.split(':'));
  const left = parse(head);
  const right = address.includes('::') ? parse(tail) : [];
  const groups = [...left, ...Array(8 - left.length - right.length).fill('0'), ...right];
  const out = Buffer.alloc(16);
  groups.forEach((group, i) => out.writeUInt16BE(parseInt(group, 16), i * 2));
  return out;
}

export interface StunOptions {
  /** UDP port to bind. 3478 is the registered STUN port. */
  port: number;
  /** Bind address. Default `0.0.0.0`; give `::` for a dual-stack socket. */
  host?: string;
}

export interface StunServer {
  readonly port: number;
  stop(): Promise<void>;
}

/** Bind a STUN listener. Resolves once the socket is bound. */
export function startStunServer(options: StunOptions): Promise<StunServer> {
  const host = options.host ?? '0.0.0.0';
  const socket: Socket = createSocket({ type: isIPv6(host) ? 'udp6' : 'udp4', reuseAddr: false });
  socket.on('message', (msg, remote) => {
    const response = stunBindingResponse(msg, remote.address, remote.port);
    if (response === null) {
      getInstruments().stunRequests.add(1, { outcome: 'ignored' });
      return;
    }
    getInstruments().stunRequests.add(1, { outcome: 'answered' });
    socket.send(response, remote.port, remote.address, (err) => {
      if (err) debug('[stun] send to %s:%d failed: %s', remote.address, remote.port, err.message);
    });
  });
  return new Promise((resolve, reject) => {
    socket.once('error', reject);
    socket.bind(options.port, host, () => {
      socket.off('error', reject);
      // A UDP socket's later errors (an ICMP-driven EHOSTUNREACH on send, say)
      // must not crash the process; they concern one datagram.
      socket.on('error', (err) => debug('[stun] socket error: %s', err.message));
      resolve({
        port: socket.address().port,
        stop: () => new Promise<void>((done) => socket.close(() => done())),
      });
    });
  });
}
