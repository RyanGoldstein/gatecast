/**
 * STUN Binding responses, TypeScript (`src/stun.ts`) against Rust
 * (`gatecast_core::stun`), byte for byte.
 *
 * The RFC 5769 vectors are pinned in each implementation's own tests; this
 * holds the two to EACH OTHER over the inputs a listener actually meets —
 * valid requests from many addresses, and the malformed ones it must ignore.
 */
import { describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';

import { stunBindingResponse, STUN_MAGIC_COOKIE } from '../../src/stun.js';
import { nativeAvailable } from '../../src/native.js';

interface NativeStun {
  stunBindingResponse(request: Buffer, address: string, port: number): Buffer | null;
}
const native = (): NativeStun => createRequire(import.meta.url)('@gatecast/native') as NativeStun;

/** Deterministic: a failure reproduces. */
function rng(seed: number) {
  let s = seed >>> 0;
  return () => {
    s ^= s << 13; s >>>= 0; s ^= s >>> 17; s ^= s << 5; s >>>= 0;
    return s / 0x1_0000_0000;
  };
}

function request(rand: () => number): Buffer {
  const attrs = Math.floor(rand() * 3) * 8;
  const b = Buffer.alloc(20 + attrs);
  b.writeUInt16BE(0x0001, 0);
  b.writeUInt16BE(attrs, 2);
  b.writeUInt32BE(STUN_MAGIC_COOKIE, 4);
  for (let i = 8; i < b.length; i += 1) b[i] = Math.floor(rand() * 256);
  return b;
}

function address(rand: () => number): string {
  const r = rand();
  const octet = () => Math.floor(rand() * 256);
  const group = () => Math.floor(rand() * 0x10000).toString(16);
  if (r < 0.5) return [octet(), octet(), octet(), octet()].join('.');
  if (r < 0.65) return `::ffff:${[octet(), octet(), octet(), octet()].join('.')}`;
  return Array.from({ length: 8 }, group).join(':');
}

const hex = (b: Buffer | null) => (b === null ? null : b.toString('hex'));

describe.runIf(nativeAvailable())('STUN — TypeScript vs Rust', () => {
  it('agree byte for byte on 3000 valid requests from IPv4, mapped and IPv6 sources', () => {
    const rand = rng(5389);
    for (let i = 0; i < 3000; i += 1) {
      const req = request(rand);
      const addr = address(rand);
      const port = Math.floor(rand() * 65536);
      expect(hex(native().stunBindingResponse(req, addr, port)), `${addr}:${port} ${req.toString('hex')}`).toBe(
        hex(stunBindingResponse(req, addr, port)),
      );
    }
  });

  it('agree on what to IGNORE — 3000 mutated and truncated packets', () => {
    const rand = rng(8489);
    let ignored = 0;
    for (let i = 0; i < 3000; i += 1) {
      const req = request(rand);
      // One mutation: a random byte, or a truncation.
      if (rand() < 0.5) req[Math.floor(rand() * Math.min(20, req.length))] ^= 1 + Math.floor(rand() * 255);
      const packet = rand() < 0.2 ? req.subarray(0, Math.floor(rand() * req.length)) : req;
      const ts = stunBindingResponse(packet, '192.0.2.1', 3478);
      if (ts === null) ignored += 1;
      expect(hex(native().stunBindingResponse(packet, '192.0.2.1', 3478)), packet.toString('hex')).toBe(hex(ts));
    }
    // Not vacuous: plenty of both outcomes were compared.
    expect(ignored).toBeGreaterThan(500);
    expect(ignored).toBeLessThan(2900);
  });
});
