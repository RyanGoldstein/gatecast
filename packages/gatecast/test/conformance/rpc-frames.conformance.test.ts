/**
 * What a client receives for a forwarded message — TypeScript
 * (`rpcResponseFrame`, `rpcErrorFrame`, `formatResponseForPush`) against Rust
 * (`gatecast_core::rpc`). A disagreement is a client that parses a reply on one
 * runtime and gets base64 (or a string where it expected an object) on the
 * other. Frames are compared as parsed JSON: key order is not part of the
 * contract.
 */
import { describe, expect, it } from 'vitest';
import { createRequire } from 'node:module';

import { rpcErrorFrame, rpcResponseFrame } from '../../src/rpc.js';
import { formatResponseForPush } from '../../src/connections.js';
import { nativeAvailable } from '../../src/native.js';

interface NativeFrames {
  rpcResponseFrame(reference: string, status: number, headers: string, body: Buffer): string;
  rpcErrorFrame(reference: string, status: number, message: string): string;
  formatResponseForPush(contentType: string | null, body: Buffer): string;
}
const native = (): NativeFrames => createRequire(import.meta.url)('@gatecast/native') as NativeFrames;

const CONTENT_TYPES = [undefined, '', 'application/json', 'application/json; charset=utf-8', 'application/problem+json',
  'text/plain', 'text/html; charset=utf-8', 'image/png', 'application/xml', 'application/octet-stream'];
const BODIES: Buffer[] = ['', '{"a":1,"b":[true,null]}', 'not json', '[1,2]', '"s"', '42', 'héllo ✓', '{"n":1.50}']
  .map((s) => Buffer.from(s))
  .concat([Buffer.from([0, 255, 1, 128]), Buffer.from([0xe2, 0x82])]);

describe.runIf(nativeAvailable())('forwarded-message frames — TypeScript vs Rust', () => {
  it('⚠ rpcResponseFrame agrees for every content type × body', () => {
    const disagreements: string[] = [];
    for (const ct of CONTENT_TYPES) {
      for (const body of BODIES) {
        const headers: Record<string, unknown> = ct === undefined ? {} : { 'content-type': ct };
        headers['set-cookie'] = ['a=1', 'b=2'];
        const ts = JSON.parse(rpcResponseFrame('r1', 200, headers, body)) as unknown;
        const rust = JSON.parse(native().rpcResponseFrame('r1', 200, JSON.stringify(headers), body)) as unknown;
        try { expect(rust).toEqual(ts); } catch { disagreements.push(`${ct} ${body.toString('hex')}: ts=${JSON.stringify(ts)} rust=${JSON.stringify(rust)}`); }
      }
    }
    expect(disagreements).toEqual([]);
  });

  it('⚠ formatResponseForPush agrees byte for byte (a JSON body is passed through untouched)', () => {
    const disagreements: string[] = [];
    for (const ct of CONTENT_TYPES) {
      for (const body of BODIES) {
        const ts = formatResponseForPush(ct, body);
        const rust = native().formatResponseForPush(ct ?? null, body);
        const same = ct?.includes('application/json') ? ts === rust : JSON.stringify(JSON.parse(ts)) === JSON.stringify(JSON.parse(rust));
        if (!same) disagreements.push(`${ct} ${body.toString('hex')}: ts=${ts} rust=${rust}`);
      }
    }
    expect(disagreements).toEqual([]);
  });

  it('rpcErrorFrame agrees', () => {
    for (const [status, message] of [[504, 'timed out'], [429, 'too many requests in flight on this connection (limit 32)'], [502, 'quote " and \\ backslash']] as const) {
      expect(JSON.parse(native().rpcErrorFrame('x', status, message))).toEqual(JSON.parse(rpcErrorFrame('x', status, message)));
    }
  });
});
