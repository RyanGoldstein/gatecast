import { describe, it, expect } from 'vitest';
import { createRequire } from 'node:module';
import { createHmac } from 'node:crypto';
import { parseProxyPath } from '../../src/connections.js';
import { nativeAvailable } from '../../src/native.js';

/**
 * Callback authorisation and control paths, TypeScript against Rust.
 *
 * The signature is what stops a caller pushing into someone else's socket.
 * Connection ids are UUIDs but they are NOT secrets — they travel to the
 * browser, appear in logs, and are handed to any backend that wants to push — so
 * without a signature, observing an id would be enough to write into another
 * user's connection.
 *
 * Two implementations producing different bytes would mean every callback URL
 * issued by one pipeline is rejected by the other, which during a mixed rollout
 * looks like intermittent message loss rather than like a crypto mismatch.
 */

interface NativeMessaging {
  signConnection(secret: string, connectionId: string): string;
  verifyConnection(secret: string, connectionId: string, signature: string): boolean;
  parseControlPath(url: string, prefix: string): string | null;
}

function loadNative(): NativeMessaging {
  const require = createRequire(import.meta.url);
  return require('@gatecast/native') as NativeMessaging;
}

/** Node's own HMAC is the oracle — the same call `connections.ts` makes. */
const nodeSign = (secret: string, id: string): string =>
  createHmac('sha256', secret).update(id).digest('hex');

const SECRETS = ['k', 'test-secret', '', 'a'.repeat(128), '🔑 unicode', '\u0000\u0001'];
const IDS = [
  'conn-1',
  '550e8400-e29b-41d4-a716-446655440000',
  '',
  'a'.repeat(512),
  'with spaces',
  'ünïcøde',
  '../traversal',
  '\u0000null-byte',
];

describe('callback signing — Rust vs Node crypto', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('produces byte-identical HMACs over every secret × id', () => {
    const native = loadNative();
    const disagreements: string[] = [];

    for (const secret of SECRETS) {
      for (const id of IDS) {
        const node = nodeSign(secret, id);
        const rust = native.signConnection(secret, id);
        if (node !== rust) {
          disagreements.push(`secret=${JSON.stringify(secret)} id=${JSON.stringify(id)}`);
        }
      }
    }

    expect(disagreements, disagreements.join('\n')).toEqual([]);
  });

  it.skipIf(!available)('verifies a signature Node produced', () => {
    // The direction that matters during a mixed rollout: a URL issued by the
    // TypeScript pipeline must be accepted by the Rust one.
    const native = loadNative();
    for (const id of IDS) {
      expect(native.verifyConnection('secret', id, nodeSign('secret', id)), id).toBe(true);
    }
  });

  it.skipIf(!available)('refuses a signature for a DIFFERENT connection', () => {
    // The whole point: knowing someone else's id must not be enough.
    const native = loadNative();
    const other = nodeSign('secret', 'conn-2');
    expect(native.verifyConnection('secret', 'conn-1', other)).toBe(false);
  });

  it.skipIf(!available)('refuses a signature made with a different secret', () => {
    // Per-process secret: a callback URL is only valid on the pod that issued
    // it, which is why callbackBaseUrl must name the pod and not a load
    // balancer.
    const native = loadNative();
    expect(native.verifyConnection('secret-a', 'conn-1', nodeSign('secret-b', 'conn-1'))).toBe(false);
  });

  it.skipIf(!available)('refuses malformed signatures without throwing', () => {
    const native = loadNative();
    for (const bad of ['', 'abc', 'z'.repeat(64), 'A'.repeat(64), 'a'.repeat(63), 'a'.repeat(65)]) {
      expect(native.verifyConnection('secret', 'conn-1', bad), bad.slice(0, 8)).toBe(false);
    }
  });

  it.skipIf(!available)('emits lowercase hex of full digest length', () => {
    // A truncated digest would still "work" while being far easier to forge,
    // and an uppercase one would fail every comparison against Node's output.
    const native = loadNative();
    const sig = native.signConnection('secret', 'conn-1');
    expect(sig).toMatch(/^[0-9a-f]{64}$/);
  });
});

/** Control URLs, including the shapes that must NOT parse. */
const PATHS = [
  '/_proxy/callback/c1/sig',
  '/_proxy/callback/c1/sig?x=1',
  '/_proxy/callback/c1/sig/extra',
  '/_proxy/callback/c1/',
  '/_proxy/callback/c1',
  '/_proxy/callback//sig',
  '/_proxy/callback/',
  '/_proxy/message/c1',
  '/_proxy/message/c1?x=1',
  '/_proxy/message/c1/extra',
  '/_proxy/message/',
  '/_proxy/message',
  '/_proxy/publish/topic',
  '/_proxy',
  '/_proxy/',
  '/_proxyfoo/message/c1',
  '/api/users',
  '',
  '/',
] as const;

describe('control path parsing — TypeScript vs Rust', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('agrees on every path', () => {
    const native = loadNative();
    const disagreements: string[] = [];

    for (const url of PATHS) {
      const parsed = parseProxyPath(url);
      const js = parsed === null
        ? null
        : parsed.type === 'callback'
          ? `callback:${parsed.connectionId}:${parsed.signature}`
          : `message:${parsed.connectionId}`;
      const rust = native.parseControlPath(url, '/_proxy');
      if (js !== rust) {
        disagreements.push(`${JSON.stringify(url)}: js=${js} rust=${rust}`);
      }
    }

    expect(disagreements, disagreements.join('\n')).toEqual([]);
  });

  it.skipIf(!available)('keeps a query string out of the connection id', () => {
    // Two URLs differing only by query must name the SAME connection, or a
    // callback with a cache-buster silently addresses nobody.
    const native = loadNative();
    expect(native.parseControlPath('/_proxy/message/c1?x=1', '/_proxy')).toBe('message:c1');
    expect(native.parseControlPath('/_proxy/callback/c1/sig?x=1', '/_proxy')).toBe('callback:c1:sig');
  });

  it.skipIf(!available)('does not treat a prefix collision as a control path', () => {
    const native = loadNative();
    expect(native.parseControlPath('/_proxyfoo/message/c1', '/_proxy')).toBeNull();
  });
});
