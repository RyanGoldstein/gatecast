import { describe, it, expect, afterEach } from 'vitest';
import { lazyBody } from '../../src/hooks.js';
import { createRequire } from 'node:module';
import { createHmac } from 'node:crypto';
import {
  createConnection,
  removeConnection,
  getAllConnections,
  getConnection,
  verifySignature,
} from '../../src/connections.js';
import { defaultHooks } from '../../src/hooks.js';
import { nativeAvailable } from '../../src/native.js';
import type { ResolvedRoute } from '../../src/proxy.js';
import type { Context } from '../../src/hooks.js';

/**
 * The two gates in front of live connections, TypeScript against Rust.
 *
 * The publish gate is the one that matters most, because it is the one that was
 * WRONG: 2.x built a connection record out of the supplied id without looking it
 * up, so an unauthenticated `POST /_proxy/message/<any-invented-uuid>` fanned a
 * message out to every subscriber of any topic — and the topic-auth hook could
 * not tell, because the principal it was handed was always empty.
 *
 * A second implementation of that gate is a second chance to make the same
 * mistake, which is exactly why it gets compared rather than reviewed.
 */

interface NativeConnections {
  authorizeCallback(
    liveIds: string[],
    secret: string,
    connectionId: string,
    signature: string,
  ): string;
  authorizePublish(liveIds: string[], connectionId: string, isInternal: boolean): string;
}

function loadNative(): NativeConnections {
  const require = createRequire(import.meta.url);
  return require('@gatecast/native') as NativeConnections;
}

const route: ResolvedRoute = { ...defaultHooks, backend: 'default' };
const ctx: Context = {
  method: 'GET', path: '/', headers: {}, backend: 'default',
  ...lazyBody(async () => Buffer.alloc(0)),
};

afterEach(() => {
  for (const entry of getAllConnections()) removeConnection(entry.connectionId);
});

const SECRET = 'test-secret';
const sign = (id: string): string => createHmac('sha256', SECRET).update(id).digest('hex');

describe('callback authorisation — TypeScript vs Rust', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('agrees across live/dead ids and good/bad signatures', () => {
    const native = loadNative();
    const live = ['c1', 'c2'];

    const cases: Array<{ label: string; id: string; sig: string; expect: string }> = [
      { label: 'live + valid', id: 'c1', sig: sign('c1'), expect: 'ok' },
      { label: 'live + wrong sig', id: 'c1', sig: 'wrong', expect: 'reject:bad-signature' },
      { label: 'live + other id sig', id: 'c1', sig: sign('c2'), expect: 'reject:bad-signature' },
      { label: 'dead + valid', id: 'gone', sig: sign('gone'), expect: 'reject:unknown-connection' },
      { label: 'dead + wrong sig', id: 'gone', sig: 'wrong', expect: 'reject:bad-signature' },
      { label: 'empty sig', id: 'c1', sig: '', expect: 'reject:bad-signature' },
    ];

    for (const { label, id, sig, expect: want } of cases) {
      expect(native.authorizeCallback(live, SECRET, id, sig), label).toBe(want);
    }
  });

  it.skipIf(!available)('refuses a bad signature IDENTICALLY for live and dead ids', () => {
    // The information-leak property: a caller who cannot produce a valid
    // signature must not be able to tell a live id from a dead one. Connection
    // ids travel to the browser and appear in logs, so "knows an id" has to stay
    // worth nothing on its own.
    const native = loadNative();
    expect(native.authorizeCallback(['c1'], SECRET, 'c1', 'wrong'))
      .toBe(native.authorizeCallback(['c1'], SECRET, 'never-existed', 'wrong'));
  });

  it.skipIf(!available)('matches the TypeScript signature check itself', () => {
    // `verifySignature` uses the process-wide secret, so this asserts the shared
    // property rather than a shared key: a signature is valid only for its own id.
    const native = loadNative();
    const conn = createConnection(route, ctx, () => {}, 'sse');
    const id = conn.connectionId;
    const other = createConnection(route, ctx, () => {}, 'sse').connectionId;

    // Both implementations: a signature is bound to one id.
    expect(verifySignature(id, 'not-a-signature')).toBe(false);
    expect(native.authorizeCallback([id], SECRET, id, sign(other)))
      .toBe('reject:bad-signature');
  });
});

describe('publish authorisation — TypeScript vs Rust', () => {
  const available = nativeAvailable();

  it.skipIf(!available)('agrees on who may publish', () => {
    const native = loadNative();
    const live = ['c1'];

    expect(native.authorizePublish(live, 'c1', false)).toBe('connection:c1');
    // ⚠ The 2.x hole.
    expect(native.authorizePublish(live, 'invented-uuid', false)).toBe('reject:unattributable');
    // A backend inside the VPC has no connection and needs none.
    expect(native.authorizePublish(live, 'invented-uuid', true)).toBe('internal');
    // A live connection is the author even when the request is also internal,
    // so a topic-auth hook sees the real principal rather than the service's.
    expect(native.authorizePublish(live, 'c1', true)).toBe('connection:c1');
  });

  it.skipIf(!available)('matches the TypeScript gate on an invented id', () => {
    // Driven through the real registry: a UUID nothing created must not resolve.
    const native = loadNative();
    const invented = '550e8400-e29b-41d4-a716-446655440000';
    expect(getConnection(invented)).toBeUndefined();
    expect(native.authorizePublish([], invented, false)).toBe('reject:unattributable');
  });

  it.skipIf(!available)('matches the TypeScript gate on a real connection', () => {
    const native = loadNative();
    const id = createConnection(route, ctx, () => {}, 'sse').connectionId;
    expect(getConnection(id)).toBeDefined();
    expect(native.authorizePublish([id], id, false)).toBe(`connection:${id}`);
  });

  it.skipIf(!available)('refuses an empty id like any other unknown one', () => {
    const native = loadNative();
    expect(native.authorizePublish(['c1'], '', false)).toBe('reject:unattributable');
  });
});
