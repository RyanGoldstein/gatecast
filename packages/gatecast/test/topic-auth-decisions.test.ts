/**
 * Topic authorization as the LIBRARY now does it: three outcomes, cached
 * decisions with single-flight, a vouched-for sender, server-side revocation,
 * credential expiry and refresh on a live connection.
 *
 * ⚠ Each of these came from `the host application/docs/TOPIC-AUTHORIZATION.md`, where the
 * first consumer to authorize topics against an external service found it was
 * building them itself. They live here so the next namespace does not copy
 * `DocumentAccessClient`'s cache.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';

import { lazyBody, defaultHooks, type Context, type TopicAuthContext } from '../src/hooks.js';
import { tryHandlePubSub, forgetTopicDecisions, configureConnectionInfo, type PubSubServerHooks } from '../src/pubsub-handler.js';
import { createConnection, removeConnection, armPrincipalExpiry, type ConnectionEntry } from '../src/connections.js';
import { addSubscription, getSubscriptions, clearSubscriptions, revokeSubscriptions } from '../src/topics.js';
import type { ResolvedRoute } from '../src/proxy.js';
import type { Principal } from '../src/auth/types.js';

const reqCtx = (headers: Context['headers'] = {}, principal?: Principal): Context => ({
  method: 'GET', path: '/', headers, backend: 'default', principal, ...lazyBody(async () => Buffer.alloc(0)),
});

const entries: string[] = [];
function connection(route: Partial<ResolvedRoute>, principal?: Principal, headers: Context['headers'] = {}): ConnectionEntry {
  const entry = createConnection({ ...defaultHooks, backend: 'default', ...route }, reqCtx(headers, principal), vi.fn(), 'ws');
  entries.push(entry.connectionId);
  return entry;
}
afterEach(() => {
  for (const id of entries) { clearSubscriptions(id); removeConnection(id); }
  entries.length = 0;
  forgetTopicDecisions();
  configureConnectionInfo({});
  vi.useRealTimers();
});

const buf = (obj: Record<string, unknown>) => Buffer.from(JSON.stringify(obj));
const none: PubSubServerHooks = {};
const alice: Principal = { id: 'alice', claims: { sub: 'alice' } };

describe('three outcomes', () => {
  it('a boolean still works, both ways', async () => {
    const yes = connection({ onTopicAuth: () => true });
    const no = connection({ onTopicAuth: () => false });
    expect((await tryHandlePubSub(yes.route, yes.connectionId, buf({ topic: 't', action: 'subscribe' }), none))?.action).toBe('subscribed');
    const refused = await tryHandlePubSub(no.route, no.connectionId, buf({ topic: 't', action: 'subscribe' }), none);
    expect(refused).toMatchObject({ action: 'error', data: 'Forbidden' });
  });

  it('⚠ "unavailable" is told apart from "denied" and carries retryAfterMs', async () => {
    // An authorizer outage is not a permanent no. A client that cannot tell
    // the two apart gives up on a document it is allowed to see.
    const c = connection({ onTopicAuth: () => ({ allowed: false, reason: 'unavailable', retryAfterMs: 1500 }) });
    const res = await tryHandlePubSub(c.route, c.connectionId, buf({ topic: 't', action: 'subscribe', _ref: 'r1' }), none);
    expect(res).toEqual({ topic: 't', action: 'error', _ref: 'r1', data: 'Unavailable', retryAfterMs: 1500 });
  });
});

describe('decision caching in the library', () => {
  it('reuses an allow for ttlMs and asks again after it', async () => {
    vi.useFakeTimers();
    const hook = vi.fn(() => ({ allowed: true, ttlMs: 1000 }));
    const c = connection({ onTopicAuth: hook }, alice);
    const ask = () => tryHandlePubSub(c.route, c.connectionId, buf({ topic: 'doc.1', action: 'subscribe' }), none);
    await ask(); await ask(); await ask();
    expect(hook).toHaveBeenCalledTimes(1);
    vi.advanceTimersByTime(1001);
    await ask();
    expect(hook).toHaveBeenCalledTimes(2);
  });

  it('⚠ never caches "unavailable" — the next ask may succeed', async () => {
    const hook = vi.fn(() => ({ allowed: false, reason: 'unavailable' as const, ttlMs: 60_000 }));
    const c = connection({ onTopicAuth: hook }, alice);
    const ask = () => tryHandlePubSub(c.route, c.connectionId, buf({ topic: 'doc.1', action: 'subscribe' }), none);
    await ask(); await ask();
    expect(hook).toHaveBeenCalledTimes(2);
  });

  it('a decision without ttlMs is not cached', async () => {
    const hook = vi.fn(() => true);
    const c = connection({ onTopicAuth: hook }, alice);
    const ask = () => tryHandlePubSub(c.route, c.connectionId, buf({ topic: 'doc.1', action: 'subscribe' }), none);
    await ask(); await ask();
    expect(hook).toHaveBeenCalledTimes(2);
  });

  it('is keyed by principal, action AND topic', async () => {
    const hook = vi.fn(() => ({ allowed: true, ttlMs: 60_000 }));
    const a = connection({ onTopicAuth: hook }, alice);
    const b = connection({ onTopicAuth: hook }, { id: 'bob', claims: {} });
    await tryHandlePubSub(a.route, a.connectionId, buf({ topic: 'doc.1', action: 'subscribe' }), none);
    await tryHandlePubSub(a.route, a.connectionId, buf({ topic: 'doc.1', data: 'x' }), none); // publish: another action
    await tryHandlePubSub(a.route, a.connectionId, buf({ topic: 'doc.2', action: 'subscribe' }), none);
    await tryHandlePubSub(b.route, b.connectionId, buf({ topic: 'doc.1', action: 'subscribe' }), none);
    expect(hook).toHaveBeenCalledTimes(4);
  });

  it('⚠ single-flight: a reconnect re-subscribing concurrently makes ONE call per key', async () => {
    let release: () => void = () => {};
    const gate = new Promise<void>((r) => { release = r; });
    const hook = vi.fn(async () => { await gate; return { allowed: true, ttlMs: 1000 }; });
    const c = connection({ onTopicAuth: hook }, alice);
    const asks = Promise.all([1, 2, 3].map(() =>
      tryHandlePubSub(c.route, c.connectionId, buf({ topic: 'doc.1', action: 'subscribe' }), none)));
    release();
    const results = await asks;
    expect(results.every((r) => r?.action === 'subscribed')).toBe(true);
    expect(hook).toHaveBeenCalledTimes(1);
  });

  it('forgetTopicDecisions drops one principal or everything', async () => {
    const hook = vi.fn(() => ({ allowed: true, ttlMs: 60_000 }));
    const a = connection({ onTopicAuth: hook }, alice);
    const b = connection({ onTopicAuth: hook }, { id: 'bob', claims: {} });
    const ask = (c: ConnectionEntry) => tryHandlePubSub(c.route, c.connectionId, buf({ topic: 'doc.1', action: 'subscribe' }), none);
    await ask(a); await ask(b);
    expect(forgetTopicDecisions('alice')).toBe(1);
    await ask(a); await ask(b);
    expect(hook).toHaveBeenCalledTimes(3);
    expect(forgetTopicDecisions()).toBe(2);
  });
});

describe('the sender is the VERIFIED principal', () => {
  it('⚠ overrides whatever the client wrote', async () => {
    const publisher = connection({}, alice);
    const listener = connection({});
    addSubscription(listener.connectionId, 'doc.1');
    await tryHandlePubSub(publisher.route, publisher.connectionId, buf({ topic: 'doc.1', data: 'hi', sender: 'mallory' }), none);
    const delivered = JSON.parse((listener.push as ReturnType<typeof vi.fn>).mock.calls[0][0] as string);
    expect(delivered.sender).toBe('alice');
  });

  it('leaves the field alone when nobody vouches', async () => {
    const publisher = connection({});
    const listener = connection({});
    addSubscription(listener.connectionId, 'doc.1');
    await tryHandlePubSub(publisher.route, publisher.connectionId, buf({ topic: 'doc.1', data: 'hi', sender: 'backend-x' }), none);
    const delivered = JSON.parse((listener.push as ReturnType<typeof vi.fn>).mock.calls[0][0] as string);
    expect(delivered.sender).toBe('backend-x');
  });
});

describe('server-side revocation', () => {
  it('removes matching live subscriptions for a principal and tells the client', () => {
    const a = connection({}, alice);
    const b = connection({}, { id: 'bob', claims: {} });
    addSubscription(a.connectionId, 'doc.1');
    addSubscription(a.connectionId, 'doc.1.notes');
    addSubscription(a.connectionId, 'user.alice');
    addSubscription(b.connectionId, 'doc.1');

    // ⚠ A glob does not match its own prefix, so a document and its children
    // is a LIST — the reason the option takes one.
    const removed = revokeSubscriptions({ principalId: 'alice', pattern: ['doc.1', 'doc.1.**'] });
    expect(removed).toBe(2);
    expect(getSubscriptions(a.connectionId).map((s) => s.pattern)).toEqual(['user.alice']);
    expect(getSubscriptions(b.connectionId)).toHaveLength(1);
    const pushed = (a.push as ReturnType<typeof vi.fn>).mock.calls.map((c) => JSON.parse(c[0] as string));
    expect(pushed).toEqual(expect.arrayContaining([
      { topic: 'doc.1', action: 'revoked', $gatecast: true }, { topic: 'doc.1.notes', action: 'revoked', $gatecast: true },
    ]));
  });
});

describe('credential expiry on a live connection', () => {
  it('⚠ drops the principal at exp, tells the client, keeps the subscriptions', () => {
    vi.useFakeTimers();
    const soon = Math.floor(Date.now() / 1000) + 5;
    const c = connection({}, { id: 'alice', claims: { sub: 'alice', exp: soon } });
    addSubscription(c.connectionId, 'doc.1');
    expect(c.principalExpiresAt).toBe(soon * 1000);
    vi.advanceTimersByTime(5001);
    expect(c.principal).toBeUndefined();
    expect(getSubscriptions(c.connectionId)).toHaveLength(1);
    const pushed = JSON.parse((c.push as ReturnType<typeof vi.fn>).mock.calls[0][0] as string);
    expect(pushed.action).toBe('expired');
    // gatecast's own frame: the browser client reads `expired` only with the field.
    expect(pushed.$gatecast).toBe(true);
  });

  it('a token without exp is trusted for the connection lifetime (nothing to enforce)', () => {
    const c = connection({}, alice);
    expect(c.principalExpiresAt).toBeUndefined();
  });

  it('re-arms when the principal is replaced', () => {
    vi.useFakeTimers();
    const c = connection({}, { id: 'alice', claims: { exp: Math.floor(Date.now() / 1000) + 5 } });
    c.principal = { id: 'alice', claims: { exp: Math.floor(Date.now() / 1000) + 60 } };
    armPrincipalExpiry(c);
    vi.advanceTimersByTime(10_000);
    expect(c.principal).toBeDefined();
  });
});

describe('re-authentication on a live connection', () => {
  const hooksWith = (verify: (token: string) => Principal | null): PubSubServerHooks => ({
    reauthenticate: async (token) => verify(token),
  });

  it('swaps the principal for a fresh token of the SAME subject', async () => {
    const c = connection({}, alice);
    const res = await tryHandlePubSub(c.route, c.connectionId, buf({ action: 'auth', token: 'fresh', _ref: 'r' }),
      hooksWith((t) => (t === 'fresh' ? { id: 'alice', claims: { exp: 4102444800 } } : null)));
    expect(res).toMatchObject({ action: 'authenticated', _ref: 'r', data: { id: 'alice', expiresAt: 4102444800 * 1000 } });
    expect(c.principalExpiresAt).toBe(4102444800 * 1000);
  });

  it('⚠ refuses a token for a DIFFERENT subject — a connection cannot change identity', async () => {
    const c = connection({}, alice);
    const res = await tryHandlePubSub(c.route, c.connectionId, buf({ action: 'auth', token: 'x' }),
      hooksWith(() => ({ id: 'bob', claims: {} })));
    expect(res).toMatchObject({ action: 'error', data: 'Forbidden' });
    expect(c.principal?.id).toBe('alice');
  });

  it('an expired (anonymous) connection may authenticate again', async () => {
    const c = connection({});
    const res = await tryHandlePubSub(c.route, c.connectionId, buf({ action: 'auth', token: 'x' }),
      hooksWith(() => alice));
    expect(res?.action).toBe('authenticated');
    expect(c.principal?.id).toBe('alice');
  });

  it('a rejected token changes nothing', async () => {
    const c = connection({}, alice);
    const res = await tryHandlePubSub(c.route, c.connectionId, buf({ action: 'auth', token: 'bad' }), hooksWith(() => null));
    expect(res).toMatchObject({ action: 'error', data: 'Forbidden' });
    expect(c.principal?.id).toBe('alice');
  });

  it('is Unsupported where the server wired no authenticator', async () => {
    const c = connection({}, alice);
    const res = await tryHandlePubSub(c.route, c.connectionId, buf({ action: 'auth', token: 'x' }), none);
    expect(res).toMatchObject({ action: 'error', data: 'Unsupported' });
  });
});

describe('connection metadata allowlist', () => {
  it('carries ONLY the allowlisted handshake headers onto ConnectionInfo', async () => {
    configureConnectionInfo({ headers: ['X-Tenant'] });
    let seen: TopicAuthContext | undefined;
    const c = connection({ onTopicAuth: (ctx) => { seen = ctx; return true; } }, alice,
      { 'x-tenant': 'acme', cookie: 'session=secret' });
    await tryHandlePubSub(c.route, c.connectionId, buf({ topic: 't', action: 'subscribe' }), none);
    expect(seen?.connection.headers).toEqual({ 'x-tenant': 'acme' });
  });

  it('carries nothing when none was configured', async () => {
    let seen: TopicAuthContext | undefined;
    const c = connection({ onTopicAuth: (ctx) => { seen = ctx; return true; } }, alice, { 'x-tenant': 'acme' });
    await tryHandlePubSub(c.route, c.connectionId, buf({ topic: 't', action: 'subscribe' }), none);
    expect(seen?.connection.headers).toBeUndefined();
  });
});
