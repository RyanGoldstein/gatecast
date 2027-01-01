/**
 * The shared connection's hub and its tab clients (docs/SHARED-CONNECTION.md),
 * against a real gateway: two "tabs" (SharedClient) over in-memory links to
 * one hub, which holds the only socket. A plain MessageClient publishes.
 */
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { MessageClient } from '../src/browser/index';
import { createHub, type Hub } from '../src/browser/shared/hub';
import { SharedClient } from '../src/browser/shared/shared-client';
import { localLinkPair, type LockProvider } from '../src/browser/shared/links';

let server: StartServerResult;
let base: string;
const hubs: Hub[] = [];
const others: { disconnect(): void }[] = [];

beforeAll(async () => {
  server = await startServer({
    port: 0, logPrefix: 'shared', handlersDir: false, auth: false,
    backends: { default: 'http://127.0.0.1:9' },
    hooks: {
      name: 'rooms', shouldHandle: '/', auth: false, messaging: true, replay: { topics: { 'rep.*': true } },
      // `ro.*` is read-only: its publishes are refused.
      onTopicAuth: (ctx: { action: string; topic: string }) => !(ctx.action === 'publish' && ctx.topic.startsWith('ro.')),
    },
  });
  base = `http://127.0.0.1:${(server.server.address() as AddressInfo).port}`;
});
afterAll(async () => { await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });
afterEach(() => {
  for (const h of hubs.splice(0)) h.close();
  for (const o of others.splice(0)) o.disconnect();
});

function hub(options: Partial<Parameters<typeof createHub>[0]> = {}): Hub {
  const h = createHub({ mode: 'test', ...options });
  hubs.push(h);
  return h;
}

/** A tab on `h`: its client, connected. */
async function tab(h: Hub, options: ConstructorParameters<typeof SharedClient>[2] = {}): Promise<SharedClient> {
  const [tabEnd, hubEnd] = localLinkPair();
  h.attach(hubEnd);
  const client = new SharedClient(tabEnd, 'test', { baseUrl: base, reconnect: false, ...options });
  await new Promise<void>((resolve, reject) => {
    const off = client.on('connect', () => { off(); resolve(); });
    client.on('error', (err: unknown) => reject(err));
    client.connect();
  });
  return client;
}

async function publisher(): Promise<InstanceType<typeof MessageClient>> {
  const p = new MessageClient({ baseUrl: base, reconnect: false });
  others.push(p);
  await new Promise<void>((resolve) => { const off = p.on('connect', () => { off(); resolve(); }); p.connect(); });
  return p;
}

const received = (c: SharedClient) => {
  const topics: string[] = [];
  c.on('topic', (m: { topic: string }) => topics.push(m.topic));
  return topics;
};
const settle = () => new Promise((r) => setTimeout(r, 150));

describe('one connection for every tab', () => {
  it('two tabs share one connection id', async () => {
    const h = hub();
    const a = await tab(h);
    const b = await tab(h);
    expect(a.connectionId).toBeTruthy();
    expect(b.connectionId).toBe(a.connectionId);
    expect(a.sharedMode).toBe('test');
    expect(h.tabs).toHaveLength(2);
  });

  it('a topic message reaches only the tabs subscribed to it', async () => {
    const h = hub();
    const a = await tab(h);
    const b = await tab(h);
    const gotA = received(a);
    const gotB = received(b);
    await a.subscribe('doc.a');
    await b.subscribe('doc.b');
    const p = await publisher();
    await p.publish('doc.a', { x: 1 });
    await p.publish('doc.b', { x: 2 });
    await settle();
    expect(gotA).toEqual(['doc.a']);
    expect(gotB).toEqual(['doc.b']);
  });

  it('a tab\'s publish reaches the other tabs subscribed — the gateway never echoes it to the shared connection', async () => {
    const h = hub();
    const a = await tab(h);
    const b = await tab(h);
    const gotA = received(a);
    const gotB = received(b);
    await a.subscribe('room.x');
    await b.subscribe('room.x');
    await b.publish('room.x', { from: 'b' });
    await settle();
    expect(gotA).toEqual(['room.x']);
    expect(gotB).toEqual([]);
  });

  it('subscriptions are counted: one tab leaving a topic does not drop it for another', async () => {
    const h = hub();
    const a = await tab(h);
    const b = await tab(h);
    const gotB = received(b);
    await a.subscribe('doc.shared');
    await b.subscribe('doc.shared');
    expect(h.topics).toEqual({ 'doc.shared': 2 });
    await a.unsubscribe('doc.shared');
    expect(h.topics).toEqual({ 'doc.shared': 1 });
    const p = await publisher();
    await p.publish('doc.shared', { x: 1 });
    await settle();
    expect(gotB).toEqual(['doc.shared']);
  });

  it('a pattern subscription routes by match', async () => {
    const h = hub();
    const a = await tab(h);
    const gotA = received(a);
    await a.subscribe('doc.*');
    const p = await publisher();
    await p.publish('doc.42', {});
    await settle();
    expect(gotA).toEqual(['doc.42']);
  });

  it('a call\'s answer reaches only the tab that made it; a failure crosses as an Error', async () => {
    const h = hub();
    const a = await tab(h);
    const b = await tab(h);
    const [ra, rb] = await Promise.allSettled([
      a.request({ path: '/nowhere', timeoutMs: 2000 }),
      b.publish('doc.ok', { x: 1 }),
    ]);
    expect(ra.status).toBe('rejected');
    expect((ra as PromiseRejectedResult).reason).toBeInstanceOf(Error);
    expect(rb).toMatchObject({ status: 'fulfilled', value: { action: 'published' } });
  });

  it('a tab that says bye releases its topics; the last one closes the connection', async () => {
    const h = hub();
    const a = await tab(h);
    const b = await tab(h);
    await a.subscribe('doc.1');
    await b.subscribe('doc.2');
    a.disconnect();
    await settle();
    expect(h.topics).toEqual({ 'doc.2': 1 });
    expect(h.tabs).toEqual([b.tabId]);
    let disconnected = false;
    b.on('disconnect', () => { disconnected = true; });
    b.disconnect();
    await settle();
    expect(h.tabs).toEqual([]);
    expect(h.topics).toEqual({});
    expect(disconnected).toBe(true);
  });

  it('a tab that ends without a bye is found by its freed lock', async () => {
    const held = new Set<string>();
    const locks: LockProvider = {
      request: async (name, _o, cb) => { held.add(name); return cb(null); },
      query: async () => ({ held: [...held].map((name) => ({ name })) }),
    };
    const h = hub({ locks, livenessIntervalMs: 50 });
    const a = await tab(h, { locks });
    const b = await tab(h, { locks });
    await a.subscribe('doc.crash');
    // The tab "crashes": its lock is gone, and it never says bye.
    held.delete(`gatecast-tab:${a.tabId}`);
    const realNow = Date.now;
    Date.now = () => realNow() + 10_000;
    try { await new Promise((r) => setTimeout(r, 120)); } finally { Date.now = realNow; }
    expect(h.tabs).toEqual([b.tabId]);
    expect(h.topics).toEqual({});
  });
});

describe('the session stays in the tabs', () => {
  it('the hub asks a tab to make the session ready before it connects', async () => {
    const asked: string[] = [];
    const session = { ready: async () => { asked.push('ready'); }, refresh: async () => { asked.push('refresh'); } };
    const h = hub();
    const a = await tab(h, { session, withCredentials: false });
    expect(a.isConnected).toBe(true);
    expect(asked).toContain('ready');
  });

  it('a token is resolved by a tab, never held by the hub', async () => {
    let calls = 0;
    const h = hub();
    const a = await tab(h, { token: () => { calls++; return null; }, tokenTransport: 'none' });
    expect(a.isConnected).toBe(true);
    expect(calls).toBeGreaterThan(0);
  });
});

describe('the hub\'s fast path: a tab\'s publish to its sibling tabs (docs/SHARED-CONNECTION.md)', () => {
  type Got = { topic: string; data: unknown; mid?: string; id?: string; via?: string };
  const all = (c: SharedClient, event: 'topic' | 'duplicate') => {
    const got: Got[] = [];
    c.on(event as 'topic', (m: Got) => got.push({ topic: m.topic, data: m.data, mid: m.mid, id: m.id, via: m.via }));
    return got;
  };

  it('⚠ a sibling gets it once (via: \'tab\', with its mid); the copy carrying the replay id goes to on(\'duplicate\')', async () => {
    const h = hub();
    const a = await tab(h);
    const b = await tab(h);
    const topicsB = all(b, 'topic');
    const duplicatesB = all(b, 'duplicate');
    await a.subscribe('rep.1');
    await b.subscribe('rep.1');
    const ack1 = await a.publish('rep.1', 'one') as { data: { id: string } };
    // The connection is now a writer on the topic: the next copy goes at once, as it is sent.
    const ack2 = await a.publish('rep.1', 'two') as { data: { id: string } };
    await settle();
    const mid = (n: number) => `${a.connectionId}.${n}`;
    expect(topicsB).toEqual([
      { topic: 'rep.1', data: 'one', mid: mid(1), id: ack1.data.id, via: 'tab' },
      { topic: 'rep.1', data: 'two', mid: mid(2), id: undefined, via: 'tab' },
    ]);
    expect(duplicatesB).toEqual([{ topic: 'rep.1', data: 'two', mid: mid(2), id: ack2.data.id, via: 'tab' }]);
  });

  it('⚠ a publish the gateway refuses reaches no sibling, the first or any after', async () => {
    const h = hub();
    const a = await tab(h);
    const b = await tab(h);
    const topicsB = all(b, 'topic');
    const duplicatesB = all(b, 'duplicate');
    await a.subscribe('ro.1');
    await b.subscribe('ro.1');
    for (const data of ['one', 'two']) await expect(a.publish('ro.1', data)).rejects.toMatchObject({ code: 'forbidden' });
    await settle();
    expect(topicsB).toEqual([]);
    expect(duplicatesB).toEqual([]);
  });
});
