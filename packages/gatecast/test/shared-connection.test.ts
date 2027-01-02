/**
 * Choosing how tabs share the connection (docs/SHARED-CONNECTION.md, "The
 * choice"), and the leader strategy end to end against a real gateway: tabs
 * here are clients in one process, elected with an in-memory lock queue (Node
 * has no Web Locks) over Node's own BroadcastChannel.
 */
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { MessageClient, SharedClient, connectShared, sharedOverride, type LockProvider } from '../src/browser/index';
import type { ConnectionLike, SharedStrategy } from '../src/browser/client';

/** Web Locks, in memory: exclusive, queued, freed when the callback settles. */
function memoryLocks(): LockProvider & { holders: Map<string, unknown> } {
  const holders = new Map<string, unknown>();
  const queues = new Map<string, (() => void)[]>();
  const grant = (name: string) => { const next = queues.get(name)?.shift(); if (next) next(); };
  return {
    holders,
    request(name, _options, callback) {
      return new Promise((resolve, reject) => {
        const run = () => {
          const token = {};
          holders.set(name, token);
          Promise.resolve().then(() => callback(token)).then(resolve, reject).finally(() => {
            if (holders.get(name) === token) holders.delete(name);
            grant(name);
          });
        };
        if (!holders.has(name)) run(); else (queues.get(name) ?? queues.set(name, []).get(name)!).push(run);
      });
    },
    query: async () => ({ held: [...holders.keys()].map((name) => ({ name })) }),
  };
}

const g = globalThis as Record<string, unknown> & { navigator?: Record<string, unknown> };
let savedNavigator: PropertyDescriptor | undefined;
function installLocks(locks: LockProvider | undefined): void {
  savedNavigator ??= Object.getOwnPropertyDescriptor(globalThis, 'navigator');
  Object.defineProperty(globalThis, 'navigator', { value: { ...(g.navigator ?? {}), locks }, configurable: true, writable: true });
}
function restoreNavigator(): void {
  if (savedNavigator) Object.defineProperty(globalThis, 'navigator', savedNavigator);
  savedNavigator = undefined;
}

afterEach(() => {
  restoreNavigator();
  delete g.gatecastShared;
  delete g.SharedWorker;
  vi.restoreAllMocks();
});

describe('which way is chosen', () => {
  beforeEach(() => installLocks(undefined));

  it('shared: false, and the page-wide override "off", give a socket of its own', () => {
    expect(connectShared({ shared: false })).toBeInstanceOf(MessageClient);
    g.gatecastShared = 'off';
    expect(connectShared({ shared: 'leader' })).toBeInstanceOf(MessageClient);
  });

  it('the override beats the app\'s option, and is read from window first', () => {
    g.gatecastShared = 'leader';
    expect(sharedOverride()).toBe('leader');
    g.gatecastShared = false;
    expect(sharedOverride()).toBe('off');
  });

  it('a named mode that cannot run here falls back to its own socket, with a warning', () => {
    const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const client = connectShared({ shared: 'worker', baseUrl: 'http://127.0.0.1:9' });
    expect(client.sharedMode).toBe('tab');
    expect(warn.mock.calls[0]?.[0]).toContain('"worker" cannot run here');
  });

  it('auto with nothing to share through is one socket per tab', () => {
    expect(connectShared({ baseUrl: 'http://127.0.0.1:9' }).sharedMode).toBe('tab');
  });

  it('an app\'s own strategy is used when it can run', () => {
    const mine: ConnectionLike = new MessageClient({ baseUrl: 'http://127.0.0.1:9' });
    const strategy: SharedStrategy = { name: 'mine', available: () => true, open: () => mine };
    expect(connectShared({ shared: strategy })).toBe(mine);
  });

  it('auto picks the leader where there are Web Locks and BroadcastChannel', () => {
    installLocks(memoryLocks());
    const client = connectShared({ baseUrl: 'http://127.0.0.1:9', reconnect: false });
    expect(client).toBeInstanceOf(SharedClient);
    expect(client.sharedMode).toBe('leader');
    client.disconnect();
  });
});

describe('the leader tab, against a real gateway', () => {
  let server: StartServerResult;
  let base: string;
  const open: ConnectionLike[] = [];

  beforeAll(async () => {
    server = await startServer({
      port: 0, logPrefix: 'leader', handlersDir: false, auth: false,
      backends: { default: 'http://127.0.0.1:9' },
      hooks: { name: 'rooms', shouldHandle: '/', auth: false, messaging: true, onTopicAuth: () => true },
    });
    base = `http://127.0.0.1:${(server.server.address() as AddressInfo).port}`;
  });
  afterAll(async () => { await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 }); });
  afterEach(() => { for (const c of open.splice(0)) c.disconnect(); });

  const until = async (check: () => boolean, ms = 3000) => {
    const end = Date.now() + ms;
    while (!check()) {
      if (Date.now() > end) throw new Error('timed out');
      await new Promise((r) => setTimeout(r, 20));
    }
  };

  function tab(): SharedClient {
    const c = connectShared({ baseUrl: base, shared: 'leader', reconnect: false }) as unknown as SharedClient;
    open.push(c as unknown as ConnectionLike);
    c.connect();
    return c;
  }

  it('three tabs: one leader, one connection id, and a message reaches a follower', async () => {
    installLocks(memoryLocks());
    const a = tab();
    const b = tab();
    const c = tab();
    await until(() => a.isConnected && b.isConnected && c.isConnected);
    expect([a.isLeader, b.isLeader, c.isLeader].filter(Boolean)).toHaveLength(1);
    expect(new Set([a.connectionId, b.connectionId, c.connectionId]).size).toBe(1);

    const got: string[] = [];
    b.on('topic', (m: { topic: string }) => got.push(m.topic));
    await b.subscribe('doc.lead');
    const p = new MessageClient({ baseUrl: base, reconnect: false });
    open.push(p);
    p.connect();
    await until(() => p.isConnected);
    await p.publish('doc.lead', {});
    await until(() => got.length === 1);
  });

  it('when the leader leaves, the next tab takes over, reconnects and keeps the followers\' topics', async () => {
    installLocks(memoryLocks());
    const a = tab();
    await until(() => a.isConnected && a.isLeader);
    const b = tab();
    await until(() => b.isConnected);
    const first = a.connectionId;

    const got: string[] = [];
    b.on('topic', (m: { topic: string }) => got.push(m.topic));
    await b.subscribe('doc.handover');
    // ⚠ Between the old socket and the new one there is no connection id: not the old one.
    const idAtDisconnect: (string | null)[] = [];
    b.onDisconnect(() => idAtDisconnect.push(b.connectionId));

    a.disconnect();
    expect(a.connectionId).toBeNull();
    expect(a.callbackUrl).toBeNull();
    await until(() => b.isLeader && b.isConnected && b.connectionId !== null && b.connectionId !== first);
    expect(idAtDisconnect).toEqual([null]);

    const p = new MessageClient({ baseUrl: base, reconnect: false });
    open.push(p);
    p.connect();
    await until(() => p.isConnected);
    await p.publish('doc.handover', {});
    await until(() => got.includes('doc.handover'));
  });

  it('⚠ a new hub without a word from the old one (a leader tab killed): disconnected, no id, until the hub connects it', async () => {
    installLocks(memoryLocks());
    const a = tab();
    await until(() => a.isConnected && a.isLeader);
    const b = tab();
    await until(() => b.isConnected);
    const idAtDisconnect: (string | null)[] = [];
    b.onDisconnect(() => idAtDisconnect.push(b.connectionId));
    let connects = 0;
    b.onConnect(() => { connects++; });

    // What a follower does when a new leader announces its hub: the old hub said nothing.
    b.rejoin();
    expect(b.isConnected).toBe(false);
    expect(b.connectionId).toBeNull();
    expect(b.callbackUrl).toBeNull();
    expect(idAtDisconnect).toEqual([null]);
    // The hub that answers (here the same one, still up) connects it again.
    await until(() => b.isConnected && connects === 1);
    expect(b.connectionId).toBe(a.connectionId);
  });
});

describe('a shared worker that does not start', () => {
  let server: StartServerResult;
  let base: string;
  const open: ConnectionLike[] = [];

  beforeAll(async () => {
    server = await startServer({
      port: 0, logPrefix: 'worker-fallback', handlersDir: false, auth: false,
      backends: { default: 'http://127.0.0.1:9' },
      hooks: { name: 'rooms', shouldHandle: '/', auth: false, messaging: true, onTopicAuth: () => true },
    });
    base = `http://127.0.0.1:${(server.server.address() as AddressInfo).port}`;
    // The page is on the gateway's origin, so the worker strategy applies.
    g.location = { href: `${base}/`, origin: base } as unknown as Location;
  });
  afterAll(async () => {
    delete g.location;
    await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });
  afterEach(() => { for (const c of open.splice(0)) c.disconnect(); });

  /** A SharedWorker whose script fails to load: its port never answers, and it fires `error`. */
  class BrokenWorker {
    port = new MessageChannel().port1;
    private handlers: (() => void)[] = [];
    constructor(readonly url: string) { setTimeout(() => this.handlers.forEach((h) => h()), 10); }
    addEventListener(type: string, handler: () => void) { if (type === 'error') this.handlers.push(handler); }
  }

  const until = async (check: () => boolean, ms = 3000) => {
    const end = Date.now() + ms;
    while (!check()) {
      if (Date.now() > end) throw new Error('timed out');
      await new Promise((r) => setTimeout(r, 20));
    }
  };

  it('falls back to the leader, and the app keeps its client', async () => {
    g.SharedWorker = BrokenWorker;
    installLocks(memoryLocks());
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    const client = connectShared({ baseUrl: base, reconnect: false }) as unknown as SharedClient;
    open.push(client as unknown as ConnectionLike);
    expect(client.sharedMode).toBe('worker');
    client.connect();
    await until(() => client.isConnected);
    expect(client.sharedMode).toBe('leader');
    expect(client.isLeader).toBe(true);
    await expect(client.subscribe('doc.fallback')).resolves.toMatchObject({ action: 'subscribed' });
  });

  it('with no Web Locks either, falls back to a hub of its own', async () => {
    g.SharedWorker = BrokenWorker;
    installLocks(undefined);
    vi.spyOn(console, 'warn').mockImplementation(() => {});
    const client = connectShared({ baseUrl: base, reconnect: false }) as unknown as SharedClient;
    open.push(client as unknown as ConnectionLike);
    client.connect();
    await until(() => client.isConnected);
    expect(client.sharedMode).toBe('tab');
  });
});
