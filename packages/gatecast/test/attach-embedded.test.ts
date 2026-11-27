/**
 * An app that embeds the gateway (`attachGateway`) and checks its OWN
 * credentials — what aigile does: an `authPlugins` plugin reads the app's
 * session cookie (a same-origin WebSocket carries it) or an API token sent as
 * the `bearer.` subprotocol, and `onTopicAuth` rules on the principal it
 * returned. Also: `attachedGateway()` is found from a second copy of the
 * module, as a Next.js route bundle has.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer, type IncomingMessage, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { WebSocket as WsWebSocket } from 'ws';
import { attachGateway, type AttachedGateway } from '../src/attach.js';
import type { AuthPlugin } from '../src/auth/types.js';
import { MessageClient } from '../src/browser/index';

/** The app's own check: its session cookie, or its API token as a subprotocol. */
const aigile: AuthPlugin = {
  name: 'aigile',
  authenticate(req: IncomingMessage) {
    const cookie = /(?:^|;\s*)aigile_session=([^;]+)/.exec(req.headers.cookie ?? '')?.[1];
    if (cookie === 'session-alice') return { id: 'alice', claims: { via: 'cookie' } };
    const offered = String(req.headers['sec-websocket-protocol'] ?? '').split(',').map((p) => p.trim());
    const token = offered.find((p) => p.startsWith('bearer.'))?.slice('bearer.'.length);
    if (token === 'aig_bob') return { id: 'bob', claims: { via: 'token' } };
    return null;
  },
};

let app: Server;
let attached: AttachedGateway;
let base: string;
const ruled: string[] = [];

beforeAll(async () => {
  app = createServer((_req, res) => res.writeHead(200).end('app'));
  attached = await attachGateway(app, {
    logPrefix: 'embedded',
    handlersDir: false,
    builtinPlugins: false,
    authPlugins: [aigile],
    hooks: {
      messaging: true,
      auth: 'aigile',
      // Each user's own topics only.
      onTopicAuth: ({ principal, topic, action }) => {
        ruled.push(`${principal?.id}|${action}|${topic}`);
        return topic.startsWith(`aigile.user.${principal?.id}.`);
      },
    },
  });
  await new Promise<void>((r) => app.listen(0, '127.0.0.1', r));
  base = `http://127.0.0.1:${(app.address() as AddressInfo).port}`;
});

afterAll(async () => {
  await attached.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  app.closeAllConnections();
  await new Promise<void>((r) => app.close(() => r()));
});

type Client = InstanceType<typeof MessageClient>;
const connected = (c: Client) => new Promise<void>((resolve, reject) => {
  c.on('connect', () => resolve());
  c.on('error', (err: unknown) => reject(err instanceof Error ? err : new Error(String(err))));
  c.connect();
});

/** A raw WebSocket with request headers (a browser sends the cookie itself). */
function raw(headers: Record<string, string>, protocols: string[] = [], path = '/_gatecast'): Promise<{ status?: number; ws?: WsWebSocket; first?: Record<string, unknown> }> {
  return new Promise((resolve) => {
    const ws = new WsWebSocket(`${base.replace('http', 'ws')}${path}`, protocols, { headers });
    ws.once('unexpected-response', (_req, res) => resolve({ status: res.statusCode }));
    ws.once('message', (m) => resolve({ ws, first: JSON.parse(String(m)) as Record<string, unknown> }));
    ws.once('error', () => resolve({}));
  });
}

describe('app-supplied authentication on an attached gateway', () => {
  it('the API token as a `bearer.` subprotocol (gatecast/client `token`), and onTopicAuth sees the principal', async () => {
    const bob = new MessageClient({ baseUrl: base, path: '/_gatecast', reconnect: false, token: async () => 'aig_bob', tokenTransport: 'subprotocol' });
    try {
      await connected(bob);
      await expect(bob.subscribe('aigile.user.bob.inbox')).resolves.toMatchObject({ action: 'subscribed' });
      await expect(bob.subscribe('aigile.user.alice.inbox')).rejects.toThrow(/Forbidden/);
      expect(ruled).toContain('bob|subscribe|aigile.user.bob.inbox');
    } finally {
      bob.disconnect();
    }
  });

  it('the session cookie a same-origin WebSocket carries', async () => {
    const { ws, first } = await raw({ cookie: 'theme=dark; aigile_session=session-alice' });
    try {
      expect(first).toHaveProperty('connectionId');
      const reply = await new Promise<Record<string, unknown>>((resolve) => {
        ws!.on('message', (m) => resolve(JSON.parse(String(m)) as Record<string, unknown>));
        ws!.send(JSON.stringify({ topic: 'aigile.user.alice.inbox', action: 'subscribe', _ref: 's' }));
      });
      expect(reply).toMatchObject({ action: 'subscribed', _ref: 's' });
    } finally {
      ws?.close();
    }
  });

  it('no credential, or one the app does not accept: refused before the connection opens', async () => {
    expect((await raw({})).status).toBe(403);
    expect((await raw({ cookie: 'aigile_session=forged' })).status).toBe(403);
    expect((await raw({}, ['bearer.aig_forged'])).status).toBe(403);
  });

  it('⚠ the same over SSE — the hooks route\'s `auth` once went unchecked there', async () => {
    const sse = (headers: Record<string, string>) => fetch(`${base}/_gatecast`, { headers: { accept: 'text/event-stream', ...headers } })
      .then(async (res) => { const status = res.status; await res.body?.cancel(); return status; });
    expect(await sse({})).toBe(403);
    expect(await sse({ cookie: 'aigile_session=session-alice' })).toBe(200);
  });
});

describe('an app with no upgrade listener of its own (plain Node, Express)', () => {
  it('⚠ the gateway still receives its upgrades — the tests above connect with none', async () => {
    expect(app.listenerCount('upgrade')).toBe(1); // only attachGateway's
  });

  it('an upgrade to one of the app\'s paths is refused, not hung', async () => {
    expect((await raw({}, [], '/somewhere')).status).toBe(404);
  });
});

describe('attachedGateway() from another copy of the module', () => {
  it('finds the same gateway — as a Next.js route bundle with its own copy does', async () => {
    const first = await import('../src/attached.js');
    vi.resetModules();
    const second = await import('../src/attached.js');
    expect(second.attachedGateway).not.toBe(first.attachedGateway); // really two copies
    expect(second.attachedGateway()).toBe(attached);
    expect(first.attachedGateway()).toBe(attached);
  });
});
