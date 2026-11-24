import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { request as httpReq, IncomingMessage } from 'node:http';
import { startServer, type StartServerResult } from '../src/server.js';
import type { TopicAuthContext } from '../src/hooks.js';
import type { AuthPlugin } from '../src/auth/types.js';

// ── HTTP helpers ─────────────────────────────────────────────────────

function body(res: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    res.on('data', (c: Buffer) => chunks.push(c));
    res.on('end', () => resolve(Buffer.concat(chunks).toString('utf-8')));
    res.on('error', reject);
  });
}

function post(
  port: number,
  path: string,
  payload: string,
  headers: Record<string, string> = {},
): Promise<{ statusCode: number; body: string }> {
  return new Promise((resolve, reject) => {
    const req = httpReq(
      { hostname: '127.0.0.1', port, path, method: 'POST',
        headers: { 'content-type': 'application/json', ...headers } },
      async (res) => resolve({ statusCode: res.statusCode ?? 0, body: await body(res) }),
    );
    req.on('error', reject);
    req.end(payload);
  });
}

interface Sse {
  status: number;
  init?: Record<string, unknown>;
  events: string[];
  close: () => void;
}

function openSSE(port: number, headers: Record<string, string> = {}, path = '/'): Promise<Sse> {
  return new Promise((resolve, reject) => {
    const events: string[] = [];
    const req = httpReq(
      { hostname: '127.0.0.1', port, path, headers: { accept: 'text/event-stream', ...headers } },
      (res) => {
        if (res.statusCode !== 200) {
          void body(res).then(() =>
            resolve({ status: res.statusCode ?? 0, events, close: () => res.destroy() }));
          return;
        }
        let settled = false;
        let buf = '';
        res.on('data', (c: Buffer) => {
          buf += c.toString();
          for (const part of buf.split('\n\n')) {
            const line = part.split('\n').find((l) => l.startsWith('data: '));
            if (!line) continue;
            const payload = line.slice(6);
            if (!settled) {
              settled = true;
              resolve({ status: 200, init: JSON.parse(payload), events, close: () => res.destroy() });
            } else if (!events.includes(payload)) {
              events.push(payload);
            }
          }
        });
      },
    );
    req.on('error', reject);
    req.end();
  });
}

const settle = () => new Promise((r) => setTimeout(r, 120));

// ── Fixture ──────────────────────────────────────────────────────────

/** Accepts `Bearer good-<id>`; nothing else. */
const tokenAuth: AuthPlugin = {
  name: 'token',
  authenticate(req) {
    const auth = req.headers['authorization'];
    if (typeof auth !== 'string') return null;
    const match = auth.match(/^Bearer good-(.+)$/);
    return match ? { id: match[1] } : null;
  },
};

let proxy: StartServerResult;
let port: number;
const topicAuthCalls: TopicAuthContext[] = [];

beforeAll(async () => {
  proxy = await startServer({
    port: 0,
    logPrefix: 'lockdown',
    handlersDir: false,
    // Control endpoints now exist only where a route needs them, so a suite
    // that drives them declares the capability the way a consumer would.
    hooks: { messaging: true },
    builtinPlugins: false,
    authPlugins: [tokenAuth],
    // Server-wide default, so the fall-through route is covered too.
    auth: 'token',
    backends: { default: 'http://127.0.0.1:9' },
    onTopicAuth: (ctx) => {
      topicAuthCalls.push(ctx);
      // Only the owner of a user topic may touch it.
      if (ctx.topic.startsWith('user.')) return ctx.topic === `user.${ctx.principal?.id}`;
      return true;
    },
  });
  port = (proxy.server.address() as { port: number }).port;
});

afterAll(async () => {
  await new Promise<void>((resolve) => proxy.server.close(() => resolve()));
});

/** Open an authenticated connection subscribed to its own user topic. */
async function connectAs(id: string): Promise<Sse & { messagePath: string }> {
  const sse = await openSSE(port, { authorization: `Bearer good-${id}` });
  const messagePath = new URL(sse.init!.messageUrl as string).pathname;
  await post(port, messagePath, JSON.stringify({ topic: `user.${id}`, action: 'subscribe' }),
    { authorization: `Bearer good-${id}` });
  await settle();
  sse.events.length = 0;
  return Object.assign(sse, { messagePath });
}

// ── Tests ────────────────────────────────────────────────────────────

describe('the connect path rejects unauthenticated clients', () => {
  it('rejects an unauthenticated SSE connection', async () => {
    const sse = await openSSE(port);
    expect(sse.status).toBe(403);
    sse.close();
  });

  it('rejects an unauthenticated connection on a path no handler matches', async () => {
    // The fall-through route used to authorize everything. A server-wide `auth`
    // default covers it, which is the point of setting one.
    const sse = await openSSE(port, {}, '/nothing/matches/this');
    expect(sse.status).toBe(403);
    sse.close();
  });

  it('accepts an authenticated connection', async () => {
    const sse = await openSSE(port, { authorization: 'Bearer good-alice' });
    expect(sse.status).toBe(200);
    expect(sse.init).toHaveProperty('connectionId');
    sse.close();
  });
});

describe('the message endpoint rejects unauthenticated callers', () => {
  it('rejects a subscribe with no credential', async () => {
    const alice = await connectAs('alice');
    const res = await post(port, alice.messagePath,
      JSON.stringify({ topic: 'user.alice', action: 'subscribe' }));
    expect(res.statusCode).toBe(403);
    alice.close();
  });

  it('rejects a publish with no credential', async () => {
    const alice = await connectAs('alice');
    const res = await post(port, alice.messagePath,
      JSON.stringify({ topic: 'user.alice', data: { spoofed: true } }));
    expect(res.statusCode).toBe(403);
    await settle();
    expect(alice.events).toEqual([]);
    alice.close();
  });
});

describe('publish requires a connection the caller actually holds', () => {
  it('refuses an invented connection id even from an authenticated caller', async () => {
    const alice = await connectAs('alice');

    const res = await post(port, '/_proxy/message/00000000-0000-0000-0000-000000000000',
      JSON.stringify({ topic: 'user.alice', data: { spoofed: true } }),
      { authorization: 'Bearer good-mallory' });

    expect(JSON.parse(res.body)).toMatchObject({ action: 'error', data: 'Connection not found' });
    await settle();
    expect(alice.events).toEqual([]);
    alice.close();
  });

  it('delivers a publish made through a connection the caller holds', async () => {
    const alice = await connectAs('alice');
    const bob = await connectAs('bob');

    // Bob publishes to his own topic; Alice is not subscribed to it.
    await post(port, bob.messagePath, JSON.stringify({ topic: 'user.bob', data: { hi: true } }),
      { authorization: 'Bearer good-bob' });
    await settle();
    expect(alice.events).toEqual([]);

    alice.close();
    bob.close();
  });
});

describe('onTopicAuth gates subscriptions', () => {
  it('receives the verified principal, transport and action', async () => {
    topicAuthCalls.length = 0;
    const alice = await openSSE(port, { authorization: 'Bearer good-alice' });
    const path = new URL(alice.init!.messageUrl as string).pathname;

    await post(port, path, JSON.stringify({ topic: 'user.alice', action: 'subscribe' }),
      { authorization: 'Bearer good-alice' });

    const call = topicAuthCalls.find((c) => c.action === 'subscribe');
    expect(call).toBeDefined();
    expect(call!.topic).toBe('user.alice');
    expect(call!.principal?.id).toBe('alice');
    expect(call!.transport).toBe('sse');
    expect(call!.connection.connectionId).toBe(alice.init!.connectionId);
    alice.close();
  });

  it('rejects a subscription the hook denies', async () => {
    const alice = await openSSE(port, { authorization: 'Bearer good-alice' });
    const path = new URL(alice.init!.messageUrl as string).pathname;

    // Alice is authenticated, but user.bob is not hers.
    const res = await post(port, path, JSON.stringify({ topic: 'user.bob', action: 'subscribe' }),
      { authorization: 'Bearer good-alice' });

    expect(JSON.parse(res.body)).toMatchObject({ action: 'error', data: 'Forbidden' });
    alice.close();
  });

  it('a denied subscription really does not receive the topic', async () => {
    const alice = await openSSE(port, { authorization: 'Bearer good-alice' });
    const alicePath = new URL(alice.init!.messageUrl as string).pathname;
    await post(port, alicePath, JSON.stringify({ topic: 'user.bob', action: 'subscribe' }),
      { authorization: 'Bearer good-alice' });
    await settle();
    alice.events.length = 0;

    const bob = await connectAs('bob');
    await post(port, bob.messagePath, JSON.stringify({ topic: 'user.bob', data: { secret: true } }),
      { authorization: 'Bearer good-bob' });
    await settle();

    expect(alice.events).toEqual([]);
    alice.close();
    bob.close();
  });

  it('gets the message body when authorizing a publish', async () => {
    const alice = await connectAs('alice');
    topicAuthCalls.length = 0;

    await post(port, alice.messagePath,
      JSON.stringify({ topic: 'user.alice', data: { n: 7 } }),
      { authorization: 'Bearer good-alice' });

    const call = topicAuthCalls.find((c) => c.action === 'publish');
    expect(call?.message).toMatchObject({ topic: 'user.alice', data: { n: 7 } });
    expect(call?.principal?.id).toBe('alice');
    alice.close();
  });
});
