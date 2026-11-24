import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, request as httpReq, IncomingMessage, Server } from 'node:http';
import { WebSocket } from 'ws';
import { startServer, type StartServerResult } from '../src/server.js';

function body(res: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    res.on('data', (c: Buffer) => chunks.push(c));
    res.on('end', () => resolve(Buffer.concat(chunks).toString()));
    res.on('error', reject);
  });
}

function get(port: number, path: string, headers: Record<string, string> = {}) {
  return new Promise<{ statusCode: number; body: string }>((resolve, reject) => {
    httpReq({ hostname: '127.0.0.1', port, path, headers }, async (res) =>
      resolve({ statusCode: res.statusCode ?? 0, body: await body(res) }))
      .on('error', reject).end();
  });
}

function post(port: number, path: string, payload: string) {
  return new Promise<{ statusCode: number; body: string }>((resolve, reject) => {
    const req = httpReq(
      { hostname: '127.0.0.1', port, path, method: 'POST',
        headers: { 'content-type': 'application/json' } },
      async (res) => resolve({ statusCode: res.statusCode ?? 0, body: await body(res) }));
    req.on('error', reject);
    req.end(payload);
  });
}

/** Attempt an SSE connection; resolve with the status. */
function sse(port: number, path: string) {
  return new Promise<number>((resolve, reject) => {
    const req = httpReq(
      { hostname: '127.0.0.1', port, path, headers: { accept: 'text/event-stream' } },
      (res) => { res.destroy(); resolve(res.statusCode ?? 0); });
    req.on('error', reject);
    req.end();
  });
}

/** Attempt a WebSocket upgrade; resolve with 'open' or the rejection message. */
function ws(port: number, path: string) {
  return new Promise<string>((resolve) => {
    const socket = new WebSocket(`ws://127.0.0.1:${port}${path}`);
    socket.on('open', () => { socket.close(); resolve('open'); });
    socket.on('error', (err: Error) => resolve(err.message));
    setTimeout(() => resolve('timeout'), 2000);
  });
}

let backend: Server;
let proxy: StartServerResult;
let port: number;

beforeAll(async () => {
  backend = createServer((_req, res) => {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true }));
  });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  const backendPort = (backend.address() as { port: number }).port;

  proxy = await startServer({
    port: 0,
    logPrefix: 'path-filter',
    handlersDir: false,
    // Control endpoints now exist only where a route needs them, so a suite
    // that drives them declares the capability the way a consumer would.
    hooks: { messaging: true },
    // Realtime is denied by default since 3.0.0. This suite is about
    // WebSocket behaviour, so the fall-through route opts in the way a
    // consumer would.
    hooks: { messaging: true },
    builtinPlugins: false,
    backends: { default: `http://127.0.0.1:${backendPort}` },
    // The scenario this exists for: a route is known-broken, so take it out of
    // service by configuration rather than by shipping code.
    denyPaths: ['/_proxy/message', '/events'],
  });
  port = (proxy.server.address() as { port: number }).port;
});

afterAll(async () => {
  await new Promise<void>((r) => proxy.server.close(() => r()));
  await new Promise<void>((r) => backend.close(() => r()));
});

describe('a denied path is refused at every entry point', () => {
  it('refuses a proxied GET', async () => {
    const res = await get(port, '/events');
    expect(res.statusCode).toBe(404);
  });

  it('refuses an SSE connection', async () => {
    expect(await sse(port, '/events')).toBe(404);
  });

  it('refuses a WebSocket upgrade', async () => {
    // Without gating the upgrade path, a disabled path would still leave a live
    // socket reachable on it.
    expect(await ws(port, '/events')).toMatch(/404/);
  });

  it('refuses the client message control endpoint', async () => {
    const res = await post(port, '/_proxy/message/abc', JSON.stringify({ topic: 't' }));
    expect(res.statusCode).toBe(404);
  });

  it('looks absent rather than withheld', async () => {
    // 404 by default: a disabled path should not advertise that it exists.
    const res = await get(port, '/events');
    expect(JSON.parse(res.body)).toEqual({ error: 'Not found' });
  });
});

describe('paths outside the deny list are untouched', () => {
  it('still proxies an ordinary request', async () => {
    const res = await get(port, '/api/whatever');
    expect(res.statusCode).toBe(200);
    expect(JSON.parse(res.body)).toEqual({ ok: true });
  });

  it('still serves a sibling control endpoint', async () => {
    // Only /_proxy/message was denied — its siblings must keep working. Probed
    // with the client bundle rather than publish, which needs a pub-sub
    // transport to exist at all and would make this a test of two things.
    expect((await get(port, '/_proxy/client.js')).statusCode).toBe(200);
  });

  it('still opens a WebSocket on an allowed path', async () => {
    expect(await ws(port, '/live')).toBe('open');
  });

  it('does not disable a path that merely shares a prefix string', async () => {
    // `/events` must not take `/eventsourcing` with it.
    expect((await get(port, '/eventsourcing')).statusCode).toBe(200);
  });
});

describe('an allow list is a complete inventory', () => {
  let allowProxy: StartServerResult;
  let allowPort: number;

  beforeAll(async () => {
    allowProxy = await startServer({
      port: 0,
      logPrefix: 'path-allow',
      handlersDir: false,
      // Control endpoints now exist only where a route needs them, so a suite
      // that drives them declares the capability the way a consumer would.
      hooks: { messaging: true },
      // Realtime is denied by default since 3.0.0. This suite is about
      // WebSocket behaviour, so the fall-through route opts in the way a
      // consumer would.
      hooks: { messaging: true },
      builtinPlugins: false,
      backends: { default: 'http://127.0.0.1:9' },
      allowPaths: ['/api/**', '/_proxy/**'],
    });
    allowPort = (allowProxy.server.address() as { port: number }).port;
  });

  afterAll(async () => {
    await new Promise<void>((r) => allowProxy.server.close(() => r()));
  });

  it('refuses anything not listed', async () => {
    expect((await get(allowPort, '/admin')).statusCode).toBe(404);
  });

  it('serves a listed control endpoint', async () => {
    expect((await get(allowPort, '/_proxy/client.js')).statusCode).toBe(200);
  });
});
