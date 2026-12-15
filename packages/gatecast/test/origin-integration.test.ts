import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, request as httpReq, IncomingMessage, Server } from 'node:http';
import { WebSocket } from 'ws';
import { startServer, type StartServerResult } from '../src/server.js';

/**
 * The attack this guards against, run against a real server.
 *
 * A WebSocket handshake is not subject to CORS. Without an origin check, a page
 * on any site can open a socket here and the browser attaches whatever cookies
 * this host is scoped for.
 */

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

function post(port: number, path: string, payload: string, headers: Record<string, string> = {}) {
  return new Promise<{ statusCode: number; body: string }>((resolve, reject) => {
    const req = httpReq(
      { hostname: '127.0.0.1', port, path, method: 'POST',
        headers: { 'content-type': 'application/json', ...headers } },
      async (res) => resolve({ statusCode: res.statusCode ?? 0, body: await body(res) }));
    req.on('error', reject);
    req.end(payload);
  });
}

function sse(port: number, path: string, headers: Record<string, string> = {}) {
  return new Promise<number>((resolve, reject) => {
    const req = httpReq(
      { hostname: '127.0.0.1', port, path,
        headers: { accept: 'text/event-stream', ...headers } },
      (res) => { res.destroy(); resolve(res.statusCode ?? 0); });
    req.on('error', reject);
    req.end();
  });
}

/** Attempt a WebSocket upgrade; resolve with 'open' or the rejection message. */
function ws(port: number, path: string, origin?: string) {
  return new Promise<string>((resolve) => {
    const socket = new WebSocket(`ws://127.0.0.1:${port}${path}`, 'gatecast.json.v1', origin ? { origin } : {});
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
    logPrefix: 'origin',
    handlersDir: false,
    // Realtime is denied by default since 3.0.0. This suite is about
    // WebSocket behaviour, so the fall-through route opts in the way a
    // consumer would.
    hooks: { messaging: true },
    builtinPlugins: false,
    backends: { default: `http://127.0.0.1:${backendPort}` },
    allowedOrigins: ['https://app.example.com', 'https://*.trusted.example.com'],
  });
  port = (proxy.server.address() as { port: number }).port;
});

afterAll(async () => {
  await new Promise<void>((r) => proxy.server.close(() => r()));
  await new Promise<void>((r) => backend.close(() => r()));
});

describe('a hostile origin cannot reach a credential-bearing endpoint', () => {
  it('refuses the WebSocket upgrade', async () => {
    expect(await ws(port, '/', 'https://evil.net')).toMatch(/403/);
  });

  it('refuses SSE', async () => {
    expect(await sse(port, '/', { origin: 'https://evil.net' })).toBe(403);
  });

  it('refuses the client message endpoint', async () => {
    const res = await post(port, '/_/message/abc', JSON.stringify({ topic: 't' }),
      { origin: 'https://evil.net' });
    expect(res.statusCode).toBe(403);
  });

  it('is indistinguishable from an auth failure', async () => {
    // Telling the two apart would let a caller probe the allowlist.
    const res = await post(port, '/_/message/abc', JSON.stringify({ topic: 't' }),
      { origin: 'https://evil.net' });
    expect(JSON.parse(res.body)).toEqual({ error: 'Forbidden' });
  });

  it('is not fooled by a suffix of an allowed origin', async () => {
    expect(await ws(port, '/', 'https://app.example.com.evil.net')).toMatch(/403/);
  });
});

describe('the gateway\'s own origin is same-origin (the shared connection\'s frame and worker)', () => {
  it('accepts a WebSocket whose Origin is the host it reached, though not on the allowlist', async () => {
    expect(await ws(port, '/', `http://127.0.0.1:${port}`)).toBe('open');
  });

  it('…over the scheme it arrived on: https only behind a proxy that says so', async () => {
    expect(await ws(port, '/', `https://127.0.0.1:${port}`)).toMatch(/403/);
  });

  it('a hostile page naming the gateway\'s host in a path or as a suffix is still refused', async () => {
    expect(await ws(port, '/', `http://127.0.0.1:${port}.evil.net`)).toMatch(/403/);
    expect(await sse(port, '/', { origin: `http://evil.net/127.0.0.1:${port}` })).toBe(403);
  });
});

describe('an allowed origin is unaffected', () => {
  it('accepts the WebSocket upgrade from an exact match', async () => {
    expect(await ws(port, '/', 'https://app.example.com')).toBe('open');
  });

  it('accepts the WebSocket upgrade from a glob match', async () => {
    expect(await ws(port, '/', 'https://a.trusted.example.com')).toBe('open');
  });

  it('accepts SSE', async () => {
    expect(await sse(port, '/', { origin: 'https://app.example.com' })).toBe(200);
  });
});

describe('a non-browser client is not locked out', () => {
  it('accepts a WebSocket upgrade carrying no Origin', async () => {
    // `originRequired` is off: an absent Origin means a non-browser caller, and
    // one of those can forge the header anyway.
    expect(await ws(port, '/')).toBe('open');
  });

  it('accepts SSE carrying no Origin', async () => {
    expect(await sse(port, '/')).toBe(200);
  });
});

describe('proxied traffic is never origin-gated', () => {
  it('forwards a cross-origin GET to the backend', async () => {
    // An upstream that serves browsers does its own CORS; gating it here would
    // break routes that deliberately answer cross-origin callers.
    const res = await get(port, '/api/thing', { origin: 'https://evil.net' });
    expect(res.statusCode).toBe(200);
    expect(JSON.parse(res.body)).toEqual({ ok: true });
  });
});
