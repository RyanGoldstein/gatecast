import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, request as httpReq, IncomingMessage, Server } from 'node:http';
import { startServer, type StartServerResult } from '../src/server.js';
import { notFoundRoute, resolveFallback } from '../src/fallback.js';

function body(res: IncomingMessage): Promise<string> {
  return new Promise((resolve) => {
    const chunks: Buffer[] = [];
    res.on('data', (c: Buffer) => chunks.push(c));
    res.on('end', () => resolve(Buffer.concat(chunks).toString()));
  });
}
function get(port: number, path: string) {
  return new Promise<{ statusCode: number; body: string }>((resolve, reject) => {
    httpReq({ hostname: '127.0.0.1', port, path }, async (res) =>
      resolve({ statusCode: res.statusCode ?? 0, body: await body(res) })).on('error', reject).end();
  });
}

describe('resolveFallback', () => {
  it('defaults to the built-in 404 route', () => {
    expect(resolveFallback(undefined)).toBe(notFoundRoute);
  });
  it('false means "no fallback" — the pre-3.0.0 pass-through', () => {
    expect(resolveFallback(false)).toBeUndefined();
  });
  it('the built-in never authenticates and never messages', () => {
    // Unmatched traffic has no upstream to be public on and nothing to
    // authenticate against; it must also not be able to open a connection.
    expect(notFoundRoute.auth).toBe(false);
    expect(notFoundRoute.messaging).toBe(false);
  });
});

describe('an unmatched request', () => {
  let backend: Server;
  let notFound: StartServerResult;
  let passThrough: StartServerResult;
  let nfPort: number;
  let ptPort: number;

  beforeAll(async () => {
    backend = createServer((_req, res) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ reached: 'backend' }));
    });
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    const backendPort = (backend.address() as { port: number }).port;

    notFound = await startServer({
      port: 0, logPrefix: 'fallback-404', handlersDir: false,
      backends: { default: `http://127.0.0.1:${backendPort}` },
    });
    nfPort = (notFound.server.address() as { port: number }).port;

    passThrough = await startServer({
      port: 0, logPrefix: 'fallback-off', handlersDir: false,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      fallback: false,
    });
    ptPort = (passThrough.server.address() as { port: number }).port;
  });

  afterAll(async () => {
    await new Promise<void>((r) => notFound.server.close(() => r()));
    await new Promise<void>((r) => passThrough.server.close(() => r()));
    await new Promise<void>((r) => backend.close(() => r()));
  });

  it('answers 404 — not a 502 blaming an upstream it never had', () => {
    // Before 3.0.0 this inherited no backend, so the proxy resolved the one
    // literally named `default`: either silently forwarding everything
    // unmatched, or answering "502 Unknown backend: default" and sending people
    // to look at a healthy upstream.
    return expect(get(nfPort, '/nothing/here')).resolves.toMatchObject({
      statusCode: 404,
      body: JSON.stringify({ error: 'Not found' }),
    });
  });

  it('does NOT reach the default backend', async () => {
    expect((await get(nfPort, '/nothing/here')).body).not.toContain('backend');
  });

  it('still forwards to the default backend when fallback is false', async () => {
    // The catch-all-proxy deployment, which is a real shape and stays possible.
    const res = await get(ptPort, '/nothing/here');
    expect(res.statusCode).toBe(200);
    expect(JSON.parse(res.body)).toEqual({ reached: 'backend' });
  });
});

describe('the fallback needs no backend of its own', () => {
  /**
   * The case the fallback exists for, and the one it originally got wrong: a
   * deployment with NO backend named `default`. Backend resolution used to run
   * before `onRequest`, so the 404 short-circuit never fired and the answer was
   * the very "502 Unknown backend: default" this was meant to replace.
   */
  let backend: Server;
  let proxy: StartServerResult;
  let port: number;

  beforeAll(async () => {
    backend = createServer((_q, r) => r.writeHead(200).end('upstream'));
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    proxy = await startServer({
      port: 0, logPrefix: 'fallback-nodefault', handlersDir: false,
      // Named backends only — nothing called `default`.
      backends: { apm: `http://127.0.0.1:${(backend.address() as { port: number }).port}` },
    });
    port = (proxy.server.address() as { port: number }).port;
  });

  afterAll(async () => {
    await new Promise<void>((r) => proxy.server.close(() => r()));
    await new Promise<void>((r) => backend.close(() => r()));
  });

  it('answers 404, not 502', async () => {
    const res = await get(port, '/nothing/here');
    expect(res.statusCode).toBe(404);
    expect(res.body).not.toContain('Unknown backend');
  });
});
