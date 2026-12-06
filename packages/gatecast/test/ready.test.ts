/**
 * `<prefix>/ready` (src/ready.ts), on both listeners: 200 when a real request
 * through the forwarder reaches the in-process echo backend and comes back;
 * ⚠ 503 "draining" from the moment `stop()` begins, while the listener still
 * serves through its pre-stop window; unauthenticated whatever the surface's
 * auth; GET and HEAD only. And the browser files without messaging
 * (`browserTools`, implied by a session): client.js is served, the messaging
 * write path is not.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { generateKeyPairSync } from 'node:crypto';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerOptions, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';
import { createReadyCheck } from '../src/ready.js';

let backend: Server;
beforeAll(async () => {
  backend = createServer((_req, res) => res.end('ok'));
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
});
afterAll(async () => {
  await new Promise<void>((r) => backend.close(() => r()));
});

function send(server: StartServerResult, method: string, path: string): Promise<{ status: number; body: string; headers: Record<string, unknown> }> {
  return new Promise((resolve, reject) => {
    httpRequest({ host: '127.0.0.1', port: (server.server.address() as AddressInfo).port, method, path, agent: false }, (res) => {
      let body = '';
      res.on('data', (c: Buffer) => { body += c.toString(); });
      res.on('end', () => resolve({ status: res.statusCode!, body, headers: res.headers }));
    }).on('error', reject).end();
  });
}

const base = (): StartServerOptions => ({
  port: 0, handlersDir: false, hooks: { name: 'web', auth: false, backend: 'web' },
  backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
});

const engines = nativeAvailable() ? (['javascript', 'native'] as const) : (['javascript'] as const);

describe.each(engines)('<prefix>/ready (%s listener)', (engine) => {
  const listener = engine === 'native' ? { listener: { engine: 'native' as const } } : {};

  it('⚠ 200 through the real forwarder; GET and HEAD only; never cached', async () => {
    const server = await startServer({ ...base(), ...listener, logPrefix: `ready-${engine}` });
    try {
      const get = await send(server, 'GET', '/_/ready');
      expect([get.status, JSON.parse(get.body)]).toEqual([200, { status: 'ready' }]);
      expect(get.headers['cache-control']).toBe('no-store');
      const head = await send(server, 'HEAD', '/_/ready');
      expect([head.status, head.body]).toEqual([200, '']);
      expect((await send(server, 'POST', '/_/ready')).status).toBe(405);
    } finally {
      await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
  });

  it('⚠ draining: 503 the moment stop() begins, while the listener still serves the pre-stop window', async () => {
    const server = await startServer({ ...base(), ...listener, logPrefix: `ready-drain-${engine}` });
    const stopping = server.stop({ preStopDelayMs: 600, drainTimeoutMs: 100 });
    try {
      const ready = await send(server, 'GET', '/_/ready');
      expect([ready.status, JSON.parse(ready.body)]).toEqual([503, { status: 'draining', reason: 'draining' }]);
      // Still serving everything else.
      expect((await send(server, 'GET', '/anything')).status).toBe(200);
    } finally {
      await stopping;
    }
  });

  it('unauthenticated, whatever the server-wide auth', async () => {
    const jwk = generateKeyPairSync('ed25519').publicKey.export({ format: 'jwk' });
    const server = await startServer({
      ...base(), ...listener, logPrefix: `ready-auth-${engine}`,
      hooks: { name: 'web', backend: 'web' }, auth: 'signed', authConfig: { signed: { keys: [jwk], audience: 'gw' } },
    });
    try {
      expect((await send(server, 'GET', '/anything')).status).toBe(401);
      expect((await send(server, 'GET', '/_/ready')).status).toBe(200);
    } finally {
      await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
  });
});

describe('the ready check', () => {
  it('not started, started, draining, closed', async () => {
    const check = createReadyCheck(500);
    expect(await check.probe()).toEqual({ ok: false, reason: 'not-started' });
    await check.start();
    expect(await check.probe()).toEqual({ ok: true });
    await check.close();
    expect((await check.probe()).ok).toBe(false);
    check.drain();
    expect(await check.probe()).toEqual({ ok: false, reason: 'draining' });
    expect(check.draining).toBe(true);
  });
});

describe.each(engines)('the browser files without messaging (%s listener)', (engine) => {
  const listener = engine === 'native' ? { listener: { engine: 'native' as const } } : {};

  it('⚠ browserTools: client.js served, the messaging write path not', async () => {
    const server = await startServer({ ...base(), ...listener, logPrefix: `tools-${engine}`, browserTools: true });
    try {
      expect((await send(server, 'GET', '/_/client.js')).status).toBe(302);
      expect((await send(server, 'GET', '/_/worker.js')).status).toBe(200);
      // `message` stays messaging's: the path is ordinary traffic here.
      expect((await send(server, 'POST', '/_/message/c1')).body).toBe('ok');
    } finally {
      await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
  });

  it('a session implies them', async () => {
    const server = await startServer({
      ...base(), ...listener, logPrefix: `tools-session-${engine}`,
      session: { accept: { hosts: ['apm.test'], audience: 'apm', keys: [generateKeyPairSync('ed25519').publicKey.export({ format: 'der', type: 'spki' }).toString('base64')] } },
    });
    try {
      expect((await send(server, 'GET', '/_/client.js')).status).toBe(302);
    } finally {
      await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
  });

  it('neither: not served, as before', async () => {
    const server = await startServer({ ...base(), ...listener, logPrefix: `tools-none-${engine}` });
    try {
      expect((await send(server, 'GET', '/_/client.js')).body).toBe('ok');
    } finally {
      await server.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    }
  });
});
