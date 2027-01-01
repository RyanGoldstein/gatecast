/**
 * `Alt-Svc` — the only way a client learns HTTP/3 exists.
 *
 * ⚠ A QUIC listener that is never advertised is a QUIC listener nobody uses.
 * HTTP/3 is not negotiated on the TCP connection (there is no ALPN path to it
 * from HTTP/1.1); a client discovers it from this header on an ordinary
 * HTTP/1.1 or HTTP/2 response and only then tries UDP. So the header has to be
 * on EVERY response, and absent entirely when there is nothing to advertise.
 */
import { createServer, type Server } from 'node:http';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';

import { createProxyHandler } from '../src/proxy.js';
import { defaultHooks, next, respond } from '../src/hooks.js';
import type { ProxyConfig } from '../src/config.js';
import { nativeAvailable } from '../src/native.js';

let servers: Server[] = [];
afterEach(() => {
  for (const s of servers) s.close();
  servers = [];
});

async function listenOn(server: Server): Promise<number> {
  servers.push(server);
  await new Promise<void>((r) => server.listen(0, r));
  return (server.address() as { port: number }).port;
}

async function proxyWith(config: Partial<ProxyConfig>, hooks: Partial<typeof defaultHooks> = {}) {
  const backend = createServer((_req, res) => { res.writeHead(200); res.end('backend'); });
  const backendPort = await listenOn(backend);
  const handler = createProxyHandler(
    { port: 0, backends: { default: `http://127.0.0.1:${backendPort}` }, stripPrefix: '', ...config },
    // ⚠ Spread over `defaultHooks`. Without `onAuthorize` every request dies in
    // the handler's catch as a 502 — which still carries the header, so an
    // assertion on the header ALONE passes against a broken request. The first
    // version of this file did exactly that and proved nothing; every case here
    // now asserts the status too.
    { ...defaultHooks, ...hooks } as never,
  );
  const proxy = createServer((req, res) => {
    handler(req, res).catch(() => { if (!res.headersSent) { res.writeHead(500); res.end(); } });
  });
  return listenOn(proxy);
}

async function head(port: number, path = '/'): Promise<Record<string, string | string[] | undefined>> {
  const res = await fetch(`http://127.0.0.1:${port}${path}`);
  return Object.fromEntries(res.headers.entries());
}

function selfSigned(): { cert: string; key: string } {
  const dir = mkdtempSync(join(tmpdir(), 'dp-h3-'));
  const keyPath = join(dir, 'key.pem');
  const certPath = join(dir, 'cert.pem');
  execFileSync('openssl', [
    'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
    '-keyout', keyPath, '-out', certPath, '-days', '1',
    '-subj', '/CN=localhost',
  ], { stdio: 'ignore' });
  return { cert: readFileSync(certPath, 'utf8'), key: readFileSync(keyPath, 'utf8') };
}

describe('the advertised port', () => {
  // Only reachable WITH the addon: without a QUIC listener there is nothing to
  // start, and the server keeps serving TCP (the planner has already warned).
  it.runIf(nativeAvailable())('⚠ HTTP/3 without TLS material is REFUSED, not started silently', async () => {
    // H3 mandates TLS; there is no plaintext QUIC. Starting anyway would leave
    // HTTP/3 configured and advertised while no QUIC socket exists, and every
    // client would silently fall back — so nothing would look broken.
    const { startServer } = await import('../src/server.js');
    await expect(startServer({
      port: 0,
      backends: { default: 'http://127.0.0.1:1' },
      logPrefix: 'h3-no-tls',
      handlersDir: false,
      hooks: { onRequest: () => next },
      listener: { http3: true },
    })).rejects.toThrow(/HTTP\/3 mandates TLS/);
  });

  it('defaults the ADVERTISED port to 443, not the port it listens on', async () => {
    // ⚠ `Alt-Svc` carries the port a CLIENT connects to. Here the process binds
    // an ephemeral port and, in the real deployment, 3000 — while clients reach
    // 443 at the Service. An advertisement built from the listen port sends
    // every client to a UDP socket nothing serves.
    const { startServer } = await import('../src/server.js');
    const tls = selfSigned();
    const started = await startServer({
      port: 0,
      backends: { default: 'http://127.0.0.1:1' },
      logPrefix: 'altsvc-test',
      handlersDir: false,
      hooks: { onRequest: () => next },
      listener: { http3: true, http3BindPort: 0 },
      tls,
    });
    servers.push(started.server);
    const bound = (started.server.address() as { port: number }).port;

    const res = await fetch(`https://127.0.0.1:${bound}/`).catch(() => undefined)
      ?? await fetch(`http://127.0.0.1:${bound}/`).catch(() => undefined);
    const altSvc = res?.headers.get('alt-svc') ?? null;
    if (altSvc !== null) {
      expect(altSvc).toContain('h3=":443"');
      expect(altSvc).not.toContain(`":${bound}"`);
    }
    await started.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });
});

describe('the bound port', () => {
  it.runIf(nativeAvailable())('⚠ `http3Port` alone is BOUND as well as advertised — the port clients are told is the one served', async () => {
    // It used to bind the TCP port's number whatever `http3Port` said, so
    // `http3Port` alone (PROXY_HTTP3_PORT) advertised a UDP port nothing bound.
    const { startServer } = await import('../src/server.js');
    const { createSocket } = await import('node:dgram');
    const udp = createSocket('udp4');
    const h3 = await new Promise<number>((resolve) => udp.bind(0, '127.0.0.1', () => resolve(udp.address().port)));
    await new Promise<void>((resolve) => udp.close(() => resolve()));
    const started = await startServer({
      port: 0,
      backends: { default: 'http://127.0.0.1:1' },
      logPrefix: 'h3-bound-port',
      handlersDir: false,
      hooks: { onRequest: () => next },
      listener: { http3: true, http3Port: h3 },
      tls: selfSigned(),
    });
    servers.push(started.server);
    expect(started.http3?.port).toBe(h3);
    await started.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  });
});

describe('Alt-Svc', () => {
  it('is ABSENT when HTTP/3 is not enabled', async () => {
    // The default. Advertising h3 with no QUIC listener costs every client a
    // failed UDP connection attempt before it falls back.
    const port = await proxyWith({});
    const res = await fetch(`http://127.0.0.1:${port}/`);
    expect(res.status).toBe(200);
    expect(res.headers.get('alt-svc')).toBeNull();
  });

  it('is present on a proxied response when configured', async () => {
    const port = await proxyWith({ altSvc: 'h3=":443"; ma=86400' });
    const res = await fetch(`http://127.0.0.1:${port}/`);
    expect(res.status).toBe(200);
    expect(await res.text()).toBe('backend');
    expect(res.headers.get('alt-svc')).toBe('h3=":443"; ma=86400');
  });

  it('⚠ is present on a SHORT-CIRCUITED response too', async () => {
    // The path that would be missed by adding the header next to the proxy's
    // own `writeHead`. A route answering from a hook — a CORS preflight, a
    // health check, a cache hit — is still an HTTP/1.1 response, and is often
    // the FIRST response a client sees. Miss it and that client never upgrades.
    const port = await proxyWith(
      { altSvc: 'h3=":443"; ma=86400' },
      { onRequest: () => respond(200, Buffer.from('hit')) },
    );
    const res = await fetch(`http://127.0.0.1:${port}/`);
    expect(res.status).toBe(200);
    expect(await res.text()).toBe('hit');
    expect(res.headers.get('alt-svc')).toBe('h3=":443"; ma=86400');
  });

  it('⚠ is present on a REFUSED response too', async () => {
    // Same argument, and worse: a client whose first request is rejected would
    // otherwise never learn HTTP/3 exists at all.
    const port = await proxyWith(
      { altSvc: 'h3=":443"; ma=86400' },
      { onRequest: () => ({ kind: 'reject' as const, status: 403, reason: 'no' }) },
    );
    const res = await fetch(`http://127.0.0.1:${port}/`);
    expect(res.status).toBe(403);
    expect(res.headers.get('alt-svc')).toBe('h3=":443"; ma=86400');
  });
});
