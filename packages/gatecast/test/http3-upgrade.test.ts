/**
 * The forwarder upgrading a discovered backend to HTTP/3.
 *
 * ⚠ The client is faked here on purpose. What needs proving is the DECISION —
 * when the proxy switches, what it sends, and what it does when the QUIC path
 * breaks. The real client is proven against a real listener in
 * `gatecast-http3/tests/client.rs`; duplicating that here would test quinn twice and
 * the decision zero times.
 */
import { createServer, type Server } from 'node:http';
import { afterEach, describe, expect, it } from 'vitest';

import { createProxyHandler } from '../src/proxy.js';
import { defaultHooks, next } from '../src/hooks.js';
import { UpstreamAltSvc } from '../src/alt-svc.js';

let servers: Server[] = [];
afterEach(() => {
  for (const s of servers) s.close();
  servers = [];
});

const listenOn = async (server: Server): Promise<number> => {
  servers.push(server);
  await new Promise<void>((r) => server.listen(0, r));
  return (server.address() as { port: number }).port;
};

interface Seen {
  authority: string; method: string; url: string;
  headers: Record<string, string>; body: string | null;
}

function fakeClient(seen: Seen[], behaviour: 'ok' | 'throw' = 'ok') {
  return {
    async request(authority: string, method: string, url: string,
      headers: Record<string, string>, body: Buffer | null) {
      seen.push({ authority, method, url, headers, body: body ? body.toString() : null });
      if (behaviour === 'throw') throw new Error('quic is having a day');
      return { status: 200, headers: { 'content-type': 'text/plain' }, body: Buffer.from('via h3') };
    },
  };
}

async function proxy(opts: {
  known: UpstreamAltSvc;
  client?: ReturnType<typeof fakeClient>;
  onBackend?: (body: string) => void;
}) {
  const backend = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', (chunk: Buffer) => chunks.push(chunk));
    req.on('end', () => {
      opts.onBackend?.(Buffer.concat(chunks).toString());
      res.writeHead(200, { 'content-type': 'text/plain' });
      res.end('via tcp');
    });
  });
  const backendPort = await listenOn(backend);
  const handler = createProxyHandler(
    {
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      stripPrefix: '',
      upstreamAltSvc: opts.known,
      http3Client: opts.client,
    },
    { ...defaultHooks, onRequest: () => next } as never,
  );
  const server = createServer((req, res) => {
    handler(req, res).catch(() => { if (!res.headersSent) { res.writeHead(500); res.end(); } });
  });
  return listenOn(server);
}

describe('the HTTP/3 upgrade', () => {
  it('stays on HTTP/1.1 when nothing was discovered', async () => {
    const seen: Seen[] = [];
    let backendHits = 0;
    const port = await proxy({
      known: new UpstreamAltSvc(),
      client: fakeClient(seen),
      onBackend: () => { backendHits += 1; },
    });

    const res = await fetch(`http://127.0.0.1:${port}/x`);
    expect(await res.text()).toBe('via tcp');
    // ⚠ The default has to be "unchanged". A client that exists is not a
    // reason to use it — only a discovery is.
    expect(seen).toHaveLength(0);
    expect(backendHits).toBe(1);
  });

  it('upgrades a backend that advertised HTTP/3', async () => {
    const seen: Seen[] = [];
    const known = new UpstreamAltSvc();
    known.record('default', 'h3=":443"; ma=3600', Date.now());
    let backendHits = 0;
    const port = await proxy({ known, client: fakeClient(seen), onBackend: () => { backendHits += 1; } });

    const res = await fetch(`http://127.0.0.1:${port}/upgraded`);
    expect(await res.text()).toBe('via h3');
    expect(seen).toHaveLength(1);
    // The TCP backend must NOT also be hit — a request forwarded twice is a
    // duplicate write as far as any non-idempotent upstream is concerned.
    expect(backendHits).toBe(0);
  });

  it('⚠ resolves a port-only advertisement against the backend host', async () => {
    // `h3=":443"` means "me, on 443" — RFC 7838's alt-authority may omit the
    // host. Passing it through verbatim would have the client resolve ":443"
    // as a hostname and fail every time.
    const seen: Seen[] = [];
    const known = new UpstreamAltSvc();
    known.record('default', 'h3=":8443"; ma=3600', Date.now());
    const port = await proxy({ known, client: fakeClient(seen) });

    await fetch(`http://127.0.0.1:${port}/x`);
    expect(seen[0].authority).toBe('127.0.0.1:8443');
  });

  it('carries method, path and body across', async () => {
    const seen: Seen[] = [];
    const known = new UpstreamAltSvc();
    known.record('default', 'h3=":443"; ma=3600', Date.now());
    const port = await proxy({ known, client: fakeClient(seen) });

    await fetch(`http://127.0.0.1:${port}/submit`, { method: 'POST', body: 'payload' });
    expect(seen[0].method).toBe('POST');
    expect(seen[0].url).toContain('/submit');
    expect(seen[0].body).toBe('payload');
  });

  it('⚠ FALLS BACK to HTTP/1.1 when the QUIC path fails', async () => {
    // The property that makes this upgrade safe to enable. A backend that
    // stopped serving h3, or a network that drops UDP, must not take the
    // request with it while a working TCP path sits right there.
    const seen: Seen[] = [];
    const known = new UpstreamAltSvc();
    known.record('default', 'h3=":443"; ma=3600', Date.now());
    let backendHits = 0;
    const port = await proxy({
      known,
      client: fakeClient(seen, 'throw'),
      onBackend: () => { backendHits += 1; },
    });

    const res = await fetch(`http://127.0.0.1:${port}/x`);
    expect(res.status).toBe(200);
    expect(await res.text()).toBe('via tcp');
    expect(seen).toHaveLength(1);
    expect(backendHits).toBe(1);
  });

  it('⚠ the fallback RESENDS the body the QUIC attempt consumed', async () => {
    // The QUIC client is unary, so the request body is read in full before
    // the attempt. When that attempt fails, the HTTP/1.1 fallback must send
    // the same bytes — reading the request stream directly here consumed it
    // without recording the read, and the fallback then PIPED an already
    // drained request. The backend got a POST with an empty body.
    const seen: Seen[] = [];
    const known = new UpstreamAltSvc();
    known.record('default', 'h3=":443"; ma=3600', Date.now());
    let backendGot: string | undefined;
    const port = await proxy({
      known,
      client: fakeClient(seen, 'throw'),
      onBackend: (body) => { backendGot = body; },
    });

    const res = await fetch(`http://127.0.0.1:${port}/submit`, { method: 'POST', body: 'payload' });
    expect(res.status).toBe(200);
    expect(seen[0].body).toBe('payload');
    expect(backendGot).toBe('payload');
  });

  it('⚠ stops trying after a failure, rather than paying it every request', async () => {
    const seen: Seen[] = [];
    const known = new UpstreamAltSvc();
    known.record('default', 'h3=":443"; ma=3600', Date.now());
    const port = await proxy({ known, client: fakeClient(seen, 'throw') });

    await fetch(`http://127.0.0.1:${port}/a`);
    await fetch(`http://127.0.0.1:${port}/b`);
    await fetch(`http://127.0.0.1:${port}/c`);

    // Tried ONCE. Without the opt-out on failure every subsequent request pays
    // a QUIC connect timeout before falling back — turning a degraded path into
    // latency on every request to that backend.
    expect(seen).toHaveLength(1);
    expect(known.h3For('default', Date.now())).toBeUndefined();
  });

  it('does not upgrade when no client was built', async () => {
    // A host with no native addon: discovery still records, nothing upgrades.
    const known = new UpstreamAltSvc();
    known.record('default', 'h3=":443"; ma=3600', Date.now());
    const port = await proxy({ known });

    const res = await fetch(`http://127.0.0.1:${port}/x`);
    expect(await res.text()).toBe('via tcp');
    expect(known.h3For('default', Date.now())).toBe(':443');
  });
});
