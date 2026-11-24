/**
 * The `forward` stage, JavaScript vs NATIVE — a differential suite.
 *
 * ⚠ The same requests go through two proxies over the same backend, one
 * forwarding from Node and one crossing the chunk bridge into Rust, and the
 * test compares what the BACKEND saw and what the CLIENT got. A property
 * that holds for one forwarder and not the other is a bug in the contract,
 * not a difference of runtime — an operator flipping `forwarder: 'native'`
 * must not be able to tell from the traffic.
 *
 * Runs only where the addon is present; the addon's own tests prove the Rust
 * half in isolation.
 */
import { createServer, request as httpReq, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { createServer as createHttpsServer } from 'node:https';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { TLSSocket } from 'node:tls';
import { afterEach, describe, expect, it } from 'vitest';

import { createProxyHandler } from '../src/proxy.js';
import { defaultHooks, next, respond, type Context, type ProxyHooks } from '../src/hooks.js';
import { nativeBindings, type NativeForwarder } from '../src/native.js';
import { setPrincipal } from '../src/auth/principal.js';
import type { ProxyConfig } from '../src/config.js';

const bindings = nativeBindings();
const hasForwarder = bindings?.NativeForwarder !== undefined;

let servers: Server[] = [];
afterEach(() => {
  for (const s of servers) s.close();
  servers = [];
});

async function listenOn(server: Server, host = '127.0.0.1'): Promise<number> {
  servers.push(server);
  await new Promise<void>((r) => server.listen(0, host, r));
  return (server.address() as { port: number }).port;
}

/**
 * ⚠ ALL interfaces, because the backend is addressed as `localhost` — the
 * certificate's CN — and Node resolves that to `::1` first while hyper tries
 * both; a backend bound to 127.0.0.1 only makes the JavaScript forwarder
 * report the backend down (503) and the native one succeed, which is a
 * difference in the test rig, not the forwarders.
 */
const listenEverywhere = (server: Server) => listenOn(server, '::');

function getBody(res: IncomingMessage): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    res.on('data', (c: Buffer) => chunks.push(c));
    res.on('end', () => resolve(Buffer.concat(chunks)));
    res.on('error', reject);
  });
}

interface Seen {
  method: string; url: string; body: string;
  headers: Record<string, string | string[] | undefined>;
  ended: 'complete' | 'aborted';
}

/** An echo backend that also records how each request ENDED. */
function echoBackend(seen: Seen[]): Server {
  return createServer((req: IncomingMessage, res: ServerResponse) => {
    if (req.url === '/slow') {
      res.writeHead(200, { 'content-type': 'text/plain' });
      let n = 0;
      const timer = setInterval(() => {
        res.write(`tick${n++}\n`);
        if (n === 3) { clearInterval(timer); res.end('done'); }
      }, 60);
      return;
    }
    const chunks: Buffer[] = [];
    let ended: Seen['ended'] = 'complete';
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('aborted', () => { ended = 'aborted'; });
    req.on('error', () => { ended = 'aborted'; });
    req.on('close', () => {
      if (ended === 'aborted') seen.push({ method: req.method ?? '', url: req.url ?? '', body: Buffer.concat(chunks).toString(), headers: req.headers, ended });
    });
    req.on('end', () => {
      const record: Seen = { method: req.method ?? '', url: req.url ?? '', body: Buffer.concat(chunks).toString(), headers: req.headers, ended };
      seen.push(record);
      res.writeHead(200, { 'content-type': 'application/json', 'x-backend': 'echo' });
      res.end(JSON.stringify(record));
    });
  });
}

/** The headers a client cannot tell the two forwarders apart by. */
const COMPARED = ['host', 'forwarded', 'x-forwarded-for', 'x-forwarded-proto', 'x-forwarded-host', 'proxy-principal-id', 'x-custom', 'content-length'];
function comparable(headers: Seen['headers']): Record<string, string | string[] | undefined> {
  // The two proxies listen on different ports, and `host=` faithfully records
  // which one the client addressed — the one legitimate difference.
  const anyPort = (value: string | string[] | undefined) =>
    typeof value === 'string' ? value.replace(/127\.0\.0\.1:\d+/g, '127.0.0.1:<proxy>') : value;
  return Object.fromEntries(COMPARED.map((name) => [name, name === 'host' ? headers[name] : anyPort(headers[name])]));
}

interface Pair { js: number; native: number; backendPort: number; other: number; seen: Seen[]; otherSeen: Seen[] }

async function pair(hooks: Partial<ProxyHooks> = {}, extra: Partial<ProxyConfig> = {}): Promise<Pair> {
  const seen: Seen[] = [];
  const otherSeen: Seen[] = [];
  const backendPort = await listenOn(echoBackend(seen));
  const other = await listenOn(echoBackend(otherSeen));
  const config: ProxyConfig = {
    port: 0,
    backends: { default: `http://127.0.0.1:${backendPort}`, other: `http://127.0.0.1:${other}` },
    stripPrefix: '',
    ...extra,
  };
  const forwarder: NativeForwarder = bindings!.NativeForwarder!.create({
    backends: JSON.stringify(config.backends),
    forwarded: config.forwarded,
    principalHeader: config.principalHeader?.name,
    claimsHeader: config.principalHeader?.claimsName,
  });
  const merged: ProxyHooks = { ...defaultHooks, ...hooks };
  const authorize = async (req: IncomingMessage) => {
    if (req.headers['x-as'] !== undefined) {
      setPrincipal(req, { id: String(req.headers['x-as']), claims: { sub: String(req.headers['x-as']) } });
    }
    return true;
  };
  const jsHandler = createProxyHandler(config, merged, authorize);
  const nativeHandler = createProxyHandler(config, merged, authorize, undefined, () => forwarder);
  const wrap = (handler: typeof jsHandler) => createServer((req, res) => {
    handler(req, res).catch(() => { if (!res.headersSent) { res.writeHead(500); res.end(); } });
  });
  return { js: await listenOn(wrap(jsHandler)), native: await listenOn(wrap(nativeHandler)), backendPort, other, seen, otherSeen };
}

async function send(
  port: number,
  opts: { method?: string; path?: string; headers?: Record<string, string>; body?: string },
): Promise<{ status: number; headers: Record<string, string | string[] | undefined>; body: string }> {
  return new Promise((resolve, reject) => {
    const req = httpReq({ hostname: '127.0.0.1', port, path: opts.path ?? '/', method: opts.method ?? 'GET', headers: opts.headers }, (res) => {
      getBody(res).then((body) => resolve({ status: res.statusCode ?? 0, headers: res.headers, body: body.toString() }), reject);
    });
    req.on('error', reject);
    if (opts.body !== undefined) req.write(opts.body);
    req.end();
  });
}

describe.runIf(hasForwarder)('the forward stage — JavaScript vs native', () => {
  it('a GET reaches the backend and comes back the SAME way', async () => {
    const p = await pair();
    const js = await send(p.js, { path: '/hello?x=1', headers: { 'x-custom': 'yes' } });
    const nat = await send(p.native, { path: '/hello?x=1', headers: { 'x-custom': 'yes' } });
    expect(nat.status).toBe(js.status);
    expect(nat.headers['x-backend']).toBe('echo');
    expect(p.seen).toHaveLength(2);
    expect(p.seen[1].url).toBe(p.seen[0].url);
    expect(comparable(p.seen[1].headers)).toEqual(comparable(p.seen[0].headers));
    // Neither forwarder invents body framing for a bodiless request — for a
    // GET, and for a method hyper does not special-case.
    expect(p.seen.map((s) => s.headers['transfer-encoding'])).toEqual([undefined, undefined]);
    await send(p.js, { method: 'DELETE', path: '/thing' });
    await send(p.native, { method: 'DELETE', path: '/thing' });
    expect(p.seen.slice(2).map((s) => [s.headers['transfer-encoding'], s.headers['content-length']]))
      .toEqual([[undefined, undefined], [undefined, undefined]]);
    expect(p.seen[0].headers['x-forwarded-for']).toBeDefined();
  });

  it('a POST body is PIPED through both, with its declared length', async () => {
    const p = await pair();
    await send(p.js, { method: 'POST', path: '/data', headers: { 'content-length': '9' }, body: 'payload-1' });
    await send(p.native, { method: 'POST', path: '/data', headers: { 'content-length': '9' }, body: 'payload-1' });
    expect(p.seen.map((s) => s.body)).toEqual(['payload-1', 'payload-1']);
    expect(p.seen.map((s) => s.headers['content-length'])).toEqual(['9', '9']);
  });

  it('⚠ a forged principal header is REPLACED by the verified identity — in both', async () => {
    const p = await pair();
    for (const port of [p.js, p.native]) {
      await send(port, { path: '/who', headers: { 'x-as': 'alice', 'proxy-principal-id': 'FORGED' } });
    }
    expect(p.seen.map((s) => s.headers['proxy-principal-id'])).toEqual(['alice', 'alice']);
  });

  it('⚠ the verified CLAIMS are asserted, and a forged claims header replaced — in both', async () => {
    const p = await pair({}, { principalHeader: { claimsName: 'proxy-principal-claims' } });
    for (const port of [p.js, p.native]) {
      await send(port, { path: '/who', headers: { 'x-as': 'alice', 'proxy-principal-claims': 'FORGED' } });
    }
    expect(p.seen.map((s) => s.headers['proxy-principal-claims'])).toEqual(['{"sub":"alice"}', '{"sub":"alice"}']);
    // And stripped when nobody authenticated.
    for (const port of [p.js, p.native]) {
      await send(port, { path: '/who', headers: { 'proxy-principal-claims': 'FORGED' } });
    }
    expect(p.seen.slice(2).map((s) => s.headers['proxy-principal-claims'])).toEqual([undefined, undefined]);
  });

  it('⚠ a forged principal header is STRIPPED when nobody authenticated — in both', async () => {
    const p = await pair();
    for (const port of [p.js, p.native]) {
      await send(port, { path: '/who', headers: { 'proxy-principal-id': 'FORGED' } });
    }
    expect(p.seen.map((s) => s.headers['proxy-principal-id'])).toEqual([undefined, undefined]);
  });

  it('a hook that REPLACES the body sends the replacement with the RIGHT length — in both', async () => {
    const p = await pair({
      onRequest: async (ctx: Context) => { await ctx.body(); ctx.setBody(Buffer.from('replaced!!!')); return next; },
    });
    await send(p.js, { method: 'POST', path: '/data', body: 'orig' });
    await send(p.native, { method: 'POST', path: '/data', body: 'orig' });
    expect(p.seen.map((s) => s.body)).toEqual(['replaced!!!', 'replaced!!!']);
    expect(p.seen.map((s) => s.headers['content-length'])).toEqual(['11', '11']);
  });

  it('a hook that picks ANOTHER backend is honoured — in both', async () => {
    const p = await pair({ onRequest: (ctx: Context) => { ctx.backend = 'other'; return next; } });
    await send(p.js, { path: '/x' });
    await send(p.native, { path: '/x' });
    expect(p.seen).toHaveLength(0);
    expect(p.otherSeen).toHaveLength(2);
  });

  it('a hook that answers directly never reaches either forwarder', async () => {
    const p = await pair({ onRequest: () => respond(204, Buffer.alloc(0)) });
    expect((await send(p.js, { path: '/x' })).status).toBe(204);
    expect((await send(p.native, { path: '/x' })).status).toBe(204);
    expect(p.seen).toHaveLength(0);
  });

  it('⚠ a DEAD backend is 503 with Retry-After and a class — in both', async () => {
    const placeholder = createServer(() => {});
    const dead = await listenOn(placeholder);
    await new Promise<void>((r) => placeholder.close(() => r()));
    const config: ProxyConfig = { port: 0, backends: { default: `http://127.0.0.1:${dead}` }, stripPrefix: '' };
    const forwarder = bindings!.NativeForwarder!.create({ backends: JSON.stringify(config.backends) });
    const js = createProxyHandler(config, defaultHooks);
    const native = createProxyHandler(config, defaultHooks, undefined, undefined, () => forwarder);
    const jsPort = await listenOn(createServer((req, res) => { js(req, res).catch(() => res.end()); }));
    const nativePort = await listenOn(createServer((req, res) => { native(req, res).catch(() => res.end()); }));

    const a = await send(jsPort, { path: '/x' });
    const b = await send(nativePort, { path: '/x' });
    expect([a.status, b.status]).toEqual([503, 503]);
    expect([a.headers['retry-after'], b.headers['retry-after']]).toEqual(['5', '5']);
    expect(JSON.parse(a.body).class).toBe('unavailable');
    expect(JSON.parse(b.body).class).toBe('unavailable');
  });

  it('⚠ the native forwarder RETRIES a buffered idempotent request once, and never a POST or a stream', async () => {
    // Same policy as the JavaScript forwarder (`retry.ts`), mirrored in
    // `gatecast-core/src/retry.rs`. Only observable through the count: a loop that
    // never retries and one that retries once both answer 503.
    const placeholder = createServer(() => {});
    const dead = await listenOn(placeholder);
    await new Promise<void>((r) => placeholder.close(() => r()));
    const config: ProxyConfig = { port: 0, backends: { default: `http://127.0.0.1:${dead}` }, stripPrefix: '' };
    const forwarder = bindings!.NativeForwarder!.create({ backends: JSON.stringify(config.backends) });
    const buffered = createProxyHandler(
      config, { ...defaultHooks, onRequest: async (ctx: Context) => { await ctx.body(); return next; } },
      undefined, undefined, () => forwarder,
    );
    const streamed = createProxyHandler(config, defaultHooks, undefined, undefined, () => forwarder);
    const bufferedPort = await listenOn(createServer((req, res) => { buffered(req, res).catch(() => res.end()); }));
    const streamedPort = await listenOn(createServer((req, res) => { streamed(req, res).catch(() => res.end()); }));

    let before = forwarder.retries;
    expect((await send(bufferedPort, { path: '/x' })).status).toBe(503);
    expect(forwarder.retries - before).toBe(1);

    before = forwarder.retries;
    expect((await send(bufferedPort, { method: 'POST', path: '/x', body: 'x' })).status).toBe(503);
    expect(forwarder.retries - before).toBe(0);

    before = forwarder.retries;
    expect((await send(streamedPort, { path: '/x' })).status).toBe(503);
    expect(forwarder.retries - before).toBe(0);
  });

  it('⚠ a streaming response arrives PROGRESSIVELY through the native forwarder', async () => {
    // The pull-based Readable over the Rust pump: the first chunk must reach
    // the client before the backend has finished, or the bridge is buffering.
    const p = await pair();
    const firstAt = await new Promise<number>((resolve, reject) => {
      const t0 = Date.now();
      const req = httpReq({ hostname: '127.0.0.1', port: p.native, path: '/slow' }, (res) => {
        res.once('data', () => resolve(Date.now() - t0));
        res.on('error', reject);
        res.resume();
      });
      req.on('error', reject);
      req.end();
    });
    // Three ticks at 60ms: a buffered response could not arrive before ~180ms.
    expect(firstAt).toBeLessThan(150);
  });

  it('⚠ a streaming request is PIPED through the native forwarder, not buffered first', async () => {
    // As in proxy.test.ts: the client holds the request open until the
    // backend has SEEN the first chunk. A forwarder that buffers deadlocks
    // and the bounded wait fails instead of hanging.
    let firstChunkSeen: () => void = () => {};
    const backendSawFirstChunk = new Promise<void>((resolve) => { firstChunkSeen = resolve; });
    const backend = createServer((req, res) => {
      req.once('data', () => firstChunkSeen());
      getBody(req).then((body) => { res.writeHead(200); res.end(body); });
    });
    const backendPort = await listenOn(backend);
    const config: ProxyConfig = { port: 0, backends: { default: `http://127.0.0.1:${backendPort}` }, stripPrefix: '' };
    const forwarder = bindings!.NativeForwarder!.create({ backends: JSON.stringify(config.backends) });
    const native = createProxyHandler(config, defaultHooks, undefined, undefined, () => forwarder);
    const port = await listenOn(createServer((req, res) => { native(req, res).catch(() => res.end()); }));

    const response = new Promise<string>((resolve, reject) => {
      const req = httpReq({ hostname: '127.0.0.1', port, path: '/stream', method: 'POST' }, (res) => {
        getBody(res).then((b) => resolve(b.toString()), reject);
      });
      req.on('error', reject);
      req.write('first,');
      backendSawFirstChunk.then(() => req.end('second'));
    });
    const timeout = new Promise<never>((_, reject) => {
      setTimeout(() => reject(new Error('backend never saw the first chunk: the request was buffered')), 2000).unref();
    });
    await Promise.race([backendSawFirstChunk, timeout]);
    expect(await response).toBe('first,second');
  });

  it('⚠ a client that hangs up mid-upload does NOT leave the backend a complete body', async () => {
    // The abort path: the upload must FAIL upstream, not finish short.
    //
    // ⚠ CHUNKED, deliberately — no Content-Length. With a declared length the
    // upstream request fails on the mismatch whatever the bridge does, and a
    // mutant that turned `abort` into `finish` passed. A chunked body that
    // merely STOPS is a complete body, which is exactly the hazard.
    const p = await pair();
    await new Promise<void>((resolve) => {
      const req = httpReq({ hostname: '127.0.0.1', port: p.native, path: '/upload', method: 'POST' });
      req.on('error', () => resolve());
      req.on('close', () => resolve());
      req.write('only-part');
      setTimeout(() => req.destroy(), 50);
    });
    // Give the abort time to propagate to the backend.
    await new Promise((r) => setTimeout(r, 200));
    expect(p.seen.map((s) => s.ended)).toEqual(['aborted']);
  });
});

/** A throwaway CA with one leaf, via openssl — as `client-cert.test.ts` does. */
function chain(): { ca: string; leaf: string; leafKey: string } {
  const dir = mkdtempSync(join(tmpdir(), 'dp-nf-'));
  const p = (n: string) => join(dir, n);
  const run = (args: string[]) => execFileSync('openssl', args, { stdio: 'ignore' });
  run(['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', p('ca.key'), '-out', p('ca.pem'),
    '-days', '1', '-subj', '/CN=dp-ca', '-addext', 'basicConstraints=critical,CA:TRUE']);
  run(['req', '-newkey', 'rsa:2048', '-nodes', '-keyout', p('leaf.key'), '-out', p('leaf.csr'),
    '-subj', '/CN=localhost']);
  // ⚠ With a SAN. rustls (like every modern verifier) matches names against
  // subjectAltName only; Node still falls back to the CN. A CN-only leaf is
  // accepted by the JavaScript forwarder and refused by the native one — a
  // difference in the certificate, not the forwarders.
  writeFileSync(p('san.cnf'), 'subjectAltName=DNS:localhost\n');
  run(['x509', '-req', '-in', p('leaf.csr'), '-CA', p('ca.pem'), '-CAkey', p('ca.key'),
    '-CAcreateserial', '-out', p('leaf.pem'), '-days', '1', '-extfile', p('san.cnf')]);
  return { ca: readFileSync(p('ca.pem'), 'utf8'), leaf: readFileSync(p('leaf.pem'), 'utf8'), leafKey: readFileSync(p('leaf.key'), 'utf8') };
}

describe.runIf(hasForwarder)('upstream mTLS — the same certificate from either forwarder', () => {
  it('⚠ a backend that REQUIRES a client certificate is reachable natively and from JavaScript', async () => {
    const ca = chain();
    const backend = createHttpsServer(
      { cert: ca.leaf, key: ca.leafKey, ca: ca.ca, requestCert: true, rejectUnauthorized: true },
      (req, res) => {
        const peer = (req.socket as TLSSocket).getPeerCertificate();
        res.writeHead(200);
        res.end(`saw ${String((peer.subject as { CN?: string })?.CN ?? 'nobody')}`);
      },
    );
    const backendPort = await listenEverywhere(backend);
    const config: ProxyConfig = {
      port: 0,
      backends: { default: `https://localhost:${backendPort}` },
      stripPrefix: '',
      upstreamTls: { clientCert: { cert: ca.leaf, key: ca.leafKey, ca: ca.ca } },
    };
    const forwarder = bindings!.NativeForwarder!.create({
      backends: JSON.stringify(config.backends),
      upstreamCaPem: ca.ca,
      upstreamClientCertPem: ca.leaf,
      upstreamClientKeyPem: ca.leafKey,
    });
    const js = createProxyHandler(config, defaultHooks);
    const native = createProxyHandler(config, defaultHooks, undefined, undefined, () => forwarder);
    const jsPort = await listenOn(createServer((req, res) => { js(req, res).catch(() => res.end()); }));
    const nativePort = await listenOn(createServer((req, res) => { native(req, res).catch(() => res.end()); }));

    const a = await send(jsPort, { path: '/x' });
    const b = await send(nativePort, { path: '/x' });
    expect([a.status, a.body]).toEqual([200, 'saw localhost']);
    expect([b.status, b.body]).toEqual([200, 'saw localhost']);
  });

  it('⚠ without the certificate the backend refuses BOTH the same way', async () => {
    const ca = chain();
    const backend = createHttpsServer(
      { cert: ca.leaf, key: ca.leafKey, ca: ca.ca, requestCert: true, rejectUnauthorized: true },
      (_req, res) => { res.writeHead(200); res.end('should not happen'); },
    );
    const backendPort = await listenEverywhere(backend);
    const config: ProxyConfig = {
      port: 0,
      backends: { default: `https://localhost:${backendPort}` },
      stripPrefix: '',
      upstreamTls: { clientCert: { cert: ca.leaf, key: ca.leafKey, ca: ca.ca } },
    };
    // Trusts the CA, presents nothing.
    const forwarder = bindings!.NativeForwarder!.create({ backends: JSON.stringify(config.backends), upstreamCaPem: ca.ca });
    const js = createProxyHandler({ ...config, upstreamTls: undefined }, defaultHooks);
    const native = createProxyHandler(config, defaultHooks, undefined, undefined, () => forwarder);
    const jsPort = await listenOn(createServer((req, res) => { js(req, res).catch(() => res.end()); }));
    const nativePort = await listenOn(createServer((req, res) => { native(req, res).catch(() => res.end()); }));

    const a = await send(jsPort, { path: '/x' });
    const b = await send(nativePort, { path: '/x' });
    expect(a.status).not.toBe(200);
    expect(b.status).not.toBe(200);
  });
});

describe.runIf(hasForwarder)('upstream TLS failures are classified the SAME way', () => {
  it('⚠ an UNTRUSTED backend certificate is 502 class "tls" from both — not "the backend is down"', async () => {
    // The incident a certificate rotation causes. A 503/unavailable here would
    // send a caller into retries against a backend that is up and refusing.
    const trusted = chain();
    const rogue = chain();
    const backend = createHttpsServer({ cert: rogue.leaf, key: rogue.leafKey }, (_req, res) => { res.writeHead(200); res.end('trusted?'); });
    const backendPort = await listenEverywhere(backend);
    const config: ProxyConfig = {
      port: 0,
      backends: { default: `https://localhost:${backendPort}` },
      stripPrefix: '',
      upstreamTls: { clientCert: { cert: trusted.leaf, key: trusted.leafKey, ca: trusted.ca } },
    };
    const forwarder = bindings!.NativeForwarder!.create({ backends: JSON.stringify(config.backends), upstreamCaPem: trusted.ca });
    const js = createProxyHandler(config, defaultHooks);
    const native = createProxyHandler(config, defaultHooks, undefined, undefined, () => forwarder);
    const jsPort = await listenOn(createServer((req, res) => { js(req, res).catch(() => res.end()); }));
    const nativePort = await listenOn(createServer((req, res) => { native(req, res).catch(() => res.end()); }));

    const a = await send(jsPort, { path: '/x' });
    const b = await send(nativePort, { path: '/x' });
    expect([a.status, JSON.parse(a.body).class]).toEqual([502, 'tls']);
    expect([b.status, JSON.parse(b.body).class]).toEqual([502, 'tls']);
    expect(a.headers['retry-after']).toBeUndefined();
    expect(b.headers['retry-after']).toBeUndefined();
  });
});

describe.skipIf(hasForwarder)('the native forwarder (addon absent)', () => {
  it('is skipped here — the addon is not built on this host', () => {
    expect(hasForwarder).toBe(false);
  });
});
