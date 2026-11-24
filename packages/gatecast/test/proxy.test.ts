import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, request as httpReq, IncomingMessage, ServerResponse, Server } from 'node:http';
import { createProxyHandler, classifyUpstreamError } from '../src/proxy.js';
import { defaultHooks, ProxyHooks, Context, ProxyResponseContext, assertFlow, next, respond } from '../src/hooks.js';
import type { ProxyConfig } from '../src/config.js';

function getBody(res: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    res.on('data', (chunk: Buffer) => chunks.push(chunk));
    res.on('end', () => resolve(Buffer.concat(chunks).toString('utf-8')));
    res.on('error', reject);
  });
}

function httpRequest(
  port: number,
  opts: { method?: string; path?: string; headers?: Record<string, string>; body?: string },
): Promise<{ status: number; headers: Record<string, string>; body: string }> {
  return new Promise((resolve, reject) => {
    const req = httpReq(
      { hostname: '127.0.0.1', port, path: opts.path ?? '/', method: opts.method ?? 'GET', headers: opts.headers },
      async (res) => {
        const body = await getBody(res);
        resolve({
          status: res.statusCode ?? 0,
          headers: res.headers as Record<string, string>,
          body,
        });
      },
    );
    req.on('error', reject);
    if (opts.body) req.write(opts.body);
    req.end();
  });
}

function createEchoBackend(): Server {
  return createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const body = await getBody(req);
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ method: req.method, url: req.url, headers: req.headers, body: body || undefined }));
  });
}

async function listenOn(server: Server): Promise<number> {
  await new Promise<void>((resolve) => {
    server.listen(0, '127.0.0.1', () => resolve());
  });
  const addr = server.address();
  if (!addr || typeof addr === 'string') throw new Error('Failed to get server address');
  return addr.port;
}

function createProxyServer(config: ProxyConfig, hooks: ProxyHooks): Server {
  const handler = createProxyHandler(config, hooks);
  return createServer((req, res) => {
    handler(req, res).catch(() => {
      if (!res.headersSent) {
        res.writeHead(500);
        res.end();
      }
    });
  });
}

describe('gatecast', () => {
  let backend: Server;
  let proxy: Server;
  let proxyPort: number;

  async function setup(
    hooks: Partial<ProxyHooks> = {},
    configOverrides: Partial<ProxyConfig> = {},
  ): Promise<void> {
    backend = createEchoBackend();
    const backendPort = await listenOn(backend);

    const config: ProxyConfig = {
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      stripPrefix: '',
      ...configOverrides,
    };
    const mergedHooks: ProxyHooks = { ...defaultHooks, ...hooks };
    proxy = createProxyServer(config, mergedHooks);
    proxyPort = await listenOn(proxy);
  }

  async function teardown() {
    await new Promise<void>((resolve) => proxy?.close(() => resolve()));
    await new Promise<void>((resolve) => backend?.close(() => resolve()));
  }

  // ── Streaming (default — body() never called) ─────────────────────

  describe('streaming (body() not called)', () => {
    beforeAll(async () => {
      await setup();
    });

    afterAll(async () => {
      await teardown();
    });

    it('forwards GET requests', async () => {
      const res = await httpRequest(proxyPort, { path: '/hello' });
      expect(res.status).toBe(200);
      const json = JSON.parse(res.body);
      expect(json.method).toBe('GET');
      expect(json.url).toBe('/hello');
    });

    it('streams POST body to the backend', async () => {
      const payload = JSON.stringify({ key: 'value' });
      const res = await httpRequest(proxyPort, {
        method: 'POST',
        path: '/data',
        headers: { 'Content-Type': 'application/json' },
        body: payload,
      });
      expect(res.status).toBe(200);
      const json = JSON.parse(res.body);
      expect(json.method).toBe('POST');
      expect(json.url).toBe('/data');
      expect(json.body).toBe(payload);
    });

    it('forwards query parameters', async () => {
      const res = await httpRequest(proxyPort, { path: '/search?q=test&page=1' });
      expect(res.status).toBe(200);
      const json = JSON.parse(res.body);
      expect(json.url).toBe('/search?q=test&page=1');
    });
  });

  // ── Forwarded headers ────────────────────────────────────────────

  describe('forwarded headers', () => {
    afterAll(async () => {
      await teardown();
    });

    it('sets X-Forwarded-For from the client IP', async () => {
      await setup();
      const res = await httpRequest(proxyPort, { path: '/' });
      const json = JSON.parse(res.body);
      expect(json.headers['x-forwarded-for']).toBe('127.0.0.1');
    });

    it('appends to existing X-Forwarded-For header', async () => {
      await teardown();
      await setup();
      const res = await httpRequest(proxyPort, {
        path: '/',
        headers: { 'x-forwarded-for': '203.0.113.50' },
      });
      const json = JSON.parse(res.body);
      expect(json.headers['x-forwarded-for']).toBe('203.0.113.50, 127.0.0.1');
    });

    it('sets X-Forwarded-Proto to http for plain connections', async () => {
      await teardown();
      await setup();
      const res = await httpRequest(proxyPort, { path: '/' });
      const json = JSON.parse(res.body);
      expect(json.headers['x-forwarded-proto']).toBe('http');
    });

    it('preserves existing X-Forwarded-Proto from upstream', async () => {
      await teardown();
      await setup();
      const res = await httpRequest(proxyPort, {
        path: '/',
        headers: { 'x-forwarded-proto': 'https' },
      });
      const json = JSON.parse(res.body);
      expect(json.headers['x-forwarded-proto']).toBe('https');
    });
  });

  // ── onAuthorize ───────────────────────────────────────────────────

  describe('onAuthorize hook', () => {
    afterAll(async () => {
      await teardown();
    });

    it('rejects requests when onAuthorize returns false', async () => {
      await setup({ onAuthorize: () => false });
      const res = await httpRequest(proxyPort, { path: '/secret' });
      expect(res.status).toBe(403);
      expect(JSON.parse(res.body).error).toBe('Forbidden');
    });
  });

  describe('onAuthorize hook with custom error', () => {
    afterAll(async () => {
      await teardown();
    });

    it('rejects with custom status when onAuthorize throws', async () => {
      await setup({
        onAuthorize: () => {
          const err = new Error('Unauthorized') as Error & { statusCode: number };
          err.statusCode = 401;
          throw err;
        },
      });
      const res = await httpRequest(proxyPort, { path: '/secret' });
      expect(res.status).toBe(401);
      expect(JSON.parse(res.body).error).toBe('Unauthorized');
    });
  });

  // ── onRequest — streaming (no body() call) ────────────────────────

  describe('onRequest hook (streaming)', () => {
    afterAll(async () => {
      await teardown();
    });

    it('modifies path and headers without touching body', async () => {
      await setup({
        onRequest: (req: Context) => {
          req.path = '/modified-path';
          req.headers['x-custom'] = 'injected';
          return next;
        },
      });

      const res = await httpRequest(proxyPort, { path: '/original-path' });
      expect(res.status).toBe(200);
      const json = JSON.parse(res.body);
      expect(json.url).toBe('/modified-path');
      expect(json.headers['x-custom']).toBe('injected');
    });

    it('still streams the body when hook returns void', async () => {
      await teardown();
      await setup({ onRequest: () => next });

      const payload = 'streamed-body';
      const res = await httpRequest(proxyPort, { method: 'POST', path: '/', body: payload });
      expect(res.status).toBe(200);
      const json = JSON.parse(res.body);
      expect(json.body).toBe(payload);
    });
  });

  // ── onRequest — buffered (body() called) ──────────────────────────

  describe('onRequest hook (body() called)', () => {
    afterAll(async () => {
      await teardown();
    });

    it('buffers and returns the request body when body() is called', async () => {
      let captured: string | undefined;
      await setup({
        onRequest: async (req: Context) => {
          const buf = await req.body();
          captured = buf.toString();
          return next;
        },
      });

      const payload = 'inspect-me';
      const res = await httpRequest(proxyPort, { method: 'POST', path: '/', body: payload });
      expect(res.status).toBe(200);
      expect(captured).toBe(payload);
      // Original body should still be forwarded
      const json = JSON.parse(res.body);
      expect(json.body).toBe(payload);
    });

    it('replaces the request body when setBody is called', async () => {
      await teardown();
      await setup({
        onRequest: async (req: Context) => {
          await req.body();
          req.setBody(Buffer.from('replaced'));
          return next;
        },
      });

      const res = await httpRequest(proxyPort, { method: 'POST', path: '/data', body: 'original' });
      expect(res.status).toBe(200);
      const json = JSON.parse(res.body);
      expect(json.body).toBe('replaced');
    });
  });

  // ── onResponse — streaming (no body() call) ───────────────────────

  describe('onResponse hook (streaming)', () => {
    afterAll(async () => {
      await teardown();
    });

    it('modifies status and headers while body streams through', async () => {
      await setup({
        onResponse: (res: ProxyResponseContext) => ({
          statusCode: 201,
          headers: { ...res.headers, 'x-proxy': 'modified' },
        }),
      });

      const res = await httpRequest(proxyPort, { path: '/anything' });
      expect(res.status).toBe(201);
      expect(res.headers['x-proxy']).toBe('modified');
      const json = JSON.parse(res.body);
      expect(json.url).toBe('/anything');
    });
  });

  // ── onResponse — buffered (body() called) ─────────────────────────

  describe('onResponse hook (body() called)', () => {
    afterAll(async () => {
      await teardown();
    });

    it('buffers and returns the response body when body() is called', async () => {
      let captured: string | undefined;
      await setup({
        onResponse: async (res: ProxyResponseContext) => {
          const buf = await res.body();
          captured = buf.toString();
        },
      });

      const res = await httpRequest(proxyPort, { path: '/peek' });
      expect(res.status).toBe(200);
      expect(captured).toBeDefined();
      const json = JSON.parse(captured!);
      expect(json.url).toBe('/peek');
    });

    it('replaces the response body when result.body is returned', async () => {
      await teardown();
      await setup({
        onResponse: async (res: ProxyResponseContext) => {
          await res.body();
          return {
            statusCode: 201,
            headers: { ...res.headers, 'x-proxy': 'modified' },
            body: Buffer.from(JSON.stringify({ modified: true })),
          };
        },
      });

      const res = await httpRequest(proxyPort, { path: '/anything' });
      expect(res.status).toBe(201);
      expect(res.headers['x-proxy']).toBe('modified');
      expect(JSON.parse(res.body).modified).toBe(true);
    });
  });

  // ── onRequest — direct response (short-circuit) ───────────────────

  describe('onRequest direct response (short-circuit)', () => {
    afterAll(async () => {
      await teardown();
    });

    it('returns a direct response with string body', async () => {
      await setup({
        onRequest: (req: Context) =>
          req.path === '/health' ? respond(200, Buffer.from('ok')) : next,
      });

      const res = await httpRequest(proxyPort, { path: '/health' });
      expect(res.status).toBe(200);
      expect(res.body).toBe('ok');
    });

    it('returns a direct response with JSON body and headers', async () => {
      await teardown();
      await setup({
        onRequest: () =>
          respond(403, Buffer.from(JSON.stringify({ error: 'nope' })), {
            'content-type': 'application/json',
          }),
      });

      const res = await httpRequest(proxyPort, { path: '/anything' });
      expect(res.status).toBe(403);
      expect(JSON.parse(res.body)).toEqual({ error: 'nope' });
    });

    it('returns a direct response with Buffer body', async () => {
      await teardown();
      await setup({
        onRequest: () =>
          respond(200, Buffer.from([0x01, 0x02, 0x03]), {
            'content-type': 'application/octet-stream',
          }),
      });

      const res = await httpRequest(proxyPort, { path: '/' });
      expect(res.status).toBe(200);
    });

    it('does not call the backend when short-circuiting', async () => {
      await teardown();
      let backendHit = false;
      backend = createServer((_req, res) => {
        backendHit = true;
        res.writeHead(200);
        res.end();
      });
      const backendPort = await listenOn(backend);

      const config: ProxyConfig = {
        port: 0,
        backends: { default: `http://127.0.0.1:${backendPort}` },
        stripPrefix: '',
      };
      const hooks: ProxyHooks = {
        ...defaultHooks,
        onRequest: () => respond(204, Buffer.alloc(0)),
      };
      proxy = createProxyServer(config, hooks);
      proxyPort = await listenOn(proxy);

      const res = await httpRequest(proxyPort, { path: '/' });
      expect(res.status).toBe(204);
      expect(backendHit).toBe(false);
    });

    it('still proxies to backend when onRequest returns modifications', async () => {
      await teardown();
      await setup({
        onRequest: (req: Context) => {
          req.path = '/rewritten';
          req.headers['x-injected'] = 'yes';
          return next;
        },
      });

      const res = await httpRequest(proxyPort, { path: '/original' });
      expect(res.status).toBe(200);
      const json = JSON.parse(res.body);
      expect(json.url).toBe('/rewritten');
      expect(json.headers['x-injected']).toBe('yes');
    });
  });

  // ── assertFlow — what replaced the isDirectResponse guard ─────────

  describe('assertFlow', () => {
    it('accepts every Flow', () => {
      expect(assertFlow(next, 'r')).toBe(next);
      expect(assertFlow(respond(200, Buffer.from('ok')), 'r').kind).toBe('respond');
      expect(assertFlow({ kind: 'reject', status: 403, reason: 'no' }, 'r').kind).toBe('reject');
    });

    it('REFUSES a pre-3.0.0 direct response instead of guessing', () => {
      // ⚠ The whole reason this replaced `isDirectResponse`. The old guard
      // answered true/false; a false meant "carry on". So a hook still written
      // in the old shape would have its short circuit read as a pass-through
      // and its request FORWARDED UPSTREAM — a CORS preflight meant to be
      // answered locally would reach the backend instead.
      expect(() => assertFlow({ statusCode: 200, body: 'ok' }, 'metrics'))
        .toThrow(/pre-3\.0\.0 direct response/);
      // And it names the route, because the message is read by whoever has to
      // find which hook is wrong.
      expect(() => assertFlow({ statusCode: 200 }, 'metrics')).toThrow(/"metrics"/);
    });

    it('REFUSES the values that used to mean "carry on"', () => {
      // Returning nothing was how a hook passed through. It is now an error:
      // a hook that falls off the end of a `switch` was indistinguishable from
      // one that meant to continue, so the mistake could not be seen.
      for (const bad of [undefined, null, {}, { path: '/foo' }, { method: 'POST', headers: {} }, 'next', 42]) {
        expect(() => assertFlow(bad, 'r')).toThrow(/not a Flow/);
      }
    });
  });

  // ── Strip prefix ──────────────────────────────────────────────────

  describe('strip prefix', () => {
    afterAll(async () => {
      await teardown();
    });

    it('strips a configured prefix from the path', async () => {
      await setup({}, { stripPrefix: '/proxy' });

      const res = await httpRequest(proxyPort, { path: '/proxy/api/data' });
      expect(res.status).toBe(200);
      const json = JSON.parse(res.body);
      expect(json.url).toBe('/api/data');
    });
  });

  // ── Error handling ─────────────────────────────────────────────────

  describe('error handling', () => {
    afterAll(async () => {
      await teardown();
    });

    // 503, not 502: nothing was listening, so no backend ever answered. 502 is
    // reserved for "a backend replied badly". On a Kubernetes ClusterIP an
    // ECONNREFUSED specifically means the Service has zero ready endpoints.
    it('returns 503 + Retry-After when the backend is unreachable', async () => {
      const config: ProxyConfig = {
        port: 0,
        backends: { default: 'http://127.0.0.1:19999' },
        stripPrefix: '',
      };
      proxy = createProxyServer(config, defaultHooks);
      proxyPort = await listenOn(proxy);

      const res = await httpRequest(proxyPort, { path: '/' });
      expect(res.status).toBe(503);
      expect(res.headers['retry-after']).toBe('5');
      expect(JSON.parse(res.body).class).toBe('unavailable');
    });
  });
});

describe('upstream error classification', () => {
  it('maps ECONNREFUSED to 503 + retryable — a ClusterIP with no ready endpoints', () => {
    const c = classifyUpstreamError(Object.assign(new Error('connect ECONNREFUSED 10.100.65.214:9090'), { code: 'ECONNREFUSED' }));
    expect(c).toMatchObject({ errorClass: 'unavailable', statusCode: 503, retryable: true, code: 'ECONNREFUSED' });
  });

  it('maps DNS failures to 503 + retryable', () => {
    for (const code of ['ENOTFOUND', 'EAI_AGAIN']) {
      const c = classifyUpstreamError(Object.assign(new Error('x'), { code }));
      expect(c).toMatchObject({ errorClass: 'dns', statusCode: 503, retryable: true });
    }
  });

  it('maps timeouts to 504 and does NOT mark them retryable', () => {
    const c = classifyUpstreamError(Object.assign(new Error('x'), { code: 'ETIMEDOUT' }));
    // Retrying a hung backend piles load onto something already failing.
    expect(c).toMatchObject({ errorClass: 'timeout', statusCode: 504, retryable: false });
  });

  it('maps mid-stream resets to 502, not retryable (request may not be idempotent)', () => {
    for (const code of ['ECONNRESET', 'EPIPE']) {
      const c = classifyUpstreamError(Object.assign(new Error('x'), { code }));
      expect(c).toMatchObject({ errorClass: 'reset', statusCode: 502, retryable: false });
    }
  });

  it('falls back to 502/unknown for an error with no code', () => {
    expect(classifyUpstreamError(new Error('boom'))).toMatchObject({ errorClass: 'unknown', statusCode: 502, retryable: false });
    expect(classifyUpstreamError(undefined)).toMatchObject({ errorClass: 'unknown', statusCode: 502 });
  });
});

describe('the request path as a pipeline', () => {
  let proxy: Server;
  let backend: Server;
  const stop = async () => {
    await new Promise<void>((resolve) => proxy?.close(() => resolve()));
    await new Promise<void>((resolve) => backend?.close(() => resolve()));
  };
  afterAll(stop);

  it('⚠ PIPES a request body the hooks never read — it is not buffered first', async () => {
    // The point of the lazy body. Proven by TIMING rather than by inspecting
    // internals: the client sends one chunk and holds the request open until
    // the backend has SEEN that chunk. A forwarder that buffers cannot pass —
    // it waits for the client to finish, the client waits for the backend, and
    // the bounded wait below fails instead of hanging.
    let firstChunkSeen: () => void = () => {};
    const backendSawFirstChunk = new Promise<void>((resolve) => { firstChunkSeen = resolve; });
    backend = createServer((req, res) => {
      req.once('data', () => firstChunkSeen());
      getBody(req).then((body) => { res.writeHead(200); res.end(body); });
    });
    const backendPort = await listenOn(backend);
    proxy = createProxyServer(
      { port: 0, backends: { default: `http://127.0.0.1:${backendPort}` }, stripPrefix: '' },
      { ...defaultHooks },
    );
    const proxyPort = await listenOn(proxy);

    const response = new Promise<string>((resolve, reject) => {
      const req = httpReq(
        { hostname: '127.0.0.1', port: proxyPort, path: '/stream', method: 'POST' },
        (res) => { getBody(res).then(resolve, reject); },
      );
      req.on('error', reject);
      req.write('first,');
      backendSawFirstChunk.then(() => req.end('second'));
    });

    const timeout = new Promise<never>((_, reject) => {
      setTimeout(() => reject(new Error('backend never saw the first chunk: the request was buffered')), 2000).unref();
    });
    await Promise.race([backendSawFirstChunk, timeout]);
    expect(await response).toBe('first,second');
    await stop();
  });

  it('runs onResponse over a failure the FORWARDER produced, so a hook can decorate it', async () => {
    // A 503 for a backend that is down is still the response the caller gets.
    // A hook that adds headers to responses — CORS being the usual one — has
    // to see it, or a browser cannot even read the error.
    const placeholder = createServer(() => {});
    const deadPort = await listenOn(placeholder);
    await new Promise<void>((resolve) => placeholder.close(() => resolve()));
    backend = createServer(() => {});
    proxy = createProxyServer(
      { port: 0, backends: { default: `http://127.0.0.1:${deadPort}` }, stripPrefix: '' },
      {
        ...defaultHooks,
        onResponse: (res: ProxyResponseContext) => ({ headers: { ...res.headers, 'x-seen-by-hook': String(res.statusCode) } }),
      },
    );
    const proxyPort = await listenOn(proxy);

    const res = await httpRequest(proxyPort, { path: '/down' });
    expect(res.status).toBe(503);
    expect(res.headers['x-seen-by-hook']).toBe('503');
    expect(res.headers['retry-after']).toBeDefined();
    await stop();
  });

  it('does NOT run onResponse over a response its own onRequest produced', async () => {
    let onResponseRan = false;
    backend = createServer(() => {});
    const backendPort = await listenOn(backend);
    proxy = createProxyServer(
      { port: 0, backends: { default: `http://127.0.0.1:${backendPort}` }, stripPrefix: '' },
      {
        ...defaultHooks,
        onRequest: () => respond(204, Buffer.alloc(0)),
        onResponse: () => { onResponseRan = true; },
      },
    );
    const proxyPort = await listenOn(proxy);

    const res = await httpRequest(proxyPort, { path: '/direct' });
    expect(res.status).toBe(204);
    expect(onResponseRan).toBe(false);
  });
});
