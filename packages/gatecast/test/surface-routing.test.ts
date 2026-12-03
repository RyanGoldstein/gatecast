import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { lazyBody } from '../src/hooks.js';
import {
  createServer,
  request as httpReq,
  IncomingMessage,
  ServerResponse,
  Server,
} from 'node:http';
import { startServer } from '../src/server.js';
import { createConnection, removeConnection, generateSignature } from '../src/connections.js';
import { addSubscription } from '../src/topics.js';
import { defaultHooks } from '../src/hooks.js';
import { buildBrowserBundles } from '../src/browser-bundle.js';
import type { ResolvedRoute } from '../src/proxy.js';
import type { Context } from '../src/hooks.js';

// ── Helpers ──────────────────────────────────────────────────────────

function getBody(res: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    res.on('data', (chunk: Buffer) => chunks.push(chunk));
    res.on('end', () => resolve(Buffer.concat(chunks).toString('utf-8')));
    res.on('error', reject);
  });
}

function post(
  port: number,
  path: string,
  body: string,
  headers: Record<string, string> = {},
): Promise<{ statusCode: number; body: string }> {
  return new Promise((resolve, reject) => {
    const req = httpReq(
      {
        hostname: '127.0.0.1',
        port,
        path,
        method: 'POST',
        headers: { 'content-type': 'application/json', ...headers },
      },
      async (res) => {
        const text = await getBody(res);
        resolve({ statusCode: res.statusCode ?? 0, body: text });
      },
    );
    req.on('error', reject);
    req.write(body);
    req.end();
  });
}

function get(
  port: number,
  path: string,
  headers: Record<string, string> = {},
): Promise<{ statusCode: number; body: string; headers: IncomingMessage['headers'] }> {
  return new Promise((resolve, reject) => {
    httpReq(
      {
        hostname: '127.0.0.1',
        port,
        path,
        method: 'GET',
        headers,
      },
      async (res) => {
        const text = await getBody(res);
        resolve({ statusCode: res.statusCode ?? 0, body: text, headers: res.headers });
      },
    ).end();
  });
}

function createSSECollector(res: IncomingMessage) {
  const events: string[] = [];
  let buffer = '';
  const waiters: Array<{ count: number; resolve: (evts: string[]) => void }> = [];

  res.on('data', (chunk: Buffer) => {
    buffer += chunk.toString();
    const parts = buffer.split('\n\n');
    buffer = parts.pop()!;
    for (const part of parts) {
      const dataLine = part.split('\n').find((l) => l.startsWith('data: '));
      if (dataLine) {
        events.push(dataLine.slice(6));
        for (let i = waiters.length - 1; i >= 0; i--) {
          if (events.length >= waiters[i].count) {
            waiters[i].resolve(events.slice(0, waiters[i].count));
            waiters.splice(i, 1);
          }
        }
      }
    }
  });

  return {
    waitFor(count: number, timeoutMs = 2000): Promise<string[]> {
      if (events.length >= count) return Promise.resolve(events.slice(0, count));
      return new Promise((resolve) => {
        const timer = setTimeout(() => {
          const idx = waiters.findIndex((w) => w.resolve === resolve);
          if (idx >= 0) waiters.splice(idx, 1);
          resolve(events.slice(0, count));
        }, timeoutMs);
        waiters.push({
          count,
          resolve: (evts) => {
            clearTimeout(timer);
            resolve(evts);
          },
        });
      });
    },
    destroy() {
      res.destroy();
    },
  };
}

function openSSE(port: number, path: string): Promise<{
  collector: ReturnType<typeof createSSECollector>;
  res: IncomingMessage;
}> {
  return new Promise((resolve) => {
    httpReq(
      {
        hostname: '127.0.0.1',
        port,
        path,
        headers: { accept: 'text/event-stream' },
      },
      (res) => {
        resolve({ collector: createSSECollector(res), res });
      },
    ).end();
  });
}

const mockRoute: ResolvedRoute = { ...defaultHooks, backend: 'default' };
const mockReqCtx: Context = {
  method: 'GET',
  path: '/test',
  headers: {},
  backend: 'default',
  ...lazyBody(async () => Buffer.alloc(0)),
};

// ── Tests ────────────────────────────────────────────────────────────

describe('surfaces — custom shared prefix', () => {
  let backend: Server;
  let backendPort: number;
  let proxyServer: Server;
  let proxyPort: number;

  beforeAll(async () => {
    backend = createServer((_req: IncomingMessage, res: ServerResponse) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true }));
    });
    await new Promise<void>((resolve) => {
      backend.listen(0, '127.0.0.1', () => resolve());
    });
    const addr = backend.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    backendPort = addr.port;

    const result = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'ctrl-prefix-test',
      handlersDir: false,
      hooks: { messaging: true },
      surfaces: { main: { prefix: '_custom', endpoints: ['publish', 'callback', 'message', 'client', 'worker'], proxy: true } },
    });
    proxyServer = result.server;
    const proxyAddr = proxyServer.address();
    if (!proxyAddr || typeof proxyAddr === 'string') throw new Error('no addr');
    proxyPort = proxyAddr.port;
  });

  afterAll(() => {
    proxyServer.close();
    backend.close();
  });

  it('serves client.js at /_custom/client.js', async () => {
    const res = await get(proxyPort, '/_custom/client.js');
    // A redirect to the versioned script (test/versioned-client.test.ts).
    expect(res.statusCode).toBe(302);
    expect(res.headers.location).toMatch(/^client\.[0-9a-f]{16}\.js$/);
  });

  it('serves worker.js at /_custom/worker.js', async () => {
    const res = await get(proxyPort, '/_custom/worker.js');
    expect(res.statusCode).toBe(200);
    expect(res.headers['content-type']).toBe('application/javascript');
  });

  it('does NOT serve client.js at /_/client.js (proxied instead)', async () => {
    const res = await get(proxyPort, '/_/client.js');
    // Should be proxied to backend (not treated as a control endpoint)
    expect(res.statusCode).toBe(200);
    expect(res.headers['content-type']).toBe('application/json');
  });

  it('handles callbacks at /_custom/callback/{id}/{sig}', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    const sig = generateSignature(entry.connectionId);
    entry.callbackUrl = `http://localhost/_custom/callback/${entry.connectionId}/${sig}`;

    const res = await post(proxyPort, `/_custom/callback/${entry.connectionId}/${sig}`, JSON.stringify({ hello: 'world' }));
    expect(res.statusCode).toBe(202);
    expect(pushed.length).toBe(1);

    removeConnection(entry.connectionId);
  });

  it('handles messages at /_custom/message/{id}', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    entry.callbackUrl = `http://localhost/_custom/callback/${entry.connectionId}/sig`;

    const res = await post(proxyPort, `/_custom/message/${entry.connectionId}`, JSON.stringify({ query: 'test' }));
    expect(res.statusCode).toBe(202);

    removeConnection(entry.connectionId);
  });

  it('handles publish at /_custom/publish/{topic}', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    addSubscription(entry.connectionId, 'test.*');

    const res = await post(proxyPort, '/_custom/publish/test.123', JSON.stringify({ event: 'saved' }));
    expect(res.statusCode).toBe(202);
    expect(JSON.parse(res.body).recipients).toBe(1);

    removeConnection(entry.connectionId);
  });
});

describe('surfaces — different prefixes per surface', () => {
  let backend: Server;
  let backendPort: number;
  let proxyServer: Server;
  let proxyPort: number;

  beforeAll(async () => {
    backend = createServer((_req: IncomingMessage, res: ServerResponse) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ proxied: true }));
    });
    await new Promise<void>((resolve) => {
      backend.listen(0, '127.0.0.1', () => resolve());
    });
    const addr = backend.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    backendPort = addr.port;

    const result = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'ctrl-split-test',
      handlersDir: false,
      hooks: { messaging: true },
      surfaces: {
        backend: { prefix: '_api', endpoints: ['publish', 'callback'] },
        frontend: { prefix: '_ctrl', endpoints: ['message', 'client', 'worker'] },
        main: { endpoints: [], proxy: true },
      },
    });
    proxyServer = result.server;
    const proxyAddr = proxyServer.address();
    if (!proxyAddr || typeof proxyAddr === 'string') throw new Error('no addr');
    proxyPort = proxyAddr.port;
  });

  afterAll(() => {
    proxyServer.close();
    backend.close();
  });

  it('serves client.js at frontend prefix /_ctrl/client.js', async () => {
    const res = await get(proxyPort, '/_ctrl/client.js');
    // A redirect to the versioned script (test/versioned-client.test.ts).
    expect(res.statusCode).toBe(302);
    expect(res.headers.location).toMatch(/^client\.[0-9a-f]{16}\.js$/);
  });

  it('handles callbacks at backend prefix /_api/callback/{id}/{sig}', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    const sig = generateSignature(entry.connectionId);

    const res = await post(proxyPort, `/_api/callback/${entry.connectionId}/${sig}`, JSON.stringify({ data: 1 }));
    expect(res.statusCode).toBe(202);
    expect(pushed.length).toBe(1);

    removeConnection(entry.connectionId);
  });

  it('handles messages at frontend prefix /_ctrl/message/{id}', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    entry.callbackUrl = `http://localhost/_api/callback/${entry.connectionId}/sig`;

    const res = await post(proxyPort, `/_ctrl/message/${entry.connectionId}`, JSON.stringify({ query: 'test' }));
    expect(res.statusCode).toBe(202);

    removeConnection(entry.connectionId);
  });

  it('backend prefix does NOT serve client.js', async () => {
    const res = await get(proxyPort, '/_api/client.js');
    // Proxied to backend, not treated as control
    expect(res.statusCode).toBe(200);
    expect(res.headers['content-type']).toBe('application/json');
  });

  it('frontend prefix does NOT handle callbacks', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    const sig = generateSignature(entry.connectionId);

    // Should be proxied to backend, not treated as a control endpoint
    const res = await post(proxyPort, `/_ctrl/callback/${entry.connectionId}/${sig}`, JSON.stringify({ data: 1 }));
    expect(res.statusCode).toBe(200);
    expect(JSON.parse(res.body)).toEqual({ proxied: true });
    expect(pushed.length).toBe(0); // not pushed via control

    removeConnection(entry.connectionId);
  });
});

describe('surfaces — one surface on its own port', () => {
  let backend: Server;
  let backendPort: number;
  let proxyServer: Server;
  let proxyPort: number;
  let controlServer: Server | undefined;
  let controlPort: number;

  beforeAll(async () => {
    backend = createServer((_req: IncomingMessage, res: ServerResponse) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ proxied: true }));
    });
    await new Promise<void>((resolve) => {
      backend.listen(0, '127.0.0.1', () => resolve());
    });
    const addr = backend.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    backendPort = addr.port;

    // Use port 0 for backend control — will be assigned dynamically
    // We need to pick a port. Let's use a temporary server to find a free port.
    const tmpSrv = createServer();
    await new Promise<void>((resolve) => tmpSrv.listen(0, '127.0.0.1', () => resolve()));
    const tmpAddr = tmpSrv.address();
    if (!tmpAddr || typeof tmpAddr === 'string') throw new Error('no addr');
    controlPort = tmpAddr.port;
    tmpSrv.close();

    const result = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'ctrl-backend-port-test',
      handlersDir: false,
      hooks: { messaging: true },
      surfaces: {
        backend: { port: controlPort, endpoints: ['publish', 'callback'] },
        main: { endpoints: ['message', 'client', 'worker'], proxy: true },
      },
    });
    proxyServer = result.server;
    controlServer = result.surfaceServers.get(controlPort);

    const proxyAddr = proxyServer.address();
    if (!proxyAddr || typeof proxyAddr === 'string') throw new Error('no addr');
    proxyPort = proxyAddr.port;
  });

  afterAll(() => {
    proxyServer.close();
    backend.close();
  });

  it('creates a separate backend control server', () => {
    expect(controlServer).toBeDefined();
  });

  it('backend control server handles callbacks', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    const sig = generateSignature(entry.connectionId);

    const res = await post(controlPort, `/_/callback/${entry.connectionId}/${sig}`, JSON.stringify({ data: 1 }));
    expect(res.statusCode).toBe(202);
    expect(pushed.length).toBe(1);

    removeConnection(entry.connectionId);
  });

  it('backend control server handles publish', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    addSubscription(entry.connectionId, 'test.*');

    const res = await post(controlPort, '/_/publish/test.42', JSON.stringify({ event: 'updated' }));
    expect(res.statusCode).toBe(202);
    expect(JSON.parse(res.body).recipients).toBe(1);

    removeConnection(entry.connectionId);
  });

  it('main server still serves client.js (frontend on main)', async () => {
    const res = await get(proxyPort, '/_/client.js');
    // A redirect to the versioned script (test/versioned-client.test.ts).
    expect(res.statusCode).toBe(302);
    expect(res.headers.location).toMatch(/^client\.[0-9a-f]{16}\.js$/);
  });

  it('main server refuses callbacks rather than proxying them (backend on separate port)', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    const sig = generateSignature(entry.connectionId);

    // This used to assert `{ proxied: true }` — the main server FORWARDED the
    // callback to the upstream backend, because once the endpoint moved to its
    // own port the path stopped being recognised as control and fell through to
    // the proxy pipeline. That delivered control-plane traffic to whatever the
    // route pointed at. A path that is a control path on some surface is never
    // ordinary proxy traffic, so it is refused instead.
    const res = await post(proxyPort, `/_/callback/${entry.connectionId}/${sig}`, JSON.stringify({ data: 1 }));
    expect(res.statusCode).toBe(404);
    expect(pushed.length).toBe(0);

    removeConnection(entry.connectionId);
  });

  it('backend control server 404s for unknown paths', async () => {
    const res = await get(controlPort, '/unknown');
    expect(res.statusCode).toBe(404);
  });
});

describe('surfaces — two surfaces sharing one port', () => {
  let backend: Server;
  let backendPort: number;
  let proxyServer: Server;
  let proxyPort: number;
  let controlPort: number;

  let backendSrv: Server | undefined;
  let frontendSrv: Server | undefined;

  beforeAll(async () => {
    backend = createServer((_req: IncomingMessage, res: ServerResponse) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ proxied: true }));
    });
    await new Promise<void>((resolve) => {
      backend.listen(0, '127.0.0.1', () => resolve());
    });
    const addr = backend.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    backendPort = addr.port;

    const tmpSrv = createServer();
    await new Promise<void>((resolve) => tmpSrv.listen(0, '127.0.0.1', () => resolve()));
    const tmpAddr = tmpSrv.address();
    if (!tmpAddr || typeof tmpAddr === 'string') throw new Error('no addr');
    controlPort = tmpAddr.port;
    tmpSrv.close();

    const result = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'ctrl-shared-test',
      handlersDir: false,
      hooks: { messaging: true },
      surfaces: {
        backend: { port: controlPort, endpoints: ['publish', 'callback'] },
        frontend: { port: controlPort, endpoints: ['message', 'client', 'worker'] },
        main: { endpoints: [], proxy: true },
      },
    });
    proxyServer = result.server;
    backendSrv = result.surfaceServers.get(controlPort);
    frontendSrv = result.surfaceServers.get(controlPort);

    const proxyAddr = proxyServer.address();
    if (!proxyAddr || typeof proxyAddr === 'string') throw new Error('no addr');
    proxyPort = proxyAddr.port;
  });

  afterAll(() => {
    proxyServer.close();
    backend.close();
  });

  it('creates a single shared control server', () => {
    expect(backendSrv).toBeDefined();
    expect(frontendSrv).toBeDefined();
    expect(backendSrv).toBe(frontendSrv);
  });

  it('shared control server serves client.js', async () => {
    const res = await get(controlPort, '/_/client.js');
    // A redirect to the versioned script (test/versioned-client.test.ts).
    expect(res.statusCode).toBe(302);
    expect(res.headers.location).toMatch(/^client\.[0-9a-f]{16}\.js$/);
  });

  it('shared control server handles callbacks', async () => {
    const pushed: string[] = [];
    const entry = createConnection(mockRoute, mockReqCtx, (data) => pushed.push(data), 'sse');
    const sig = generateSignature(entry.connectionId);

    const res = await post(controlPort, `/_/callback/${entry.connectionId}/${sig}`, JSON.stringify({ data: 1 }));
    expect(res.statusCode).toBe(202);

    removeConnection(entry.connectionId);
  });

  it('main server does NOT serve control endpoints', async () => {
    const res = await get(proxyPort, '/_/client.js');
    // Proxied to backend
    expect(res.headers['content-type']).toBe('application/json');
  });
});

describe('surfaces — SSE init event includes messageUrl', () => {
  let backend: Server;
  let backendPort: number;

  beforeAll(async () => {
    backend = createServer((_req: IncomingMessage, res: ServerResponse) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true }));
    });
    await new Promise<void>((resolve) => {
      backend.listen(0, '127.0.0.1', () => resolve());
    });
    const addr = backend.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    backendPort = addr.port;
  });

  afterAll(() => {
    backend.close();
  });

  it('default config includes messageUrl with /_ prefix', async () => {
    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'sse-msg-url-default',
      handlersDir: false,
      hooks: { messaging: true },
    });
    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');

    const { collector } = await openSSE(addr.port, '/events');
    const events = await collector.waitFor(1);
    const init = JSON.parse(events[0]);

    expect(init.connectionId).toBeDefined();
    expect(init.callbackUrl).toContain('/_/callback/');
    expect(init.messageUrl).toContain('/_/message/');
    expect(init.messageUrl).toContain(init.connectionId);

    collector.destroy();
    server.close();
  });

  it('custom prefix: callbackUrl and messageUrl use custom prefix', async () => {
    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'sse-msg-url-custom',
      handlersDir: false,
      hooks: { messaging: true },
      surfaces: { main: { prefix: '_internal', endpoints: ['publish', 'callback', 'message', 'client', 'worker'], proxy: true } },
    });
    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');

    const { collector } = await openSSE(addr.port, '/events');
    const events = await collector.waitFor(1);
    const init = JSON.parse(events[0]);

    expect(init.callbackUrl).toContain('/_internal/callback/');
    expect(init.messageUrl).toContain('/_internal/message/');

    collector.destroy();
    server.close();
  });

  it('split prefixes: callbackUrl uses backend, messageUrl uses frontend', async () => {
    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'sse-msg-url-split',
      handlersDir: false,
      hooks: { messaging: true },
      surfaces: {
        backend: { prefix: '_api', endpoints: ['publish', 'callback'] },
        frontend: { prefix: '_ctrl', endpoints: ['message', 'client', 'worker'] },
        main: { endpoints: [], proxy: true },
      },
    });
    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');

    const { collector } = await openSSE(addr.port, '/events');
    const events = await collector.waitFor(1);
    const init = JSON.parse(events[0]);

    expect(init.callbackUrl).toContain('/_api/callback/');
    expect(init.messageUrl).toContain('/_ctrl/message/');

    collector.destroy();
    server.close();
  });
});

describe('callbackBaseUrl — pod-direct routing', () => {
  let backend: Server;
  let backendPort: number;

  beforeAll(async () => {
    backend = createServer((_req: IncomingMessage, res: ServerResponse) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true }));
    });
    await new Promise<void>((resolve) => {
      backend.listen(0, '127.0.0.1', () => resolve());
    });
    const addr = backend.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');
    backendPort = addr.port;
  });

  afterAll(() => {
    backend.close();
  });

  it('callbackUrl uses callbackBaseUrl instead of Host header', async () => {
    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'cb-base-url-test',
      handlersDir: false,
      hooks: { messaging: true },
      callbackBaseUrl: 'http://10.0.1.42:3000',
    });
    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');

    const { collector } = await openSSE(addr.port, '/events');
    const events = await collector.waitFor(1);
    const init = JSON.parse(events[0]);

    expect(init.callbackUrl).toMatch(/^http:\/\/10\.0\.1\.42:3000\/_\/callback\//);
    expect(init.callbackUrl).toContain(init.connectionId);
    // messageUrl should still use the request's Host header (not callbackBaseUrl)
    expect(init.messageUrl).toContain('127.0.0.1');

    collector.destroy();
    server.close();
  });

  it('callbackUrl uses callbackBaseUrl with a custom surface prefix', async () => {
    const { server } = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'cb-base-url-ctrl',
      handlersDir: false,
      hooks: { messaging: true },
      callbackBaseUrl: 'http://10.0.1.42:3000',
      surfaces: { main: { prefix: '_internal', endpoints: ['publish', 'callback', 'message', 'client', 'worker'], proxy: true } },
    });
    const addr = server.address();
    if (!addr || typeof addr === 'string') throw new Error('no addr');

    const { collector } = await openSSE(addr.port, '/events');
    const events = await collector.waitFor(1);
    const init = JSON.parse(events[0]);

    expect(init.callbackUrl).toMatch(/^http:\/\/10\.0\.1\.42:3000\/_internal\/callback\//);

    collector.destroy();
    server.close();
  });
});

describe('buildBrowserBundles — controlPrefix', () => {
  it('default bundles contain /_ prefix', () => {
    const { clientJs, workerJs } = buildBrowserBundles();
    const clientStr = clientJs.toString();
    const workerStr = workerJs.toString();

    // The CONTROL_PREFIX is defined via esbuild's define as "/_"
    expect(clientStr).toContain('"/_"');
    expect(workerStr).toContain('"/_"');
  });

  it('custom prefix injects the custom value', () => {
    const { clientJs, workerJs } = buildBrowserBundles({ controlPrefix: '_custom' });
    const clientStr = clientJs.toString();
    const workerStr = workerJs.toString();

    expect(clientStr).toContain('"/_custom"');
    expect(workerStr).toContain('"/_custom"');
  });
});

describe('surfaces — a relocated path is refused only where that surface HOSTS it', () => {
  // Rust twin: `gatecast_core::surfaces::is_control_path_elsewhere`, pinned against
  // this by `surfaces.conformance.test.ts`.
  let backend: Server;
  let proxyServer: Server;
  let proxyPort: number;
  const forwarded: string[] = [];

  beforeAll(async () => {
    backend = createServer((req: IncomingMessage, res: ServerResponse) => {
      forwarded.push(req.url ?? '');
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ proxied: true }));
    });
    await new Promise<void>((resolve) => backend.listen(0, '127.0.0.1', () => resolve()));
    const backendPort = (backend.address() as { port: number }).port;
    const free = async (): Promise<number> => {
      const tmp = createServer();
      await new Promise<void>((resolve) => tmp.listen(0, '127.0.0.1', () => resolve()));
      const port = (tmp.address() as { port: number }).port;
      tmp.close();
      return port;
    };

    const result = await startServer({
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      logPrefix: 'relocated-test',
      handlersDir: false,
      hooks: { messaging: true },
      surfaces: {
        main: { proxy: true, endpoints: ['message', 'client', 'worker'] },
        // An operator surface on its own port, and a callback-only one.
        ops: { port: await free(), endpoints: ['config'] },
        hooks: { port: await free(), endpoints: ['callback'] },
      },
    });
    proxyServer = result.server;
    proxyPort = (proxyServer.address() as { port: number }).port;
  });

  afterAll(() => {
    proxyServer.close();
    backend.close();
  });

  it('⚠ `config` moved to its own port is REFUSED on the main one, never forwarded', async () => {
    // It used to be forwarded upstream: `isControlPathElsewhere` knew every
    // endpoint but `config`.
    const res = await get(proxyPort, '/_/config');
    expect(res.statusCode).toBe(404);
    expect(forwarded).not.toContain('/_/config');
  });

  it('a publish-shaped path is ordinary traffic when no surface elsewhere hosts publish', async () => {
    // It used to be refused whenever ANY surface on another port had that
    // prefix — contradicting the documented scoping, and the startup warning
    // that an unhosted endpoint is forwarded.
    const res = await post(proxyPort, '/_/publish/t', '{}');
    expect(res.statusCode).toBe(200);
    expect(JSON.parse(res.body)).toEqual({ proxied: true });
  });

  it('a hosted endpoint elsewhere is still refused', async () => {
    const res = await post(proxyPort, '/_/callback/c/s', '{}');
    expect(res.statusCode).toBe(404);
  });
});

describe('surfaces — a proxying surface on its own port', () => {
  it('⚠ is REFUSED at startup: proxied traffic is served on the proxy port only', async () => {
    // It used to start and serve nothing: the main port refused proxying (the
    // proxy surface was elsewhere) and the dedicated port serves control only.
    await expect(startServer({
      port: 0,
      logPrefix: 'dedicated-proxy-test',
      backends: { default: 'http://127.0.0.1:1' },
      handlersDir: false,
      surfaces: { public: { port: 39123, proxy: true } },
    })).rejects.toThrow(/proxied traffic is served on the proxy port/);
  });
});
