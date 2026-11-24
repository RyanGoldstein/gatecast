import { describe, it, expect, afterAll } from 'vitest';
import { createServer, request as httpReq, IncomingMessage, ServerResponse, Server } from 'node:http';
import { createProxyHandler } from '../src/proxy.js';
import { defaultHooks, RouteHandler, Context, next } from '../src/hooks.js';
import { createRouter } from '../src/router.js';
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

function createLabeledEchoBackend(label: string): Server {
  return createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const body = await getBody(req);
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ backend: label, method: req.method, url: req.url, headers: req.headers, body: body || undefined }));
  });
}

describe('router integration', () => {
  let servers: Server[];
  let proxy: Server;
  let proxyPort: number;

  async function setup(
    handlers: RouteHandler[],
    configOverrides?: Partial<ProxyConfig>,
  ): Promise<void> {
    servers = [];
    const backend = createEchoBackend();
    servers.push(backend);
    const backendPort = await listenOn(backend);

    const config: ProxyConfig = {
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      stripPrefix: '',
      ...configOverrides,
    };

    const router = createRouter(handlers);
    const handler = createProxyHandler(config, router);
    proxy = createServer((req, res) => {
      handler(req, res).catch(() => {
        if (!res.headersSent) {
          res.writeHead(500);
          res.end();
        }
      });
    });
    servers.push(proxy);
    proxyPort = await listenOn(proxy);
  }

  async function teardown() {
    for (const s of servers ?? []) {
      await new Promise<void>((resolve) => s?.close(() => resolve()));
    }
    servers = [];
  }

  afterAll(async () => {
    await teardown();
  });

  it('routes /api requests to a handler that rejects auth', async () => {
    await setup([
      {
        shouldHandle: '/api',
        onAuthorize: () => false,
      },
    ]);

    const apiRes = await httpRequest(proxyPort, { path: '/api/users' });
    expect(apiRes.status).toBe(403);

    // Non-matching path falls through to default (pass-through)
    const otherRes = await httpRequest(proxyPort, { path: '/public/page' });
    expect(otherRes.status).toBe(200);
  });

  it('routes requests to the first matching handler', async () => {
    await teardown();
    await setup([
      {
        shouldHandle: '/api/admin',
        onRequest: (req: Context) => {
          req.headers['x-handler'] = 'admin';
          return next;
        },
      },
      {
        shouldHandle: '/api',
        onRequest: (req: Context) => {
          req.headers['x-handler'] = 'api';
          return next;
        },
      },
    ]);

    // /api/admin/... matches the first handler
    const adminRes = await httpRequest(proxyPort, { path: '/api/admin/dashboard' });
    const adminJson = JSON.parse(adminRes.body);
    expect(adminJson.headers['x-handler']).toBe('admin');

    // /api/users matches the second handler
    const apiRes = await httpRequest(proxyPort, { path: '/api/users' });
    const apiJson = JSON.parse(apiRes.body);
    expect(apiJson.headers['x-handler']).toBe('api');
  });

  it('routes by header matcher', async () => {
    await teardown();
    await setup([
      {
        shouldHandle: { 'x-api-key': 'secret-*' },
        onRequest: (req: Context) => {
          req.headers['x-handler'] = 'authenticated';
          return next;
        },
      },
    ]);

    const authRes = await httpRequest(proxyPort, {
      path: '/',
      headers: { 'x-api-key': 'secret-123' },
    });
    const authJson = JSON.parse(authRes.body);
    expect(authJson.headers['x-handler']).toBe('authenticated');

    // No matching header — falls through to default
    const noAuthRes = await httpRequest(proxyPort, { path: '/' });
    expect(noAuthRes.status).toBe(200);
    const noAuthJson = JSON.parse(noAuthRes.body);
    expect(noAuthJson.headers['x-handler']).toBeUndefined();
  });

  it('routes by regex pattern', async () => {
    await teardown();
    await setup([
      {
        shouldHandle: /^\/v\d+\/api/,
        onRequest: (req: Context) => {
          req.headers['x-handler'] = 'versioned-api';
          return next;
        },
      },
    ]);

    const v1Res = await httpRequest(proxyPort, { path: '/v1/api/users' });
    expect(JSON.parse(v1Res.body).headers['x-handler']).toBe('versioned-api');

    const v99Res = await httpRequest(proxyPort, { path: '/v99/api/data' });
    expect(JSON.parse(v99Res.body).headers['x-handler']).toBe('versioned-api');

    const noMatchRes = await httpRequest(proxyPort, { path: '/api/users' });
    expect(JSON.parse(noMatchRes.body).headers['x-handler']).toBeUndefined();
  });

  // ── Multi-backend routing ─────────────────────────────────────────────

  it('routes to different backends via handler.backend', async () => {
    await teardown();
    servers = [];

    const backendA = createLabeledEchoBackend('backend-a');
    const backendB = createLabeledEchoBackend('backend-b');
    servers.push(backendA, backendB);
    const portA = await listenOn(backendA);
    const portB = await listenOn(backendB);

    const config: ProxyConfig = {
      port: 0,
      backends: {
        default: `http://127.0.0.1:${portA}`,
        analytics: `http://127.0.0.1:${portB}`,
      },
      stripPrefix: '',
    };

    const router = createRouter([
      { shouldHandle: '/analytics', backend: 'analytics' },
    ]);
    const handler = createProxyHandler(config, router);
    proxy = createServer((req, res) => {
      handler(req, res).catch(() => {
        if (!res.headersSent) { res.writeHead(500); res.end(); }
      });
    });
    servers.push(proxy);
    proxyPort = await listenOn(proxy);

    // /analytics routes to backend-b
    const analyticsRes = await httpRequest(proxyPort, { path: '/analytics/events' });
    expect(JSON.parse(analyticsRes.body).backend).toBe('backend-b');

    // Other paths route to backend-a (default)
    const defaultRes = await httpRequest(proxyPort, { path: '/api/data' });
    expect(JSON.parse(defaultRes.body).backend).toBe('backend-a');
  });

  it('routes to different backends via onRequest hook override', async () => {
    await teardown();
    servers = [];

    const backendA = createLabeledEchoBackend('primary');
    const backendB = createLabeledEchoBackend('secondary');
    servers.push(backendA, backendB);
    const portA = await listenOn(backendA);
    const portB = await listenOn(backendB);

    const config: ProxyConfig = {
      port: 0,
      backends: {
        default: `http://127.0.0.1:${portA}`,
        secondary: `http://127.0.0.1:${portB}`,
      },
      stripPrefix: '',
    };

    const router = createRouter([
      {
        shouldHandle: '/',
        onRequest: (req: Context) => {
          // Dynamically route based on a header — by ASSIGNING the backend.
          if (req.headers['x-target'] === 'secondary') {
            req.backend = 'secondary';
          }
          return next;
        },
      },
    ]);
    const handler = createProxyHandler(config, router);
    proxy = createServer((req, res) => {
      handler(req, res).catch(() => {
        if (!res.headersSent) { res.writeHead(500); res.end(); }
      });
    });
    servers.push(proxy);
    proxyPort = await listenOn(proxy);

    // Without header → default backend
    const defaultRes = await httpRequest(proxyPort, { path: '/' });
    expect(JSON.parse(defaultRes.body).backend).toBe('primary');

    // With header → secondary backend
    const secondaryRes = await httpRequest(proxyPort, {
      path: '/',
      headers: { 'x-target': 'secondary' },
    });
    expect(JSON.parse(secondaryRes.body).backend).toBe('secondary');
  });

  it('returns 502 for unknown backend name', async () => {
    await teardown();
    servers = [];

    const backend = createEchoBackend();
    servers.push(backend);
    const backendPort = await listenOn(backend);

    const config: ProxyConfig = {
      port: 0,
      backends: { default: `http://127.0.0.1:${backendPort}` },
      stripPrefix: '',
    };

    const router = createRouter([
      { shouldHandle: '/', backend: 'nonexistent' },
    ]);
    const handler = createProxyHandler(config, router);
    proxy = createServer((req, res) => {
      handler(req, res).catch(() => {
        if (!res.headersSent) { res.writeHead(500); res.end(); }
      });
    });
    servers.push(proxy);
    proxyPort = await listenOn(proxy);

    const res = await httpRequest(proxyPort, { path: '/' });
    expect(res.status).toBe(502);
    expect(JSON.parse(res.body).error).toContain('nonexistent');
  });
});
