import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, request as httpReq, IncomingMessage, Server } from 'node:http';
import { createAuthPathPolicy, authPathsFromEnv } from '../src/paths.js';
import { startServer, type StartServerResult } from '../src/server.js';
import type { AuthPlugin } from '../src/auth/types.js';

// ── Policy unit ──────────────────────────────────────────────────────

describe('createAuthPathPolicy', () => {
  it('has no opinion when nothing is configured', () => {
    const policy = createAuthPathPolicy();
    expect(policy.active).toBe(false);
    expect(policy.decide('/anything')).toBeUndefined();
  });

  it('requires auth on a matching path', () => {
    const policy = createAuthPathPolicy({ require: ['/admin'] });
    expect(policy.decide('/admin/users')).toBe('require');
  });

  it('has no opinion on a path outside every rule', () => {
    // Silence, not "public" — an unmatched path keeps whatever the route says.
    const policy = createAuthPathPolicy({ require: ['/admin'] });
    expect(policy.decide('/health')).toBeUndefined();
  });

  it('exempts a matching public path', () => {
    const policy = createAuthPathPolicy({ public: ['/health'] });
    expect(policy.decide('/health')).toBe('public');
  });

  it('lets require beat public', () => {
    // Same reason deny beats allow: the restrictive rule is the one added under
    // pressure and must not be cancelled by a broader permissive one.
    const policy = createAuthPathPolicy({ require: ['/admin'], public: ['/**'] });
    expect(policy.decide('/admin/x')).toBe('require');
    expect(policy.decide('/other')).toBe('public');
  });

  it('accepts globs and comma-separated strings', () => {
    const policy = createAuthPathPolicy({ require: '/api/**, /admin' });
    expect(policy.decide('/api/v1/users')).toBe('require');
    expect(policy.decide('/admin')).toBe('require');
    expect(policy.decide('/public')).toBeUndefined();
  });

  it('ignores the query string', () => {
    const policy = createAuthPathPolicy({ require: ['/admin'] });
    expect(policy.decide('/admin/x?y=1')).toBe('require');
  });

  it('describes itself for the startup log', () => {
    expect(createAuthPathPolicy({ require: ['/a'], public: ['/b'] }).describe())
      .toBe('require=[/a] public=[/b]');
  });
});


// ── End to end ───────────────────────────────────────────────────────

function body(res: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    res.on('data', (c: Buffer) => chunks.push(c));
    res.on('end', () => resolve(Buffer.concat(chunks).toString()));
    res.on('error', reject);
  });
}

function get(port: number, path: string, headers: Record<string, string> = {}) {
  return new Promise<number>((resolve, reject) => {
    httpReq({ hostname: '127.0.0.1', port, path, headers }, async (res) => {
      await body(res);
      resolve(res.statusCode ?? 0);
    }).on('error', reject).end();
  });
}

const tokenAuth: AuthPlugin = {
  name: 'token',
  authenticate(req) {
    const auth = req.headers['authorization'];
    return auth === 'Bearer good' ? { id: 'alice' } : null;
  },
};

const GOOD = { authorization: 'Bearer good' };

describe('AUTH_PATHS over a live server', () => {
  let backend: Server;
  let proxy: StartServerResult;
  let port: number;

  beforeAll(async () => {
    backend = createServer((_req, res) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end('{"ok":true}');
    });
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    const backendPort = (backend.address() as { port: number }).port;

    proxy = await startServer({
      port: 0,
      logPrefix: 'auth-paths',
      handlersDir: false,
      builtinPlugins: false,
      authPlugins: [tokenAuth],
      backends: { default: `http://127.0.0.1:${backendPort}` },
      // No server-wide `auth` on the routes themselves — the deployment decides.
      auth: 'token',
      // A catch-all proxy: unmatched traffic is forwarded to the `default`
      // backend, which is what this suite uses as its transport. Since 3.0.0
      // the built-in fallback answers 404 instead, so say so explicitly.
      fallback: false,
      authPaths: ['/admin', '/api/private/**'],
      publicPaths: ['/health'],
    });
    port = (proxy.server.address() as { port: number }).port;
  });

  afterAll(async () => {
    await new Promise<void>((r) => proxy.server.close(() => r()));
    await new Promise<void>((r) => backend.close(() => r()));
  });

  it('requires a credential on a listed path', async () => {
    expect(await get(port, '/admin/users')).toBe(403);
    expect(await get(port, '/admin/users', GOOD)).toBe(200);
  });

  it('requires a credential on a glob-listed path', async () => {
    expect(await get(port, '/api/private/keys')).toBe(403);
    expect(await get(port, '/api/private/keys', GOOD)).toBe(200);
  });

  it('exempts a public path from the server-wide default', async () => {
    expect(await get(port, '/health')).toBe(200);
  });

  it('still applies the server-wide default to unlisted paths', async () => {
    // The policy is silent here, so `auth: 'token'` governs as before.
    expect(await get(port, '/something/else')).toBe(403);
    expect(await get(port, '/something/else', GOOD)).toBe(200);
  });
});

describe('AUTH_PATHS overrides a route that opted out', () => {
  let backend: Server;
  let proxy: StartServerResult;
  let port: number;

  beforeAll(async () => {
    backend = createServer((_req, res) => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end('{"ok":true}');
    });
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    const backendPort = (backend.address() as { port: number }).port;

    proxy = await startServer({
      port: 0,
      logPrefix: 'auth-paths-override',
      handlersDir: false,
      builtinPlugins: false,
      authPlugins: [tokenAuth],
      backends: { default: `http://127.0.0.1:${backendPort}` },
      auth: 'token',
      // A catch-all proxy: unmatched traffic is forwarded to the `default`
      // backend, which is what this suite uses as its transport. Since 3.0.0
      // the built-in fallback answers 404 instead, so say so explicitly.
      fallback: false,
      // A route that declares itself public...
      hooks: { onAuthorize: () => true, auth: false } as never,
      // ...but the deployment says otherwise for this subtree.
      authPaths: ['/locked'],
    });
    port = (proxy.server.address() as { port: number }).port;
  });

  afterAll(async () => {
    await new Promise<void>((r) => proxy.server.close(() => r()));
    await new Promise<void>((r) => backend.close(() => r()));
  });

  it('leaves the route public where no rule matches', async () => {
    expect(await get(port, '/open')).toBe(200);
  });

  it('overrides the route’s auth: false on a listed path', async () => {
    // This is the point: locking a subtree down must not require editing and
    // redeploying the handler.
    expect(await get(port, '/locked/thing')).toBe(403);
    expect(await get(port, '/locked/thing', GOOD)).toBe(200);
  });
});

describe('startup validation', () => {
  it('refuses to start when AUTH_PATHS has no scheme to satisfy it', async () => {
    // Neither silently ignoring the instruction nor 403-ing production is
    // acceptable; failing at startup is visible immediately.
    await expect(
      startServer({
        port: 0,
        logPrefix: 'auth-paths-invalid',
        handlersDir: false,
        builtinPlugins: false,
        backends: { default: 'http://127.0.0.1:9' },
        authPaths: ['/admin'],
      }),
    ).rejects.toThrow(/AUTH_PATHS requires authentication .* no auth plugins were discovered/s);
  });

  it('names the available plugins when only the server default is missing', async () => {
    await expect(
      startServer({
        port: 0,
        logPrefix: 'auth-paths-nodefault',
        handlersDir: false,
        builtinPlugins: false,
        authPlugins: [tokenAuth],
        backends: { default: 'http://127.0.0.1:9' },
        authPaths: ['/admin'],
      }),
    ).rejects.toThrow(/no server-wide auth plugin is set.*available: token/s);
  });

  it('starts fine when only PUBLIC_PATHS is set', async () => {
    const proxy = await startServer({
      port: 0,
      logPrefix: 'auth-paths-publiconly',
      handlersDir: false,
      builtinPlugins: false,
      backends: { default: 'http://127.0.0.1:9' },
      publicPaths: ['/health'],
    });
    expect(proxy.server.listening).toBe(true);
    await new Promise<void>((r) => proxy.server.close(() => r()));
  });
});
