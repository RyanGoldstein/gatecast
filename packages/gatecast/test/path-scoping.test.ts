import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { createServer, request as httpReq, IncomingMessage, Server } from 'node:http';
import {
  createAuthPathPolicy,
  createPathFilter,
  parsePathRule,
  ruleAppliesTo,
} from '../src/paths.js';
import { startServer, type StartServerResult } from '../src/server.js';
import type { AuthPlugin } from '../src/auth/types.js';
import type { RouteHandler } from '../src/hooks.js';

describe('parsePathRule', () => {
  it('reads a route scope', () => {
    expect(parsePathRule('metrics:/v1/write')).toEqual({
      route: 'metrics', pattern: '/v1/write', source: 'metrics:/v1/write',
    });
  });

  it('leaves an unscoped path alone', () => {
    expect(parsePathRule('/v1/write')).toEqual({ pattern: '/v1/write', source: '/v1/write' });
  });

  it('does not mistake a colon inside a path for a scope', () => {
    // A backend name cannot contain `/`, which is what disambiguates these.
    expect(parsePathRule('/a:b')).toEqual({ pattern: '/a:b', source: '/a:b' });
    expect(parsePathRule('/api/v1:beta').route).toBeUndefined();
  });

  it('keeps later colons in the pattern', () => {
    expect(parsePathRule('apm:/a:b')).toMatchObject({ route: 'apm', pattern: '/a:b' });
  });

  it('treats a scope with an empty pattern as a plain path', () => {
    expect(parsePathRule('apm:')).toEqual({ pattern: 'apm:', source: 'apm:' });
  });

  it('does not treat a glob before a colon as a scope', () => {
    expect(parsePathRule('*:/x').route).toBeUndefined();
  });
});

describe('ruleAppliesTo', () => {
  it('applies an unscoped rule to every backend', () => {
    expect(ruleAppliesTo(parsePathRule('/x'), 'apm')).toBe(true);
    expect(ruleAppliesTo(parsePathRule('/x'), undefined)).toBe(true);
  });

  it('applies a scoped rule only to its backend', () => {
    const rule = parsePathRule('apm:/x');
    expect(ruleAppliesTo(rule, 'apm')).toBe(true);
    expect(ruleAppliesTo(rule, 'metrics')).toBe(false);
    expect(ruleAppliesTo(rule, undefined)).toBe(false);
  });
});

describe('createPathFilter — scoped deny', () => {
  it('does not apply a scoped rule at the front door', () => {
    // The front gate runs before routing, so the backend is unknown there.
    const filter = createPathFilter({ deny: ['metrics:/v1/write'] });
    expect(filter.allows('/v1/write')).toBe(true);
    expect(filter.hasScopedRules).toBe(true);
  });

  it('applies it once the route is known', () => {
    const filter = createPathFilter({ deny: ['metrics:/v1/write'] });
    expect(filter.allowsForRoute('/v1/write', 'metrics')).toBe(false);
    expect(filter.allowsForRoute('/v1/write', 'apm')).toBe(true);
  });

  it('still applies unscoped rules at the front door', () => {
    const filter = createPathFilter({ deny: ['/admin', 'metrics:/v1/write'] });
    expect(filter.allows('/admin')).toBe(false);
  });

  it('reports no scoped rules when there are none, so callers can skip the check', () => {
    expect(createPathFilter({ deny: ['/admin'] }).hasScopedRules).toBe(false);
  });

  it('refuses a backend-scoped allow rule rather than ignoring it', () => {
    // It could never take effect: the allow list is evaluated before routing.
    expect(() => createPathFilter({ allow: ['apm:/x'] }))
      .toThrow(/ALLOW_PATHS cannot be scoped to a route/);
  });
});

describe('createAuthPathPolicy — scoped rules', () => {
  it('requires auth only on the named backend', () => {
    const policy = createAuthPathPolicy({ require: ['metrics:/admin'] });
    expect(policy.decide('/admin', 'metrics')).toBe('require');
    expect(policy.decide('/admin', 'apm')).toBeUndefined();
  });

  it('exempts only the named backend', () => {
    const policy = createAuthPathPolicy({ public: ['apm:/health'] });
    expect(policy.decide('/health', 'apm')).toBe('public');
    expect(policy.decide('/health', 'metrics')).toBeUndefined();
  });

  it('applies unscoped rules to every backend', () => {
    const policy = createAuthPathPolicy({ require: ['/admin'] });
    for (const backend of ['apm', 'metrics', undefined]) {
      expect(policy.decide('/admin', backend)).toBe('require');
    }
  });

  it('keeps require beating public across scopes', () => {
    const policy = createAuthPathPolicy({ require: ['apm:/x'], public: ['/x'] });
    expect(policy.decide('/x', 'apm')).toBe('require');
    expect(policy.decide('/x', 'metrics')).toBe('public');
  });
});

// ── End to end, over two real backends ───────────────────────────────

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
  authenticate: (req) => (req.headers['authorization'] === 'Bearer good' ? { id: 'a' } : null),
};

describe('the same path on two backends', () => {
  let apmUpstream: Server;
  let metricsUpstream: Server;
  let proxy: StartServerResult;
  let port: number;
  let handlersDir: string;

  beforeAll(async () => {
    const { mkdtemp, writeFile } = await import('node:fs/promises');
    const { join } = await import('node:path');
    const { tmpdir } = await import('node:os');

    const upstream = (label: string): Promise<[Server, number]> =>
      new Promise((resolve) => {
        const srv = createServer((_req, res) => {
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify({ served: label }));
        });
        srv.listen(0, '127.0.0.1', () => resolve([srv, (srv.address() as { port: number }).port]));
      });

    let apmPort: number;
    let metricsPort: number;
    [apmUpstream, apmPort] = await upstream('apm');
    [metricsUpstream, metricsPort] = await upstream('metrics');

    // Routing by host onto two backends — the shape the host application runs, and the
    // reason a path is not unique: /v1/write exists on both.
    handlersDir = await mkdtemp(join(tmpdir(), 'scoped-handlers-'));
    await writeFile(join(handlersDir, 'apm.js'),
      `export default { shouldHandle: { host: 'apm.test' }, route: 'apm', auth: false };`);
    await writeFile(join(handlersDir, 'metrics.js'),
      `export default { shouldHandle: { host: 'metrics.test' }, route: 'metrics', auth: false };`);

    proxy = await startServer({
      port: 0,
      logPrefix: 'scoped',
      handlersDir,
      builtinPlugins: false,
      logPolicySummary: false,
      authPlugins: [tokenAuth],
      // Required: AUTH_PATHS needs a scheme to satisfy it, and both routes
      // declare `auth: false`. The rule overrides that for the apm backend.
      auth: 'token',
      backends: {
        default: `http://127.0.0.1:${apmPort}`,
        apm: `http://127.0.0.1:${apmPort}`,
        metrics: `http://127.0.0.1:${metricsPort}`,
      },
      denyPaths: ['metrics:/v1/write'],
      authPaths: ['apm:/v1/query'],
    });
    port = (proxy.server.address() as { port: number }).port;
  });

  afterAll(async () => {
    const { rm } = await import('node:fs/promises');
    await new Promise<void>((r) => proxy.server.close(() => r()));
    await new Promise<void>((r) => apmUpstream.close(() => r()));
    await new Promise<void>((r) => metricsUpstream.close(() => r()));
    if (handlersDir) await rm(handlersDir, { recursive: true, force: true });
  });

  it('denies a path on the scoped backend only', async () => {
    expect(await get(port, '/v1/write', { host: 'metrics.test' })).toBe(404);
    expect(await get(port, '/v1/write', { host: 'apm.test' })).toBe(200);
  });

  it('requires auth on the scoped backend only', async () => {
    // Both handlers declare `auth: false`; the path rule overrides that for apm.
    expect(await get(port, '/v1/query', { host: 'apm.test' })).toBe(401);
    expect(await get(port, '/v1/query', { host: 'apm.test', authorization: 'Bearer good' })).toBe(200);
    expect(await get(port, '/v1/query', { host: 'metrics.test' })).toBe(200);
  });

  it('leaves unrelated paths alone on both backends', async () => {
    expect(await get(port, '/healthy', { host: 'apm.test' })).toBe(200);
    expect(await get(port, '/healthy', { host: 'metrics.test' })).toBe(200);
  });
});
