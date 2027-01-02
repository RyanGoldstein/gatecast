/**
 * A route's own allow lists (`allowPaths`, `allowMethods`, docs/MODULES.md
 * "allow") and the version stamp (`version`, `versionHeader`), on both
 * listeners — on the native one the route is served in Rust, with the same
 * lists (`gatecast_core::paths::RouteAllow`):
 * - a path off `allowPaths` or a method off `allowMethods` is 404 and never
 *   reaches the backend; `=/path` is that path only, a plain rule a prefix;
 * - a CORS preflight is answered before the check;
 * - `versionHeader` is on every answer, refusals included.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { startServer, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';
import { routeAllow, routeAllowRefusal } from '../src/paths.js';

describe('routeAllow', () => {
  it('checks and answers', () => {
    const allow = routeAllow(['=/intake/v2/events', '/config', '/x/*/y'], ['post', 'OPTIONS'])!;
    expect(allow.methods).toEqual(['POST', 'OPTIONS']);
    expect(routeAllowRefusal(allow, 'POST', '/intake/v2/events?a=1')).toBeUndefined();
    expect(routeAllowRefusal(allow, 'POST', '/intake/v2/events/more')).toBe('path');
    expect(routeAllowRefusal(allow, 'POST', '/config/a')).toBeUndefined();
    expect(routeAllowRefusal(allow, 'POST', '/configs')).toBe('path');
    expect(routeAllowRefusal(allow, 'POST', '/x/1/y')).toBeUndefined();
    expect(routeAllowRefusal(allow, 'GET', '/config')).toBe('method');
    expect(routeAllowRefusal(routeAllow([], undefined)!, 'GET', '/')).toBe('path');
    expect(routeAllow(undefined, undefined)).toBeUndefined();
    expect(() => routeAllow(['api:/x'], undefined)).toThrow();
    expect(() => routeAllow(undefined, ['GE T'])).toThrow();
  });
});

const engines = nativeAvailable() ? (['javascript', 'native'] as const) : (['javascript'] as const);

describe.each(engines)('allow lists and the version header (%s listener)', (engine) => {
  let backend: Server;
  let dir: string;
  let server: StartServerResult;
  const seen: string[] = [];

  beforeAll(async () => {
    backend = createServer((req, res) => {
      seen.push(`${req.method} ${req.url}`);
      req.resume();
      req.on('end', () => res.end('ok'));
    });
    await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
    dir = mkdtempSync(join(tmpdir(), 'gatecast-route-allow-'));
    const routes = join(dir, 'routes');
    mkdirSync(routes);
    writeFileSync(join(routes, 'a.js'), `export default { name: 'intake', shouldHandle: '/intake', backend: 'web', auth: false,
      allowPaths: ['=/intake/v2/events', '/intake/config'], allowMethods: ['POST', 'OPTIONS'],
      cors: { origins: ['site.test'], methods: ['POST'] } };`);
    server = await startServer({
      port: 0, handlersDir: routes, logPrefix: `route-allow-${engine}`,
      backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
      version: '1.2.3', versionHeader: 'x-build-version',
      ...(engine === 'native' ? { listener: { engine: 'native' as const } } : {}),
    });
  });

  afterAll(async () => {
    await server?.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
    await new Promise<void>((r) => backend.close(() => r()));
    rmSync(dir, { recursive: true, force: true });
  });

  const send = (method: string, path: string, headers: Record<string, string> = {}) => new Promise<{ status: number; headers: Record<string, string | string[] | undefined> }>((resolve, reject) => {
    const req = httpRequest({ host: '127.0.0.1', port: (server.server.address() as AddressInfo).port, method, path, agent: false, headers }, (res) => {
      res.resume();
      res.on('end', () => resolve({ status: res.statusCode!, headers: res.headers }));
    });
    req.on('error', reject);
    req.end(method === 'POST' ? '{}' : undefined);
  });

  it('serves only the listed paths and methods; nothing else reaches the backend', async () => {
    seen.length = 0;
    expect((await send('POST', '/intake/v2/events')).status).toBe(200);
    expect((await send('POST', '/intake/config/a')).status).toBe(200);
    expect((await send('POST', '/intake/v2/events/more')).status).toBe(404);
    expect((await send('GET', '/intake/v2/events')).status).toBe(404);
    expect((await send('DELETE', '/intake/config')).status).toBe(404);
    expect(seen).toEqual(['POST /intake/v2/events', 'POST /intake/config/a']);
  });

  it('a CORS preflight is answered, never forwarded', async () => {
    seen.length = 0;
    const res = await send('OPTIONS', '/intake/v2/events', { origin: 'https://site.test', 'access-control-request-method': 'POST' });
    expect(res.status).toBe(204);
    expect(res.headers['access-control-allow-origin']).toBe('https://site.test');
    expect(seen).toEqual([]);
  });

  it('the version header is on every answer', async () => {
    expect((await send('POST', '/intake/v2/events')).headers['x-build-version']).toBe('1.2.3');
    expect((await send('GET', '/intake/v2/events')).headers['x-build-version']).toBe('1.2.3');
    expect((await send('GET', '/nowhere')).headers['x-build-version']).toBe('1.2.3');
  });
});

describe('the version options', () => {
  it('versionHeader without version refuses to start', async () => {
    await expect(startServer({ port: 0, logPrefix: 'version-bad', versionHeader: 'x-v' })).rejects.toThrow(/versionHeader: needs version/);
  });
});
