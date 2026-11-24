import { describe, it, expect, afterAll } from 'vitest';
import { IncomingMessage } from 'node:http';
import { Socket } from 'node:net';
import { mkdtemp, writeFile, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { globToRegex, globMatch, matchRequest, resolveRoute, createRouter, loadHandlers } from '../src/router.js';
import { defaultHooks, RouteHandler, ProxyHooks } from '../src/hooks.js';

/** Create a minimal fake IncomingMessage for testing. */
function fakeReq(opts: { url?: string; method?: string; headers?: Record<string, string> }): IncomingMessage {
  const socket = new Socket();
  const req = new IncomingMessage(socket);
  req.url = opts.url ?? '/';
  req.method = opts.method ?? 'GET';
  if (opts.headers) {
    for (const [key, value] of Object.entries(opts.headers)) {
      req.headers[key.toLowerCase()] = value;
    }
  }
  return req;
}

// ── globToRegex / globMatch ────────────────────────────────────────────

describe('globToRegex', () => {
  it('converts a simple glob with * to match non-slash chars', () => {
    const re = globToRegex('/api/*');
    expect(re.test('/api/foo')).toBe(true);
    expect(re.test('/api/')).toBe(true);
    expect(re.test('/api/foo/bar')).toBe(false);
  });

  it('converts ** to match any characters including slashes', () => {
    const re = globToRegex('/api/**');
    expect(re.test('/api/foo')).toBe(true);
    expect(re.test('/api/foo/bar/baz')).toBe(true);
  });

  it('escapes regex special characters', () => {
    const re = globToRegex('/path.json');
    expect(re.test('/path.json')).toBe(true);
    expect(re.test('/pathXjson')).toBe(false);
  });

  it('matches exact strings without wildcards', () => {
    const re = globToRegex('/exact');
    expect(re.test('/exact')).toBe(true);
    expect(re.test('/exact/more')).toBe(false);
  });
});

describe('globMatch', () => {
  it('matches a glob pattern against a value', () => {
    expect(globMatch('/api/*', '/api/users')).toBe(true);
    expect(globMatch('/api/*', '/other/path')).toBe(false);
  });

  it('supports ** for deep matching', () => {
    expect(globMatch('/static/**', '/static/css/main.css')).toBe(true);
  });
});

// ── matchRequest — string ──────────────────────────────────────────────

describe('matchRequest — string', () => {
  it('matches as path prefix when no wildcards', async () => {
    const req = fakeReq({ url: '/api/users' });
    expect(await matchRequest('/api', req)).toBe(true);
    expect(await matchRequest('/other', req)).toBe(false);
  });

  it('matches root prefix', async () => {
    const req = fakeReq({ url: '/anything' });
    expect(await matchRequest('/', req)).toBe(true);
  });

  it('matches as glob when string contains *', async () => {
    const req = fakeReq({ url: '/api/users' });
    expect(await matchRequest('/api/*', req)).toBe(true);
    expect(await matchRequest('/api/*/detail', req)).toBe(false);
  });

  it('glob does not match path prefix style', async () => {
    // With *, it must be a full glob match — not just a prefix
    const req = fakeReq({ url: '/api/users/123' });
    expect(await matchRequest('/api/*', req)).toBe(false); // * doesn't match slashes
    expect(await matchRequest('/api/**', req)).toBe(true);
  });
});

// ── matchRequest — RegExp ──────────────────────────────────────────────

describe('matchRequest — RegExp', () => {
  it('matches path against regex', async () => {
    const req = fakeReq({ url: '/api/v2/users' });
    expect(await matchRequest(/^\/api\/v\d+/, req)).toBe(true);
    expect(await matchRequest(/^\/admin/, req)).toBe(false);
  });

  it('supports partial matching (not anchored)', async () => {
    const req = fakeReq({ url: '/foo/bar' });
    expect(await matchRequest(/bar$/, req)).toBe(true);
  });
});

// ── matchRequest — header matcher ──────────────────────────────────────

describe('matchRequest — header matcher', () => {
  it('matches exact header values', async () => {
    const req = fakeReq({ headers: { 'content-type': 'application/json' } });
    expect(await matchRequest({ 'content-type': 'application/json' }, req)).toBe(true);
    expect(await matchRequest({ 'content-type': 'text/html' }, req)).toBe(false);
  });

  it('matches header values using glob pattern', async () => {
    const req = fakeReq({ headers: { 'content-type': 'application/json' } });
    expect(await matchRequest({ 'content-type': 'application/*' }, req)).toBe(true);
    expect(await matchRequest({ 'content-type': 'text/*' }, req)).toBe(false);
  });

  it('matches header values using RegExp', async () => {
    const req = fakeReq({ headers: { authorization: 'Bearer abc123' } });
    expect(await matchRequest({ authorization: /^Bearer / }, req)).toBe(true);
    expect(await matchRequest({ authorization: /^Basic / }, req)).toBe(false);
  });

  it('requires ALL entries to match (AND logic)', async () => {
    const req = fakeReq({
      headers: { 'content-type': 'application/json', 'x-api-key': 'sk-123' },
    });
    expect(await matchRequest({ 'content-type': 'application/*', 'x-api-key': 'sk-*' }, req)).toBe(true);
    expect(await matchRequest({ 'content-type': 'application/*', 'x-missing': '*' }, req)).toBe(false);
  });

  it('returns false when header is missing', async () => {
    const req = fakeReq({ headers: {} });
    expect(await matchRequest({ 'x-api-key': '*' }, req)).toBe(false);
  });

  it('handles case-insensitive header names', async () => {
    const req = fakeReq({ headers: { 'X-Custom': 'value' } });
    expect(await matchRequest({ 'x-custom': 'value' }, req)).toBe(true);
  });
});

// ── matchRequest — function ────────────────────────────────────────────

describe('matchRequest — function', () => {
  it('delegates to the provided function (sync)', async () => {
    const req = fakeReq({ url: '/admin', method: 'DELETE' });
    expect(await matchRequest((r) => r.method === 'DELETE', req)).toBe(true);
    expect(await matchRequest((r) => r.method === 'GET', req)).toBe(false);
  });

  it('supports async functions', async () => {
    const req = fakeReq({ url: '/slow' });
    expect(await matchRequest(async () => true, req)).toBe(true);
    expect(await matchRequest(async () => false, req)).toBe(false);
  });
});

// ── resolveRoute ───────────────────────────────────────────────────────

describe('resolveRoute', () => {
  it('fills in default hooks for omitted properties', () => {
    const handler: RouteHandler = {
      shouldHandle: '/',
      onAuthorize: () => false,
    };
    const route = resolveRoute(handler);
    expect(route.onAuthorize).toBe(handler.onAuthorize);
    expect(route.onRequest).toBe(defaultHooks.onRequest);
    expect(route.onResponse).toBe(defaultHooks.onResponse);
    expect(route.backend).toBeUndefined();
  });

  it('preserves all provided hooks', () => {
    const onReq = () => ({});
    const onRes = () => ({});
    const handler: RouteHandler = {
      shouldHandle: '/',
      onAuthorize: () => true,
      onRequest: onReq,
      onResponse: onRes,
    };
    const route = resolveRoute(handler);
    expect(route.onAuthorize).toBe(handler.onAuthorize);
    expect(route.onRequest).toBe(onReq);
    expect(route.onResponse).toBe(onRes);
  });

  it('carries the backend name from the handler', () => {
    const handler: RouteHandler = {
      shouldHandle: '/',
      backend: 'analytics',
    };
    const route = resolveRoute(handler);
    expect(route.backend).toBe('analytics');
  });
});

// ── createRouter ───────────────────────────────────────────────────────

describe('createRouter', () => {
  const rejectAuth: ProxyHooks['onAuthorize'] = () => false;
  const allowAuth: ProxyHooks['onAuthorize'] = () => true;

  it('returns the first matching handler', async () => {
    const router = createRouter([
      { shouldHandle: '/api', onAuthorize: rejectAuth },
      { shouldHandle: '/api', onAuthorize: allowAuth },
    ]);

    const req = fakeReq({ url: '/api/test' });
    const hooks = await router(req);
    expect(hooks.onAuthorize).toBe(rejectAuth);
  });

  it('returns defaultHooks when no handler matches', async () => {
    const router = createRouter([
      { shouldHandle: '/api', onAuthorize: rejectAuth },
    ]);

    const req = fakeReq({ url: '/other' });
    const hooks = await router(req);
    expect(hooks).toBe(defaultHooks);
  });

  it('supports mixed shouldHandle types', async () => {
    const apiAuth: ProxyHooks['onAuthorize'] = () => false;
    const adminAuth: ProxyHooks['onAuthorize'] = () => false;

    const router = createRouter([
      { shouldHandle: /^\/admin/, onAuthorize: adminAuth },
      { shouldHandle: '/api', onAuthorize: apiAuth },
    ]);

    const apiReq = fakeReq({ url: '/api/users' });
    const adminReq = fakeReq({ url: '/admin/dashboard' });
    const otherReq = fakeReq({ url: '/public' });

    expect((await router(apiReq)).onAuthorize).toBe(apiAuth);
    expect((await router(adminReq)).onAuthorize).toBe(adminAuth);
    expect(await router(otherReq)).toBe(defaultHooks);
  });

  it('supports header-based routing', async () => {
    const jsonAuth: ProxyHooks['onAuthorize'] = () => false;

    const router = createRouter([
      { shouldHandle: { 'content-type': 'application/json' }, onAuthorize: jsonAuth },
    ]);

    const jsonReq = fakeReq({ url: '/', headers: { 'content-type': 'application/json' } });
    const htmlReq = fakeReq({ url: '/', headers: { 'content-type': 'text/html' } });

    expect((await router(jsonReq)).onAuthorize).toBe(jsonAuth);
    expect(await router(htmlReq)).toBe(defaultHooks);
  });

  it('supports function-based routing', async () => {
    const deleteAuth: ProxyHooks['onAuthorize'] = () => false;

    const router = createRouter([
      { shouldHandle: (req: IncomingMessage) => req.method === 'DELETE', onAuthorize: deleteAuth },
    ]);

    const deleteReq = fakeReq({ url: '/', method: 'DELETE' });
    const getReq = fakeReq({ url: '/', method: 'GET' });

    expect((await router(deleteReq)).onAuthorize).toBe(deleteAuth);
    expect(await router(getReq)).toBe(defaultHooks);
  });

  it('carries the backend name from matching handler', async () => {
    const router = createRouter([
      { shouldHandle: '/api', backend: 'api-backend' },
      { shouldHandle: '/analytics', backend: 'analytics-backend' },
    ]);

    const apiReq = fakeReq({ url: '/api/data' });
    const analyticsReq = fakeReq({ url: '/analytics/events' });
    const otherReq = fakeReq({ url: '/other' });

    expect((await router(apiReq)).backend).toBe('api-backend');
    expect((await router(analyticsReq)).backend).toBe('analytics-backend');
    expect((await router(otherReq)).backend).toBeUndefined();
  });
});

// ── loadHandlers — priority sorting ────────────────────────────────────

describe('loadHandlers — priority sorting', () => {
  let tmpDir: string;

  async function writeHandler(filename: string, content: string): Promise<void> {
    await writeFile(join(tmpDir, filename), content, 'utf-8');
  }

  afterAll(async () => {
    if (tmpDir) await rm(tmpDir, { recursive: true });
  });

  it('sorts prioritized handlers before unprioritized ones', async () => {
    tmpDir = await mkdtemp(join(tmpdir(), 'dp-test-'));

    // z-handler.js has no priority (alphabetically last)
    await writeHandler('z-handler.js', `
      export default { shouldHandle: '/z' };
    `);
    // a-handler.js has no priority (alphabetically first)
    await writeHandler('a-handler.js', `
      export default { shouldHandle: '/a' };
    `);
    // m-handler.js has priority 10 (should come first)
    await writeHandler('m-handler.js', `
      export default { shouldHandle: '/m', priority: 10 };
    `);

    const handlers = await loadHandlers(tmpDir);
    expect(handlers.map(h => h.shouldHandle)).toEqual(['/m', '/a', '/z']);
  });

  it('sorts prioritized handlers by ascending priority', async () => {
    await rm(tmpDir, { recursive: true });
    tmpDir = await mkdtemp(join(tmpdir(), 'dp-test-'));

    await writeHandler('high.js', `
      export default { shouldHandle: '/high', priority: 100 };
    `);
    await writeHandler('low.js', `
      export default { shouldHandle: '/low', priority: 1 };
    `);
    await writeHandler('mid.js', `
      export default { shouldHandle: '/mid', priority: 50 };
    `);

    const handlers = await loadHandlers(tmpDir);
    expect(handlers.map(h => h.shouldHandle)).toEqual(['/low', '/mid', '/high']);
  });

  it('preserves alphabetical order for unprioritized handlers', async () => {
    await rm(tmpDir, { recursive: true });
    tmpDir = await mkdtemp(join(tmpdir(), 'dp-test-'));

    await writeHandler('c-handler.js', `
      export default { shouldHandle: '/c' };
    `);
    await writeHandler('a-handler.js', `
      export default { shouldHandle: '/a' };
    `);
    await writeHandler('b-handler.js', `
      export default { shouldHandle: '/b' };
    `);

    const handlers = await loadHandlers(tmpDir);
    expect(handlers.map(h => h.shouldHandle)).toEqual(['/a', '/b', '/c']);
  });
});
