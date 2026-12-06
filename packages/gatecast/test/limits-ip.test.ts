/**
 * IP lists (`docs/LIMITS.md` §6), on the JavaScript listener and the native
 * one (the route served in Rust, ⚠ WITH its lists — a route planned without
 * them would be open to every address they refuse): per route and
 * server-wide, against the client address behind a trusted proxy, deny
 * before allow, 403 before authentication, and on a WebSocket upgrade too.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { WebSocket } from 'ws';
import { startServer, type StartServerOptions, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';

let backend: Server;
let dir: string;
let base: StartServerOptions;
const started: StartServerResult[] = [];

beforeAll(async () => {
  backend = createServer((req, res) => { req.resume(); req.on('end', () => res.end('ok')); });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  dir = mkdtempSync(join(tmpdir(), 'gatecast-ip-'));
  const routes = join(dir, 'routes');
  mkdirSync(routes);
  writeFileSync(join(routes, 'office.js'), `export default { name: 'office', shouldHandle: '/office', backend: 'web', auth: false, allowCidrs: ['198.51.100.0/24'], denyCidrs: ['198.51.100.66'] };`);
  writeFileSync(join(routes, 'secured.js'), `export default { name: 'secured', shouldHandle: '/secured', backend: 'web', auth: 'oidc', allowCidrs: ['198.51.100.0/24'] };`);
  writeFileSync(join(routes, 'open.js'), `export default { name: 'open', shouldHandle: '/open', backend: 'web', auth: false };`);
  writeFileSync(join(routes, 'rooms.js'), `export default { name: 'rooms', shouldHandle: '/rooms', backend: 'web', auth: false, messaging: true, denyCidrs: ['203.0.113.0/24'] };`);
  base = {
    port: 0, handlersDir: routes,
    backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
    clientAddress: { trustedProxies: ['127.0.0.1'] },
    authConfig: { oidc: { jwksUri: 'http://127.0.0.1:9/jwks', issuer: 'https://idp.example', audience: 'gw' } },
  };
});

afterAll(async () => {
  for (const s of started) await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

const portOf = (s: StartServerResult) => (s.server.address() as AddressInfo).port;

function get(server: StartServerResult, path: string, from: string): Promise<number> {
  return new Promise((resolve, reject) => {
    httpRequest({ host: '127.0.0.1', port: portOf(server), path, agent: false, headers: { 'x-forwarded-for': from } }, (res) => {
      res.resume();
      res.on('end', () => resolve(res.statusCode!));
    }).on('error', reject).end();
  });
}

function upgrade(server: StartServerResult, from: string): Promise<number> {
  return new Promise((resolve) => {
    const ws = new WebSocket(`ws://127.0.0.1:${portOf(server)}/rooms`, 'gatecast.json.v1', { headers: { 'x-forwarded-for': from } });
    ws.once('open', () => { ws.close(); resolve(101); });
    ws.once('unexpected-response', (_req, res) => { res.resume(); resolve(res.statusCode!); });
    ws.once('error', () => undefined);
  });
}

const engines = nativeAvailable() ? (['javascript', 'native'] as const) : (['javascript'] as const);

describe.each(engines)('IP lists (%s listener)', (engine) => {
  let server: StartServerResult;

  beforeAll(async () => {
    const log = vi.spyOn(console, 'log');
    try {
      server = await startServer({ ...base, logPrefix: `ip-${engine}`, ...(engine === 'native' ? { listener: { engine: 'native' as const } } : {}) });
      if (engine === 'native') expect(log.mock.calls.map((c) => String(c[0])).join('\n')).toMatch(/served in Rust: .*office/);
    } finally {
      log.mockRestore();
    }
    started.push(server);
  });

  it('a route: allowed, outside the allow list, and denied inside it (deny first)', async () => {
    expect(await get(server, '/office/x', '198.51.100.7')).toBe(200);
    expect(await get(server, '/office/x', '203.0.113.1')).toBe(403);
    expect(await get(server, '/office/x', '198.51.100.66')).toBe(403);
    expect(await get(server, '/open/x', '203.0.113.1')).toBe(200);
  });

  it('⚠ before authentication: refused with 403, not asked for a credential', async () => {
    expect(await get(server, '/secured/x', '203.0.113.1')).toBe(403);
    // Inside the list, authentication decides: no credential, 401.
    expect(await get(server, '/secured/x', '198.51.100.7')).toBe(401);
  });

  it('a WebSocket upgrade is refused before it is admitted', async () => {
    expect(await upgrade(server, '203.0.113.9')).toBe(403);
    expect(await upgrade(server, '198.51.100.9')).toBe(101);
  });
});

describe.each(engines)('server-wide IP lists (%s listener)', (engine) => {
  it('every request, routes and upgrades alike', async () => {
    const server = await startServer({ ...base, denyCidrs: ['192.0.2.0/24'], logPrefix: `ip-server-${engine}`, ...(engine === 'native' ? { listener: { engine: 'native' as const } } : {}) });
    started.push(server);
    expect(await get(server, '/open/x', '192.0.2.5')).toBe(403);
    expect(await get(server, '/nowhere', '192.0.2.5')).toBe(403);
    expect(await upgrade(server, '192.0.2.5')).toBe(403);
    expect(await get(server, '/open/x', '198.51.100.1')).toBe(200);
  });
});

describe('IP lists at startup', () => {
  it.each([
    [{ allowCidrs: ['*'] }, /allowCidrs/],
    [{ denyCidrs: ['10.0.0/8'] }, /denyCidrs/],
  ])('⚠ refuses %j server-wide', async (lists, message) => {
    await expect(startServer({ ...base, ...lists, logPrefix: 'ip-bad' })).rejects.toThrow(message);
  });
});
