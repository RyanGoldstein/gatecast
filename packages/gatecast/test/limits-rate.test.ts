/**
 * Rate limits and connection caps (`docs/LIMITS.md` §2, §3), on the
 * JavaScript listener and the native one (served in Rust):
 * - requests: 429 with `Retry-After` past the burst, per key (`ip` from the
 *   trusted proxy's header, `user` for a signed-in caller), only where the
 *   limit's `routes`/`paths` say, counted as `rate_limited`;
 * - connections: the `connections` rate limit, `perKey` (429) and `total`
 *   (503) caps, and ⚠ a closed connection gives its slot back.
 * A typo in `limits` refuses to start.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer, request as httpRequest, type Server } from 'node:http';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { WebSocket } from 'ws';
import { generateKeyPairSync, sign } from 'node:crypto';
import { sessionAssemble, sessionSigningInput } from '../src/session-core.js';
import { startServer, type StartServerOptions, type StartServerResult } from '../src/server.js';
import { nativeAvailable } from '../src/native.js';

let backend: Server;
let dir: string;
let base: StartServerOptions;
const key = generateKeyPairSync('ed25519');
/** `Authorization: Signed …` for `uid`. */
function signedAs(uid: string): Record<string, string> {
  const now = Math.floor(Date.now() / 1000);
  const input = sessionSigningInput(undefined, ['gw'], uid, now, now + 120);
  return { authorization: `Signed ${sessionAssemble(input, sign(null, Buffer.from(input), key.privateKey))}` };
}
const started: StartServerResult[] = [];

beforeAll(async () => {
  backend = createServer((req, res) => { req.resume(); req.on('end', () => res.end('ok')); });
  await new Promise<void>((r) => backend.listen(0, '127.0.0.1', r));
  dir = mkdtempSync(join(tmpdir(), 'gatecast-rate-'));
  const routes = join(dir, 'routes');
  mkdirSync(routes);
  writeFileSync(join(routes, 'api.js'), `export default { name: 'api', shouldHandle: '/api', backend: 'web', auth: { methods: ['signed'], required: false } };`);
  writeFileSync(join(routes, 'free.js'), `export default { name: 'free', shouldHandle: '/free', backend: 'web', auth: false };`);
  writeFileSync(join(routes, 'rooms.js'), `export default { name: 'rooms', shouldHandle: '/rooms', backend: 'web', auth: false, messaging: true };`);
  base = {
    port: 0, handlersDir: routes,
    backends: { web: `http://127.0.0.1:${(backend.address() as AddressInfo).port}` },
    authConfig: { signed: { keys: [key.publicKey.export({ format: 'jwk' })], audience: 'gw', userClaim: 'uid', maxLifetimeSec: 300 } },
    clientAddress: { trustedProxies: ['127.0.0.1'] },
  };
});

afterAll(async () => {
  for (const s of started) await s.stop({ preStopDelayMs: 0, drainTimeoutMs: 100 });
  await new Promise<void>((r) => backend.close(() => r()));
  rmSync(dir, { recursive: true, force: true });
});

const portOf = (s: StartServerResult) => (s.server.address() as AddressInfo).port;

function get(server: StartServerResult, path: string, headers: Record<string, string> = {}): Promise<{ status: number; retryAfter?: string }> {
  return new Promise((resolve, reject) => {
    httpRequest({ host: '127.0.0.1', port: portOf(server), path, agent: false, headers }, (res) => {
      res.resume();
      res.on('end', () => resolve({ status: res.statusCode!, retryAfter: res.headers['retry-after'] as string | undefined }));
    }).on('error', reject).end();
  });
}

function open(server: StartServerResult, headers: Record<string, string> = {}): Promise<{ ws?: WebSocket; status?: number; retryAfter?: string }> {
  return new Promise((resolve) => {
    const ws = new WebSocket(`ws://127.0.0.1:${portOf(server)}/rooms`, 'gatecast.json.v1', { headers });
    ws.once('open', () => resolve({ ws }));
    ws.once('unexpected-response', (_req, res) => { res.resume(); resolve({ status: res.statusCode, retryAfter: res.headers['retry-after'] as string | undefined }); });
    ws.once('error', () => undefined);
  });
}

const closed = (ws: WebSocket) => new Promise<void>((r) => { ws.once('close', () => r()); ws.close(); });

const engines = nativeAvailable() ? (['javascript', 'native'] as const) : (['javascript'] as const);

async function start(engine: string, label: string, limits: StartServerOptions['limits']): Promise<StartServerResult> {
  const log = vi.spyOn(console, 'log');
  try {
    const server = await startServer({ ...base, limits, logPrefix: `rate-${label}-${engine}`, ...(engine === 'native' ? { listener: { engine: 'native' as const } } : {}) });
    if (engine === 'native') expect(log.mock.calls.map((c) => String(c[0])).join('\n')).toMatch(/served in Rust: .*api/);
    started.push(server);
    return server;
  } finally {
    log.mockRestore();
  }
}

describe.each(engines)('rate limits (%s listener)', (engine) => {
  it('requests: per client address behind the trusted proxy, 429 + Retry-After past the burst', async () => {
    const server = await start(engine, 'ip', { rate: [{ name: 'api', count: 'requests', key: 'ip', rate: '1/min', burst: 2, routes: ['api'] }] });
    const a = { 'x-forwarded-for': '198.51.100.1' };
    expect((await get(server, '/api/x', a)).status).toBe(200);
    expect((await get(server, '/api/x', a)).status).toBe(200);
    const third = await get(server, '/api/x', a);
    expect(third.status).toBe(429);
    expect(Number(third.retryAfter)).toBeGreaterThanOrEqual(1);
    // Another client has its own bucket; another route is not limited.
    expect((await get(server, '/api/x', { 'x-forwarded-for': '198.51.100.2' })).status).toBe(200);
    expect((await get(server, '/free/x', a)).status).toBe(200);
  });

  it('requests: `user` limits a signed-in caller and leaves anonymous ones alone', async () => {
    const server = await start(engine, 'user', { rate: [{ name: 'per-user', count: 'requests', key: 'user', rate: '1/min', paths: ['/api/**'] }] });
    const alice = signedAs('alice');
    expect((await get(server, '/api/x', alice)).status).toBe(200);
    expect((await get(server, '/api/x', alice)).status).toBe(429);
    expect((await get(server, '/api/x', signedAs('bob'))).status).toBe(200);
    for (let i = 0; i < 3; i++) expect((await get(server, '/api/x')).status).toBe(200);
  });

  it('connections: the rate limit, then the per-key cap — ⚠ and a closed connection frees its slot', async () => {
    const server = await start(engine, 'conn', {
      rate: [{ name: 'connect', count: 'connections', key: 'ip', rate: '1/min', burst: 3 }],
      connections: { perKey: 2, key: 'ip' },
    });
    const a = { 'x-forwarded-for': '203.0.113.1' };
    const first = await open(server, a);
    const second = await open(server, a);
    expect([first.ws, second.ws].every(Boolean)).toBe(true);
    expect((await open(server, a)).status).toBe(429);
    await closed(first.ws!);
    await new Promise((r) => setTimeout(r, 50));
    // The slot is back — but the rate limit's burst of 3 is spent.
    const fourth = await open(server, a);
    expect(fourth.status).toBe(429);
    expect(Number(fourth.retryAfter)).toBeGreaterThanOrEqual(1);
    await closed(second.ws!);
  });

  it('connections: the total cap is 503, and frees as connections close', async () => {
    const server = await start(engine, 'total', { connections: { total: 1 } });
    const first = await open(server, { 'x-forwarded-for': '203.0.113.5' });
    expect(first.ws).toBeDefined();
    expect((await open(server, { 'x-forwarded-for': '203.0.113.6' })).status).toBe(503);
    await closed(first.ws!);
    await new Promise((r) => setTimeout(r, 50));
    const again = await open(server, { 'x-forwarded-for': '203.0.113.6' });
    expect(again.ws).toBeDefined();
    await closed(again.ws!);
  });
});

describe('limits at startup', () => {
  it.each([
    [{ rate: [{ name: 'x', count: 'request', key: 'ip', rate: '1/s' }] }, /count/],
    [{ rate: [{ name: 'x', count: 'requests', key: 'ip', rate: '1/day' }] }, /rate/],
    [{ rate: [{ name: 'x', count: 'requests', key: 'ip', rate: '1/s', burts: 2 }] }, /unknown field/],
    [{ connections: { perKey: 2 } }, /needs a key/],
    [{ rates: [] }, /unknown field/],
  ])('⚠ refuses %j', async (limits, message) => {
    await expect(startServer({ ...base, logPrefix: 'rate-bad', limits: limits as never })).rejects.toThrow(message);
  });
});
